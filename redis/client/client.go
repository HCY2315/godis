/*
 * Redis 客户端（pipeline 模式）。
 * 用途：godis 作为“客户端”连接别的 godis/redis 节点，用于集群转发、主从复制等内部通信。
 * 特点：支持流水线——写入与读取由两个后台 goroutine 分别处理，请求通过 channel 排队，
 * 从而一次连接并发发送多条命令、提高吞吐。
 */
package client

import (
	"errors"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/sync/wait"
	"github.com/hdt3213/godis/redis/parser"
	"github.com/hdt3213/godis/redis/protocol"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	created = iota
	running
	closed
)

// Client —— 命名含义：pipeline 模式的 redis 客户端。
type Client struct {
	conn        net.Conn
	pendingReqs chan *request // 待发送队列
	waitingReqs chan *request // 待响应队列
	ticker      *time.Ticker  // 心跳定时器
	addr        string

	status  int32
	working *sync.WaitGroup // 计数未完成的请求（待发+待收）

	// closeOnce 保证 Close 只执行一次：重连失败与上层关闭可能并发调用 Close，
	// 重复 close 同一个 channel 会 panic: close of closed channel（实测会导致节点崩溃）。
	closeOnce sync.Once
	// closeChan 用于通知 heartbeat goroutine 退出（ticker.Stop 不会关闭 C）。
	closeChan chan struct{}
}

// request —— 命名含义：发往服务器的一条请求及其回复。
type request struct {
	id        uint64
	args      [][]byte
	reply     redis.Reply
	heartbeat bool       // 是否是心跳请求
	waiting   *wait.Wait // 等待应答
	err       error
}

const (
	chanSize = 256
	maxWait  = 3 * time.Second
	// dialTimeout 是建立 TCP 连接的超时时间。
	// 原实现用 net.Dial 无超时，对端不可达时会阻塞到 OS 的 TCP 超时（可能数分钟），
	// 在集群转发/主从重连场景下会拖慢故障恢复。
	dialTimeout = 5 * time.Second
)

// MakeClient creates a new client
func MakeClient(addr string) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	return &Client{
		addr:        addr,
		conn:        conn,
		pendingReqs: make(chan *request, chanSize),
		waitingReqs: make(chan *request, chanSize),
		working:     &sync.WaitGroup{},
		closeChan:   make(chan struct{}),
	}, nil
}

func (client *Client) RemoteAddress() string {
	return client.addr
}

// Start starts asynchronous goroutines
func (client *Client) Start() {
	client.ticker = time.NewTicker(10 * time.Second)
	go client.handleWrite()
	go client.handleRead()
	go client.heartbeat()
	atomic.StoreInt32(&client.status, running)
}

// Close stops asynchronous goroutines and close connection.
// 幂等：可被并发多次调用（重连失败与上层关闭都会调），只会真正执行一次。
func (client *Client) Close() {
	client.closeOnce.Do(func() {
		atomic.StoreInt32(&client.status, closed)
		if client.closeChan != nil {
			close(client.closeChan) // 通知 heartbeat 退出
		}
		if client.ticker != nil {
			client.ticker.Stop()
		}
		// stop new request
		close(client.pendingReqs)

		// wait stop process
		client.working.Wait()

		// clean
		_ = client.conn.Close()
		close(client.waitingReqs)
	})
}

func (client *Client) reconnect() {
	// 已被上层关闭：不要再重连，也不要再 Close（避免重复关闭 channel）
	if atomic.LoadInt32(&client.status) == closed {
		return
	}
	logger.Info("reconnect with: " + client.addr)
	_ = client.conn.Close() // ignore possible errors from repeated closes

	var conn net.Conn
	for i := 0; i < 3; i++ {
		var err error
		conn, err = net.DialTimeout("tcp", client.addr, dialTimeout)
		if err != nil {
			logger.Error("reconnect error: " + err.Error())
			time.Sleep(time.Second)
			continue
		} else {
			break
		}
	}
	if conn == nil { // reach max retry, abort
		client.Close()
		return
	}
	client.conn = conn

	close(client.waitingReqs)
	for req := range client.waitingReqs {
		req.err = errors.New("connection closed")
		req.waiting.Done()
	}
	client.waitingReqs = make(chan *request, chanSize)
	// restart handle read
	go client.handleRead()
}

func (client *Client) heartbeat() {
	for {
		select {
		case <-client.ticker.C:
			client.doHeartbeat()
		case <-client.closeChan:
			return
		}
	}
}

func (client *Client) handleWrite() {
	for req := range client.pendingReqs {
		client.doRequest(req)
	}
}

// Send sends a request to redis server
// IsClosed 报告客户端是否已关闭（主动关闭或重连失败）。
// 连接池在借出连接后用它剔除“宕机节点留下的死连接”。
func (client *Client) IsClosed() bool {
	return atomic.LoadInt32(&client.status) != running
}

func (client *Client) Send(args [][]byte) redis.Reply {
	if atomic.LoadInt32(&client.status) != running {
		return protocol.MakeErrReply("client closed")
	}
	req := &request{
		args:      args,
		heartbeat: false,
		waiting:   &wait.Wait{},
	}
	req.waiting.Add(1)
	client.working.Add(1)
	defer client.working.Done()
	client.pendingReqs <- req
	timeout := req.waiting.WaitWithTimeout(maxWait)
	if timeout {
		return protocol.MakeErrReply("server time out")
	}
	if req.err != nil {
		return protocol.MakeErrReply("request failed " + req.err.Error())
	}
	return req.reply
}

func (client *Client) doHeartbeat() {
	request := &request{
		args:      [][]byte{[]byte("PING")},
		heartbeat: true,
		waiting:   &wait.Wait{},
	}
	request.waiting.Add(1)
	client.working.Add(1)
	defer client.working.Done()
	client.pendingReqs <- request
	request.waiting.WaitWithTimeout(maxWait)
}

func (client *Client) doRequest(req *request) {
	if req == nil || len(req.args) == 0 {
		return
	}
	re := protocol.MakeMultiBulkReply(req.args)
	bytes := re.ToBytes()
	var err error
	for i := 0; i < 3; i++ { // only retry, waiting for handleRead
		_, err = client.conn.Write(bytes)
		if err == nil ||
			(!strings.Contains(err.Error(), "timeout") && // only retry timeout
				!strings.Contains(err.Error(), "deadline exceeded")) {
			break
		}
	}
	if err == nil {
		client.waitingReqs <- req
	} else {
		req.err = err
		req.waiting.Done()
	}
}

func (client *Client) finishRequest(reply redis.Reply) {
	defer func() {
		if err := recover(); err != nil {
			debug.PrintStack()
			logger.Error(err)
		}
	}()
	request := <-client.waitingReqs
	if request == nil {
		return
	}
	request.reply = reply
	if request.waiting != nil {
		request.waiting.Done()
	}
}

func (client *Client) handleRead() {
	ch := parser.ParseStream(client.conn)
	for payload := range ch {
		if payload.Err != nil {
			status := atomic.LoadInt32(&client.status)
			if status == closed {
				return
			}
			client.reconnect()
			return
		}
		client.finishRequest(payload.Data)
	}
}
