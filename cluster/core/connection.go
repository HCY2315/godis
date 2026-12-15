/*
 * 集群节点间的连接管理。
 * 阶段定位：集群命令执行阶段的“转发”环节——本地节点把命令发给对端节点时用到。
 * 命名说明：
 *   ConnectionFactory —— 连接工厂，负责借出/归还到对端节点的客户端，以及建立流式连接
 *   peerClient        —— 到某个对端节点的同步请求客户端（一条命令一个响应）
 *   peerStream        —— 到对端节点的流式连接（持续接收命令流，如迁移/订阅）
 */
package core

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/datastruct/dict"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/pool"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/client"
	"github.com/hdt3213/godis/redis/parser"
	"github.com/hdt3213/godis/redis/protocol"
)

// ConnectionFactory —— 命名含义：集群节点间连接的工厂。
type ConnectionFactory interface {
	BorrowPeerClient(peerAddr string) (peerClient, error)           // 借出一个到对端的客户端
	ReturnPeerClient(peerClient peerClient) error                   // 归还（连接池复用）
	NewStream(peerAddr string, cmdLine CmdLine) (peerStream, error) // 建立流式连接
	Close() error
}

// peerClient —— 命名含义：到对端节点的一个同步请求客户端。
type peerClient interface {
	RemoteAddress() string
	Send(args [][]byte) redis.Reply
}

// peerStream —— 命名含义：到对端节点的流式连接。
type peerStream interface {
	Stream() <-chan *parser.Payload
	Close() error
}

type defaultClientFactory struct {
	nodeConnections dict.Dict // map[string]*pool.Pool（类型化 Reply，控制命令用）
	rawConnections  dict.Dict // map[string]*pool.Pool（原始字节，代理转发用）
}

// connectionPoolConfig —— 节点间连接池配置。
//
// 原配置 MaxIdle=1 / MaxActive=16 是集群转发的瓶颈：
//   - MaxActive=16：并发转发的命令超过 16 个就要排队等连接，直接拉高延迟；
//   - MaxIdle=1：一次突发之后大量连接被销毁，下次又要重新建 TCP 连接（churn）。
//
// 调大后（每个对端最多 256 条、保留 64 条空闲）可显著提升转发吞吐。
var connectionPoolConfig = pool.Config{
	MaxIdle:   64,
	MaxActive: 256,
}

func NewFactory() ConnectionFactory {
	return &defaultClientFactory{
		// 必须用并发字典：BorrowPeerClient 会被多个命令处理协程并发调用，
		// 用非并发安全的 SimpleDict 会产生数据竞争、重复创建连接池，
		// 进而泄漏大量 TCP 连接（压测中表现为连接数打满 maxclients）。
		nodeConnections: dict.MakeConcurrent(1),
		rawConnections:  dict.MakeConcurrent(1),
	}
}

// NewPeerClient creats a new client, no need to return this client
func (factory *defaultClientFactory) NewPeerClient(peerAddr string) (peerClient, error) {
	c, err := client.MakeClient(peerAddr)
	if err != nil {
		return nil, err
	}
	c.Start()
	// all peers of cluster should use the same password
	if config.Properties.RequirePass != "" {
		authResp := c.Send(utils.ToCmdLine("AUTH", config.Properties.RequirePass))
		if !protocol.IsOKReply(authResp) {
			return nil, fmt.Errorf("auth failed, resp: %s", string(authResp.ToBytes()))
		}
	}
	return c, nil
}

// GetPeerClient gets a client with peer form pool
func (factory *defaultClientFactory) BorrowPeerClient(peerAddr string) (peerClient, error) {
	var connectionPool *pool.Pool
	raw, ok := factory.nodeConnections.Get(peerAddr)
	if !ok {
		creator := func() (interface{}, error) {
			return factory.NewPeerClient(peerAddr)
		}
		finalizer := func(x interface{}) {
			logger.Debug("destroy client")
			// 池里存的是 *client.Client（指针），这里必须断言成指针类型；
			// 原实现写成 client.Client（值类型）会永远断言失败并直接 return，
			// 导致被淘汰的连接从不关闭 —— 压测中表现为连接泄漏、打满 maxclients。
			cli, ok := x.(*client.Client)
			if !ok {
				return
			}
			cli.Close()
		}
		connectionPool = pool.New(creator, finalizer, connectionPoolConfig)
		factory.nodeConnections.Put(peerAddr, connectionPool)
	} else {
		connectionPool = raw.(*pool.Pool)
	}
	// 连接池里可能残留「节点宕机时未及时清理」的死连接：
	// 借出后若发现客户端已关闭，必须销毁并重新创建，否则会一直拿到死连接，
	// 表现为故障节点恢复后仍持续报 "client closed"。
	//
	// 上限设为 MaxIdle 级别：节点宕机后池里可能同时有几十条死连接，
	// 只重试 1~2 次会被它们耗尽次数，导致恢复永远失败。
	for attempt := 0; attempt < 128; attempt++ {
		raw, err := connectionPool.Get()
		if err != nil {
			return nil, err
		}
		conn, ok := raw.(*client.Client)
		if !ok {
			return nil, errors.New("connection pool make wrong type")
		}
		if !conn.IsClosed() {
			return conn, nil
		}
		connectionPool.Discard(conn)
	}
	return nil, errors.New("connection pool contains only closed clients")
}

func (cluster *Cluster) BorrowLeaderClient() (peerClient, error) {
	leaderAddr := cluster.raftNode.GetLeaderRedisAddress()
	if leaderAddr == "" {
		// 没有 leader 时 peerAddr 为空，net.Dial 会返回 "missing address"，
		// 这个错误会一路冒到客户端，掩盖真正原因（选举中）。这里给出明确错误。
		return nil, errors.New("raft leader unknown")
	}
	return cluster.connections.BorrowPeerClient(leaderAddr)
}

// ReturnPeerClient returns client to pool
func (factory *defaultClientFactory) ReturnPeerClient(peerClient peerClient) error {
	raw, ok := factory.nodeConnections.Get(peerClient.RemoteAddress())
	if !ok {
		return errors.New("connection pool not found")
	}
	raw.(*pool.Pool).Put(peerClient)
	return nil
}

type tcpStream struct {
	conn net.Conn
	ch   <-chan *parser.Payload
}

func (s *tcpStream) Stream() <-chan *parser.Payload {
	return s.ch
}

func (s *tcpStream) Close() error {
	return s.conn.Close()
}

// peerDialTimeout 是集群节点间建连的超时时间。
// 原实现用 net.Dial 无超时，对端不可达时会阻塞到 OS 的 TCP 超时（可能数分钟）。
const peerDialTimeout = 5 * time.Second

func (factory *defaultClientFactory) NewStream(peerAddr string, cmdLine CmdLine) (peerStream, error) {
	// todo: reuse connection
	// 建连加超时，避免对端不可达时长时间阻塞
	conn, err := net.DialTimeout("tcp", peerAddr, peerDialTimeout)
	if err != nil {
		return nil, fmt.Errorf("connect with %s failed: %v", peerAddr, err)
	}
	ch := parser.ParseStream(conn)
	send2node := func(cmdLine CmdLine) redis.Reply {
		req := protocol.MakeMultiBulkReply(cmdLine)
		_, err := conn.Write(req.ToBytes())
		if err != nil {
			return protocol.MakeErrReply(err.Error())
		}
		resp := <-ch
		if resp.Err != nil {
			return protocol.MakeErrReply(resp.Err.Error())
		}
		return resp.Data
	}
	if config.Properties.RequirePass != "" {
		authResp := send2node(utils.ToCmdLine("AUTH", config.Properties.RequirePass))
		if !protocol.IsOKReply(authResp) {
			return nil, fmt.Errorf("auth failed, resp: %s", string(authResp.ToBytes()))
		}
	}
	req := protocol.MakeMultiBulkReply(cmdLine)
	_, err = conn.Write(req.ToBytes())
	if err != nil {
		return nil, protocol.MakeErrReply("send cmdLine failed: " + err.Error())
	}
	return &tcpStream{
		conn: conn,
		ch:   ch,
	}, nil
}

func newDefaultClientFactory() *defaultClientFactory {
	return &defaultClientFactory{
		nodeConnections: dict.MakeConcurrent(1),
		rawConnections:  dict.MakeConcurrent(1),
	}
}

func (factory *defaultClientFactory) Close() error {
	factory.nodeConnections.ForEach(func(key string, val interface{}) bool {
		val.(*pool.Pool).Close()
		return true
	})
	return nil
}
