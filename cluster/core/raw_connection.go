/*
 * 代理模式（cluster-redirect=no）的原始字节转发通道。
 *
 * 为什么需要它：
 *   - 原来的 Relay 走 redis/client：请求/回复都经过 channel + 协程解耦，
 *     回复还会被解析成 protocol 对象，随后外层再重新编码一次；
 *   - 代理模式下每条命令因此多出「解析 + 构造对象 + 再编码」三份开销。
 *
 * 这里用「一条连接一次请求」的池化同步客户端：直接把对端回复的 RESP 字节
 * 原样返回给客户端，只做边界识别，不做语义解析。控制类命令（raft/迁移等）
 * 仍走原来的 redis/client，保持类型化的 Reply。
 *
 * 并发模型：
 *   - 每个 ConnectionFactory 为每个对端维护一个 pool.Pool；
 *   - 借出的 rawPeerClient 同一时刻只服务一个命令（连接本身串行）；
 *   - 连接出错立即关闭，归还时由池丢弃，下次重建。
 */
package core

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/lib/pool"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

// rawPeerTimeout —— 单次转发读写超时，与 redis/client 的 maxWait 保持一致。
const rawPeerTimeout = 3 * time.Second

// rawPeerClient —— 原始字节转发客户端。
type rawPeerClient interface {
	RemoteAddress() string
	SendRaw(args [][]byte) ([]byte, error)
}

// rawConnectionFactory —— 可选能力：支持原始字节转发的连接工厂。
// InMem 测试工厂也实现它，保证测试覆盖同一条代码路径。
type rawConnectionFactory interface {
	BorrowRawPeerClient(peerAddr string) (rawPeerClient, error)
	ReturnRawPeerClient(client rawPeerClient) error
}

type rawClient struct {
	addr   string
	conn   net.Conn
	br     *bufio.Reader
	bw     *bufio.Writer
	closed int32
}

func (c *rawClient) RemoteAddress() string { return c.addr }

func (c *rawClient) isClosed() bool { return atomic.LoadInt32(&c.closed) != 0 }

func (c *rawClient) close() {
	if atomic.CompareAndSwapInt32(&c.closed, 0, 1) {
		_ = c.conn.Close()
	}
}

// SendRaw —— 发送一条命令，返回对端完整 RESP 回复的原始字节。
func (c *rawClient) SendRaw(args [][]byte) ([]byte, error) {
	if c.isClosed() {
		return nil, errors.New("raw peer client closed")
	}
	if err := c.conn.SetDeadline(time.Now().Add(rawPeerTimeout)); err != nil {
		c.close()
		return nil, err
	}
	req := protocol.AppendMultiBulk(make([]byte, 0, 64), args)
	if _, err := c.bw.Write(req); err != nil {
		c.close()
		return nil, err
	}
	if err := c.bw.Flush(); err != nil {
		c.close()
		return nil, err
	}
	reply, err := readRawReply(c.br)
	if err != nil {
		c.close()
		return nil, err
	}
	return reply, nil
}

// readRawReply —— 读取一条完整 RESP2 回复并拷贝成连续字节。
//
// 只识别协议边界：
//   - + / - / : 一行；
//   - $<n> 后跟 n 字节 + CRLF（-1 为 null）；
//   - *<n> 后跟 n 条递归回复（-1 为 null array）。
//
// 它不校验业务语义，错误回复也会原样返回（外层用首字节 '-' 判定）。
func readRawReply(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 {
		return nil, fmt.Errorf("short RESP reply: %q", line)
	}
	out := append([]byte(nil), line...)
	switch line[0] {
	case '+', '-', ':':
		return out, nil
	case '$':
		n, err := parseRESPInt(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return out, nil
		}
		body := make([]byte, n+2)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, err
		}
		return append(out, body...), nil
	case '*':
		n, err := parseRESPInt(line[1:])
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return out, nil
		}
		for i := 0; i < n; i++ {
			child, err := readRawReply(r)
			if err != nil {
				return nil, err
			}
			out = append(out, child...)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported RESP type %q", line[0])
	}
}

func parseRESPInt(raw []byte) (int, error) {
	return strconv.Atoi(strings.TrimSuffix(string(raw), "\r\n"))
}

// ---- 池化管理 ----

var rawConnectionPoolConfig = struct {
	MaxIdle, MaxActive uint
}{MaxIdle: 64, MaxActive: 256}

func (factory *defaultClientFactory) newRawClient(peerAddr string) (*rawClient, error) {
	conn, err := net.DialTimeout("tcp", peerAddr, peerDialTimeout)
	if err != nil {
		return nil, fmt.Errorf("connect with %s failed: %v", peerAddr, err)
	}
	c := &rawClient{
		addr: peerAddr,
		conn: conn,
		br:   bufio.NewReaderSize(conn, 64*1024),
		bw:   bufio.NewWriterSize(conn, 64*1024),
	}
	if config.Properties != nil && config.Properties.RequirePass != "" {
		raw, err := c.SendRaw(utils.ToCmdLine("AUTH", config.Properties.RequirePass))
		if err != nil {
			c.close()
			return nil, err
		}
		if len(raw) == 0 || raw[0] != '+' {
			c.close()
			return nil, fmt.Errorf("auth failed, resp: %s", string(raw))
		}
	}
	return c, nil
}

func (factory *defaultClientFactory) rawPool(peerAddr string) *pool.Pool {
	// 复用 defaultClientFactory.nodeConnections 的创建模式。
	// 注意：这里必须用并发字典，Borrow 会被多个命令协程同时调用。
	raw, ok := factory.rawConnections.Get(peerAddr)
	if !ok {
		p := pool.New(func() (interface{}, error) {
			return factory.newRawClient(peerAddr)
		}, func(x interface{}) {
			if c, ok := x.(*rawClient); ok {
				c.close()
			}
		}, pool.Config{
			MaxIdle:   rawConnectionPoolConfig.MaxIdle,
			MaxActive: rawConnectionPoolConfig.MaxActive,
		})
		factory.rawConnections.Put(peerAddr, p)
		return p
	}
	return raw.(*pool.Pool)
}

func (factory *defaultClientFactory) BorrowRawPeerClient(peerAddr string) (rawPeerClient, error) {
	p := factory.rawPool(peerAddr)
	for attempt := 0; attempt < 128; attempt++ {
		raw, err := p.Get()
		if err != nil {
			return nil, err
		}
		c, ok := raw.(*rawClient)
		if !ok {
			return nil, errors.New("raw connection pool has wrong type")
		}
		if !c.isClosed() {
			return c, nil
		}
		p.Discard(c)
	}
	return nil, errors.New("too many closed raw peer connections")
}

func (factory *defaultClientFactory) ReturnRawPeerClient(client rawPeerClient) error {
	c, ok := client.(*rawClient)
	if !ok {
		return errors.New("raw connection pool has wrong type")
	}
	p := factory.rawPool(c.addr)
	if c.isClosed() {
		p.Discard(c)
		return nil
	}
	p.Put(c)
	return nil
}
