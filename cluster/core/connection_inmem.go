// connection_inmem.go：内存内连接工厂（测试用）。
// 节点间不做真实网络通信，而是直接调用同进程内另一个 Cluster 的命令函数，便于集群单测。
package core

import (
	"sync"

	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/parser"
)

// InMemConnectionFactory —— 命名含义：内存连接工厂，实现 ConnectionFactory（测试用）。
type InMemConnectionFactory struct {
	nodes map[string]*Cluster // 节点 ID -> 节点
	mu    sync.Mutex
}

func NewInMemConnectionFactory() *InMemConnectionFactory {
	return &InMemConnectionFactory{
		nodes: make(map[string]*Cluster),
	}
}

type InMemClient struct {
	addr    string
	cluster *Cluster
}

// RemoteAddress implements peerClient.
func (c *InMemClient) RemoteAddress() string {
	return c.addr
}

// Send implements peerClient.
func (c *InMemClient) Send(args [][]byte) redis.Reply {
	fakeConn := connection.NewFakeConn()
	return c.cluster.Exec(fakeConn, args)
}

// SendRaw —— 内存测试实现：仍然执行本地命令，但按 raw 接口返回字节，
// 保证 Relay 的 raw 分支在单测里也被覆盖。
func (c *InMemClient) SendRaw(args [][]byte) ([]byte, error) {
	return c.Send(args).ToBytes(), nil
}

type InMemStream struct {
	conn    *connection.FakeConn
	cluster *Cluster
}

func (c *InMemStream) Stream() <-chan *parser.Payload {
	return parser.ParseStream(c.conn)
}

func (c *InMemStream) Close() error {
	return nil
}

func (factory *InMemConnectionFactory) NewPeerClient(peerAddr string) (peerClient, error) {
	factory.mu.Lock()
	cluster := factory.nodes[peerAddr]
	factory.mu.Unlock()
	return &InMemClient{
		addr:    peerAddr,
		cluster: cluster,
	}, nil
}

func (factory *InMemConnectionFactory) BorrowPeerClient(peerAddr string) (peerClient, error) {
	return factory.NewPeerClient(peerAddr)
}

func (factory *InMemConnectionFactory) ReturnPeerClient(peerClient peerClient) error {
	return nil
}

func (factory *InMemConnectionFactory) NewStream(peerAddr string, cmdLine CmdLine) (peerStream, error) {
	factory.mu.Lock()
	cluster := factory.nodes[peerAddr]
	factory.mu.Unlock()
	conn := connection.NewFakeConn()
	reply := cluster.Exec(conn, cmdLine)
	conn.Write(reply.ToBytes()) // append response at the end
	return &InMemStream{
		conn:    conn,
		cluster: cluster,
	}, nil
}

func (factory *InMemConnectionFactory) Close() error {
	return nil
}
