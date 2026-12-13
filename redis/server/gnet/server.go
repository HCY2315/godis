/*
 * gnet 网络层：用第三方事件驱动框架 gnet 实现 redis 服务端。
 * 阶段定位：连接接入 + 解析 + 执行 + 回复，但不由 goroutine 驱动，而是由 epoll 事件回调驱动。
 * 核心思想：gnet 内部维护 N 个 event-loop（每核一个 epoll），收到事件后回调你重写的四个方法：
 *   OnBoot（引擎就绪）/ OnOpen（新连接）/ OnTraffic（有数据）/ OnClose（断开）。
 * 它自己完全不碰 epoll，网络多路复用全在 gnet 内部完成。
 * 开关：配置 use-gnet yes 时 main.go 才会走到这里。
 */
package gnet

import (
	"context"
	"sync/atomic"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/parser"
	"github.com/hdt3213/godis/tcp"
	"github.com/panjf2000/gnet/v2"
)

// GnetServer —— 命名含义：基于 gnet 的服务端。
// 用途：内嵌 gnet.BuiltinEventEngine（提供四个回调的空实现，只重写需要的），
// 并持有存储引擎 db 与在线连接计数。
type GnetServer struct {
	gnet.BuiltinEventEngine             // 事件引擎的默认实现（空方法），便于只覆盖部分回调
	eng                     gnet.Engine // 引擎句柄，用于关闭
	connected               int32       // 在线连接数（原子操作）
	db                      database.DB // 存储引擎，与 std 版共用
}

// NewGnetServer —— 用途：仅注入 db，真正的监听在 Run 里。
func NewGnetServer(db database.DB) *GnetServer {
	return &GnetServer{
		db: db,
	}
}

// Run —— 用途：启动引擎并开始监听。
// WithMulticore(true) 表示开启多 event-loop（每个 CPU 核一个 epoll）。
func (s *GnetServer) Run(listenAddr string) error {
	return gnet.Run(s, "tcp://"+listenAddr, gnet.WithMulticore(true))
}

// OnBoot —— 事件：引擎就绪。保存引擎句柄，供 Close 时停止。
func (s *GnetServer) OnBoot(eng gnet.Engine) (action gnet.Action) {
	s.eng = eng
	return
}

// OnOpen —— 事件：新连接建立。
// 关键点：gnet.Conn 同时实现了 io.Reader 和 net.Conn，
// 所以能直接复用 godis 原来的 connection.NewConn，无需改动命令逻辑。
// c.SetContext 把业务连接对象挂到该连接的上下文槽，供后续回调取回。
func (s *GnetServer) OnOpen(c gnet.Conn) (out []byte, action gnet.Action) {
	// 连接数上限保护：超过 maxclients 时直接关闭新连接
	if limit := config.Properties.MaxClients; limit > 0 && int(atomic.LoadInt32(&s.connected)) >= limit {
		return []byte("-ERR max number of clients reached\r\n"), gnet.Close
	}
	client := connection.NewConn(c)
	c.SetContext(client)
	atomic.AddInt32(&s.connected, 1)
	// 与 std 版共用同一个在线客户端计数，供 /metrics 使用。
	atomic.AddInt32(&tcp.ClientCounter, 1)
	return
}

// OnClose —— 事件：连接断开。取回业务连接通知 db 清理，并减少计数。
func (s *GnetServer) OnClose(c gnet.Conn, err error) (action gnet.Action) {
	if err != nil {
		logger.Infof("error occurred on connection=%s, %v\n", c.RemoteAddr().String(), err)
	}
	atomic.AddInt32(&s.connected, -1)
	atomic.AddInt32(&tcp.ClientCounter, -1)
	conn := c.Context().(redis.Connection)
	s.db.AfterClientClose(conn)
	return
}

// OnTraffic —— 事件：socket 有数据可读。
//
// 与旧实现的区别：
//   - 旧实现每次 OnTraffic 只解析一条命令，gnet 下 pipeline 会“只回一条”；
//   - 现在先 Peek 出当前全部缓冲，解析尽可能多的**完整**命令，
//     按完整命令边界 Discard，最后把整批回复一次 Write。
//
// 半条命令（TCP 拆包）不会被消费，保留到下一次 OnTraffic。
func (s *GnetServer) OnTraffic(c gnet.Conn) (action gnet.Action) {
	conn := c.Context().(redis.Connection)

	buffered := c.InboundBuffered()
	if buffered <= 0 {
		return gnet.None
	}
	data, err := c.Peek(buffered)
	if err != nil {
		logger.Errorf("gnet peek failed: %v", err)
		return gnet.Close
	}
	cmds, consumed, err := parser.ParseCommands(data)
	if err != nil {
		logger.Errorf("gnet parse command line failed: %v", err)
		return gnet.Close
	}
	if consumed > 0 {
		_, _ = c.Discard(consumed)
	}
	if len(cmds) == 0 {
		// 数据不完整，等待下一次事件。
		return gnet.None
	}

	// 执行整批命令，回复先合并到 out，最后只 Write 一次。
	out := make([]byte, 0, 128)
	for _, cmdLine := range cmds {
		result := s.db.Exec(conn, cmdLine)
		if result == nil {
			continue
		}
		out = append(out, result.ToBytes()...)
	}
	if len(out) > 0 {
		if _, err := c.Write(out); err != nil {
			logger.Errorf("gnet write failed: %v", err)
			return gnet.Close
		}
	}
	return gnet.None
}

// Close —— 用途：停止引擎（关闭所有 event-loop 与连接）。
func (s *GnetServer) Close() {
	s.eng.Stop(context.Background())
}
