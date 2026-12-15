/*
 * 集群命令的分派与路由。
 * 阶段定位：集群模式下的命令执行入口。
 * 关键：集群里命令的执行函数签名多了一个 cluster 参数（CmdFunc），
 * 因为需要先算出 key 属于哪个 slot、该 slot 归谁，再决定本地执行还是转发。
 */
package core

import (
	"fmt"
	"runtime/debug"
	"strings"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/redis/protocol"
)

// CmdLine —— 命令行别名。
type CmdLine = [][]byte

// CmdFunc —— 命名含义：集群命令处理函数（比单机的 ExecFunc 多一个 *Cluster 参数）。
type CmdFunc func(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply

// commands —— 集群命令表：命令名 -> CmdFunc。由 cluster/commands 包 init() 注册。
var commands = make(map[string]CmdFunc)

// RegisterCmd —— 用途：注册集群命令。
func RegisterCmd(name string, cmd CmdFunc) {
	name = strings.ToLower(name)
	commands[name] = cmd
}

// Exec —— 用途：集群版命令执行入口，实现 interface/database.DB。
// 先处理 auth/ping/info 等本地命令，其余按命令名取出 CmdFunc 执行（内部再做 slot 路由）。
func (cluster *Cluster) Exec(c redis.Connection, cmdLine [][]byte) (result redis.Reply) {
	// 指标/慢日志埋点：与单机一致，未启动 metrics / 未开启慢日志时完全跳过。
	var metricsLabel string
	metricsOn := metrics.IsEnabled()
	slogOn := cluster.slogLogger != nil && cluster.slogLogger.Enabled()
	var cmdStart time.Time
	if metricsOn || slogOn {
		cmdStart = time.Now()
	}
	defer func() {
		if !metricsOn {
			return
		}
		label := metricsLabel
		if label == "" {
			label = "other"
		}
		metrics.CommandsTotal.With(label).Inc()
		if result != nil && protocol.IsErrorReply(result) {
			metrics.CommandErrorsTotal.With(label).Inc()
		}
		metrics.CommandDurationSeconds.With(label).Observe(time.Since(cmdStart).Seconds())
	}()
	defer func() {
		if err := recover(); err != nil {
			logger.Warn(fmt.Sprintf("error occurs: %v\n%s", err, string(debug.Stack())))
			result = &protocol.UnknownErrReply{}
		}
	}()
	cmdName := strings.ToLower(string(cmdLine[0]))
	metricsLabel = cmdName
	if _, ok := commands[cmdName]; !ok {
		switch cmdName {
		case "ping", "auth", "info", "dbsize", "slowlog":
			// 这些是本地处理的命令，保留可读的标签
		default:
			metricsLabel = "other"
		}
	}
	if cmdName == "auth" {
		return database.Auth(c, cmdLine[1:])
	}
	if cmdName == "ping" {
		return database.Ping(c, cmdLine[1:])
	}
	if cmdName == "dbsize" {
		dbsize, _ := cluster.db.GetDBSize(0)
		return protocol.MakeIntReply(int64(dbsize))
	}

	if cmdName == "info" {
		if server, ok := cluster.db.(*database.Server); ok {
			return database.Info(server, cmdLine[1:])
		}
	}

	if cmdName == "slowlog" {
		return cluster.slogLogger.HandleSlowlogCommand(cmdLine)
	}

	if !isAuthenticated(c) {
		return protocol.MakeErrReply("NOAUTH Authentication required")
	}

	// 连接处于 MULTI 事务中：除 EXEC/DISCARD/MULTI 外，普通命令只入队不路由/执行。
	// 这里拦截后返回 QUEUED，真正校验 key 的 slot 与执行都在 EXEC 阶段完成。
	if c != nil && c.InMultiState() &&
		cmdName != "exec" && cmdName != "discard" && cmdName != "multi" {
		return database.EnqueueCmd(c, cmdLine)
	}

	// ASKING：标记「下一条命令允许在尚未拥有该 slot 的节点执行」。
	if cmdName == "asking" {
		if len(cmdLine) != 1 {
			return protocol.MakeArgNumErrReply("asking")
		}
		if c != nil {
			c.SetAsking()
		}
		return protocol.MakeOkReply()
	}
	// 除 ASKING 本身外，每条命令执行完都要清除标记（只对下一条命令生效）。
	if c != nil {
		defer c.ClearAsking()
	}

	// 写屏障：若本节点可能已被隔离（长时间联系不上 raft leader），拒绝写命令，
	// 防止旧主继续接受写入造成脑裂/数据分叉。
	if errReply := cluster.checkFencing(cmdName); errReply != nil {
		return errReply
	}

	// ASK/ASKING 路由：
	//   - 源节点在迁移收尾阶段返回 -ASK；
	//   - 目标节点在带 ASKING 标记时允许本地执行。
	if reply := cluster.handleAskingRedirect(c, cmdLine); reply != nil {
		return reply
	}

	cmdFunc, ok := commands[cmdName]
	if !ok {
		return protocol.MakeErrReply("ERR unknown command '" + cmdName + "', or not supported in cluster mode")
	}
	exec := cmdFunc(cluster, c, cmdLine)
	if slogOn {
		cluster.slogLogger.Record(cmdStart, cmdLine, c.Name())
	}
	return exec

}

// isAuthenticated —— 用途：校验连接是否已通过密码认证。
func isAuthenticated(c redis.Connection) bool {
	if config.Properties.RequirePass == "" {
		return true
	}
	return c.GetPassword() == config.Properties.RequirePass
}

func RegisterDefaultCmd(name string) {
	RegisterCmd(name, DefaultFunc)
}

// DefaultFunc —— 用途：默认路由函数。按 key 算 slot → 找负责节点 →
// 若就是本节点则本地执行，否则通过 Relay 转发给对端。
func DefaultFunc(cluster *Cluster, c redis.Connection, args [][]byte) redis.Reply {
	key := string(args[1])
	slotId := cluster.GetSlot(key)
	peer := cluster.PickNode(slotId)
	if peer == cluster.SelfID() {
		// 兜底：迁移收尾阶段（ASK 窗口）仍路由到本节点时，提示客户端改连目标。
		if cluster.redirect {
			if target, ok := cluster.slotsManager.askingTarget(slotId); ok {
				return cluster.AskReply(slotId, target)
			}
		}
		return cluster.db.Exec(c, args)
	}
	if cluster.redirect {
		// 客户端直连模式：告诉客户端该 key 属于哪个节点，由它自己去连
		return cluster.MovedReply(slotId)
	}
	return cluster.Relay(peer, c, args)
}
