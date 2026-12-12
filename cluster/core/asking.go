// asking.go：Redis Cluster ASK/ASKING 语义。
//
// 背景：
//
//	slot 迁移分两阶段：
//	  1) 源节点把全量 + 脏数据同步到目标节点；
//	  2) 源节点进入 ASK 阶段，随后 Raft 路由切换到目标节点。
//	在「进入 ASK 阶段」到「客户端刷新路由」之间，客户端可能仍把请求发到源节点；
//	此时源节点不能继续读写（否则与已经 ASK 到目标节点的写入双写），
//	而是返回 -ASK <slot> <target>，客户端先发 ASKING 再重试到目标节点。
//
// 适用范围：
//
//	只在 cluster-redirect yes（客户端直连模式）启用。
//	代理模式下客户端不支持 MOVED/ASK，保持原有的「源节点继续服务 + 脏数据补传」。
package core

import (
	"fmt"
	"strings"

	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/redis/protocol"
)

// AskReply 构造 -ASK <slot> <target>。
func (cluster *Cluster) AskReply(slotID uint32, target string) *protocol.StandardErrReply {
	metrics.ClusterAskTotal.Inc()
	return protocol.MakeErrReply(fmt.Sprintf("ASK %d %s", slotID, target))
}

// TryAgainReply 用于目标节点尚未完成导入时：让客户端稍后重试。
func TryAgainReply() *protocol.StandardErrReply {
	metrics.ClusterTryAgainTotal.Inc()
	return protocol.MakeErrReply("TRYAGAIN Multiple keys request during rehashing of slot")
}

// askingSkipCommands 不参与 ASK 判断：
//   - 无 key 的元命令；
//   - 事务/复制/内部命令（迁移窗口内不应被重定向）。
var askingSkipCommands = map[string]bool{
	"asking": true, "ping": true, "auth": true, "info": true, "dbsize": true,
	"slowlog": true, "slaveof": true, "replconf": true, "psync": true,
	"cluster": true, "command": true, "subscribe": true, "unsubscribe": true,
	"publish": true, "multi": true, "exec": true, "discard": true, "watch": true,
	"prepare": true, "commit": true, "rollback": true, "wait": true,
}

// relatedKeys 提取命令涉及的 key。
// 内部本地命令（mset_/mget_/del_/rename_）去掉下划线后再查命令表。
func relatedKeys(cmdLine CmdLine) []string {
	name := strings.ToLower(string(cmdLine[0]))
	base := strings.TrimSuffix(name, "_")
	line := make(CmdLine, 0, len(cmdLine))
	line = append(line, []byte(base))
	line = append(line, cmdLine[1:]...)
	writeKeys, readKeys := database.GetRelatedKeys(line)
	keys := make([]string, 0, len(writeKeys)+len(readKeys))
	keys = append(keys, writeKeys...)
	keys = append(keys, readKeys...)
	return keys
}

// lockSlotRoute 在命令路径上获取 slot 的迁移屏障读锁。
// 只有该 slot 正在导出/导入时才真正加锁，正常路径零开销。
func (cluster *Cluster) lockSlotRoute(slot uint32) func() {
	ssm := cluster.slotsManager
	ssm.mu.RLock()
	inExport := false
	if ssm.exportingTask != nil {
		for _, s := range ssm.exportingTask.Slots {
			if s == slot {
				inExport = true
				break
			}
		}
	}
	inImport := false
	if ssm.importingTask != nil {
		for _, s := range ssm.importingTask.Slots {
			if s == slot {
				inImport = true
				break
			}
		}
	}
	ssm.mu.RUnlock()
	if !inExport && !inImport {
		return func() {}
	}
	sm := ssm.getSlot(slot)
	sm.routeMu.RLock()
	return sm.routeMu.RUnlock
}

// executeLocal 在目标节点上本地执行命令（绕过 slot 路由）。
// 多键命令使用注册的本地变体（mset_ / mget_ / del_ ...）。
func (cluster *Cluster) executeLocal(c redis.Connection, name string, cmdLine CmdLine) redis.Reply {
	if cmd, ok := commands[name+"_"]; ok {
		return cmd(cluster, c, cmdLine)
	}
	return cluster.db.Exec(c, cmdLine)
}

// handleAskingRedirect 是 ASK/ASKING 的统一入口，返回 nil 表示按正常流程继续。
func (cluster *Cluster) handleAskingRedirect(c redis.Connection, cmdLine CmdLine) redis.Reply {
	if !cluster.redirect || c == nil || len(cmdLine) == 0 {
		return nil
	}
	// 快速路径：没有任何迁移时直接返回，避免每条命令都提取 key/查表。
	cluster.slotsManager.mu.RLock()
	migrating := cluster.slotsManager.exportingTask != nil || cluster.slotsManager.importingTask != nil
	cluster.slotsManager.mu.RUnlock()
	if !migrating {
		return nil
	}
	name := strings.ToLower(string(cmdLine[0]))
	if askingSkipCommands[name] {
		return nil
	}
	keys := relatedKeys(cmdLine)
	if len(keys) == 0 {
		return nil
	}
	slot := cluster.GetSlot(keys[0])
	for _, key := range keys[1:] {
		if cluster.GetSlot(key) != slot {
			// 跨 slot 命令交给原有 CROSSSLOT/TCC 逻辑处理，这里不介入。
			return nil
		}
	}

	// 迁移屏障：保证「补传脏数据 -> 进入 ASK 阶段」期间没有在途写命令。
	release := cluster.lockSlotRoute(slot)
	defer release()

	self := cluster.SelfID()
	owner := cluster.pickNodeImpl(slot)

	if owner == self {
		// 源节点：已进入 ASK 阶段，所有请求都转到目标节点。
		if target, ok := cluster.slotsManager.askingTarget(slot); ok {
			return cluster.AskReply(slot, target)
		}
		return nil
	}

	// 非 owner：可能是收到 ASK 后带 ASKING 标记的目标节点。
	if c.IsAsking() {
		if cluster.slotsManager.isImportReady(slot) {
			return cluster.executeLocal(c, name, cmdLine)
		}
		if cluster.slotsManager.isImportingSlot(slot) {
			// 目标还没收到完整数据，让客户端稍后重试（go-redis 会自动退避重试）。
			return TryAgainReply()
		}
	}
	return nil
}
