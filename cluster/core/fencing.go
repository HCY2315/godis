package core

import (
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/redis/protocol"
)

// checkFencing 是集群的「写屏障」：防止网络分区期间出现双主（脑裂）导致数据分叉。
//
// 背景：
//   - 数据复制是异步的，旧主在被隔离后仍能接受客户端写入并返回成功；
//   - 一旦集群在另一侧选出了新主，旧主上的这些写入就会被覆盖 —— 已 ACK 的数据丢失。
//
// 做法（与 Redis 的 min-replicas 思路互补，这里用「leader 租约」）：
//   - 每个非 leader 节点每秒向 raft leader 发送心跳，成功后刷新 lastLeaderContact；
//   - 若超过 fencingTimeout 没能联系上 leader，说明本节点可能已被隔离，
//     此时拒绝写命令，只允许读，直到重新连上集群。
//
// 配置：cluster-fencing-timeout（秒），0 表示关闭（保持向后兼容）。
//
// 返回 nil 表示放行，否则返回应回复给客户端的错误。
func (cluster *Cluster) checkFencing(cmdName string) redis.Reply {
	// 未开启、或测试模式下不启用
	if cluster.fencingTimeout <= 0 {
		return nil
	}
	if cluster.config != nil && cluster.config.noCron {
		return nil
	}
	// 只有写命令需要拦截
	if !database.IsWriteCommand(cmdName) {
		return nil
	}
	// 本节点是 raft leader：它本身就是元数据权威，无需自我 fencing
	if cluster.isRaftLeader() {
		return nil
	}
	last := atomic.LoadInt64(&cluster.lastLeaderContact)
	if last == 0 {
		// 尚未建立过联系（刚启动），给一个宽限期，避免误伤
		return nil
	}
	if time.Since(time.Unix(0, last)) > cluster.fencingTimeout {
		metrics.ClusterFencingRejectedTotal.Inc()
		return protocol.MakeErrReply(
			"CLUSTERDOWN The cluster is down: this node lost contact with the cluster leader, writes are rejected")
	}
	return nil
}

// isRaftLeader 判断本节点当前是否为 raft leader（raftNode 为 nil 时视为否）。
func (cluster *Cluster) isRaftLeader() bool {
	return cluster.raftNode != nil && cluster.raftNode.State() == raft.Leader
}
