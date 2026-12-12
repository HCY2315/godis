// metrics.go：把集群/raft 状态同步到 Prometheus 指标。
package core

import (
	"sync/atomic"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/lib/metrics"
)

// updateClusterMetrics 由 clusterCron 每秒调用一次。
//
// 注意：所有节点都会更新这些 gauge（不只 leader），
// 这样从任意节点的 /metrics 都能看到本地视角的 raft / TCC 状态。
func (cluster *Cluster) updateClusterMetrics() {
	if cluster.raftNode == nil {
		metrics.ClusterRaftIsLeader.Set(0)
		metrics.ClusterTccPending.Set(0)
		metrics.ClusterMigratingTasks.Set(0)
		return
	}
	if cluster.isRaftLeader() {
		metrics.ClusterRaftIsLeader.Set(1)
	} else {
		metrics.ClusterRaftIsLeader.Set(0)
	}
	pending := 0
	migrating := 0
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		pending = len(fsm.TccDecisions)
		migrating = len(fsm.Migratings)
	})
	metrics.ClusterTccPending.Set(int64(pending))
	metrics.ClusterMigratingTasks.Set(int64(migrating))
	if atomic.LoadInt32(&cluster.draining) == 1 {
		metrics.ClusterDraining.Set(1)
	} else {
		metrics.ClusterDraining.Set(0)
	}
}
