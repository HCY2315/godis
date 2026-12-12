package core

import (
	"fmt"
	"sort"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/redis/protocol"
)

// MovedReply 构造 Redis Cluster 标准的 -MOVED 重定向回复：
//
//	-MOVED <slot> <目标节点地址>
//
// 客户端收到后应直连目标节点重试。
func (cluster *Cluster) MovedReply(slotID uint32) *protocol.StandardErrReply {
	metrics.ClusterMovedTotal.Inc()
	return protocol.MakeErrReply(fmt.Sprintf("MOVED %d %s", slotID, cluster.PickNode(slotID)))
}

// CrossSlotReply 当一条多键命令的 key 分布在多个 slot 时返回。
// Redis 的语义是要求调用方用 hashtag（如 {user1}:a）把 key 放到同一 slot。
func (cluster *Cluster) CrossSlotReply() *protocol.StandardErrReply {
	metrics.ClusterCrossSlotTotal.Inc()
	return protocol.MakeErrReply("CROSSSLOT Keys in request don't hash to the same slot")
}

// RedirectEnabled 返回是否启用了客户端直连（MOVED/ASK）模式。
func (cluster *Cluster) RedirectEnabled() bool {
	return cluster.redirect
}

// EnableRedirect 打开客户端直连模式（供测试/动态配置使用）。
func (cluster *Cluster) EnableRedirect() {
	cluster.redirect = true
}

// SlotsByNode 返回 node -> 该节点负责的 slot 列表（已排序的副本）。
// 用于 CLUSTER SLOTS 等集群自省命令。
func (cluster *Cluster) SlotsByNode() map[string][]uint32 {
	result := make(map[string][]uint32)
	if cluster.raftNode == nil {
		return result
	}
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		for node, slots := range fsm.Node2Slot {
			cp := make([]uint32, len(slots))
			copy(cp, slots)
			sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
			result[node] = cp
		}
	})
	return result
}

// Topology 返回集群拓扑的副本：master -> slots，slave -> master。
// 包含「还没有分到 slot 的 master」，便于 CLUSTER NODES / 运维工具完整展示。
func (cluster *Cluster) Topology() (map[string][]uint32, map[string]string) {
	masters := make(map[string][]uint32)
	slaves := make(map[string]string)
	if cluster.raftNode == nil {
		return masters, slaves
	}
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		for id := range fsm.MasterSlaves {
			masters[id] = append([]uint32(nil), fsm.Node2Slot[id]...)
		}
		for id, master := range fsm.SlaveMasters {
			slaves[id] = master
		}
	})
	return masters, slaves
}
