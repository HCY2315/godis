package core

import (
	"errors"
	"testing"

	"github.com/hdt3213/godis/cluster/raft"
)

// newClusterForSelect 构造一个只带「复制进度查询桩」的 Cluster，
// 用于在不起真实集群/网络的情况下测试选主逻辑。
func newClusterForSelect(offsets map[string]int64, failAddrs map[string]bool) *Cluster {
	return &Cluster{
		getReplOffsetImpl: func(addr string) (int64, error) {
			if failAddrs != nil && failAddrs[addr] {
				return -1, errors.New("dial failed")
			}
			offset, ok := offsets[addr]
			if !ok {
				return -1, nil
			}
			return offset, nil
		},
	}
}

// TestSelectNewMaster_PicksHighestOffset 验证：优先选复制进度最大的从节点。
// 这是本次改造的核心——原实现固定取 Slaves[0]，可能选中最落后的副本。
func TestSelectNewMaster_PicksHighestOffset(t *testing.T) {
	cluster := newClusterForSelect(map[string]int64{
		"node-a": 100,
		"node-b": 900,
		"node-c": 300,
	}, nil)

	failed := &raft.MasterSlave{
		MasterId: "old-master",
		Slaves:   []string{"node-a", "node-b", "node-c"},
	}
	got := cluster.selectNewMaster(failed)
	if got != "node-b" {
		t.Fatalf("expected node-b (offset=900), got %s", got)
	}
}

// TestSelectNewMaster_SkipsQueryFailure 验证：单个候选查询失败会被跳过，
// 不影响从其余候选里挑出最优节点。
func TestSelectNewMaster_SkipsQueryFailure(t *testing.T) {
	cluster := newClusterForSelect(map[string]int64{
		"node-a": 100,
		"node-b": 900,
		"node-c": 300,
	}, map[string]bool{
		"node-b": true, // 最优候选恰好连不上
	})

	failed := &raft.MasterSlave{
		MasterId: "old-master",
		Slaves:   []string{"node-a", "node-b", "node-c"},
	}
	got := cluster.selectNewMaster(failed)
	if got != "node-c" {
		t.Fatalf("expected node-c (node-b unreachable), got %s", got)
	}
}

// TestSelectNewMaster_FallbackWhenAllFail 验证：所有候选都查询失败时，
// 退回「取第一个从节点」，保证故障转移仍能推进（可用性优先）。
func TestSelectNewMaster_FallbackWhenAllFail(t *testing.T) {
	cluster := newClusterForSelect(map[string]int64{}, map[string]bool{
		"node-a": true,
		"node-b": true,
	})

	failed := &raft.MasterSlave{
		MasterId: "old-master",
		Slaves:   []string{"node-a", "node-b"},
	}
	got := cluster.selectNewMaster(failed)
	if got != "node-a" {
		t.Fatalf("expected fallback to node-a, got %s", got)
	}
}

// TestSelectNewMaster_EmptySlaves 验证：没有候选从节点时返回空串，
// 由上层 triggerFailover 转为错误而不是 panic。
func TestSelectNewMaster_EmptySlaves(t *testing.T) {
	cluster := newClusterForSelect(nil, nil)

	if got := cluster.selectNewMaster(&raft.MasterSlave{MasterId: "m"}); got != "" {
		t.Fatalf("expected empty result for no slaves, got %s", got)
	}
	if got := cluster.selectNewMaster(nil); got != "" {
		t.Fatalf("expected empty result for nil task, got %s", got)
	}
}

// TestSelectNewMaster_SingleSlave 验证：只有一个候选时直接选它。
func TestSelectNewMaster_SingleSlave(t *testing.T) {
	cluster := newClusterForSelect(map[string]int64{"only": 42}, nil)
	failed := &raft.MasterSlave{MasterId: "m", Slaves: []string{"only"}}
	if got := cluster.selectNewMaster(failed); got != "only" {
		t.Fatalf("expected only, got %s", got)
	}
}

// TestSelectNewMaster_UnknownOffsetNotPreferred 验证：复制进度未知(-1)的节点
// 不会优先于有明确进度的节点。
func TestSelectNewMaster_UnknownOffsetNotPreferred(t *testing.T) {
	cluster := newClusterForSelect(map[string]int64{
		"unknown": -1,
		"known":   10,
	}, nil)
	failed := &raft.MasterSlave{MasterId: "m", Slaves: []string{"unknown", "known"}}
	if got := cluster.selectNewMaster(failed); got != "known" {
		t.Fatalf("expected known, got %s", got)
	}
}
