package database

import "testing"

// TestReplicationOffset_SlavePreferred 验证：当本节点是从节点且已有同步进度时，
// 优先返回 slaveStatus.replOffset（这才是选主真正关心的「数据新鲜度」）。
func TestReplicationOffset_SlavePreferred(t *testing.T) {
	server := &Server{
		slaveStatus:  &slaveStatus{replOffset: 1234},
		masterStatus: &masterStatus{backlog: &replBacklog{currentOffset: 50}},
	}
	if got := server.ReplicationOffset(); got != 1234 {
		t.Fatalf("expected 1234, got %d", got)
	}
}

// TestReplicationOffset_FallbackToBacklog 验证：从节点还没有同步进度时，
// 退回使用主节点 backlog 的写入偏移。
func TestReplicationOffset_FallbackToBacklog(t *testing.T) {
	server := &Server{
		slaveStatus:  &slaveStatus{replOffset: 0},
		masterStatus: &masterStatus{backlog: &replBacklog{currentOffset: 50}},
	}
	if got := server.ReplicationOffset(); got != 50 {
		t.Fatalf("expected 50, got %d", got)
	}
}

// TestReplicationOffset_Uninitialized 验证：复制状态完全未初始化时返回 -1（未知），
// 且不会 panic。
func TestReplicationOffset_Uninitialized(t *testing.T) {
	server := &Server{}
	if got := server.ReplicationOffset(); got != -1 {
		t.Fatalf("expected -1 for uninitialized server, got %d", got)
	}

	server2 := &Server{slaveStatus: &slaveStatus{}, masterStatus: &masterStatus{}}
	if got := server2.ReplicationOffset(); got != -1 {
		t.Fatalf("expected -1 when backlog is nil, got %d", got)
	}
}
