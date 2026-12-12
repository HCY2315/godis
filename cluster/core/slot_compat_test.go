package core

import (
	"testing"

	"github.com/hdt3213/godis/cluster/raft"
)

func fsmWithSlots(n int) *raft.FSM {
	fsm := &raft.FSM{Slot2Node: make(map[uint32]string, n)}
	for i := 0; i < n; i++ {
		fsm.Slot2Node[uint32(i)] = "node1"
	}
	return fsm
}

// TestValidateClusterSlotLayout 验证旧版 1024-slot 元数据会被拒绝，
// 新版本 16384-slot 元数据与空元数据可以通过。
func TestValidateClusterSlotLayout(t *testing.T) {
	if err := validateClusterSlotLayout(fsmWithSlots(0)); err != nil {
		t.Fatalf("empty fsm should pass: %v", err)
	}
	if err := validateClusterSlotLayout(fsmWithSlots(SlotCount)); err != nil {
		t.Fatalf("current layout should pass: %v", err)
	}
	if err := validateClusterSlotLayout(fsmWithSlots(1024)); err == nil {
		t.Fatal("old 1024-slot layout should be rejected")
	}
}
