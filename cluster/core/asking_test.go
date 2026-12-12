package core

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

// TestAskOnSource 验证源节点进入 ASK 阶段后，返回 -ASK <slot> <target>。
func TestAskOnSource(t *testing.T) {
	RegisterDefaultCmd("set")
	nodes := MakeTestCluster([]string{"1", "2"})
	src := nodes["1"]
	src.redirect = true
	// slot 4 在 MakeTestCluster 的测试路由里属于节点 1（4 % 2 == 0）。
	slot := src.GetSlot("4")
	if target := src.pickNodeImpl(slot); target != "1" {
		t.Fatalf("test setup: slot %d belongs to %s, want 1", slot, target)
	}

	sm := src.slotsManager.getSlot(slot)
	sm.mu.Lock()
	sm.startAskingWithinLock("2")
	sm.mu.Unlock()

	reply := src.Exec(connection.NewFakeConn(), utils.ToCmdLine("set", "4", "v"))
	errReply, ok := reply.(protocol.ErrorReply)
	if !ok {
		t.Fatalf("expected ASK error, got %s", reply.ToBytes())
	}
	want := "ASK " + strconv.Itoa(int(slot)) + " 2"
	if errReply.Error() != want {
		t.Fatalf("got %q, want %q", errReply.Error(), want)
	}
}

// TestAskingOnTarget 验证目标节点：
//   - 未带 ASKING 时返回 MOVED（slot 还不属于它）；
//   - 带 ASKING 且导入完成后允许本地执行；
//   - 导入未完成时返回 TRYAGAIN。
func TestAskingOnTarget(t *testing.T) {
	RegisterDefaultCmd("set")
	nodes := MakeTestCluster([]string{"1", "2"})
	target := nodes["2"]
	target.redirect = true
	slot := target.GetSlot("4")

	task := &raft.MigratingTask{ID: "task1", SrcNode: "1", TargetNode: "2", Slots: []uint32{slot}}
	target.slotsManager.mu.Lock()
	target.slotsManager.importingTask = task
	target.slotsManager.mu.Unlock()
	target.slotsManager.initImportReady(task)

	// 1) 没有 ASKING：应返回 MOVED 到源节点。
	c := connection.NewFakeConn()
	reply := target.Exec(c, utils.ToCmdLine("set", "4", "v1"))
	if e, ok := reply.(protocol.ErrorReply); !ok || !strings.HasPrefix(e.Error(), "MOVED ") {
		t.Fatalf("expected MOVED without ASKING, got %s", reply.ToBytes())
	}

	// 2) 带 ASKING 但导入未完成：TRYAGAIN。
	c.SetAsking()
	reply = target.Exec(c, utils.ToCmdLine("set", "4", "v1"))
	if e, ok := reply.(protocol.ErrorReply); !ok || !strings.HasPrefix(e.Error(), "TRYAGAIN") {
		t.Fatalf("expected TRYAGAIN before import ready, got %s", reply.ToBytes())
	}
	if c.IsAsking() {
		t.Fatal("ASKING flag should be consumed after one command")
	}

	// 3) 导入完成 + ASKING：本地执行成功。
	target.slotsManager.markImportReady(task)
	c.SetAsking()
	reply = target.Exec(c, utils.ToCmdLine("set", "4", "v2"))
	if _, ok := reply.(*protocol.OkReply); !ok {
		// 也可能是 StatusReply("OK")
		if s, ok2 := reply.(*protocol.StatusReply); !ok2 || s.Status != "OK" {
			t.Fatalf("expected OK, got %s", reply.ToBytes())
		}
	}
	entity, ok := target.db.GetEntity(0, "4")
	if !ok {
		t.Fatal("key should be written on target node")
	}
	if string(entity.Data.([]byte)) != "v2" {
		t.Fatalf("unexpected value: %v", entity.Data)
	}
}

// TestAskIgnoredInProxyMode 验证代理模式（redirect=false）不返回 ASK，
// 保持原有「源节点继续服务」的行为。
func TestAskIgnoredInProxyMode(t *testing.T) {
	RegisterDefaultCmd("set")
	nodes := MakeTestCluster([]string{"1", "2"})
	src := nodes["1"]
	src.redirect = false
	slot := src.GetSlot("4")

	sm := src.slotsManager.getSlot(slot)
	sm.mu.Lock()
	sm.startAskingWithinLock("2")
	sm.mu.Unlock()

	reply := src.Exec(connection.NewFakeConn(), utils.ToCmdLine("set", "4", "v"))
	if e, ok := reply.(protocol.ErrorReply); ok {
		t.Fatalf("proxy mode should not return ASK, got %s", e.Error())
	}
}

// TestDropSlotWithKeysNoDeadlock 回归：dropSlot 不能在持有 slot.mu 时执行 DEL，
// 否则 delete 回调会再次抢同一把锁，导致迁移结束阶段死锁。
func TestDropSlotWithKeysNoDeadlock(t *testing.T) {
	RegisterDefaultCmd("set")
	nodes := MakeTestCluster([]string{"1"})
	node := nodes["1"]
	c := connection.NewFakeConn()
	if reply := node.Exec(c, utils.ToCmdLine("set", "4", "v")); protocol.IsErrorReply(reply) {
		t.Fatalf("set failed: %s", reply.ToBytes())
	}
	slot := node.GetSlot("4")
	done := make(chan struct{})
	go func() {
		node.dropSlot(slot)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("dropSlot deadlocked while deleting keys")
	}
	if _, ok := node.db.GetEntity(0, "4"); ok {
		t.Fatal("key should be removed by dropSlot")
	}
}
