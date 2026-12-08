package core

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestCheckFencing_Disabled 验证：fencingTimeout<=0 时不启用写屏障，任何命令都放行。
func TestCheckFencing_Disabled(t *testing.T) {
	cluster := &Cluster{fencingTimeout: 0}
	if reply := cluster.checkFencing("set"); reply != nil {
		t.Fatalf("expected nil when fencing disabled, got %v", reply)
	}
}

// TestCheckFencing_RejectWriteWhenLostLeader 验证：开启写屏障且长时间联系不上 leader 时，
// 写命令应被拒绝（返回 CLUSTERDOWN），读命令仍然放行。
func TestCheckFencing_RejectWriteWhenLostLeader(t *testing.T) {
	cluster := &Cluster{
		fencingTimeout: 5 * time.Second,
		config:         &Config{},
	}
	// 模拟 60 秒前最后一次联系到 leader
	atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().Add(-60*time.Second).UnixNano())

	if reply := cluster.checkFencing("set"); reply == nil {
		t.Fatal("expected write command to be rejected when leader lost")
	}
	if reply := cluster.checkFencing("get"); reply != nil {
		t.Fatalf("read command should not be rejected, got %v", reply)
	}
}

// TestCheckFencing_AllowWriteWhenRecentContact 验证：最近联系过 leader 时写命令放行。
func TestCheckFencing_AllowWriteWhenRecentContact(t *testing.T) {
	cluster := &Cluster{
		fencingTimeout: 5 * time.Second,
		config:         &Config{},
	}
	atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().UnixNano())

	if reply := cluster.checkFencing("set"); reply != nil {
		t.Fatalf("expected write allowed after recent contact, got %v", reply)
	}
}

// TestCheckFencing_GraceBeforeFirstContact 验证：尚未建立过联系（lastLeaderContact=0）时
// 给予宽限期，不立即拒绝写入。
func TestCheckFencing_GraceBeforeFirstContact(t *testing.T) {
	cluster := &Cluster{
		fencingTimeout: 5 * time.Second,
		config:         &Config{},
	}
	atomic.StoreInt64(&cluster.lastLeaderContact, 0)

	if reply := cluster.checkFencing("set"); reply != nil {
		t.Fatalf("expected grace period before first contact, got %v", reply)
	}
}

// TestCheckFencing_NoCronSkips 验证：测试模式（noCron）下不启用写屏障。
func TestCheckFencing_NoCronSkips(t *testing.T) {
	cluster := &Cluster{
		fencingTimeout: 5 * time.Second,
		config:         &Config{noCron: true},
	}
	atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().Add(-60*time.Second).UnixNano())

	if reply := cluster.checkFencing("set"); reply != nil {
		t.Fatalf("expected nil when noCron, got %v", reply)
	}
}
