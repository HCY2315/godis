package database

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol/asserts"
)

func putEvictTestKey(t *testing.T, server *Server, dbIndex int, key string, lastAccess int64, ttl time.Time) {
	t.Helper()
	db := server.mustSelectDB(dbIndex)
	entity := &database.DataEntity{Data: []byte("v"), LastAccess: lastAccess}
	db.PutEntity(key, entity)
	// PutEntity 会把 LastAccess 刷新成当前时间；测试里显式覆盖成期望值。
	atomic.StoreInt64(&entity.LastAccess, lastAccess)
	if !ttl.IsZero() {
		db.ttlMap.Put(key, ttl)
	}
}

// TestPickEvictionVictimLRU 验证 allkeys-lru 会选中 LastAccess 最老的 key。
func TestPickEvictionVictimLRU(t *testing.T) {
	server := mockServer()
	putEvictTestKey(t, server, 0, "old", 100, time.Time{})
	putEvictTestKey(t, server, 0, "mid", 200, time.Time{})
	putEvictTestKey(t, server, 0, "new", 300, time.Time{})

	victim, ok := server.pickEvictionVictim(0, policyAllKeysLRU)
	if !ok || victim != "old" {
		t.Fatalf("expected oldest key 'old', got %q (ok=%v)", victim, ok)
	}
}

// TestPickEvictionVictimRandom 验证 allkeys-random 至少能选出存在的 key。
func TestPickEvictionVictimRandom(t *testing.T) {
	server := mockServer()
	putEvictTestKey(t, server, 0, "a", 1, time.Time{})
	putEvictTestKey(t, server, 0, "b", 2, time.Time{})

	victim, ok := server.pickEvictionVictim(0, policyAllKeysRandom)
	if !ok || (victim != "a" && victim != "b") {
		t.Fatalf("unexpected victim %q (ok=%v)", victim, ok)
	}
	// 没有 key 时返回 false
	empty := mockServer()
	if _, ok := empty.pickEvictionVictim(0, policyAllKeysRandom); ok {
		t.Fatal("expected no victim for empty db")
	}
}

// TestVolatilePolicies 验证 volatile-* 只会考虑带 TTL 的 key，
// 且 volatile-ttl 会选中最早过期的 key。
func TestVolatilePolicies(t *testing.T) {
	server := mockServer()
	now := time.Now()
	putEvictTestKey(t, server, 0, "persist", 1, time.Time{})
	putEvictTestKey(t, server, 0, "ttl-later", 2, now.Add(2*time.Hour))
	putEvictTestKey(t, server, 0, "ttl-sooner", 3, now.Add(time.Hour))

	victim, ok := server.pickEvictionVictim(0, policyVolatileTTL)
	if !ok || victim != "ttl-sooner" {
		t.Fatalf("volatile-ttl expected 'ttl-sooner', got %q (ok=%v)", victim, ok)
	}

	// volatile-lru 只能从两个带 TTL 的 key 里选（LastAccess 更小的 ttl-later）。
	victim, ok = server.pickEvictionVictim(0, policyVolatileLRU)
	if !ok || victim != "ttl-later" {
		t.Fatalf("volatile-lru expected 'ttl-later', got %q (ok=%v)", victim, ok)
	}

	// 只有无 TTL 的 key 时，volatile 策略应放弃。
	onlyPersist := mockServer()
	putEvictTestKey(t, onlyPersist, 0, "persist", 1, time.Time{})
	if _, ok := onlyPersist.pickEvictionVictim(0, policyVolatileLRU); ok {
		t.Fatal("volatile policy should not evict key without TTL")
	}
}

// TestEvictKeyRespectsLocks 验证淘汰会遵守 2PL 的 key 锁：
// 拿不到写锁时跳过，释放后才允许删除。
func TestEvictKeyRespectsLocks(t *testing.T) {
	server := mockServer()
	putEvictTestKey(t, server, 0, "locked", 1, time.Time{})

	if !server.TryRWLocks(0, []string{"locked"}, nil) {
		t.Fatal("failed to acquire test lock")
	}
	if server.evictKey(0, "locked") {
		t.Fatal("evictKey should fail while key is locked")
	}
	if _, ok := server.mustSelectDB(0).GetRawEntity("locked"); !ok {
		t.Fatal("key should still exist while locked")
	}
	server.RWUnLocks(0, []string{"locked"}, nil)

	if !server.evictKey(0, "locked") {
		t.Fatal("evictKey should succeed after unlock")
	}
	if _, ok := server.mustSelectDB(0).GetRawEntity("locked"); ok {
		t.Fatal("key should be removed after eviction")
	}
}

// TestGetEntityTouchesLastAccess 验证读路径会刷新 LastAccess（近似 LRU 的前提）。
func TestGetEntityTouchesLastAccess(t *testing.T) {
	server := mockServer()
	putEvictTestKey(t, server, 0, "k", 1, time.Time{})
	db := server.mustSelectDB(0)
	entity, ok := db.GetEntity("k")
	if !ok {
		t.Fatal("key not found")
	}
	if entity.LastAccess <= 1 {
		t.Fatalf("LastAccess not refreshed: %d", entity.LastAccess)
	}
}

// TestNoEvictionRejectsWrites 验证 maxmemory + noeviction 的写保护：
// 超限后写命令返回 OOM，读命令仍然放行。
func TestNoEvictionRejectsWrites(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	config.Properties = &config.ServerProperties{Databases: 1, MaxMemory: 1, MaxMemoryPolicy: "noeviction"}
	s := NewStandaloneServer()
	defer s.Close()
	s.maxMemory = 1
	s.maxMemoryPolicy = policyNoEviction
	atomic.StoreInt32(&s.memoryOverLimit, 1)

	conn := connection.NewFakeConn()
	reply := s.Exec(conn, utils.ToCmdLine("SET", "k", "v"))
	asserts.AssertErrReply(t, reply, "OOM command not allowed when used memory > 'maxmemory'")
	reply = s.Exec(conn, utils.ToCmdLine("GET", "k"))
	asserts.AssertNotError(t, reply)
	// 清理命令必须放行，否则 noeviction 超限后无法自救。
	reply = s.Exec(conn, utils.ToCmdLine("DEL", "k"))
	asserts.AssertNotError(t, reply)
	reply = s.Exec(conn, utils.ToCmdLine("EXPIRE", "k", "10"))
	asserts.AssertNotError(t, reply)
}

func TestDenyOOMClassification(t *testing.T) {
	cases := map[string]bool{
		"set": true, "hset": true, "lpush": true, "sadd": true, "zadd": true,
		"vadd": true, "incr": true,
		"del": false, "hdel": false, "srem": false, "zrem": false,
		"expire": false, "persist": false, "lpop": false, "get": false,
		"flushdb": false, "flushall": false,
	}
	for name, want := range cases {
		if got := IsDenyOOMCommand(name); got != want {
			t.Errorf("IsDenyOOMCommand(%q)=%v want %v", name, got, want)
		}
	}
}
