package database

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
	"github.com/hdt3213/godis/redis/protocol/asserts"
)

func TestMulti(t *testing.T) {
	conn := new(connection.FakeConn)
	testServer.Exec(conn, utils.ToCmdLine("FLUSHALL"))
	result := testServer.Exec(conn, utils.ToCmdLine("multi"))
	asserts.AssertNotError(t, result)
	key := utils.RandString(10)
	value := utils.RandString(10)
	testServer.Exec(conn, utils.ToCmdLine("set", key, value))
	key2 := utils.RandString(10)
	testServer.Exec(conn, utils.ToCmdLine("rpush", key2, value))
	result = testServer.Exec(conn, utils.ToCmdLine("exec"))
	asserts.AssertNotError(t, result)
	result = testServer.Exec(conn, utils.ToCmdLine("get", key))
	asserts.AssertBulkReply(t, result, value)
	result = testServer.Exec(conn, utils.ToCmdLine("lrange", key2, "0", "-1"))
	asserts.AssertMultiBulkReply(t, result, []string{value})
	if len(conn.GetWatching()) > 0 {
		t.Error("watching map should be reset")
	}
	if len(conn.GetQueuedCmdLine()) > 0 {
		t.Error("queue should be reset")
	}
}

func TestSyntaxErr(t *testing.T) {
	conn := new(connection.FakeConn)
	testServer.Exec(conn, utils.ToCmdLine("FLUSHALL"))
	result := testServer.Exec(conn, utils.ToCmdLine("multi"))
	asserts.AssertNotError(t, result)
	result = testServer.Exec(conn, utils.ToCmdLine("set"))
	asserts.AssertErrReply(t, result, "ERR wrong number of arguments for 'set' command")
	testServer.Exec(conn, utils.ToCmdLine("get", "a"))
	result = testServer.Exec(conn, utils.ToCmdLine("exec"))
	asserts.AssertErrReply(t, result, "EXECABORT Transaction discarded because of previous errors.")
	result = testServer.Exec(conn, utils.ToCmdLine("get", "a"))
	asserts.AssertNotError(t, result)
}

func TestRollback(t *testing.T) {
	conn := new(connection.FakeConn)
	testServer.Exec(conn, utils.ToCmdLine("FLUSHALL"))
	result := testServer.Exec(conn, utils.ToCmdLine("multi"))
	asserts.AssertNotError(t, result)
	key := utils.RandString(10)
	value := utils.RandString(10)
	testServer.Exec(conn, utils.ToCmdLine("set", key, value))
	testServer.Exec(conn, utils.ToCmdLine("rpush", key, value))
	result = testServer.Exec(conn, utils.ToCmdLine("exec"))
	asserts.AssertErrReply(t, result, "EXECABORT Transaction discarded because of previous errors.")
	result = testServer.Exec(conn, utils.ToCmdLine("type", key))
	asserts.AssertStatusReply(t, result, "none")
	if len(conn.GetWatching()) > 0 {
		t.Error("watching map should be reset")
	}
	if len(conn.GetQueuedCmdLine()) > 0 {
		t.Error("queue should be reset")
	}
}

func TestDiscard(t *testing.T) {
	conn := new(connection.FakeConn)
	testServer.Exec(conn, utils.ToCmdLine("FLUSHALL"))
	result := testServer.Exec(conn, utils.ToCmdLine("multi"))
	asserts.AssertNotError(t, result)
	key := utils.RandString(10)
	value := utils.RandString(10)
	testServer.Exec(conn, utils.ToCmdLine("set", key, value))
	key2 := utils.RandString(10)
	testServer.Exec(conn, utils.ToCmdLine("rpush", key2, value))
	result = testServer.Exec(conn, utils.ToCmdLine("discard"))
	asserts.AssertNotError(t, result)
	result = testServer.Exec(conn, utils.ToCmdLine("get", key))
	asserts.AssertNullBulk(t, result)
	result = testServer.Exec(conn, utils.ToCmdLine("lrange", key2, "0", "-1"))
	asserts.AssertMultiBulkReplySize(t, result, 0)
	if len(conn.GetWatching()) > 0 {
		t.Error("watching map should be reset")
	}
	if len(conn.GetQueuedCmdLine()) > 0 {
		t.Error("queue should be reset")
	}
}

func TestWatch(t *testing.T) {
	conn := new(connection.FakeConn)
	testServer.Exec(conn, utils.ToCmdLine("FLUSHALL"))
	for i := 0; i < 3; i++ {
		key := utils.RandString(10)
		value := utils.RandString(10)
		testServer.Exec(conn, utils.ToCmdLine("watch", key))
		testServer.Exec(conn, utils.ToCmdLine("set", key, value))
		result := testServer.Exec(conn, utils.ToCmdLine("multi"))
		asserts.AssertNotError(t, result)
		key2 := utils.RandString(10)
		value2 := utils.RandString(10)
		testServer.Exec(conn, utils.ToCmdLine("set", key2, value2))
		result = testServer.Exec(conn, utils.ToCmdLine("exec"))
		asserts.AssertNotError(t, result)
		result = testServer.Exec(conn, utils.ToCmdLine("get", key2))
		asserts.AssertNullBulk(t, result)
		if len(conn.GetWatching()) > 0 {
			t.Error("watching map should be reset")
		}
		if len(conn.GetQueuedCmdLine()) > 0 {
			t.Error("queue should be reset")
		}
	}
}

// TestTransactionAofAtomic 验证事务成功时以 MULTI..EXEC 原子写入 AOF，
// 回滚时不写中间命令；且 AOF 在事务任意字节处被截断时重启都不会出现半个事务。
func TestTransactionAofAtomic(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	config.Properties = &config.ServerProperties{
		Databases:      16,
		Dir:            dir,
		AppendOnly:     true,
		AppendFilename: aofPath,
		AppendFsync:    "always",
	}
	server := NewStandaloneServer()
	conn := connection.NewFakeConn()
	exec := func(args ...string) redis.Reply {
		return server.Exec(conn, utils.ToCmdLine(args...))
	}
	asserts.AssertNotError(t, exec("MULTI"))
	asserts.AssertStatusReply(t, exec("SET", "tx:a", "1"), "QUEUED")
	asserts.AssertStatusReply(t, exec("SET", "tx:b", "2"), "QUEUED")
	asserts.AssertNotError(t, exec("EXEC"))

	data, err := os.ReadFile(aofPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(data, []byte("*1\r\n$5\r\nMULTI\r\n")) ||
		!bytes.Contains(data, []byte("*1\r\n$4\r\nEXEC\r\n")) {
		t.Fatalf("AOF should wrap transaction in MULTI..EXEC, got %q", data)
	}

	// 运行时失败并回滚的事务不应向 AOF 写入任何命令（包括中间 SET 和 undo）。
	beforeRollback, _ := os.ReadFile(aofPath)
	asserts.AssertNotError(t, exec("MULTI"))
	asserts.AssertStatusReply(t, exec("SET", "tx:rb", "1"), "QUEUED")
	asserts.AssertStatusReply(t, exec("RPUSH", "tx:rb", "x"), "QUEUED")
	reply := exec("EXEC")
	if !protocol.IsErrorReply(reply) {
		t.Fatalf("expected EXECABORT, got %s", string(reply.ToBytes()))
	}
	afterRollback, _ := os.ReadFile(aofPath)
	if !bytes.Equal(beforeRollback, afterRollback) {
		t.Fatalf("rolled back transaction should not write AOF:\nbefore=%q\nafter=%q", beforeRollback, afterRollback)
	}
	server.Close()

	// 完整 AOF 重启后事务两个 key 都存在。
	config.Properties = &config.ServerProperties{
		Databases:      16,
		Dir:            dir,
		AppendOnly:     true,
		AppendFilename: aofPath,
		AppendFsync:    "always",
	}
	reloaded := NewStandaloneServer()
	c2 := connection.NewFakeConn()
	asserts.AssertBulkReply(t, reloaded.Exec(c2, utils.ToCmdLine("GET", "tx:a")), "1")
	asserts.AssertBulkReply(t, reloaded.Exec(c2, utils.ToCmdLine("GET", "tx:b")), "2")
	asserts.AssertNullBulk(t, reloaded.Exec(c2, utils.ToCmdLine("GET", "tx:rb")))
	reloaded.Close()

	// 在事务字节流的多个位置截断：重放后必须 0 个 key（不能出现只执行一半的事务）。
	cuts := []int{8, len(data) / 4, len(data) / 2, len(data) - 12, len(data) - 1}
	for _, cut := range cuts {
		if cut <= 0 || cut >= len(data) {
			continue
		}
		cutDir := t.TempDir()
		cutAof := filepath.Join(cutDir, "appendonly.aof")
		if err := os.WriteFile(cutAof, data[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		config.Properties = &config.ServerProperties{
			Databases:      16,
			Dir:            cutDir,
			AppendOnly:     true,
			AppendFilename: cutAof,
			AppendFsync:    "always",
		}
		s := NewStandaloneServer()
		dbSize := s.Exec(connection.NewFakeConn(), utils.ToCmdLine("DBSIZE"))
		asserts.AssertIntReply(t, dbSize, 0)
		s.Close()
	}
}
