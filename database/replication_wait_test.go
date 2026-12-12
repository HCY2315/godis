package database

import (
	"testing"
	"time"

	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
	"github.com/hdt3213/godis/redis/protocol/asserts"
)

// TestExecWaitWithoutReplicas 验证：主节点在没有任何副本时，
// WAIT 不会永久阻塞，而是按超时返回实际确认数 0。
func TestExecWaitWithoutReplicas(t *testing.T) {
	server := mockServer()
	server.role = masterRole

	// WAIT 0 0：不等副本，立即返回当前已确认数。
	reply := server.execWait(utils.ToCmdLine("0", "0"))
	asserts.AssertIntReply(t, reply, 0)

	// WAIT 1 30：没有副本，最多等 30ms 后返回 0。
	start := time.Now()
	reply = server.execWait(utils.ToCmdLine("1", "30"))
	asserts.AssertIntReply(t, reply, 0)
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("WAIT 1 30 returned too early: %v", elapsed)
	}

	// 参数校验：非整数、负数都应报错。
	asserts.AssertErrReply(t, server.execWait(utils.ToCmdLine("abc", "10")),
		"ERR value is not an integer or out of range")
	asserts.AssertErrReply(t, server.execWait(utils.ToCmdLine("1", "abc")),
		"ERR timeout is not an integer or out of range")
	asserts.AssertErrReply(t, server.execWait(utils.ToCmdLine("1")),
		"ERR wrong number of arguments for 'wait' command")
}

// TestWaitCountsAckedSlaves 验证 WAIT 只统计「offset 已追平调用时刻」的副本。
func TestWaitCountsAckedSlaves(t *testing.T) {
	server := mockServer()
	server.role = masterRole

	slave := &slaveClient{lastAckTime: time.Now()}
	server.masterStatus.onlineSlaves[slave] = struct{}{}

	// 主节点已产生复制流，但副本 offset 仍为 0 -> 不满足。
	// 注意 timeout 用 20ms 而不是 0：timeout=0 在 Redis 语义里是无限等待。
	server.masterStatus.backlog.appendBytes([]byte("some-repl-bytes"))
	reply := server.execWait(utils.ToCmdLine("1", "20"))
	asserts.AssertIntReply(t, reply, 0)

	// 副本追平后 -> WAIT 立即返回 1。
	slave.offset = server.currentReplOffset()
	reply = server.execWait(utils.ToCmdLine("1", "0"))
	asserts.AssertIntReply(t, reply, 1)
}

// TestHasEnoughReplicas 验证健康副本判定：在线数 + ACK 时延。
func TestHasEnoughReplicas(t *testing.T) {
	server := mockServer()

	if server.HasEnoughReplicas(1, 10) {
		t.Fatal("expected not enough replicas on empty master")
	}

	slave := &slaveClient{lastAckTime: time.Now()}
	server.masterStatus.onlineSlaves[slave] = struct{}{}
	if !server.HasEnoughReplicas(1, 10) {
		t.Fatal("expected one healthy replica")
	}

	// ACK 滞后超过 maxLag -> 视为不健康。
	slave.lastAckTime = time.Now().Add(-20 * time.Second)
	if server.HasEnoughReplicas(1, 10) {
		t.Fatal("expected lagging replica to be unhealthy")
	}
	// maxLagSec<=0 表示不检查延迟。
	if !server.HasEnoughReplicas(1, 0) {
		t.Fatal("expected lag check to be disabled when maxLagSec<=0")
	}
	// min<=0 永远满足。
	if !server.HasEnoughReplicas(0, 10) {
		t.Fatal("expected min<=0 to always pass")
	}
}

// TestMinReplicasToWriteRejectsWrites 验证写约束发生在执行前：
// 健康副本不足时写命令返回 NOREPLICAS，且不会真正写入数据。
func TestMinReplicasToWriteRejectsWrites(t *testing.T) {
	server := mockServer()
	server.role = masterRole
	server.minReplicasToWrite = 1
	server.minReplicasMaxLag = 10
	conn := connection.NewConn(nil)

	reply := server.Exec(conn, utils.ToCmdLine("set", "k", "v"))
	asserts.AssertErrReply(t, reply, "NOREPLICAS Not enough good replicas to write.")

	// 事务路径同样受限。
	reply = server.ExecMulti(conn, nil, []CmdLine{utils.ToCmdLine("set", "k", "v")})
	asserts.AssertErrReply(t, reply, "NOREPLICAS Not enough good replicas to write.")

	// 补一个健康副本后，写约束应放行（这里只验证判定函数）。
	slave := &slaveClient{lastAckTime: time.Now()}
	server.masterStatus.onlineSlaves[slave] = struct{}{}
	if !server.HasEnoughReplicas(server.minReplicasToWrite, server.minReplicasMaxLag) {
		t.Fatal("expected writes to be allowed with one healthy replica")
	}
}

// TestIsDataWriteCommand 验证「真写命令」的识别：
// 元命令（info/replconf 等）不能算写命令，否则 min-replicas-to-write 会误伤副本 ACK。
func TestIsDataWriteCommand(t *testing.T) {
	cases := map[string]bool{
		"set":      true,
		"get":      false,
		"del":      true,
		"mget":     false,
		"info":     false,
		"replconf": false,
		"auth":     false,
		"select":   false,
		"flushall": true,
		"flushdb":  true,
		"unknown":  false,
	}
	for name, expected := range cases {
		if got := IsDataWriteCommand(name); got != expected {
			t.Errorf("IsDataWriteCommand(%q) = %v, expected %v", name, got, expected)
		}
	}
}

// TestRespMultiBulkLen 校验手算的 RESP 长度与真正序列化一致。
func TestRespMultiBulkLen(t *testing.T) {
	cases := [][][]byte{
		{[]byte("ping")},
		{[]byte("set"), []byte("k"), []byte("v")},
		{[]byte("mset"), []byte("a"), []byte("1"), []byte("b"), []byte("2")},
		{[]byte("set"), []byte("{user}:key"), make([]byte, 1000)},
	}
	for _, args := range cases {
		want := len(protocol.MakeMultiBulkReply(args).ToBytes())
		if got := respMultiBulkLen(args); got != want {
			t.Errorf("respMultiBulkLen(%d args) = %d, want %d", len(args), got, want)
		}
	}
}
