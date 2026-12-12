package core

import (
	"testing"

	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol/asserts"
)

// TestTccCommitIdempotent 验证 commit 的幂等性：
// leader 恢复协程会重复发送 commit，重复执行必须安全，且提交后禁止回滚。
func TestTccCommitIdempotent(t *testing.T) {
	nodes := MakeTestCluster([]string{"1"})
	node := nodes["1"]
	c := connection.NewFakeConn()
	RegisterDefaultCmd("set")
	RegisterDefaultCmd("get")

	res := node.Exec(c, utils.ToCmdLine("prepare", "tx1", "set", "k", "v"))
	asserts.AssertStatusReply(t, res, "OK")

	// 第一次 commit：真正写入
	asserts.AssertStatusReply(t, node.Exec(c, utils.ToCmdLine("commit", "tx1")), "OK")
	// 第二次 commit：恢复协程重试，必须返回成功
	asserts.AssertStatusReply(t, node.Exec(c, utils.ToCmdLine("commit", "tx1")), "OK")

	asserts.AssertBulkReply(t, node.Exec(c, utils.ToCmdLine("get", "k")), "v")

	// 已提交的事务不能再回滚
	res = node.Exec(c, utils.ToCmdLine("rollback", "tx1"))
	asserts.AssertErrReply(t, res, "transaction already committed")
}

// TestTccRollbackIdempotent 验证 rollback 的幂等性：
// 未知事务（已回滚/已过期）回滚应安全返回成功。
func TestTccRollbackIdempotent(t *testing.T) {
	nodes := MakeTestCluster([]string{"1"})
	node := nodes["1"]
	c := connection.NewFakeConn()
	RegisterDefaultCmd("get")

	asserts.AssertStatusReply(t,
		node.Exec(c, utils.ToCmdLine("prepare", "tx2", "set", "k2", "v2")), "OK")
	asserts.AssertStatusReply(t, node.Exec(c, utils.ToCmdLine("rollback", "tx2")), "OK")
	// 重复回滚
	asserts.AssertStatusReply(t, node.Exec(c, utils.ToCmdLine("rollback", "tx2")), "OK")
	// 完全不存在的 tx 也返回成功（没有可回滚的状态）
	asserts.AssertStatusReply(t, node.Exec(c, utils.ToCmdLine("rollback", "no-such-tx")), "OK")
}
