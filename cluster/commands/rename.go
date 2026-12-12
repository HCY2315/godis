// rename.go：集群版 RENAME/RENAMENX。
// 难点：源 key 和目标 key 可能落在不同节点，需要跨节点协调 + 加锁，故不能用默认路由。
package commands

import (
	"sort"

	"github.com/hdt3213/godis/cluster/core"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

func init() {
	core.RegisterCmd("rename_", execRenameInLocal)
	core.RegisterCmd("renamenx_", execRenameNxInLocal)
	core.RegisterCmd("rename", execRename)
	core.RegisterCmd("renamenx", execRenameNx)
	core.RegisterPrepareFunc("RenameFrom", prepareRenameFrom)
	core.RegisterPrepareFunc("RenameNxTo", prepareRenameNxTo)

}

func execRenameInLocal(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	cmdLine[0] = []byte("rename")
	return cluster.LocalExec(c, cmdLine)
}

func execRenameNxInLocal(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	cmdLine[0] = []byte("renamenx")
	return cluster.LocalExec(c, cmdLine)
}

func execRename(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 3 {
		return protocol.MakeArgNumErrReply("rename")
	}
	src := string(cmdLine[1])
	target := string(cmdLine[2])
	srcSlot := cluster.GetSlot(src)
	srcNode := cluster.PickNode(srcSlot)
	targetSlot := cluster.GetSlot(target)
	targetNode := cluster.PickNode(targetSlot)
	routeMap := RouteMap{
		srcNode:    {src},
		targetNode: {target},
	}
	// 直连模式下，跨 slot 的 RENAME 与 Redis 一致返回 CROSSSLOT。
	if r := redirectIfNeeded(cluster, routeMap, []string{src, target}); r != nil {
		return r
	}
	if srcNode == targetNode {
		cmdLine[0] = []byte("rename")
		return cluster.Relay(srcNode, c, cmdLine)
	}

	txID := utils.RandString(10)
	srcPrepareResp := cluster.Relay(srcNode, c, utils.ToCmdLine("Prepare", txID, "RenameFrom", src))
	if protocol.IsErrorReply(srcPrepareResp) {
		// rollback src node
		requestRollback(cluster, c, txID, map[string][]string{srcNode: {src}})
		return srcPrepareResp
	}
	srcPrepareResult, ok := srcPrepareResp.(*protocol.MultiBulkReply)
	if !ok || len(srcPrepareResult.Args) < 2 {
		requestRollback(cluster, c, txID, map[string][]string{srcNode: {src}})
		return protocol.MakeErrReply("ERR invalid prepare response")
	}
	// prepare rename to
	targetPrepareResp := cluster.Relay(targetNode, c, utils.ToCmdLine3("Prepare", []byte(txID),
		[]byte("RenameTo"), []byte(target), srcPrepareResult.Args[0], srcPrepareResult.Args[1]))
	if protocol.IsErrorReply(targetPrepareResp) {
		// rollback src node
		requestRollback(cluster, c, txID, routeMap)
		return targetPrepareResp
	}

	// 两个节点都 prepare 成功：先把提交决定写入 Raft（提交点）。
	decision := &core.TccDecision{
		ID:           txID,
		Commit:       true,
		Participants: []string{srcNode, targetNode},
		Cmds: map[string][][]byte{
			srcNode:    utils.ToCmdLine("RenameFrom", src),
			targetNode: utils.ToCmdLine3("RenameTo", []byte(target), srcPrepareResult.Args[0], srcPrepareResult.Args[1]),
		},
	}
	if err := cluster.ProposeTccDecision(decision); err != nil {
		requestRollback(cluster, c, txID, routeMap)
		return protocol.MakeErrReply("persist tcc decision failed: " + err.Error())
	}

	// commit（固定顺序；决定已持久化，失败交给恢复协程而不是回滚）
	nodes := []string{srcNode, targetNode}
	sort.Strings(nodes)
	commitCmd := utils.ToCmdLine("commit", txID)
	var firstErr error
	for _, node := range nodes {
		reply := cluster.Relay(node, c, commitCmd)
		if err := protocol.Try2ErrorReply(reply); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return protocol.MakeErrReply("commit pending, will be retried: " + firstErr.Error())
	}
	cluster.QueueTccFinish(txID)
	return protocol.MakeOkReply()
}

func execRenameNx(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 3 {
		return protocol.MakeArgNumErrReply("rename")
	}
	src := string(cmdLine[1])
	target := string(cmdLine[2])
	srcSlot := cluster.GetSlot(src)
	srcNode := cluster.PickNode(srcSlot)
	targetSlot := cluster.GetSlot(target)
	targetNode := cluster.PickNode(targetSlot)
	routeMap := RouteMap{
		srcNode:    {src},
		targetNode: {target},
	}
	if r := redirectIfNeeded(cluster, routeMap, []string{src, target}); r != nil {
		return r
	}
	if srcNode == targetNode {
		cmdLine[0] = []byte("rename")
		return cluster.Relay(srcNode, c, cmdLine)
	}

	txID := utils.RandString(10)
	srcPrepareResp := cluster.Relay(srcNode, c, utils.ToCmdLine("Prepare", txID, "RenameFrom", src))
	if protocol.IsErrorReply(srcPrepareResp) {
		// rollback src node
		requestRollback(cluster, c, txID, map[string][]string{srcNode: {src}})
		return srcPrepareResp
	}
	srcPrepareResult, ok := srcPrepareResp.(*protocol.MultiBulkReply)
	if !ok || len(srcPrepareResult.Args) < 2 {
		requestRollback(cluster, c, txID, map[string][]string{srcNode: {src}})
		return protocol.MakeErrReply("ERR invalid prepare response")
	}
	// prepare rename to
	targetPrepareResp := cluster.Relay(targetNode, c, utils.ToCmdLine3("Prepare", []byte(txID),
		[]byte("RenameNxTo"), []byte(target), srcPrepareResult.Args[0], srcPrepareResult.Args[1]))
	if res, ok := targetPrepareResp.(protocol.ErrorReply); ok {
		// rollback src node
		requestRollback(cluster, c, txID, routeMap)
		if res.Error() == keyExistsErr {
			return protocol.MakeIntReply(0)
		}
		return res
	}

	// 两个节点都 prepare 成功：先把提交决定写入 Raft（提交点）。
	decision := &core.TccDecision{
		ID:           txID,
		Commit:       true,
		Participants: []string{srcNode, targetNode},
		Cmds: map[string][][]byte{
			srcNode:    utils.ToCmdLine("RenameFrom", src),
			targetNode: utils.ToCmdLine3("RenameNxTo", []byte(target), srcPrepareResult.Args[0], srcPrepareResult.Args[1]),
		},
	}
	if err := cluster.ProposeTccDecision(decision); err != nil {
		requestRollback(cluster, c, txID, routeMap)
		return protocol.MakeErrReply("persist tcc decision failed: " + err.Error())
	}

	// commit（固定顺序；决定已持久化，失败交给恢复协程而不是回滚）
	nodes := []string{srcNode, targetNode}
	sort.Strings(nodes)
	commitCmd := utils.ToCmdLine("commit", txID)
	var firstErr error
	for _, node := range nodes {
		reply := cluster.Relay(node, c, commitCmd)
		if err := protocol.Try2ErrorReply(reply); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return protocol.MakeErrReply("commit pending, will be retried: " + firstErr.Error())
	}
	cluster.QueueTccFinish(txID)
	return protocol.MakeIntReply(1)
}

// prepareRenameFrom is prepare-function for RenameFrom
func prepareRenameFrom(cluster *core.Cluster, conn redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply("RenameFrom")
	}
	key := string(cmdLine[1])
	existResp := cluster.LocalExec(conn, utils.ToCmdLine("Exists", key))
	if protocol.IsErrorReply(existResp) {
		return existResp
	}
	existIntResp := existResp.(*protocol.IntReply)
	if existIntResp.Code == 0 {
		return protocol.MakeErrReply("ERR no such key")
	}
	return cluster.LocalExecWithinLock(conn, utils.ToCmdLine2("DumpKey", key))
}

const keyExistsErr = "key exists"

func prepareRenameNxTo(cluster *core.Cluster, conn redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 4 {
		return protocol.MakeArgNumErrReply("RenameNxTo")
	}
	key := string(cmdLine[1])
	exists := cluster.LocalExists([]string{key})
	if len(exists) > 0 {
		return protocol.MakeErrReply(keyExistsErr)
	}
	return protocol.MakeOkReply()
}
