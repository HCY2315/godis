// tcc_utils.go：多键命令在集群里的“按节点分组”工具，供 TCC 分布式事务使用。
package commands

import (
	"sort"
	"sync"

	"github.com/hdt3213/godis/cluster/core"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

// CmdLine —— 命令行别名。
type CmdLine = [][]byte

// RouteMap —— 命名含义：路由表，节点 -> 该节点上需要处理的 key 列表。
type RouteMap map[string][]string

func getRouteMap(cluster *core.Cluster, keys []string) RouteMap {
	m := make(RouteMap)
	for _, key := range keys {
		slot := cluster.GetSlot(key)
		node := cluster.PickNode(slot)
		m[node] = append(m[node], key)
	}
	return m
}

// redirectIfNeeded 在「客户端直连」模式下判断是否需要重定向：
//   - key 分布在不同 slot → CROSSSLOT；
//   - 都在同一 slot 但不属于本节点 → MOVED；
//   - 属于本节点或未开启直连 → 返回 nil，继续本地/代理执行。
func redirectIfNeeded(cluster *core.Cluster, routeMap RouteMap, keys []string) redis.Reply {
	if !cluster.RedirectEnabled() {
		return nil
	}
	// Redis Cluster 的 CROSSSLOT 判定基于「slot 是否相同」，而不是「是否同一节点」。
	// 两个不同 slot 完全可能由同一个节点负责；此时直接执行会破坏客户端的语义预期
	// （标准客户端认为跨 slot 多键一定失败）。
	firstSlot := cluster.GetSlot(keys[0])
	for _, key := range keys[1:] {
		if cluster.GetSlot(key) != firstSlot {
			return cluster.CrossSlotReply()
		}
	}
	for node := range routeMap {
		if node != cluster.SelfID() {
			return cluster.MovedReply(firstSlot)
		}
	}
	return nil
}

type TccTx struct {
	rawCmdLine CmdLine
	routeMap   RouteMap
	cmdLines   map[string]CmdLine // node -> CmdLine
}

// sortedNodes 返回排好序的节点列表。
//
// 为什么必须排序：TCC 的 prepare 会在各节点上锁住相关 key，直到 commit 才释放。
// 如果不同事务按不同顺序去各节点加锁（Go map 遍历顺序是随机的），
// 就会出现 T1 持有 A 等 B、T2 持有 B 等 A 的分布式死锁。
// 所有事务按同一顺序加锁即可避免。
func sortedNodes(m map[string]CmdLine) []string {
	nodes := make([]string, 0, len(m))
	for node := range m {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	return nodes
}

// execute tcc
// returns node->result map
func doTcc(cluster *core.Cluster, c redis.Connection, tx *TccTx) (map[string]redis.Reply, protocol.ErrorReply) {
	txId := utils.RandString(6)

	// 固定加锁顺序，避免分布式死锁（见 sortedNodes 注释）
	nodes := sortedNodes(tx.cmdLines)

	// send prepare request
	for _, node := range nodes {
		cmdLine := tx.cmdLines[node]
		prepareCmd := utils.ToCmdLine("prepare", txId)
		prepareCmd = append(prepareCmd, cmdLine...)
		reply := cluster.Relay(node, c, prepareCmd)
		if err := protocol.Try2ErrorReply(reply); err != nil {
			requestRollback(cluster, c, txId, tx.routeMap)
			return nil, protocol.MakeErrReply("prepare failed: " + err.Error())
		}
	}

	// 所有参与者 prepare 成功。先把「提交」决定写入 Raft，这是整个事务的提交点：
	//   - 写入失败：还没有任何节点提交，安全回滚；
	//   - 写入成功：无论协调者是否崩溃，leader 的恢复协程都会把 commit 重发到所有参与者。
	decision := &core.TccDecision{
		ID:           txId,
		Commit:       true,
		Participants: nodes,
		Cmds:         tx.cmdLines,
	}
	if err := cluster.ProposeTccDecision(decision); err != nil {
		requestRollback(cluster, c, txId, tx.routeMap)
		return nil, protocol.MakeErrReply("persist tcc decision failed: " + err.Error())
	}

	// send commit request
	//
	// 提交阶段可以并行：决定已经持久化，各参与者的 commit 相互独立，
	// 不再有「加锁顺序」问题。并行后一次事务的提交从 N 个串行 RTT
	// 降为约 1 个 RTT，这是跨 slot 多键性能的主要瓶颈之一。
	commitCmd := utils.ToCmdLine("commit", txId)
	type commitResult struct {
		node  string
		reply redis.Reply
		err   error
	}
	results := make([]commitResult, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func(i int, node string) {
			defer wg.Done()
			conn := c
			if node == cluster.SelfID() {
				// 本节点用独立 FakeConn：避免多个 goroutine 共用同一个客户端连接。
				conn = connection.NewFakeConn()
			}
			reply := cluster.Relay(node, conn, commitCmd)
			results[i] = commitResult{node: node, reply: reply, err: protocol.Try2ErrorReply(reply)}
		}(i, node)
	}
	wg.Wait()

	result := make(map[string]redis.Reply)
	var firstErr error
	for _, r := range results {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		result[r.node] = r.reply
	}
	if firstErr != nil {
		// 决定已持久化，绝对不能回滚；客户端可能收到错误，但事务最终会提交。
		return nil, protocol.MakeErrReply("commit pending, will be retried: " + firstErr.Error())
	}

	// 所有参与者都确认后把决定放入后台批量删除队列：
	// 不阻塞客户端路径，也避免每条事务多一次 Raft 共识。
	cluster.QueueTccFinish(txId)
	return result, nil
}

func requestRollback(cluster *core.Cluster, c redis.Connection, txId string, routeMap RouteMap) {
	rollbackCmd := utils.ToCmdLine("rollback", txId)
	// 回滚也按固定顺序，避免与其它事务再次形成相反顺序的等待
	nodes := make([]string, 0, len(routeMap))
	for node := range routeMap {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		cluster.Relay(node, c, rollbackCmd)
	}
}
