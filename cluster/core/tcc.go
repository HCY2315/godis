/*
 * 集群分布式事务（TCC：Try-Confirm-Cancel）。
 * 阶段定位：集群命令执行阶段中“跨节点多键命令”（如 MSET 落在不同节点）的一致性保障。
 * 原理：Try 阶段在各节点预执行，全部成功则 Confirm，任一失败则 Cancel 回滚。
 * 命名说明：TransactionManager 事务管理器；TCC 保存一次分布式事务的状态。
 */
package core

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/timewheel"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

// transactionTTL —— 事务信息在提交后保留多久（到期清理）。
const transactionTTL = time.Minute

// prepareTimeout —— prepare 之后等待 commit/rollback 的最长时间。
// 超时说明协调者可能崩溃或网络异常，看门狗会释放该事务持有的 key 锁，
// 避免节点被一个「僵尸事务」永久卡死。
const prepareTimeout = 30 * time.Second

// tccLockTimeout —— prepare/rollback 获取 key 锁的最长等待时间。
// 超过则放弃本次 TCC，避免被长事务/僵尸事务永久阻塞。
const tccLockTimeout = 5 * time.Second

// 内部 Raft 命令：把 TCC 的最终决定写入 raft，供所有节点恢复时使用。
const (
	tccProposeCommand = "cluster.tcc.propose"
	tccFinishCommand  = "cluster.tcc.finish"
	tccStatsCommand   = "cluster.tcc.stats"
)

// 恢复策略：
//   - 决定写入后先给正常提交留 2s，避免和前台 commit 抢；
//   - 每秒重试一次；
//   - 超过 10 分钟仍无法完成（例如参与者永久下线），放弃并告警，
//     避免决定无限增长拖垮状态机。
const (
	// 5s：先给后台批量 finish 队列足够时间清理正常事务，
	// 只有真正“协调者崩溃/提交失败”的决定才需要恢复协程介入。
	tccRecoveryDelay  = 5 * time.Second
	tccDecisionMaxAge = 10 * time.Minute
	// 恢复重放 commit 时，重新获取 key 锁的最长等待。
	// 必须远小于前台事务的 5s，避免恢复协程自己把整个集群拖慢。
	tccRecoveryLockTimeout = time.Second
)

// TccDecision 是 raft.TccDecision 的别名，避免 commands 包直接依赖 raft 包。
type TccDecision = raft.TccDecision

// TransactionManager —— 命名含义：分布式事务管理器。
type TransactionManager struct {
	txs map[string]*TCC
	mu  sync.RWMutex
}

type TCC struct {
	realCmdLine CmdLine
	undoLogs    []CmdLine
	writeKeys   []string
	readKeys    []string
	hasLock     bool
	// committing 表示正在执行 commit/rollback。
	// 看门狗看到它为 true 时不会介入，避免把正在提交的事务的锁提前释放。
	committing bool
	// committed / rolledBack 记录终态，保证 commit/rollback 的幂等性。
	// 恢复协程会重复发送 commit，重复执行必须安全。
	committed  bool
	rolledBack bool
}

func newTransactionManager() *TransactionManager {
	return &TransactionManager{
		txs: make(map[string]*TCC),
	}
}

func init() {
	RegisterCmd("prepare", execPrepare)
	RegisterCmd("commit", execCommit)
	RegisterCmd("rollback", execRollback)
	RegisterCmd(tccProposeCommand, execTccPropose)
	RegisterCmd(tccFinishCommand, execTccFinish)
	RegisterCmd(tccStatsCommand, execTccStats)
}

// execPrepare executes prepare command
// commandline: prepare txid realCmd realArgs...
// execPrepare will check transaction preconditions, lock related keys and prepare undo logs
func execPrepare(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) < 3 {
		return protocol.MakeArgNumErrReply("prepare")
	}
	txId := string(cmdLine[1])
	realCmdLine := cmdLine[2:]

	// create transaction
	cluster.transactions.mu.Lock()
	tx := cluster.transactions.txs[txId]
	if tx != nil {
		cluster.transactions.mu.Unlock()
		return protocol.MakeErrReply("transaction existed")
	}
	tx = &TCC{}
	cluster.transactions.txs[txId] = tx
	cluster.transactions.mu.Unlock()

	// prepare lock and undo locks
	tx.writeKeys, tx.readKeys = database.GetRelatedKeys(realCmdLine)
	// 限时获取锁：TryRWLocks 不阻塞，失败则短暂重试直到超时
	deadline := time.Now().Add(tccLockTimeout)
	for !cluster.db.TryRWLocks(0, tx.writeKeys, tx.readKeys) {
		if time.Now().After(deadline) {
			cluster.transactions.mu.Lock()
			delete(cluster.transactions.txs, txId)
			cluster.transactions.mu.Unlock()
			return protocol.MakeErrReply("ERR tcc lock timeout")
		}
		time.Sleep(2 * time.Millisecond)
	}
	tx.undoLogs = cluster.db.GetUndoLogs(0, realCmdLine)
	tx.realCmdLine = realCmdLine
	tx.hasLock = true
	// 看门狗：prepare 后若长期等不到 commit/rollback（协调者崩溃、网络异常），
	// 自动释放锁并清理事务，防止节点被永久锁死。
	timewheel.Delay(prepareTimeout, "tcc-timeout:"+txId, func() {
		cluster.abortStaleTx(txId)
	})

	// execute prepare func
	prepareFunc := prepareFuncs[strings.ToLower(string(realCmdLine[0]))]
	var result redis.Reply
	if prepareFunc != nil {
		result = prepareFunc(cluster, c, realCmdLine)
	} else {
		result = protocol.MakeOkReply()
	}
	if protocol.IsErrorReply(result) {
		// prepare 失败：释放锁并删除事务，避免残留
		cluster.db.RWUnLocks(0, tx.writeKeys, tx.readKeys)
		cluster.transactions.mu.Lock()
		tx.hasLock = false
		delete(cluster.transactions.txs, txId)
		cluster.transactions.mu.Unlock()
	}
	return result
}

func execCommit(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply("commit")
	}
	txId := string(cmdLine[1])

	cluster.transactions.mu.Lock()
	tx := cluster.transactions.txs[txId]
	if tx == nil {
		cluster.transactions.mu.Unlock()
		// 参与者可能在 prepare 之后重启过，内存中的事务状态已丢失。
		// 只要 Raft 里已经有 commit 决定，就按决定中的真实命令补做一次，
		// 否则会出现「协调者认为已提交、该节点却没有写入」的部分提交。
		return cluster.applyCommittedTcc(c, txId)
	}
	if tx.committed {
		// 恢复协程会重复发送 commit，已提交直接返回成功。
		cluster.transactions.mu.Unlock()
		return protocol.MakeOkReply()
	}
	if tx.committing {
		cluster.transactions.mu.Unlock()
		return protocol.MakeErrReply("transaction is resolving")
	}
	if !tx.hasLock {
		// 看门狗可能已释放锁。若没有持久化的 commit 决定，事务就是被放弃了；
		// 若有决定，则本节点必须继续提交 —— 限时重新加锁。
		if !cluster.hasCommitDecision(txId) {
			cluster.transactions.mu.Unlock()
			return protocol.MakeErrReply("transaction is not prepared")
		}
		cluster.transactions.mu.Unlock()
		deadline := time.Now().Add(tccLockTimeout)
		for !cluster.db.TryRWLocks(0, tx.writeKeys, tx.readKeys) {
			if time.Now().After(deadline) {
				return protocol.MakeErrReply("ERR tcc lock timeout")
			}
			time.Sleep(2 * time.Millisecond)
		}
		cluster.transactions.mu.Lock()
		tx.hasLock = true
	}
	tx.committing = true
	cluster.transactions.mu.Unlock()

	resp := cluster.db.ExecWithLock(c, tx.realCmdLine)

	// unlock regardless of result
	cluster.db.RWUnLocks(0, tx.writeKeys, tx.readKeys)
	cluster.transactions.mu.Lock()
	tx.hasLock = false
	tx.committing = false
	if !protocol.IsErrorReply(resp) {
		tx.committed = true
	}
	cluster.transactions.mu.Unlock()

	if protocol.IsErrorReply(resp) {
		return resp
	}

	// delete transaction after deadline
	timewheel.At(time.Now().Add(transactionTTL), txId, func() {
		cluster.transactions.mu.Lock()
		delete(cluster.transactions.txs, txId)
		cluster.transactions.mu.Unlock()
	})
	return resp
}

func execRollback(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply("rollback")
	}
	txId := string(cmdLine[1])

	// get transaction
	cluster.transactions.mu.Lock()
	tx := cluster.transactions.txs[txId]
	if tx == nil {
		cluster.transactions.mu.Unlock()
		// 已提交的决定绝不能被回滚；否则会造成「一部分节点提交、一部分回滚」。
		if cluster.hasCommitDecision(txId) {
			return protocol.MakeErrReply("transaction already committed")
		}
		// 本来就没有可回滚的状态（prepare 未成功 / 已回滚 / 已过期）。
		return protocol.MakeOkReply()
	}
	if tx.committed {
		cluster.transactions.mu.Unlock()
		return protocol.MakeErrReply("transaction already committed")
	}
	if tx.rolledBack {
		cluster.transactions.mu.Unlock()
		return protocol.MakeOkReply()
	}
	if tx.committing {
		cluster.transactions.mu.Unlock()
		return protocol.MakeErrReply("transaction is resolving")
	}
	tx.committing = true
	cluster.transactions.mu.Unlock()

	// rollback：若锁已被看门狗释放，则限时重新获取
	if !tx.hasLock {
		deadline := time.Now().Add(tccLockTimeout)
		for !cluster.db.TryRWLocks(0, tx.writeKeys, tx.readKeys) {
			if time.Now().After(deadline) {
				cluster.transactions.mu.Lock()
				tx.committing = false
				cluster.transactions.mu.Unlock()
				return protocol.MakeErrReply("ERR tcc lock timeout")
			}
			time.Sleep(2 * time.Millisecond)
		}
		tx.hasLock = true
	}
	for i := len(tx.undoLogs) - 1; i >= 0; i-- {
		cmdline := tx.undoLogs[i]
		cluster.db.ExecWithLock(c, cmdline)
	}
	cluster.db.RWUnLocks(0, tx.writeKeys, tx.readKeys)

	// delete transaction
	cluster.transactions.mu.Lock()
	tx.hasLock = false
	tx.rolledBack = true
	delete(cluster.transactions.txs, txId)
	cluster.transactions.mu.Unlock()

	return protocol.MakeOkReply()
}

// abortStaleTx 处理「prepare 之后长时间没有 commit/rollback」的僵尸事务：
// 释放它占用的 key 锁并删除事务，避免节点被永久锁死。
func (cluster *Cluster) abortStaleTx(txId string) {
	cluster.transactions.mu.Lock()
	tx := cluster.transactions.txs[txId]
	if tx == nil || !tx.hasLock || tx.committing {
		// 已提交/已回滚/正在处理：无需介入
		cluster.transactions.mu.Unlock()
		return
	}
	tx.hasLock = false
	delete(cluster.transactions.txs, txId)
	writeKeys, readKeys := tx.writeKeys, tx.readKeys
	cluster.transactions.mu.Unlock()

	// 在锁外释放 key 锁，避免与其它事务的加锁路径形成锁序问题
	cluster.db.RWUnLocks(0, writeKeys, readKeys)
	logger.Warn("abort stale tcc transaction: " + txId)
}

// ---------- TCC 决定的 Raft 持久化与恢复 ----------

// ProposeTccDecision 把一次 TCC 事务的最终决定写入 Raft。
//
// 关键点：这是整个事务的「提交点」。
//   - 决定写入成功之前，任何节点都不会提交数据；失败则安全回滚；
//   - 决定写入成功之后，事务只能朝决定的方向走，由恢复协程保证最终完成。
//
// 没有 Raft（单元测试/单机集群实现）时直接返回 nil，退化为旧的内存事务行为。
func (cluster *Cluster) ProposeTccDecision(decision *TccDecision) error {
	if cluster.raftNode == nil {
		return nil
	}
	if decision.CreatedAt == 0 {
		decision.CreatedAt = time.Now().UnixNano()
	}
	// 没有 batcher（测试/异常路径）时退化为单条提交。
	if cluster.tccDecisionCh == nil {
		return cluster.proposeTccDecisionBatch([]*TccDecision{decision})
	}
	req := &tccDecisionRequest{decision: decision, done: make(chan error, 1)}
	select {
	case cluster.tccDecisionCh <- req:
	case <-cluster.closeChan:
		return errClusterClosed
	}
	select {
	case err := <-req.done:
		return err
	case <-cluster.closeChan:
		return errClusterClosed
	}
}

// ---------- TCC 决定批量提交 ----------

const (
	// 单批最多合并多少条事务决定。
	tccDecisionBatchSize = 64
	// 凑批的最长等待：低并发时最多多等 0.5ms，换取高并发下成批提交。
	tccDecisionBatchWait = 500 * time.Microsecond
)

var errClusterClosed = errors.New("cluster is closed")

type tccDecisionRequest struct {
	decision *TccDecision
	done     chan error
}

// tccDecisionBatcher 在后台把并发事务的 commit 决定合并成一条 Raft 日志。
func (cluster *Cluster) tccDecisionBatcher() {
	buf := make([]*tccDecisionRequest, 0, tccDecisionBatchSize)
	var timer *time.Timer
	var timerC <-chan time.Time

	flush := func() {
		if len(buf) == 0 {
			return
		}
		cluster.flushTccDecisionBatch(buf)
		buf = buf[:0]
		if timer != nil {
			timer.Stop()
			timer = nil
			timerC = nil
		}
	}

	for {
		select {
		case req := <-cluster.tccDecisionCh:
			buf = append(buf, req)
			if len(buf) >= tccDecisionBatchSize {
				flush()
			} else if timer == nil {
				timer = time.NewTimer(tccDecisionBatchWait)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			flush()
		case <-cluster.closeChan:
			flush()
			// 把仍在队列里的请求全部唤醒，避免调用方永久阻塞。
			for {
				select {
				case req := <-cluster.tccDecisionCh:
					req.done <- errClusterClosed
				default:
					return
				}
			}
		}
	}
}

func (cluster *Cluster) flushTccDecisionBatch(reqs []*tccDecisionRequest) {
	decisions := make([]*TccDecision, 0, len(reqs))
	for _, req := range reqs {
		decisions = append(decisions, req.decision)
	}
	err := cluster.proposeTccDecisionBatch(decisions)
	for _, req := range reqs {
		req.done <- err
	}
}

// proposeTccDecisionBatch 一次 Raft 提交多条决定；leader 直接写，follower 转发。
func (cluster *Cluster) proposeTccDecisionBatch(decisions []*TccDecision) error {
	if len(decisions) == 0 {
		return nil
	}
	metrics.ClusterTccDecisionsTotal.Add(int64(len(decisions)))
	if cluster.isRaftLeader() {
		_, err := cluster.raftNode.Propose(&raft.LogEntry{
			Event:        raft.EventTccDecision,
			TccDecisions: decisions,
		})
		return err
	}
	payload, err := json.Marshal(decisions)
	if err != nil {
		return err
	}
	return cluster.forwardToLeader(utils.ToCmdLine(tccProposeCommand, string(payload)))
}

// QueueTccFinish 把「事务已完成」放入本地队列// QueueTccFinish 把「事务已完成」放入本地队列，由后台批量写 Raft。
//
// 为什么不在客户端路径上直接 Propose：
//
//	每条跨节点事务额外一次共识会把 TCC 吞吐再砍一半；
//	而「删除决定」晚几百毫秒完全不影响正确性 ——
//	leader 的恢复协程会重复 commit（幂等），最终也会清理。
func (cluster *Cluster) QueueTccFinish(txId string) {
	if cluster.tccFinishCh == nil {
		return
	}
	select {
	case cluster.tccFinishCh <- txId:
	default:
		// 队列满：丢弃即可，恢复协程仍能兜底清理。
	}
}

// FinishTccDecision 同步删除单个决定（保留给恢复/测试使用）。
func (cluster *Cluster) FinishTccDecision(txId string) error {
	return cluster.finishTccDecisions([]string{txId})
}

// finishTccDecisions 批量删除已完成的事务决定。
func (cluster *Cluster) finishTccDecisions(txIds []string) error {
	if cluster.raftNode == nil || len(txIds) == 0 {
		return nil
	}
	if cluster.isRaftLeader() {
		_, err := cluster.raftNode.Propose(&raft.LogEntry{
			Event:    raft.EventTccFinish,
			TccTxIDs: txIds,
		})
		return err
	}
	payload, err := json.Marshal(txIds)
	if err != nil {
		return err
	}
	return cluster.forwardToLeader(utils.ToCmdLine(tccFinishCommand, string(payload)))
}

// tccFinishLoop 后台消费 QueueTccFinish：攒够 256 条或每 200ms 批量提交一次。
func (cluster *Cluster) tccFinishLoop() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	// 每批最多 1024 条、每 100ms 提交一次：约 1 万条/秒的清理能力，
	// 足以跟上跨节点事务的产生速度，同时避免单条决定一次共识。
	const maxBatch = 1024
	buf := make([]string, 0, maxBatch)
	flush := func() {
		if len(buf) == 0 {
			return
		}
		batch := append([]string(nil), buf...)
		buf = buf[:0]
		if err := cluster.finishTccDecisions(batch); err != nil {
			logger.Infof("finish tcc decisions failed: %v", err)
		}
	}
	for {
		select {
		case txId := <-cluster.tccFinishCh:
			buf = append(buf, txId)
			if len(buf) >= maxBatch {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-cluster.closeChan:
			flush()
			return
		}
	}
}

// forwardToLeader 把内部命令转发给当前 raft leader。
func (cluster *Cluster) forwardToLeader(cmdLine CmdLine) error {
	leaderConn, err := cluster.BorrowLeaderClient()
	if err != nil {
		return err
	}
	defer func() {
		_ = cluster.connections.ReturnPeerClient(leaderConn)
	}()
	resp := leaderConn.Send(cmdLine)
	if errReply := protocol.Try2ErrorReply(resp); errReply != nil {
		return errors.New(errReply.Error())
	}
	return nil
}

// execTccPropose 处理来自协调者/其它节点的「记录事务决定」请求。
// 非 leader 节点会把它转发给 leader；真正写 Raft 的只有 leader。
func execTccPropose(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(tccProposeCommand)
	}
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("ERR raft is not enabled")
	}
	if cluster.raftNode.State() != raft.Leader {
		if err := cluster.forwardToLeader(cmdLine); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		return protocol.MakeOkReply()
	}
	payload := cmdLine[1]
	var decisions []*TccDecision
	if len(payload) > 0 && payload[0] == '[' {
		if err := json.Unmarshal(payload, &decisions); err != nil {
			return protocol.MakeErrReply("ERR invalid tcc decisions: " + err.Error())
		}
	} else {
		decision := &TccDecision{}
		if err := json.Unmarshal(payload, decision); err != nil {
			return protocol.MakeErrReply("ERR invalid tcc decision: " + err.Error())
		}
		decisions = []*TccDecision{decision}
	}
	if len(decisions) == 0 {
		return protocol.MakeErrReply("ERR empty tcc decisions")
	}
	for _, decision := range decisions {
		if decision.ID == "" {
			return protocol.MakeErrReply("ERR tcc decision id is required")
		}
		if decision.CreatedAt == 0 {
			decision.CreatedAt = time.Now().UnixNano()
		}
	}
	if _, err := cluster.raftNode.Propose(&raft.LogEntry{
		Event:        raft.EventTccDecision,
		TccDecisions: decisions,
	}); err != nil {
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	return protocol.MakeOkReply()
}

// execTccFinish 处理「事务已完成」的请求// execTccFinish 处理「事务已完成」的请求（同样只能由 leader 写 Raft）。
func execTccFinish(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(tccFinishCommand)
	}
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("ERR raft is not enabled")
	}
	if cluster.raftNode.State() != raft.Leader {
		if err := cluster.forwardToLeader(cmdLine); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		return protocol.MakeOkReply()
	}
	ids := make([]string, 0, 1)
	if err := json.Unmarshal(cmdLine[1], &ids); err != nil || len(ids) == 0 {
		// 兼容旧的单条格式
		ids = []string{string(cmdLine[1])}
	}
	if _, err := cluster.raftNode.Propose(&raft.LogEntry{
		Event:    raft.EventTccFinish,
		TccTxIDs: ids,
	}); err != nil {
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	return protocol.MakeOkReply()
}

// applyCommittedTcc 在参与者丢失了内存事务状态时，按 Raft 中的 commit 决定补做。
// 这是「参与者重启」场景下避免部分提交的最后一道保险。
func (cluster *Cluster) applyCommittedTcc(c redis.Connection, txId string) redis.Reply {
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("transaction not found")
	}
	decision := cluster.raftNode.FSM.GetTccDecision(txId)
	if decision == nil || !decision.Commit {
		return protocol.MakeErrReply("transaction not found")
	}
	cmd, ok := decision.Cmds[cluster.SelfID()]
	if !ok || len(cmd) == 0 {
		// 本节点不是参与者（或该命令为空），无需补做。
		return protocol.MakeOkReply()
	}
	logger.Infof("tcc participant lost prepared state, replay commit from raft decision: %s", txId)
	// 注意：不能直接 db.Exec —— 它会在锁冲突时无限等待，
	// 而该 key 可能正被另一个僵尸事务占用，导致恢复协程卡死。
	// 这里采用「限时获取 key 锁 + ExecWithLock」，与正常 TCC 的加锁方式保持一致。
	writeKeys, readKeys := database.GetRelatedKeys(cmd)
	deadline := time.Now().Add(tccRecoveryLockTimeout)
	for !cluster.db.TryRWLocks(0, writeKeys, readKeys) {
		if time.Now().After(deadline) {
			return protocol.MakeErrReply("ERR tcc recover lock timeout")
		}
		time.Sleep(2 * time.Millisecond)
	}
	resp := cluster.db.ExecWithLock(c, cmd)
	cluster.db.RWUnLocks(0, writeKeys, readKeys)
	return resp
}

// hasCommitDecision 查询 Raft 中是否存在该事务的 commit 决定。
func (cluster *Cluster) hasCommitDecision(txId string) bool {
	if cluster.raftNode == nil {
		return false
	}
	decision := cluster.raftNode.FSM.GetTccDecision(txId)
	return decision != nil && decision.Commit
}

// doTccRecovery 由 raft leader 周期调用：
// 扫描尚未完成的 commit 决定，向所有参与者重发 commit，全部确认后删除决定。
//
// 为什么放在 leader：leader 是唯一的元数据权威，避免多个节点同时驱动同一事务
// 造成重复执行；leader 切换后新 leader 会自然接管。
// tccRecoveryLoop 独立于 clusterCron 运行：
// 恢复过程会做网络 RPC，不能占用 leader 每秒的迁移/故障检测窗口。
func (cluster *Cluster) tccRecoveryLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if cluster.isRaftLeader() {
				cluster.doTccRecovery()
			}
		case <-cluster.closeChan:
			return
		}
	}
}

func (cluster *Cluster) doTccRecovery() {
	if cluster.raftNode == nil {
		return
	}
	completed := make([]string, 0, 8)
	processed := 0
	for _, decision := range cluster.raftNode.FSM.ListTccDecisions() {
		// 每轮最多处理 100 条，避免一次恢复把 leader 卡住。
		if processed >= 100 {
			break
		}
		if decision == nil || decision.ID == "" {
			continue
		}
		// 理论上 CreatedAt 一定被赋值；这里做防御：旧日志/外部注入可能为 0，
		// 若直接跳过会导致决定永远无法恢复。
		createdAt := decision.CreatedAt
		if createdAt == 0 {
			createdAt = time.Now().UnixNano()
		}
		age := time.Since(time.Unix(0, createdAt))
		if age < tccRecoveryDelay {
			// 给前台正常 commit 留出时间。
			continue
		}
		if age > tccDecisionMaxAge {
			logger.Errorf("tcc decision %s exceeded max age %v, give up recovery", decision.ID, tccDecisionMaxAge)
			_ = cluster.FinishTccDecision(decision.ID)
			continue
		}
		processed++
		if cluster.tryCompleteTcc(decision) {
			metrics.ClusterTccRecoveredTotal.Inc()
			completed = append(completed, decision.ID)
			if len(completed) >= 256 {
				if err := cluster.finishTccDecisions(completed); err != nil {
					logger.Errorf("finish tcc decisions failed: %v", err)
				}
				completed = completed[:0]
			}
		}
	}
	if len(completed) > 0 {
		if err := cluster.finishTccDecisions(completed); err != nil {
			logger.Errorf("finish tcc decisions failed: %v", err)
		}
	}
}

// tryCompleteTcc 向所有参与者重发 commit；全部成功返回 true。
func (cluster *Cluster) tryCompleteTcc(decision *TccDecision) bool {
	allDone := true
	for _, node := range decision.Participants {
		cmdLine := utils.ToCmdLine("commit", decision.ID)
		var reply redis.Reply
		if node == cluster.SelfID() {
			// 本地调用直接走命令函数，避免伪造连接的认证/DB 索引问题。
			reply = execCommit(cluster, connection.NewFakeConn(), cmdLine)
		} else {
			// Relay 在 peer != self 时不会使用 c，可以传 nil。
			reply = cluster.Relay(node, nil, cmdLine)
		}
		if protocol.IsErrorReply(reply) {
			allDone = false
			metrics.ClusterTccRecoveryFailuresTotal.Inc()
			logger.Infof("tcc recover commit %s to %s failed: %v", decision.ID, node, reply)
		}
	}
	return allDone
}

var prepareFuncs = make(map[string]CmdFunc)

// RegisterCmd add tcc preparing validator
// prepareFunc will be executed within lock
// If prepareFunc returns an error reply, the transaction should be rolledback-
func RegisterPrepareFunc(name string, fn CmdFunc) {
	name = strings.ToLower(name)
	prepareFuncs[name] = fn
}

// execTccStats 返回尚未完成的 TCC 决定，供运维/演练确认恢复是否完成。
// 输出格式：pending:<n>\n<txId>:<commit|abort>:<ageSeconds>\n...
func execTccStats(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if cluster.raftNode == nil {
		return protocol.MakeBulkReply([]byte("raft_disabled"))
	}
	decisions := cluster.raftNode.FSM.ListTccDecisions()
	var sb strings.Builder
	sb.WriteString("pending:")
	sb.WriteString(strconv.Itoa(len(decisions)))
	sb.WriteString("\n")
	now := time.Now()
	for _, d := range decisions {
		if d == nil {
			continue
		}
		mode := "abort"
		if d.Commit {
			mode = "commit"
		}
		age := int64(0)
		if d.CreatedAt != 0 {
			age = int64(now.Sub(time.Unix(0, d.CreatedAt)) / time.Second)
		}
		sb.WriteString(d.ID)
		sb.WriteString(":")
		sb.WriteString(mode)
		sb.WriteString(":")
		sb.WriteString(strconv.FormatInt(age, 10))
		sb.WriteString("\n")
	}
	return protocol.MakeBulkReply([]byte(sb.String()))
}
