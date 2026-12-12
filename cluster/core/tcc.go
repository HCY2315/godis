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
	"strings"
	"sync"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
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
)

// 恢复策略：
//   - 决定写入后先给正常提交留 2s，避免和前台 commit 抢；
//   - 每秒重试一次；
//   - 超过 10 分钟仍无法完成（例如参与者永久下线），放弃并告警，
//     避免决定无限增长拖垮状态机。
const (
	tccRecoveryDelay  = 2 * time.Second
	tccDecisionMaxAge = 10 * time.Minute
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
		return protocol.MakeErrReply("transaction not found")
	}
	if tx.committing || !tx.hasLock {
		// 正在提交，或已被看门狗回滚
		cluster.transactions.mu.Unlock()
		return protocol.MakeErrReply("transaction is not prepared")
	}
	tx.committing = true
	cluster.transactions.mu.Unlock()

	resp := cluster.db.ExecWithLock(c, tx.realCmdLine)

	// unlock regardless of result
	cluster.db.RWUnLocks(0, tx.writeKeys, tx.readKeys)
	cluster.transactions.mu.Lock()
	tx.hasLock = false
	tx.committing = false
	cluster.transactions.mu.Unlock()

	if protocol.IsErrorReply(resp) {
		// do not delete transaction, waiting rollback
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
		return protocol.MakeErrReply("transaction not found")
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

var prepareFuncs = make(map[string]CmdFunc)

// RegisterCmd add tcc preparing validator
// prepareFunc will be executed within lock
// If prepareFunc returns an error reply, the transaction should be rolledback-
func RegisterPrepareFunc(name string, fn CmdFunc) {
	name = strings.ToLower(name)
	prepareFuncs[name] = fn
}
