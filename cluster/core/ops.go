// ops.go：集群运维命令（手动 rebalance / 下线节点 / 移除节点 / 状态查询）。
//
// 这些命令解决“集群只能靠自动 rebalance，无法人工干预”的问题：
//   - CLUSTER REBALANCE            立即触发一轮 rebalance；
//   - CLUSTER DECOMMISSION <node>  把节点上的 slot 全部迁走，并从集群元数据/Raft 移除；
//   - CLUSTER FORGET <node>        移除一个已经没有 slot/副本的节点（例如宕机后的空节点）；
//   - CLUSTER MIGRATIONS           查看当前迁移任务与进度。
//
// 所有写操作只在 raft leader 上执行；非 leader 会自动转发。
package core

import (
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

const (
	opsRebalanceCommand    = "cluster.ops.rebalance"
	opsDecommissionCommand = "cluster.ops.decommission"
	opsForgetCommand       = "cluster.ops.forget"

	// 单个迁移任务最多携带的 slot 数。
	// 自动 rebalance 的原始计划可能一次包含几千个 slot；拆小后：
	//   - ASK 屏障持有锁的时间更短；
	//   - 单个任务失败的影响面更小；
	//   - CLUSTER MIGRATIONS 更容易看到进度。
	maxSlotsPerMigration = 512
)

func init() {
	RegisterCmd(opsRebalanceCommand, execOpsRebalance)
	RegisterCmd(opsDecommissionCommand, execOpsDecommission)
	RegisterCmd(opsForgetCommand, execOpsForget)
}

// ClusterStats 是 CLUSTER INFO 的统计数据。
type ClusterStats struct {
	KnownNodes    int
	Masters       int
	Slaves        int
	SlotsAssigned int
	Migrating     int
	TccPending    int
}

// Stats 返回当前 FSM 的集群统计。
func (cluster *Cluster) Stats() ClusterStats {
	var st ClusterStats
	if cluster.raftNode == nil {
		return st
	}
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		st.Masters = len(fsm.MasterSlaves)
		st.Slaves = len(fsm.SlaveMasters)
		st.KnownNodes = st.Masters + st.Slaves
		st.SlotsAssigned = len(fsm.Slot2Node)
		st.Migrating = len(fsm.Migratings)
		st.TccPending = len(fsm.TccDecisions)
	})
	return st
}

// ListMigratingTasks 返回当前迁移任务的快照（按 ID 排序）。
func (cluster *Cluster) ListMigratingTasks() []*raft.MigratingTask {
	if cluster.raftNode == nil {
		return nil
	}
	var tasks []*raft.MigratingTask
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		for _, t := range fsm.Migratings {
			cp := *t
			cp.Slots = append([]uint32(nil), t.Slots...)
			tasks = append(tasks, &cp)
		}
	})
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	return tasks
}

// ForceRebalance 立即触发一轮 rebalance（leader 执行）。
func (cluster *Cluster) ForceRebalance() error {
	if cluster.raftNode == nil {
		return errors.New("cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		return cluster.forwardToLeader(utils.ToCmdLine(opsRebalanceCommand))
	}
	if atomic.LoadInt32(&cluster.draining) == 1 {
		return errors.New("another manual cluster operation is in progress")
	}
	cluster.doRebalance()
	return nil
}

// DecommissionNode 把节点上的 slot 全部迁走，然后从集群元数据和 Raft 中移除。
// 只允许通过 leader 执行；非 leader 会转发。
func (cluster *Cluster) DecommissionNode(nodeID string) error {
	if cluster.raftNode == nil {
		return errors.New("cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		return cluster.forwardToLeader(utils.ToCmdLine(opsDecommissionCommand, nodeID))
	}
	return cluster.startDecommission(nodeID)
}

// ForgetNode 移除一个已经没有 slot、也没有副本的节点。
func (cluster *Cluster) ForgetNode(nodeID string) error {
	if cluster.raftNode == nil {
		return errors.New("cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		return cluster.forwardToLeader(utils.ToCmdLine(opsForgetCommand, nodeID))
	}
	return cluster.startForget(nodeID)
}

func (cluster *Cluster) startDecommission(nodeID string) error {
	if nodeID == cluster.SelfID() {
		return errors.New("cannot decommission the current node")
	}
	if atomic.LoadInt32(&cluster.draining) == 1 {
		return errors.New("another manual cluster operation is in progress")
	}

	var (
		slots   []uint32
		masters []string
		check   error
	)
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		if len(fsm.Migratings) > 0 {
			check = errors.New("migration in progress, retry later")
			return
		}
		slots = append([]uint32(nil), fsm.Node2Slot[nodeID]...)
		for id := range fsm.MasterSlaves {
			if id != nodeID {
				masters = append(masters, id)
			}
		}
		if ms, ok := fsm.MasterSlaves[nodeID]; ok && len(ms.Slaves) > 0 {
			check = errors.New("node still has replicas; decommission replicas first")
			return
		}
		_, isMaster := fsm.MasterSlaves[nodeID]
		_, isSlave := fsm.SlaveMasters[nodeID]
		if !isMaster && !isSlave {
			check = errors.New("unknown node")
			return
		}
		if len(slots) > 0 && len(masters) == 0 {
			check = errors.New("no other master available to receive slots")
		}
	})
	if check != nil {
		return check
	}
	sort.Strings(masters)

	if !atomic.CompareAndSwapInt32(&cluster.draining, 0, 1) {
		return errors.New("another manual cluster operation is in progress")
	}
	go cluster.runDecommission(nodeID, slots, masters)
	return nil
}

// runDecommission 在后台串行迁移 slot，全部完成后再移除节点元数据。
func (cluster *Cluster) runDecommission(nodeID string, slots []uint32, masters []string) {
	defer atomic.StoreInt32(&cluster.draining, 0)
	logger.Infof("decommission %s started, %d slots, %d target masters", nodeID, len(slots), len(masters))

	for i := 0; i*maxSlotsPerMigration < len(slots); i++ {
		end := (i + 1) * maxSlotsPerMigration
		if end > len(slots) {
			end = len(slots)
		}
		target := masters[i%len(masters)]
		task := &raft.MigratingTask{
			ID:         utils.RandString(20),
			SrcNode:    nodeID,
			TargetNode: target,
			Slots:      append([]uint32(nil), slots[i*maxSlotsPerMigration:end]...),
		}
		if err := cluster.triggerMigrationTask(task); err != nil {
			logger.Errorf("decommission %s: trigger migration %s failed: %v", nodeID, task.ID, err)
			return
		}
		if err := cluster.waitMigrationFinished(task.ID, 60*time.Second); err != nil {
			logger.Errorf("decommission %s: migration %s failed: %v", nodeID, task.ID, err)
			return
		}
		logger.Infof("decommission %s: migration %s finished (%d slots)", nodeID, task.ID, len(task.Slots))
	}

	if _, err := cluster.raftNode.Propose(&raft.LogEntry{
		Event:     raft.EventLeave,
		LeaveTask: &raft.LeaveTask{NodeId: nodeID},
	}); err != nil {
		logger.Errorf("decommission %s: propose leave failed: %v", nodeID, err)
		return
	}
	if err := cluster.raftNode.HandleEvict(nodeID); err != nil {
		logger.Errorf("decommission %s: remove raft member failed: %v", nodeID, err)
	}
	logger.Infof("decommission %s finished", nodeID)
}

func (cluster *Cluster) startForget(nodeID string) error {
	if nodeID == cluster.SelfID() {
		return errors.New("cannot forget the current node")
	}
	if atomic.LoadInt32(&cluster.draining) == 1 {
		return errors.New("another manual cluster operation is in progress")
	}

	var check error
	cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
		hasSlots := len(fsm.Node2Slot[nodeID]) > 0
		_, isMaster := fsm.MasterSlaves[nodeID]
		_, isSlave := fsm.SlaveMasters[nodeID]
		if !isMaster && !isSlave {
			check = errors.New("unknown node")
			return
		}
		if hasSlots {
			check = errors.New("node still owns slots; use CLUSTER DECOMMISSION")
			return
		}
		if ms, ok := fsm.MasterSlaves[nodeID]; ok && len(ms.Slaves) > 0 {
			check = errors.New("node still has replicas; decommission replicas first")
			return
		}
		if len(fsm.Migratings) > 0 {
			check = errors.New("migration in progress, retry later")
		}
	})
	if check != nil {
		return check
	}
	if cluster.raftNode.NumServers() <= 1 {
		return errors.New("refusing to forget the last raft member")
	}

	if _, err := cluster.raftNode.Propose(&raft.LogEntry{
		Event:     raft.EventLeave,
		LeaveTask: &raft.LeaveTask{NodeId: nodeID},
	}); err != nil {
		return err
	}
	if err := cluster.raftNode.HandleEvict(nodeID); err != nil {
		return err
	}
	return nil
}

func (cluster *Cluster) waitMigrationFinished(taskID string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cluster.raftNode.FSM.GetMigratingTask(taskID) == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("migration %s timeout", taskID)
}

// ---------- 内部命令处理（leader-only，非 leader 转发） ----------

func execOpsRebalance(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 1 {
		return protocol.MakeArgNumErrReply(opsRebalanceCommand)
	}
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("ERR cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		if err := cluster.forwardToLeader(cmdLine); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		return protocol.MakeOkReply()
	}
	if atomic.LoadInt32(&cluster.draining) == 1 {
		return protocol.MakeErrReply("ERR another manual cluster operation is in progress")
	}
	cluster.doRebalance()
	return protocol.MakeOkReply()
}

func execOpsDecommission(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(opsDecommissionCommand)
	}
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("ERR cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		if err := cluster.forwardToLeader(cmdLine); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		return protocol.MakeOkReply()
	}
	if err := cluster.startDecommission(string(cmdLine[1])); err != nil {
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	return protocol.MakeOkReply()
}

func execOpsForget(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(opsForgetCommand)
	}
	if cluster.raftNode == nil {
		return protocol.MakeErrReply("ERR cluster is not enabled")
	}
	if !cluster.isRaftLeader() {
		if err := cluster.forwardToLeader(cmdLine); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		return protocol.MakeOkReply()
	}
	if err := cluster.startForget(string(cmdLine[1])); err != nil {
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	return protocol.MakeOkReply()
}
