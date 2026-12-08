/*
 * 集群副本管理与故障转移（场景：某个主节点下线，把它的副本提升为新主）。
 * 阶段定位：集群的“高可用阶段”。主从节点都加入 raft 组，failover 不改变 raft 成员，
 * 只通过 raft 提议事件来切换路由。下方英文注释是完整的 failover 流程。
 */
package core

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

/*
1. The master and slave are both added to the raft group, and failover does not involve changes of raft members.
2. Timer job `doFailoverCheck` finds timeout masters, then calls `triggerFailover`
3. Raft leader sends `slaveof no one` to new master
4. Raft proposes `EventFinishFailover` to change route.
Other slaves and old master will get this message from raft, and become slave of new master.(see cluster.registerOnFailover)
*/

const heartbeatCommand = "cluster.heartbeat"

// replicationOffsetCommand 是集群内部命令：查询某个节点当前的复制进度。
// 借鉴 Redis 的 INFO replication 中的 master_repl_offset / slave_repl_offset，
// 供故障转移选主时比较各候选从节点的数据新鲜度。
const replicationOffsetCommand = "cluster.reploffset"

func init() {
	RegisterCmd(heartbeatCommand, execHeartbeat)
	RegisterCmd(replicationOffsetCommand, execReplicationOffset)
}

// execReplicationOffset 返回本节点的复制进度（int64）。
// 主节点返回 backlog 写入偏移，从节点返回已应用的同步偏移，未初始化返回 -1。
func execReplicationOffset(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	offset := int64(-1)
	if server, ok := cluster.db.(*database.Server); ok {
		offset = server.ReplicationOffset()
	}
	return protocol.MakeIntReply(offset)
}

const (
	statusNormal  = iota
	statusFailing // failover in progress
)

type replicaManager struct {
	mu               sync.RWMutex
	masterHeartbeats map[string]time.Time // id -> lastHeartbeatTime
}

func newReplicaManager() *replicaManager {
	return &replicaManager{
		masterHeartbeats: make(map[string]time.Time),
	}
}

// execHeartbeat receives heartbeat from follower as raft leader
// cmdLine: cluster.heartbeat nodeId
func execHeartbeat(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(heartbeatCommand)
	}
	id := string(cmdLine[1])
	cluster.replicaManager.mu.Lock()
	cluster.replicaManager.masterHeartbeats[id] = time.Now()
	cluster.replicaManager.mu.Unlock()

	return protocol.MakeOkReply()
}

func (cluster *Cluster) sendHearbeat() {
	// 尚未选出 leader（选举期间）时跳过，避免 "dial tcp: missing address"
	if cluster.raftNode.GetLeaderRedisAddress() == "" {
		return
	}
	leaderConn, err := cluster.BorrowLeaderClient()
	if err != nil {
		logger.Error(err)
		return
	}
	defer cluster.connections.ReturnPeerClient(leaderConn)
	reply := leaderConn.Send(utils.ToCmdLine(heartbeatCommand, cluster.SelfID()))
	if err := protocol.Try2ErrorReply(reply); err != nil {
		logger.Error(err)
		return
	}
	// 心跳成功：刷新「最近联系 leader 时间」，写屏障据此判断是否失联
	atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().UnixNano())
}

const followerTimeout = 10 * time.Second

func (cluster *Cluster) doFailoverCheck() {
	// 先确保所有已知节点都在心跳表里（新 leader 刚上任时表可能是空的），
	// 否则会漏掉「leader 自己就是主节点」这类宕机场景。
	cluster.seedHeartbeats()

	// find timeout masters
	var timeoutMasters []*raft.MasterSlave
	ddl := time.Now().Add(-followerTimeout)
	// 注意：这里会修改 map（补记新节点的心跳时间），所以必须用写锁 Lock，
	// 不能用 RLock——RWMutex 的读锁不保证写安全。
	cluster.replicaManager.mu.Lock()
	for masterId, lastTime := range cluster.replicaManager.masterHeartbeats {
		if lastTime.IsZero() {
			// 新加入的节点还没有心跳记录：先补记当前时间并跳过本轮，
			// 避免刚加入就被误判为超时。
			// （原实现用 lastTime.Second()==0 判断，那是「秒数恰好为 0」，
			//   每分钟会误触发一次，属于逻辑错误。）
			cluster.replicaManager.masterHeartbeats[masterId] = time.Now()
			continue
		}
		if lastTime.Before(ddl) {
			slaves := cluster.raftNode.GetSlaves(masterId)
			if slaves != nil && len(slaves.Slaves) > 0 {
				timeoutMasters = append(timeoutMasters, slaves)
			}
		}
	}
	cluster.replicaManager.mu.Unlock()

	// trigger failover
	for _, failed := range timeoutMasters {
		if err := cluster.triggerFailover(failed); err != nil {
			logger.Errorf("trigger failover for %s failed: %v", failed.MasterId, err)
		}
	}
}

// seedHeartbeats 确保「所有已知节点 + 自己」都出现在心跳表中。
//
// 背景：原实现只记录「收到过心跳的节点」，而 raft leader 自身从不发心跳，
// 因此当 leader 同时是某个 slot 的主节点时，它宕机后新 leader 的心跳表里
// 根本没有它，doFailoverCheck 永远不会触发 —— 这是一个真实的高可用缺口。
//
// 这里在每轮检查开始时，用 FSM 里的主从关系把所有节点补进表（首次补入记为当前时间，
// 作为宽限期）；之后靠真实心跳刷新。leader 自己由 clusterCron 每轮刷新。
func (cluster *Cluster) seedHeartbeats() {
	now := time.Now()
	cluster.replicaManager.mu.Lock()
	defer cluster.replicaManager.mu.Unlock()

	if cluster.raftNode != nil {
		cluster.raftNode.FSM.WithReadLock(func(fsm *raft.FSM) {
			for masterId := range fsm.MasterSlaves {
				if _, ok := cluster.replicaManager.masterHeartbeats[masterId]; !ok {
					cluster.replicaManager.masterHeartbeats[masterId] = now
				}
			}
			for slaveId := range fsm.SlaveMasters {
				if _, ok := cluster.replicaManager.masterHeartbeats[slaveId]; !ok {
					cluster.replicaManager.masterHeartbeats[slaveId] = now
				}
			}
		})
	}
	self := cluster.SelfID()
	if _, ok := cluster.replicaManager.masterHeartbeats[self]; !ok {
		cluster.replicaManager.masterHeartbeats[self] = now
	}
}

func (cluster *Cluster) triggerFailover(failed *raft.MasterSlave) error {
	newMaster := cluster.selectNewMaster(failed)
	if newMaster == "" {
		return fmt.Errorf("no available slave for master %s", failed.MasterId)
	}
	id := utils.RandString(20)
	logger.Infof("start failover id=%s, oldMaster=%s, newMaster=%s", id, failed.MasterId, newMaster)
	// send slave of to new master
	conn, err := cluster.connections.BorrowPeerClient(newMaster)
	if err != nil {
		return err
	}
	defer cluster.connections.ReturnPeerClient(conn)

	reply := conn.Send(utils.ToCmdLine("slaveof", "no", "one"))
	if err := protocol.Try2ErrorReply(reply); err != nil {
		return err
	}

	// new master is ready to receive commands, change route
	_, err = cluster.raftNode.Propose(&raft.LogEntry{
		Event: raft.EventFinishFailover,
		FailoverTask: &raft.FailoverTask{
			ID:          id,
			OldMasterId: failed.MasterId,
			NewMasterId: newMaster,
		},
	})
	if err != nil {
		return err
	}
	logger.Infof("proposed finish failover id=%s, oldMaster=%s, newMaster=%s", id, failed.MasterId, newMaster)
	// other slaves will listen to raft to change master
	return nil
}

// selectNewMaster 从候选从节点中选出「数据最新」的那个作为新主。
//
// 借鉴 Redis Cluster 的 clusterSelectSlaveRank：故障转移时按复制进度给候选从节点排序，
// 优先选择 repl_offset 最大的副本，从而把丢失的数据量降到最小。
// 原实现直接取 Slaves[0]，可能恰好选中最落后的副本，导致丢更多数据。
//
// 返回空串表示没有任何候选可用。
func (cluster *Cluster) selectNewMaster(failed *raft.MasterSlave) string {
	if failed == nil || len(failed.Slaves) == 0 {
		return ""
	}
	best := ""
	bestOffset := int64(-2) // 比 -1（未知）还小，保证第一个有效候选能被选中
	for _, slave := range failed.Slaves {
		offset, err := cluster.getReplOffsetImpl(slave)
		if err != nil {
			// 单个候选查询失败不应阻断整个故障转移，记录后跳过
			logger.Errorf("query replication offset of %s failed: %v", slave, err)
			continue
		}
		if best == "" || offset > bestOffset {
			best = slave
			bestOffset = offset
		}
	}
	if best == "" {
		// 所有候选都查询失败：退回旧策略，保证故障转移仍能推进（可用性优先）
		logger.Warn(fmt.Sprintf("cannot query any slave offset of %s, fallback to first slave", failed.MasterId))
		return failed.Slaves[0]
	}
	logger.Infof("select new master %s for %s, replOffset=%d", best, failed.MasterId, bestOffset)
	return best
}

// queryReplicationOffset 通过集群内部命令查询指定节点的复制进度。
func (cluster *Cluster) queryReplicationOffset(addr string) (int64, error) {
	conn, err := cluster.connections.BorrowPeerClient(addr)
	if err != nil {
		return -1, err
	}
	defer cluster.connections.ReturnPeerClient(conn)
	reply := conn.Send(utils.ToCmdLine(replicationOffsetCommand))
	if err := protocol.Try2ErrorReply(reply); err != nil {
		return -1, err
	}
	intReply, ok := reply.(*protocol.IntReply)
	if !ok {
		return -1, fmt.Errorf("unexpected reply type %T from %s", reply, addr)
	}
	return intReply.Code, nil
}

func (cluster *Cluster) registerOnFailover() {
	cluster.raftNode.SetOnFailover(func(newMaster string) {
		if newMaster != "" && newMaster != cluster.SelfID() {
			// old master failed and other node become the new master
			// this node may be the old master
			ip, port, err := net.SplitHostPort(newMaster)
			if err != nil {
				logger.Errorf("illegal new master: %s", newMaster)
				return
			}
			c := connection.NewFakeConn()
			ret := cluster.db.Exec(c, utils.ToCmdLine("slaveof", ip, port))
			if err := protocol.Try2ErrorReply(ret); err != nil {
				logger.Errorf("slave of failed: %v", err)
				return
			}
		}
	})
}
