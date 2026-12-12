// fsm_utils.go：状态机(FSM)的查询工具方法（供路由查询 slot 归属、节点信息等）。
package raft

import (
	"errors"
	"sort"
)

// PickNode —— 用途：返回负责某 slot 的节点（忽略迁移中的临时状态）。
func (fsm *FSM) PickNode(slot uint32) string {
	fsm.mu.RLock()
	defer fsm.mu.RUnlock()
	return fsm.Slot2Node[slot]
}

// WithReadLock allow invoker do something complicated with read lock
func (fsm *FSM) WithReadLock(fn func(fsm *FSM)) {
	fsm.mu.RLock()
	defer fsm.mu.RUnlock()
	fn(fsm)
}

func (fsm *FSM) GetMigratingTask(taskId string) *MigratingTask {
	fsm.mu.RLock()
	defer fsm.mu.RUnlock()
	return fsm.Migratings[taskId]
}

func (fsm *FSM) addSlots(nodeID string, slots []uint32) {
	for _, slotId := range slots {
		/// update node2Slot
		index := sort.Search(len(fsm.Node2Slot[nodeID]), func(i int) bool {
			return fsm.Node2Slot[nodeID][i] >= slotId
		})
		if !(index < len(fsm.Node2Slot[nodeID]) && fsm.Node2Slot[nodeID][index] == slotId) {
			// not found in node's slots, insert
			fsm.Node2Slot[nodeID] = append(fsm.Node2Slot[nodeID][:index],
				append([]uint32{slotId}, fsm.Node2Slot[nodeID][index:]...)...)
		}
		/// update slot2Node
		fsm.Slot2Node[slotId] = nodeID
	}
}

func (fsm *FSM) removeSlots(nodeID string, slots []uint32) {
	for _, slotId := range slots {
		/// update node2slot
		index := sort.Search(len(fsm.Node2Slot[nodeID]), func(i int) bool { return fsm.Node2Slot[nodeID][i] >= slotId })
		// found slot remove
		for index < len(fsm.Node2Slot[nodeID]) && fsm.Node2Slot[nodeID][index] == slotId {
			fsm.Node2Slot[nodeID] = append(fsm.Node2Slot[nodeID][:index], fsm.Node2Slot[nodeID][index+1:]...)
		}
		// update slot2node
		if fsm.Slot2Node[slotId] == nodeID {
			delete(fsm.Slot2Node, slotId)
		}
	}
}

func (fsm *FSM) failover(oldMasterId, newMasterId string) {
	oldSlaves := fsm.MasterSlaves[oldMasterId].Slaves
	newSlaves := make([]string, 0, len(oldSlaves))
	// change other slaves
	for _, slave := range oldSlaves {
		if slave != newMasterId {
			fsm.SlaveMasters[slave] = newMasterId
			newSlaves = append(newSlaves, slave)
		}
	}
	// change old master
	delete(fsm.MasterSlaves, oldMasterId)
	fsm.SlaveMasters[oldMasterId] = newMasterId
	newSlaves = append(newSlaves, oldMasterId)

	// change new master
	delete(fsm.SlaveMasters, newMasterId)
	fsm.MasterSlaves[newMasterId] = &MasterSlave{
		MasterId: newMasterId,
		Slaves:   newSlaves,
	}
}

// GetMaster returns the master's redis service addres
// Returns empty string ("") if id points to a master node
func (fsm *FSM) GetMaster(id string) string {
	master := ""
	fsm.WithReadLock(func(fsm *FSM) {
		master = fsm.SlaveMasters[id]
	})
	return master
}

func (fsm *FSM) addNode(id, masterId string) error {
	if masterId == "" {
		fsm.MasterSlaves[id] = &MasterSlave{
			MasterId: id,
		}
	} else {
		master := fsm.MasterSlaves[masterId]
		if master == nil {
			return errors.New("master not found")
		}
		exists := false
		for _, slave := range master.Slaves {
			if slave == id {
				exists = true
				break
			}
		}
		if !exists {
			master.Slaves = append(master.Slaves, id)
		}
		fsm.SlaveMasters[id] = masterId
	}
	return nil
}

// ---------- TCC 决定的查询工具 ----------

// GetTccDecision 返回指定事务的决定；不存在返回 nil。
func (fsm *FSM) GetTccDecision(txID string) *TccDecision {
	fsm.mu.RLock()
	defer fsm.mu.RUnlock()
	return fsm.TccDecisions[txID]
}

// ListTccDecisions 返回当前所有未完成的事务决定（快照副本）。
// 供 raft leader 的恢复协程遍历重试，避免持锁做网络 IO。
func (fsm *FSM) ListTccDecisions() []*TccDecision {
	fsm.mu.RLock()
	defer fsm.mu.RUnlock()
	out := make([]*TccDecision, 0, len(fsm.TccDecisions))
	for _, d := range fsm.TccDecisions {
		out = append(out, d)
	}
	return out
}

// removeNode 从 FSM 中彻底移除一个节点。
// 前提：该节点已经没有 slot、也没有副本（由集群运维命令保证）。
func (fsm *FSM) removeNode(id string) {
	delete(fsm.Node2Slot, id)
	for slot, owner := range fsm.Slot2Node {
		if owner == id {
			delete(fsm.Slot2Node, slot)
		}
	}
	if ms, ok := fsm.MasterSlaves[id]; ok {
		for _, slave := range ms.Slaves {
			delete(fsm.SlaveMasters, slave)
		}
		delete(fsm.MasterSlaves, id)
	}
	if masterID, ok := fsm.SlaveMasters[id]; ok {
		if ms := fsm.MasterSlaves[masterID]; ms != nil {
			slaves := ms.Slaves[:0]
			for _, slave := range ms.Slaves {
				if slave != id {
					slaves = append(slaves, slave)
				}
			}
			ms.Slaves = slaves
		}
		delete(fsm.SlaveMasters, id)
	}
	// 清理指向该节点的迁移/故障转移任务，避免悬挂。
	for taskID, task := range fsm.Migratings {
		if task.SrcNode == id || task.TargetNode == id {
			delete(fsm.Migratings, taskID)
		}
	}
}
