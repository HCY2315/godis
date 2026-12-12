/*
 * 集群 slot 迁移（rebalance）的具体执行。
 * 阶段定位：集群的运维/迁移阶段。把某些 slot 从源节点搬到目标节点：
 *   源节点导出数据 -> 目标节点导入 -> 迁移期间的写命令（脏键）补发 -> 路由切换。
 * 迁移由 raft 的迁移事件驱动，流程见 node_manager.go 顶部注释。
 */
package core

import (
	"fmt"
	"sync"
	"time"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/datastruct/set"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

const exportCommand = "cluster.migration.export"
const migrationDoneCommand = "cluster.migration.done"
const startMigrationCommand = "cluster.migration.start"

func init() {
	RegisterCmd(exportCommand, execExport)
	RegisterCmd(migrationDoneCommand, execFinishExport)
	RegisterCmd(startMigrationCommand, execStartMigration)
}

// slotsManager 负责管理当前 node 上的 slot
type slotsManager struct {
	mu    *sync.RWMutex
	slots map[uint32]*slotStatus // 记录当前node上的 slot
	// importingTask 表示「本节点正在作为目标导入」的任务；导入结束后必须清空，
	// 否则该节点以后永远无法再接收迁移（原实现从不清理，是个真实 bug）。
	importingTask *raft.MigratingTask
	// exportingTask 表示「本节点正在作为源导出」的任务。导出与导入是两回事，
	// 必须用独立字段，否则导出会错误地占用 importingTask 并把节点卡死。
	exportingTask *raft.MigratingTask
	// importReady 记录「目标节点已完成某个 slot 的全量+脏数据导入」。
	// 只有 ready 之后才允许执行 ASKING 过来的命令，否则可能读到旧值。
	importReady map[uint32]bool
}

const (
	slotStateHosting = iota
	slotStateImporting
	slotStateExporting
	// slotStateAsking：源节点已完成脏数据补传，进入「所有请求都 ASK 到目标」的阶段。
	// 此阶段源节点不再读写该 slot，避免与目标节点的 ASK 写入产生双写。
	slotStateAsking
)

type slotStatus struct {
	mu    *sync.RWMutex
	state int
	keys  *set.Set // 记录当前 slot 上的 key
	// routeMu 是「迁移切换屏障」：
	//   - 命令路径执行前持读锁；
	//   - 迁移进入 ASK 阶段时持写锁，等待在途命令结束、补传脏数据后再切换。
	// 这样保证切换后不会再有一条写命令落到旧节点。
	routeMu sync.RWMutex

	// askTarget：进入 slotStateAsking 后，客户端应被重定向到的目标节点。
	askTarget string

	exportSnapshot *set.Set // 开始传输时拷贝 slot 中的 key, 避免并发
	dirtyKeys      *set.Set // 传输开始后被修改的key, 在传输结束阶段需要重传一遍
}

func newSlotsManager() *slotsManager {
	return &slotsManager{
		mu:          &sync.RWMutex{},
		slots:       map[uint32]*slotStatus{},
		importReady: map[uint32]bool{},
	}
}

func (ssm *slotsManager) getSlot(index uint32) *slotStatus {
	ssm.mu.RLock()
	slot := ssm.slots[index]
	ssm.mu.RUnlock()
	if slot != nil {
		return slot
	}
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	// check-lock-check
	slot = ssm.slots[index]
	if slot != nil {
		return slot
	}
	slot = &slotStatus{
		state: slotStateHosting,
		keys:  set.Make(),
		mu:    &sync.RWMutex{},
	}
	ssm.slots[index] = slot
	return slot
}

func (sm *slotStatus) startExporting() protocol.ErrorReply {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.state != slotStateHosting {
		return protocol.MakeErrReply("slot host is not hosting")
	}
	sm.state = slotStateExporting
	sm.dirtyKeys = set.Make()
	sm.exportSnapshot = sm.keys.ShallowCopy()
	return nil
}

func (sm *slotStatus) finishExportingWithinLock() {
	sm.state = slotStateHosting
	sm.askTarget = ""
	sm.dirtyKeys = nil
	sm.exportSnapshot = nil
}

// startAskingWithinLock：源节点脏数据已补传完成，切换到 ASK 阶段。
func (sm *slotStatus) startAskingWithinLock(target string) {
	sm.state = slotStateAsking
	sm.askTarget = target
	sm.dirtyKeys = nil
	sm.exportSnapshot = nil
}

// askingTarget 返回 ASK 阶段的目标节点；不在 ASK 阶段则返回 false。
func (sm *slotStatus) askingTarget() (string, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if sm.state != slotStateAsking || sm.askTarget == "" {
		return "", false
	}
	return sm.askTarget, true
}

func (ssm *slotsManager) askingTarget(slot uint32) (string, bool) {
	ssm.mu.RLock()
	sm := ssm.slots[slot]
	ssm.mu.RUnlock()
	if sm == nil {
		return "", false
	}
	return sm.askingTarget()
}

// initImportReady：开始一个新导入任务时，先把所有 slot 标记为未就绪。
func (ssm *slotsManager) initImportReady(task *raft.MigratingTask) {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	for _, slot := range task.Slots {
		ssm.importReady[slot] = false
	}
}

// markImportReady：目标节点收到全量 + 脏数据后的 OK，标记 slot 可以接受 ASKING 命令。
func (ssm *slotsManager) markImportReady(task *raft.MigratingTask) {
	ssm.mu.Lock()
	defer ssm.mu.Unlock()
	if ssm.importingTask != task {
		return
	}
	for _, slot := range task.Slots {
		ssm.importReady[slot] = true
	}
}

func (ssm *slotsManager) isImportReady(slot uint32) bool {
	ssm.mu.RLock()
	defer ssm.mu.RUnlock()
	return ssm.importReady[slot]
}

func (ssm *slotsManager) isImportingSlot(slot uint32) bool {
	ssm.mu.RLock()
	defer ssm.mu.RUnlock()
	if ssm.importingTask == nil {
		return false
	}
	for _, s := range ssm.importingTask.Slots {
		if s == slot {
			return true
		}
	}
	return false
}

func (cluster *Cluster) dropSlot(index uint32) {
	cluster.slotsManager.mu.RLock()
	slot := cluster.slotsManager.slots[index]
	cluster.slotsManager.mu.RUnlock()
	if slot == nil {
		return
	}
	// 不能在持有 slot.mu 的情况下执行 DEL：
	// DEL 会触发 injectDeleteCallback，而回调也要拿同一把 slot.mu，
	// 形成自死锁（迁移完成、slot 里还有数据时必现）。
	// 这里先拷贝 key 列表，再在锁外删除。
	slot.mu.RLock()
	keys := make([]string, 0, slot.keys.Len())
	slot.keys.ForEach(func(key string) bool {
		keys = append(keys, key)
		return true
	})
	slot.mu.RUnlock()

	c := connection.NewFakeConn()
	for _, key := range keys {
		cluster.LocalExec(c, utils.ToCmdLine("del", key))
	}

	cluster.slotsManager.mu.Lock()
	delete(cluster.slotsManager.slots, index)
	cluster.slotsManager.mu.Unlock()
}

func (cluster *Cluster) injectInsertCallback() {
	cb := func(dbIndex int, key string, entity *database.DataEntity) {
		slotIndex := cluster.GetSlot(key)
		slotManager := cluster.slotsManager.getSlot(slotIndex)
		slotManager.mu.Lock()
		defer slotManager.mu.Unlock()
		slotManager.keys.Add(key)
		if slotManager.state == slotStateExporting {
			slotManager.dirtyKeys.Add(key)
		}
	}
	cluster.db.SetKeyInsertedCallback(cb)
}

func (cluster *Cluster) injectDeleteCallback() {
	cb := func(dbIndex int, key string, entity *database.DataEntity) {
		slotIndex := cluster.GetSlot(key)
		slotManager := cluster.slotsManager.getSlot(slotIndex)
		slotManager.mu.Lock()
		defer slotManager.mu.Unlock()
		slotManager.keys.Remove(key)
		if slotManager.state == slotStateExporting {
			// 可能数据迁移后再进行了一次 delete, 所以这也是一个 dirty key
			slotManager.dirtyKeys.Add(key)
		}
	}
	cluster.db.SetKeyDeletedCallback(cb)
}

func (cluster *Cluster) dumpDataThroughConnection(c redis.Connection, keyset *set.Set) {
	keyset.ForEach(func(key string) bool {
		entity, ok := cluster.db.GetEntity(0, key)
		if ok {
			ret := aof.EntityToCmd(key, entity)
			// todo: handle error and close connection
			_, _ = c.Write(ret.ToBytes())
			expire := cluster.db.GetExpiration(0, key)
			if expire != nil {
				ret = aof.MakeExpireCmd(key, *expire)
				_, _ = c.Write(ret.ToBytes())
			}
		}
		return true
	})
}

// execExport dump slots data to caller
// command line: cluster.export taskId
func execExport(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(exportCommand)
	}

	var task *raft.MigratingTask
	taskId := string(cmdLine[1])
	for i := 0; i < 50; i++ {
		task = cluster.raftNode.FSM.GetMigratingTask(taskId)
		if task == nil {
			time.Sleep(time.Millisecond * 100)
		}
	}
	if task == nil {
		return protocol.MakeErrReply("ERR get migrating task timeout")
	}
	cluster.slotsManager.mu.Lock()
	if cluster.slotsManager.exportingTask != nil {
		cluster.slotsManager.mu.Unlock()
		return protocol.MakeErrReply("ERR another migrating task in progress")
	}
	cluster.slotsManager.exportingTask = task
	cluster.slotsManager.mu.Unlock()
	// 导出阶段结束（无论成功失败）都要释放标记，否则本节点再也无法导出。
	defer func() {
		cluster.slotsManager.mu.Lock()
		if cluster.slotsManager.exportingTask == task {
			cluster.slotsManager.exportingTask = nil
		}
		cluster.slotsManager.mu.Unlock()
	}()

	for _, slotId := range task.Slots {
		slotManager := cluster.slotsManager.getSlot(slotId)
		errReply := slotManager.startExporting()
		if errReply != nil {
			return errReply
		}
		cluster.dumpDataThroughConnection(c, slotManager.exportSnapshot)
		logger.Info("finish dump slot ", slotId)
		// send a ok reply to tell requesting node dump finished
	}
	c.Write(protocol.MakeOkReply().ToBytes())
	return &protocol.NoReply{}
}

// execFinishExport
// command line: migrationDoneCommand taskId
// firstly dump dirty data from connection `c`, then returns an OK response
func execFinishExport(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(exportCommand)
	}
	// get MigratingTask from raft
	var task *raft.MigratingTask
	taskId := string(cmdLine[1])
	logger.Info("finishing migration task: " + taskId)
	for i := 0; i < 50; i++ {
		task = cluster.raftNode.FSM.GetMigratingTask(taskId)
		if task == nil {
			time.Sleep(time.Millisecond * 100)
		}
	}
	if task == nil {
		return protocol.MakeErrReply("ERR get migrating task timeout")
	}
	logger.Infof("finishing migration task %s, got task info", taskId)

	// 屏障 + 脏数据补传 + 进入 ASK 阶段。
	//
	// 锁顺序必须是 routeMu -> slot.mu（命令路径也是先 routeMu.RLock 再读 slot 状态），
	// 否则会与命令路径形成 ABBA 死锁。
	var lockedSlots []uint32
	defer func() {
		for i := len(lockedSlots) - 1; i >= 0; i-- {
			slotId := lockedSlots[i]
			slotManager := cluster.slotsManager.getSlot(slotId)
			// 先释放 slot.mu，再释放 routeMu（与加锁顺序相反）。
			slotManager.mu.Unlock()
			slotManager.routeMu.Unlock()
		}
	}()
	for _, slotId := range task.Slots {
		slotManager := cluster.slotsManager.getSlot(slotId)
		slotManager.routeMu.Lock()
		slotManager.mu.Lock()
		lockedSlots = append(lockedSlots, slotId)
		cluster.dumpDataThroughConnection(c, slotManager.dirtyKeys)
		// 脏数据已补传，切换为 ASK 阶段：此后源节点不再读写该 slot，
		// 所有请求（直连模式）都会被 ASK 到目标节点。
		slotManager.startAskingWithinLock(task.TargetNode)
	}
	logger.Infof("finishing migration task %s, dirty keys transported, entering ASK state", taskId)

	// propose migrate finish
	leaderConn, err := cluster.BorrowLeaderClient()
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	defer cluster.connections.ReturnPeerClient(leaderConn)
	reply := leaderConn.Send(utils.ToCmdLine(migrationChangeRouteCommand, taskId))
	routeChanged := false
	switch reply := reply.(type) {
	case *protocol.StatusReply, *protocol.OkReply:
		routeChanged = true
	case *protocol.StandardErrReply:
		logger.Infof("migration done command failed: %v", reply.Error())
	default:
		logger.Infof("finish migration request unknown response %s", string(reply.ToBytes()))
	}
	if !routeChanged {
		// 路由没有切换成功：绝不能 drop 源节点数据，否则会直接丢数据。
		// 保持 ASK 阶段（目标已有全量数据），等待后续重试/人工介入。
		logger.Errorf("finish migration task %s failed: route change unsuccessful, source data kept", taskId)
		return protocol.MakeErrReply("ERR change route failed")
	}
	logger.Infof("finishing migration task %s, route changed", taskId)

	// clean migrated slots
	go func() {
		defer func() {
			if e := recover(); e != nil {
				logger.Errorf("panic %v", e)
			}
		}()
		for _, index := range task.Slots {
			cluster.dropSlot(index)
		}
	}()
	c.Write(protocol.MakeOkReply().ToBytes())
	return &protocol.NoReply{}
}

// execStartMigration receives startMigrationCommand from leader and start migration job at background
// command line: startMigrationCommand taskId
func execStartMigration(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(startMigrationCommand)
	}
	taskId := string(cmdLine[1])

	var task *raft.MigratingTask
	for i := 0; i < 50; i++ {
		task = cluster.raftNode.FSM.GetMigratingTask(taskId)
		if task == nil {
			time.Sleep(time.Millisecond * 100)
		}
	}
	if task == nil {
		return protocol.MakeErrReply("ERR get migrating task timeout")
	}

	cluster.slotsManager.mu.Lock()
	if cluster.slotsManager.importingTask != nil {
		cluster.slotsManager.mu.Unlock()
		return protocol.MakeErrReply("ERR another migrating task in progress")
	}
	cluster.slotsManager.importingTask = task
	cluster.slotsManager.mu.Unlock()
	cluster.slotsManager.initImportReady(task)
	logger.Infof("received importing task %s,  %d slots to import", task.ID, len(task.Slots))
	go func() {
		defer func() {
			// 导入结束（成功或失败）后释放 importingTask，
			// 否则该节点之后无法再接收新的迁移任务。
			cluster.slotsManager.mu.Lock()
			if cluster.slotsManager.importingTask == task {
				cluster.slotsManager.importingTask = nil
			}
			cluster.slotsManager.mu.Unlock()

			if e := recover(); e != nil {
				logger.Errorf("panic: %v", e)
			}
		}()
		cluster.doImports(task)
	}()
	return protocol.MakeOkReply()
}

func (cluster *Cluster) doImports(task *raft.MigratingTask) error {
	/// STEP1: export
	cmdLine := utils.ToCmdLine(exportCommand, task.ID)
	stream, err := cluster.connections.NewStream(task.SrcNode, cmdLine)
	if err != nil {
		return err
	}
	defer stream.Close()

	fakeConn := connection.NewFakeConn()

	// todo: import 状态的 slots 只接受 srcNode 的写入
recvLoop:
	for proto := range stream.Stream() {
		if proto.Err != nil {
			return fmt.Errorf("export error: %v", err)
		}
		switch reply := proto.Data.(type) {
		case *protocol.MultiBulkReply:
			_ = cluster.db.Exec(fakeConn, reply.Args)
		case *protocol.StatusReply, *protocol.OkReply:
			if protocol.IsOKReply(reply) {
				logger.Info("importing task received OK reply, phase 1 done")
				break recvLoop
			} else {
				msg := fmt.Sprintf("migrate error: %s", string(reply.ToBytes()))
				logger.Errorf(msg)
				return protocol.MakeErrReply(msg)
			}
		case protocol.ErrorReply:
			// todo: return slot to former host node
			msg := fmt.Sprintf("migrate error: %s", reply.Error())
			logger.Errorf(msg)
			return protocol.MakeErrReply(msg)
		}
	}

	///STEP3: 通知 srcNode 进入结束流程
	stream2, err := cluster.connections.NewStream(task.SrcNode, utils.ToCmdLine(migrationDoneCommand, task.ID))
	if err != nil {
		return err
	}
	defer stream2.Close()
	// receive dirty datas
recvLoop2:
	for proto := range stream2.Stream() {
		if proto.Err != nil {
			return fmt.Errorf("export error: %v", err)
		}
		switch reply := proto.Data.(type) {
		case *protocol.MultiBulkReply:
			_ = cluster.db.Exec(fakeConn, reply.Args)
		case *protocol.StatusReply, *protocol.OkReply:
			if protocol.IsOKReply(reply) {
				logger.Info("importing task received OK reply, phase 2 done")
				break recvLoop2
			} else {
				msg := fmt.Sprintf("migrate error: %s", string(reply.ToBytes()))
				logger.Errorf(msg)
				return protocol.MakeErrReply(msg)
			}
		case protocol.ErrorReply:
			// todo: return slot to former host node
			msg := fmt.Sprintf("migrate error: %s", reply.Error())
			logger.Errorf(msg)
			return protocol.MakeErrReply(msg)
		}
	}

	// 脏数据已全部应用：标记 slot ready，允许接受 ASKING 过来的命令。
	cluster.slotsManager.markImportReady(task)
	return nil
}
