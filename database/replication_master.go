package database

import (
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	stdatomic "sync/atomic"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/sync/atomic"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

/*
 * 主从复制——主节点(master)视角。
 * 阶段定位：复制阶段。master 接收 slave 的 PSYNC 请求，决定“全量同步”还是“增量同步”。
 *
 * 全量同步(Full Resync)：master 生成 RDB 发给 slave，并把生成期间的写命令也补发。
 * 增量同步(Partial Resync/PSYNC2)：slave 断线重连时，只要它记录的 offset 还在
 *   复制积压缓冲(backlog)里，就只补发差量，无需重传 RDB。
 *
 * 命名说明：
 *   slaveClient     —— master 眼里“一个已连接 slave”的状态
 *   replBacklog     —— 命名含义：复制积压缓冲区，环形保存近期写命令流，用于断线续传
 *   masterStatus    —— master 的全部复制状态
 *   replAofListener —— 监听 AOF 写入，把命令同时追加进 backlog 并广播给 slave
 */

// slaveClient 在 master 上的状态机阶段：握手 -> 等待 RDB 生成 -> 发送 RDB -> 在线
const (
	slaveStateHandShake = uint8(iota)
	slaveStateWaitSaveEnd
	slaveStateSendingRDB
	slaveStateOnline
)

// RDB 后台生成状态
const (
	bgSaveIdle = uint8(iota)
	bgSaveRunning
	bgSaveFinish
)

// slave 能力位（PSYNC2 需要双方都支持 EOF 与 psync2）
const (
	slaveCapacityNone = 0
	slaveCapacityEOF  = 1 << iota
	slaveCapacityPsync2
)

// slaveClient —— 命名含义：一个从节点客户端（主节点侧保存的状态）。
type slaveClient struct {
	conn redis.Connection // 与 slave 的连接
	// sendMu 串行化「向该副本写复制流」。
	// AOF 回调与 masterCron 都可能触发 masterSendUpdatesToSlave，
	// 若不加锁，两条 goroutine 可能按相同起点重复发送 backlog，造成副本数据错乱。
	sendMu       sync.Mutex
	state        uint8     // 状态机（见 slaveStateXxx）
	offset       int64     // 从节点最近一次 ACK 确认到的偏移量（真实进度）
	sentOffset   int64     // 主节点已经「发送」到的偏移量（不代表对方已确认）
	lastAckTime  time.Time // 最近一次 REPLCONF ACK 时间（用于心跳/超时）
	announceIp   string    // slave 对外宣告的地址（NAT）
	announcePort int
	capacity     uint8 // 能力位（slaveCapacityXxx）
}

// replBacklog —— 命名含义：replication backlog，复制积压缓冲区。
// 用途：环形保存最近的写命令流，slave 断线重连时据此做增量同步。
type replBacklog struct {
	buf           []byte // 命令流字节缓冲
	beginOffset   int64  // 缓冲区起始偏移
	currentOffset int64  // 当前写入偏移
}

func (backlog *replBacklog) appendBytes(bin []byte) {
	backlog.buf = append(backlog.buf, bin...)
	backlog.currentOffset += int64(len(bin))
}

func (backlog *replBacklog) getSnapshot() ([]byte, int64) {
	return backlog.buf[:], backlog.currentOffset
}

func (backlog *replBacklog) getSnapshotAfter(beginOffset int64) ([]byte, int64) {
	beg := beginOffset - backlog.beginOffset
	return backlog.buf[beg:], backlog.currentOffset
}

func (backlog *replBacklog) isValidOffset(offset int64) bool {
	// offset == currentOffset 表示副本已经完全追上，应允许增量续传（空 backlog）。
	// 原实现用 < 会把刚追平的副本误判为无法增量同步，退化成全量 RDB 重传。
	return offset >= backlog.beginOffset && offset <= backlog.currentOffset
}

// masterStatus —— 命名含义：master 的复制状态总集。
type masterStatus struct {
	mu           sync.RWMutex
	replId       string                            // 复制 ID（每次全量同步会变化）
	backlog      *replBacklog                      // 复制积压缓冲
	slaveMap     map[redis.Connection]*slaveClient // 连接 -> slave 状态
	waitSlaves   map[*slaveClient]struct{}         // 等待 RDB 生成完的 slave
	onlineSlaves map[*slaveClient]struct{}         // 已在线、正在接收命令流的 slave
	bgSaveState  uint8                             // RDB 后台生成状态
	rdbFilename  string                            // 用于复制的临时 RDB 文件名
	aofListener  *replAofListener                  // 把写命令同步到 backlog / slave 的监听器
	rewriting    atomic.Boolean                    // 是否正在重写
	// replSendCh 唤醒独立的复制发送协程（缓冲 1，多次通知合并）。
	// 复制发送绝对不能放在 AOF 写盘协程里：慢副本会把网络写阻塞，
	// 进而卡住 AOF 队列并让整个主节点不可写。
	replSendCh chan struct{}
	// senderOnce 懒启动发送协程：测试里手工构造的 Server 没有走 NewStandaloneServer。
	senderOnce sync.Once
	// fullSyncMu 串行化全量同步的 RDB 生成（只在副本首次/掉队太远时触发）。
	fullSyncMu sync.Mutex
	// fullSyncing > 0 表示正在生成/发送全量 RDB，期间暂停裁剪 backlog，
	// 保证本次快照 offset 之后的命令不会被裁掉。
	fullSyncing int
}

// bgSaveForReplication —— 用途：后台生成 RDB 并发送给等待中的 slave（不阻塞主线程）。
func (server *Server) bgSaveForReplication() {
	go func() {
		defer func() {
			if e := recover(); e != nil {
				logger.Errorf("panic: %v", e)
			}
		}()
		if err := server.saveForReplication(); err != nil {
			logger.Errorf("save for replication error: %v", err)
		}
	}()

}

// saveForReplication does bg-save and send rdb to waiting slaves
func (server *Server) saveForReplication() error {
	// 必须放在工作目录的 tmp 下：AOF 重写会在 config.GetTmpDir() 生成临时文件，
	// 再用 os.Rename 改名为这里的目标文件。如果这里用系统 /tmp（tmpfs），
	// 而数据盘在另一个文件系统，rename 会返回 EXDEV，复制直接失败。
	rdbFile, err := ioutil.TempFile(config.GetTmpDir(), "*.rdb")
	if err != nil {
		return fmt.Errorf("create temp rdb failed: %v", err)
	}
	rdbFilename := rdbFile.Name()
	_ = rdbFile.Close() // 只是占一个临时文件名，GenerateRDBForReplication 会原子 rename 覆盖
	server.masterStatus.mu.Lock()
	server.masterStatus.bgSaveState = bgSaveRunning
	server.masterStatus.rdbFilename = rdbFilename // todo: can reuse config.Properties.RDBFilename?
	aofListener := &replAofListener{
		mdb:     server,
		backlog: server.masterStatus.backlog,
	}
	server.masterStatus.aofListener = aofListener
	server.masterStatus.mu.Unlock()

	err = server.persister.GenerateRDBForReplication(rdbFilename, aofListener, nil)
	if err != nil {
		return err
	}
	aofListener.readyToSend.Set(true)

	// change bgSaveState and get waitSlaves for sending
	waitSlaves := make(map[*slaveClient]struct{})
	server.masterStatus.mu.Lock()
	server.masterStatus.bgSaveState = bgSaveFinish
	for slave := range server.masterStatus.waitSlaves {
		waitSlaves[slave] = struct{}{}
	}
	server.masterStatus.waitSlaves = nil
	server.masterStatus.mu.Unlock()

	// send rdb to waiting slaves
	for slave := range waitSlaves {
		err = server.masterFullReSyncWithSlave(slave)
		if err != nil {
			server.removeSlave(slave)
			logger.Errorf("masterFullReSyncWithSlave error: %v", err)
			continue
		}
	}
	server.notifyReplicationSender()
	return nil
}

func (server *Server) rewriteRDB() error {
	// 必须放在工作目录的 tmp 下：AOF 重写会在 config.GetTmpDir() 生成临时文件，
	// 再用 os.Rename 改名为这里的目标文件。如果这里用系统 /tmp（tmpfs），
	// 而数据盘在另一个文件系统，rename 会返回 EXDEV，复制直接失败。
	rdbFile, err := ioutil.TempFile(config.GetTmpDir(), "*.rdb")
	if err != nil {
		return fmt.Errorf("create temp rdb failed: %v", err)
	}
	rdbFilename := rdbFile.Name()
	_ = rdbFile.Close() // 只用于占临时文件名

	server.masterStatus.mu.RLock()
	oldListener := server.masterStatus.aofListener
	server.masterStatus.mu.RUnlock()

	newBacklog := &replBacklog{}
	aofListener := &replAofListener{
		backlog: newBacklog,
		mdb:     server,
	}
	hook := func() {
		// 调用方（startGenerateRDB）已持有 pausingAof，这里拿 masterStatus.mu
		// 与 writeBatch 的加锁顺序一致。
		server.masterStatus.mu.Lock()
		defer server.masterStatus.mu.Unlock()
		// 关键：backlog 的 offset 必须是「绝对且单调」的。
		// 原实现只设了 beginOffset，currentOffset 从 0 开始，导致：
		//   - 副本 PSYNC 传回的绝对 offset 无法命中 isValidOffset；
		//   - INFO master_repl_offset 归零；
		//   - 每次副本重连都退化成全量同步。
		offset := server.masterStatus.backlog.currentOffset
		newBacklog.beginOffset = offset
		newBacklog.currentOffset = offset
	}
	err = server.persister.GenerateRDBForReplication(rdbFilename, aofListener, hook)
	if err != nil {
		// startGenerateRDB 已经把 aofListener 注册进去了，失败时要清理。
		server.persister.ReplaceListener(aofListener, nil, nil)
		return err
	}
	// 在 pausingAof 临界区内原子替换 listener 与 backlog。
	// 不能先锁 masterStatus.mu 再调 RemoveListener：那会和 writeBatch
	// （pausingAof -> Callback -> masterStatus.mu）形成 ABBA 死锁。
	server.persister.ReplaceListener(oldListener, aofListener, func() {
		server.masterStatus.mu.Lock()
		server.masterStatus.rdbFilename = rdbFilename
		server.masterStatus.backlog = newBacklog
		server.masterStatus.aofListener = aofListener
		aofListener.readyToSend.Set(true)
		server.masterStatus.mu.Unlock()
	})
	server.notifyReplicationSender()
	return nil
}

// masterFullReSyncWithSlave send replication header, rdb file and all backlogs to slave
func (server *Server) masterFullReSyncWithSlave(slave *slaveClient) error {
	server.masterStatus.mu.RLock()
	replId := server.masterStatus.replId
	beginOffset := server.masterStatus.backlog.beginOffset
	rdbFilename := server.masterStatus.rdbFilename
	server.masterStatus.mu.RUnlock()

	setConnWriteDeadline(slave.conn, replFullSyncWriteTimeout)
	defer setConnWriteDeadline(slave.conn, 0)

	// write replication header
	header := "+FULLRESYNC " + replId + " " +
		strconv.FormatInt(beginOffset, 10) + protocol.CRLF
	_, err := slave.conn.Write([]byte(header))
	if err != nil {
		return fmt.Errorf("write replication header to slave failed: %v", err)
	}
	// send rdb
	rdbFile, err := os.Open(rdbFilename)
	if err != nil {
		return fmt.Errorf("open rdb file %s for replication error: %v", rdbFilename, err)
	}
	defer rdbFile.Close()
	server.masterStatus.mu.Lock()
	slave.state = slaveStateSendingRDB
	server.masterStatus.mu.Unlock()
	rdbInfo, err := os.Stat(rdbFilename)
	if err != nil {
		return fmt.Errorf("stat rdb file %s error: %v", rdbFilename, err)
	}
	rdbSize := rdbInfo.Size()
	rdbHeader := "$" + strconv.FormatInt(rdbSize, 10) + protocol.CRLF
	_, err = slave.conn.Write([]byte(rdbHeader))
	if err != nil {
		return fmt.Errorf("write rdb header to slave failed: %v", err)
	}
	_, err = io.Copy(slave.conn, rdbFile)
	if err != nil {
		return fmt.Errorf("write rdb file to slave failed: %v", err)
	}

	// send backlog
	server.masterStatus.mu.RLock()
	backlog, currentOffset := server.masterStatus.backlog.getSnapshot()
	server.masterStatus.mu.RUnlock()
	_, err = slave.conn.Write(backlog)
	if err != nil {
		return fmt.Errorf("full resync write backlog to slave failed: %v", err)
	}
	// 关键：副本在收到 FULLRESYNC/RDB 之前不会发送任何命令，
	// 因此不能指望「处理下一条命令时顺带 Flush」。
	// 不在这里显式 Flush，数据会一直留在带缓冲的输出里，双方互相等待（死锁）。
	if f, ok := slave.conn.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			return fmt.Errorf("flush full resync payload to slave failed: %v", err)
		}
	}

	// set slave as online
	server.setSlaveOnline(slave, currentOffset)
	return nil
}

var cannotPartialSync = errors.New("cannot do partial sync")

func (server *Server) masterTryPartialSyncWithSlave(slave *slaveClient, replId string, slaveOffset int64) error {
	server.masterStatus.mu.RLock()
	if replId != server.masterStatus.replId {
		server.masterStatus.mu.RUnlock()
		return cannotPartialSync
	}
	if !server.masterStatus.backlog.isValidOffset(slaveOffset) {
		server.masterStatus.mu.RUnlock()
		return cannotPartialSync
	}
	localReplId := server.masterStatus.replId
	backlog, currentOffset := server.masterStatus.backlog.getSnapshotAfter(slaveOffset)
	server.masterStatus.mu.RUnlock()

	setConnWriteDeadline(slave.conn, replFullSyncWriteTimeout)
	defer setConnWriteDeadline(slave.conn, 0)

	// send replication header
	header := "+CONTINUE " + localReplId + protocol.CRLF
	_, err := slave.conn.Write([]byte(header))
	if err != nil {
		return fmt.Errorf("write replication header to slave failed: %v", err)
	}
	// send backlog
	_, err = slave.conn.Write(backlog)
	if err != nil {
		return fmt.Errorf("partial resync write backlog to slave failed: %v", err)
	}
	// 同全量同步：副本握手期间不会发命令，必须主动 Flush。
	if f, ok := slave.conn.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			return fmt.Errorf("flush partial resync payload to slave failed: %v", err)
		}
	}

	// set slave online
	server.setSlaveOnline(slave, currentOffset)
	return nil
}

// 复制网络写超时：避免失联/假死副本把发送协程永久卡住。
// 全量同步要传整份 RDB，给更长的时间。
const (
	replUpdateWriteTimeout   = 30 * time.Second
	replFullSyncWriteTimeout = 60 * time.Second
)

// writeDeadlineSetter 只有带底层 net.Conn 的连接实现（*connection.Connection）。
type writeDeadlineSetter interface {
	SetWriteDeadline(time.Time) error
}

func setConnWriteDeadline(c redis.Connection, timeout time.Duration) {
	setter, ok := c.(writeDeadlineSetter)
	if !ok {
		return
	}
	if timeout > 0 {
		_ = setter.SetWriteDeadline(time.Now().Add(timeout))
	} else {
		_ = setter.SetWriteDeadline(time.Time{})
	}
}

func (server *Server) notifyReplicationSender() {
	if server.masterStatus == nil || server.masterStatus.replSendCh == nil {
		return
	}
	server.masterStatus.senderOnce.Do(func() {
		go server.replicationSender()
	})
	select {
	case server.masterStatus.replSendCh <- struct{}{}:
	default:
	}
}

// replicationSender 独立负责把 backlog 推给副本。
// AOF 写盘协程只做内存追加 + 非阻塞通知，绝不执行副本网络 IO。
func (server *Server) replicationSender() {
	for {
		select {
		case <-server.masterStatus.replSendCh:
			if err := server.masterSendUpdatesToSlave(); err != nil {
				logger.Errorf("masterSendUpdatesToSlave error: %v", err)
			}
		case <-server.closeChan:
			return
		}
	}
}

// masterSendUpdatesToSlave only sends data to online slaves after bgSave is finished
// if bgSave is running, updates will be sent after the saving finished
func (server *Server) masterSendUpdatesToSlave() error {
	onlineSlaves := make(map[*slaveClient]struct{})
	server.masterStatus.mu.RLock()
	beginOffset := server.masterStatus.backlog.beginOffset
	backlog, currentOffset := server.masterStatus.backlog.getSnapshot()
	for slave := range server.masterStatus.onlineSlaves {
		onlineSlaves[slave] = struct{}{}
	}
	server.masterStatus.mu.RUnlock()
	for slave := range onlineSlaves {
		slave.sendMu.Lock()
		// 注意：这里必须用「已发送位置」sentOffset 计算差量。
		// 如果把 slave.offset（ACK 进度）当成发送位置，在从节点 ACK 较慢时
		// 会重复发送同一段 backlog；更糟的是会让人误以为从节点已确认。
		if slave.sentOffset >= currentOffset {
			// 另一个 goroutine 已经发完了这段数据。
			slave.sendMu.Unlock()
			continue
		}
		slaveBeginOffset := slave.sentOffset - beginOffset
		if slaveBeginOffset < 0 || slaveBeginOffset > int64(len(backlog)) {
			// 副本需要的起点已不在当前 backlog 里（例如 backlog 重写后副本还落后于
			// 新 beginOffset）。不能默默从 0 或末尾开始发，否则副本会丢命令或
			// 从命令中间开始解析；断开让它重连走全量同步更安全。
			logger.Errorf("slave %s backlog offset out of range: sent=%d begin=%d current=%d len=%d, disconnect",
				slave.conn.Name(), slave.sentOffset, beginOffset, currentOffset, len(backlog))
			slave.sendMu.Unlock()
			server.removeSlave(slave)
			continue
		}
		if slaveBeginOffset < int64(len(backlog)) && backlog[slaveBeginOffset] != '*' {
			logger.Errorf("replication stream misaligned: slave=%s sent=%d begin=%d current=%d len=%d first=%q",
				slave.conn.Name(), slave.sentOffset, beginOffset, currentOffset, len(backlog), backlog[slaveBeginOffset])
		}
		setConnWriteDeadline(slave.conn, replUpdateWriteTimeout)
		_, err := slave.conn.Write(backlog[slaveBeginOffset:])
		if err == nil {
			slave.sentOffset = currentOffset
			// 立即 Flush：否则命令会滞留在带缓冲的输出里，
			// 直到该连接下一次处理完 ACK 才被写出，造成最高 1s 的复制延迟。
			if f, ok := slave.conn.(interface{ Flush() error }); ok {
				err = f.Flush()
			}
		}
		setConnWriteDeadline(slave.conn, 0)
		slave.sendMu.Unlock()
		if err != nil {
			logger.Errorf("send updates backlog to slave failed: %v", err)
			server.removeSlave(slave)
			continue
		}
	}
	return nil
}

func (server *Server) execPSync(c redis.Connection, args [][]byte) redis.Reply {
	replId := string(args[0])
	replOffset, err := strconv.ParseInt(string(args[1]), 10, 64)
	if err != nil {
		return protocol.MakeErrReply("ERR value is not an integer or out of range")
	}
	server.masterStatus.mu.Lock()
	slave := server.masterStatus.slaveMap[c]
	if slave == nil {
		slave = &slaveClient{conn: c}
		c.SetSlave()
		server.masterStatus.slaveMap[c] = slave
	}
	server.masterStatus.mu.Unlock()

	go func() {
		// 先尝试增量续传；失败再按需生成一份新 RDB 做全量同步。
		err := server.masterTryPartialSyncWithSlave(slave, replId, replOffset)
		if err == nil {
			return
		}
		if err != cannotPartialSync {
			server.removeSlave(slave)
			logger.Errorf("masterTryPartialSyncWithSlave error: %v", err)
			return
		}
		if err := server.masterFullSyncWithSlave(slave); err != nil {
			server.removeSlave(slave)
			logger.Errorf("masterFullSyncWithSlave error: %v", err)
		}
	}()
	return &protocol.NoReply{}
}

// ensureReplicationListener 首次建立复制时注册全局 AOF listener。
// 之后 backlog 一直存在（按 maxBacklogSize 裁剪），不再因为 backlog 超限
// 周期性重建 RDB；只有副本要求全量同步时才生成 RDB。
func (server *Server) ensureReplicationListener() error {
	server.masterStatus.mu.RLock()
	existing := server.masterStatus.aofListener
	server.masterStatus.mu.RUnlock()
	if existing != nil {
		return nil
	}
	if server.persister == nil {
		return errors.New("persister not initialized")
	}
	listener := &replAofListener{
		mdb:     server,
		backlog: server.masterStatus.backlog,
	}
	listener.readyToSend.Set(true)
	server.persister.ReplaceListener(nil, listener, func() {
		server.masterStatus.mu.Lock()
		if server.masterStatus.aofListener == nil {
			server.masterStatus.aofListener = listener
		}
		server.masterStatus.mu.Unlock()
	})
	return nil
}

// generateReplicationRDB 生成一份与当前 backlog offset 对齐的 RDB 快照。
// hook 在 AOF 暂停窗口内记录 startOffset：RDB 对应此刻的数据状态，
// 之后 backlog 中 startOffset 起的字节就是副本需要补发的写命令。
func (server *Server) generateReplicationRDB() (string, int64, error) {
	tmpFile, err := ioutil.TempFile(config.GetTmpDir(), "*.rdb")
	if err != nil {
		return "", 0, fmt.Errorf("create temp rdb failed: %v", err)
	}
	rdbFilename := tmpFile.Name()
	_ = tmpFile.Close()
	var startOffset int64
	hook := func() {
		server.masterStatus.mu.Lock()
		startOffset = server.masterStatus.backlog.currentOffset
		server.masterStatus.mu.Unlock()
	}
	if err := server.persister.GenerateRDBForReplication(rdbFilename, nil, hook); err != nil {
		_ = os.Remove(rdbFilename)
		return "", 0, err
	}
	return rdbFilename, startOffset, nil
}

// masterFullSyncWithSlave 为单个副本生成并发送 RDB + 从快照 offset 起的 backlog。
// 用 fullSyncMu 串行化，避免并发全量同步同时 dump AOF 拖垮主节点。
func (server *Server) masterFullSyncWithSlave(slave *slaveClient) error {
	server.masterStatus.fullSyncMu.Lock()
	defer server.masterStatus.fullSyncMu.Unlock()
	if err := server.ensureReplicationListener(); err != nil {
		return err
	}
	server.masterStatus.mu.Lock()
	server.masterStatus.fullSyncing++
	server.masterStatus.mu.Unlock()
	defer func() {
		server.masterStatus.mu.Lock()
		server.masterStatus.fullSyncing--
		server.masterStatus.mu.Unlock()
	}()

	rdbFilename, startOffset, err := server.generateReplicationRDB()
	if err != nil {
		return err
	}
	defer os.Remove(rdbFilename)
	return server.sendFullResyncToSlave(slave, rdbFilename, startOffset)
}

// sendFullResyncToSlave 发送 FULLRESYNC 头、RDB、以及 startOffset 之后的 backlog。
func (server *Server) sendFullResyncToSlave(slave *slaveClient, rdbFilename string, startOffset int64) error {
	server.masterStatus.mu.RLock()
	replId := server.masterStatus.replId
	server.masterStatus.mu.RUnlock()

	setConnWriteDeadline(slave.conn, replFullSyncWriteTimeout)
	defer setConnWriteDeadline(slave.conn, 0)

	header := "+FULLRESYNC " + replId + " " + strconv.FormatInt(startOffset, 10) + protocol.CRLF
	if _, err := slave.conn.Write([]byte(header)); err != nil {
		return fmt.Errorf("write replication header to slave failed: %v", err)
	}
	rdbFile, err := os.Open(rdbFilename)
	if err != nil {
		return fmt.Errorf("open rdb file %s for replication error: %v", rdbFilename, err)
	}
	defer rdbFile.Close()
	rdbInfo, err := os.Stat(rdbFilename)
	if err != nil {
		return fmt.Errorf("stat rdb file %s error: %v", rdbFilename, err)
	}
	rdbHeader := "$" + strconv.FormatInt(rdbInfo.Size(), 10) + protocol.CRLF
	if _, err := slave.conn.Write([]byte(rdbHeader)); err != nil {
		return fmt.Errorf("write rdb header to slave failed: %v", err)
	}
	if _, err := io.Copy(slave.conn, rdbFile); err != nil {
		return fmt.Errorf("write rdb file to slave failed: %v", err)
	}

	// 发送 RDB 期间继续有写命令追加到 backlog；快照 offset 之后的字节全部补发。
	server.masterStatus.mu.RLock()
	backlogObj := server.masterStatus.backlog
	backlog, currentOffset := backlogObj.getSnapshot()
	beginOffset := backlogObj.beginOffset
	server.masterStatus.mu.RUnlock()
	if startOffset < beginOffset || startOffset > currentOffset {
		return fmt.Errorf("backlog trimmed during full sync: start=%d begin=%d current=%d",
			startOffset, beginOffset, currentOffset)
	}
	if _, err := slave.conn.Write(backlog[startOffset-beginOffset:]); err != nil {
		return fmt.Errorf("full resync write backlog to slave failed: %v", err)
	}
	if f, ok := slave.conn.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			return fmt.Errorf("flush full resync payload to slave failed: %v", err)
		}
	}
	server.setSlaveOnline(slave, currentOffset)
	return nil
}

// trimBacklog 按 FIFO 裁剪复制积压缓冲，控制内存上限。
// 用拷贝生成新切片而不是原地 reslice：正在发送/部分同步的旧切片仍指向旧数组，
// 不会被后续 append 覆盖。
func (server *Server) trimBacklog() {
	if server.masterStatus == nil {
		return
	}
	server.masterStatus.mu.Lock()
	defer server.masterStatus.mu.Unlock()
	if server.masterStatus.fullSyncing > 0 {
		return
	}
	backlog := server.masterStatus.backlog
	if backlog == nil || len(backlog.buf) <= maxBacklogSize {
		return
	}
	excess := len(backlog.buf) - maxBacklogSize
	newBuf := make([]byte, maxBacklogSize)
	copy(newBuf, backlog.buf[excess:])
	backlog.buf = newBuf
	backlog.beginOffset += int64(excess)
}

func (server *Server) execReplConf(c redis.Connection, args [][]byte) redis.Reply {
	if len(args)%2 != 0 {
		return protocol.MakeSyntaxErrReply()
	}
	for i := 0; i < len(args); i += 2 {
		key := strings.ToLower(string(args[i]))
		value := string(args[i+1])
		switch key {
		case "ack":
			offset, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return protocol.MakeErrReply("ERR value is not an integer or out of range")
			}
			// 注意：更新 offset/lastAckTime 必须持写锁；原实现用 RLock 写字段，
			// 与 Wait/健康检查的并发读构成数据竞争。
			server.masterStatus.mu.Lock()
			if slave := server.masterStatus.slaveMap[c]; slave != nil {
				slave.offset = offset
				slave.lastAckTime = time.Now()
			}
			server.masterStatus.mu.Unlock()
			return &protocol.NoReply{}
		case "listening-port", "ip-address":
			// 副本握手时会先发送 REPLCONF listening-port / ip-address。
			// 这个时机早于 PSYNC，因此这里要先把 slaveClient 建出来，
			// 否则 INFO replication / 集群运维就看不到真实的服务端口（只能看到临时端口）。
			server.masterStatus.mu.Lock()
			slave := server.masterStatus.slaveMap[c]
			if slave == nil {
				slave = &slaveClient{conn: c}
				c.SetSlave()
				server.masterStatus.slaveMap[c] = slave
			}
			if key == "listening-port" {
				if p, err := strconv.Atoi(value); err == nil {
					slave.announcePort = p
				}
			} else {
				slave.announceIp = value
			}
			server.masterStatus.mu.Unlock()
			return protocol.MakeOkReply()
		case "getack":
			// 主节点要求副本立即回 ACK（对应 Redis 的 REPLCONF GETACK，用于 WAIT）。
			// 必须异步：从节点接收命令流时持有 slaveStatus.mutex，
			// 而 sendAck2Master 需要读该锁保护的 offset，同步调用会自锁。
			go func() {
				if server.slaveStatus == nil {
					return
				}
				if err := server.slaveStatus.sendAck2Master(); err != nil {
					logger.Error("send ack after GETACK failed: " + err.Error())
				}
			}()
			return &protocol.NoReply{}
		}
	}
	return protocol.MakeOkReply()
}

func (server *Server) removeSlave(slave *slaveClient) {
	server.masterStatus.mu.Lock()
	defer server.masterStatus.mu.Unlock()
	_ = slave.conn.Close()
	delete(server.masterStatus.slaveMap, slave.conn)
	delete(server.masterStatus.waitSlaves, slave)
	delete(server.masterStatus.onlineSlaves, slave)
	logger.Info("disconnect with slave " + slave.conn.Name())
}

func (server *Server) setSlaveOnline(slave *slaveClient, currentOffset int64) {
	server.masterStatus.mu.Lock()
	defer server.masterStatus.mu.Unlock()
	slave.state = slaveStateOnline
	slave.offset = currentOffset
	slave.sentOffset = currentOffset
	// 刚完成全量/增量同步的副本不可能是「未 ACK」状态：
	// 给它一个 ACK 基线时间，否则 min-replicas-to-write 会因为 lastAckTime 为零
	// 把刚上线的副本判定为不健康，导致写请求被误拒（要等下一次 ACK 才恢复）。
	if slave.lastAckTime.IsZero() {
		slave.lastAckTime = time.Now()
	}
	server.masterStatus.onlineSlaves[slave] = struct{}{}
}

var pingBytes = protocol.MakeMultiBulkReply(utils.ToCmdLine("ping")).ToBytes()

// maxBacklogSize 是复制积压缓冲上限。超过后按 FIFO 裁剪最旧字节（copy-on-trim，
// 保证正在发送的旧切片不被覆盖）。太大浪费内存，太小会让落后的副本掉出窗口。
const maxBacklogSize = 64 * 1024 * 1024 // 64MB

func (server *Server) masterCron() {
	server.masterStatus.mu.Lock()
	if len(server.masterStatus.slaveMap) == 0 { // no slaves, do nothing
		server.masterStatus.mu.Unlock()
		return
	}
	sendPing := server.masterStatus.aofListener != nil
	server.masterStatus.mu.Unlock()
	if sendPing && server.persister != nil {
		// 心跳必须经 listener 走 pausingAof 临界区追加，保证 backlog 重写期间
		// 新旧两份 backlog 字节完全一致；否则 offset 错位会让副本流解析失败。
		server.persister.AppendRawToListeners(pingBytes)
	} else {
		// 仅通知发送协程去写网络；masterCron 自身不能阻塞在慢副本上。
		server.notifyReplicationSender()
	}
}

// checkBacklogRewrite 每秒检查 backlog 是否超过阈值，超了就后台重写。
// 独立于 10s 的 masterCron：高写入速率下 10s 内 backlog 可以涨到数百 MB，
// 更频繁的检查能把内存峰值压下来。
func (server *Server) checkBacklogRewrite() {
	if server.masterStatus == nil {
		return
	}
	server.masterStatus.mu.Lock()
	if len(server.masterStatus.backlog.buf) <= maxBacklogSize || server.masterStatus.rewriting.Get() {
		server.masterStatus.mu.Unlock()
		return
	}
	server.masterStatus.rewriting.Set(true)
	server.masterStatus.mu.Unlock()
	go func() {
		defer server.masterStatus.rewriting.Set(false)
		if err := server.rewriteRDB(); err != nil {
			logger.Errorf("rewrite error: %v", err)
		}
	}()
}

// replAofListener —— 命名含义：复制用的 AOF 监听器，实现 aof.Listener。
// 用途：每当命令写入 AOF，就把命令同时追加进 backlog 并推送给 slave，
// 这样“落盘”和“主从同步”走同一条命令流，保证顺序一致。
type replAofListener struct {
	mdb     *Server
	backlog *replBacklog // 注意：可能不是 mdb.masterStatus.backlog
	// readyToSend 用原子访问：RDB 还没发完之前不推送，避免 slave 收到超出快照的命令。
	readyToSend atomic.Boolean
}

// Callback —— 用途：AOF 写入回调。只把命令追加进 backlog 并异步唤醒发送协程。
// 绝不在 AOF 写盘 goroutine 里做副本网络 IO，否则慢副本会拖死写路径。
func (listener *replAofListener) Callback(cmdLines []CmdLine) {
	server := listener.mdb
	server.masterStatus.mu.Lock()
	for _, cmdLine := range cmdLines {
		reply := protocol.MakeMultiBulkReply(cmdLine)
		listener.backlog.appendBytes(reply.ToBytes())
	}
	server.masterStatus.mu.Unlock()
	// listener could receive updates generated during rdb saving in progress
	// Do not send updates to slave before rdb saving is finished
	if listener.readyToSend.Get() {
		server.notifyReplicationSender()
	}
}

// AppendRaw 把原始字节（心跳 ping）追加到该 listener 的 backlog。
// 调用方（Persister.AppendRawToListeners）已持有 pausingAof。
func (listener *replAofListener) AppendRaw(raw []byte) {
	server := listener.mdb
	server.masterStatus.mu.Lock()
	listener.backlog.appendBytes(raw)
	server.masterStatus.mu.Unlock()
	if listener.readyToSend.Get() {
		server.notifyReplicationSender()
	}
}

// initMasterStatus —— 用途：初始化 master 复制状态（生成复制 ID、建 backlog 和各类集合）。
func (server *Server) initMasterStatus() {
	server.masterStatus = &masterStatus{
		mu:           sync.RWMutex{},
		replId:       utils.RandHexString(40),
		backlog:      &replBacklog{},
		slaveMap:     make(map[redis.Connection]*slaveClient),
		waitSlaves:   make(map[*slaveClient]struct{}),
		onlineSlaves: make(map[*slaveClient]struct{}),
		bgSaveState:  bgSaveIdle,
		rdbFilename:  "",
		replSendCh:   make(chan struct{}, 1),
	}
}

func (server *Server) stopMaster() {
	// 先摘 AOF listener：RemoveListener 需要 pausingAof，
	// 不能持 masterStatus.mu 调用（会与 writeBatch 形成 ABBA 死锁）。
	if server.masterStatus != nil && server.persister != nil {
		server.masterStatus.mu.RLock()
		listener := server.masterStatus.aofListener
		server.masterStatus.mu.RUnlock()
		if listener != nil {
			server.persister.RemoveListener(listener)
		}
	}

	server.masterStatus.mu.Lock()
	defer server.masterStatus.mu.Unlock()

	// disconnect with slave
	for _, slave := range server.masterStatus.slaveMap {
		_ = slave.conn.Close()
		delete(server.masterStatus.slaveMap, slave.conn)
		delete(server.masterStatus.waitSlaves, slave)
		delete(server.masterStatus.onlineSlaves, slave)
	}

	// clean master status
	_ = os.Remove(server.masterStatus.rdbFilename)
	server.masterStatus.rdbFilename = ""
	server.masterStatus.replId = ""
	server.masterStatus.backlog = &replBacklog{}
	server.masterStatus.slaveMap = make(map[redis.Connection]*slaveClient)
	server.masterStatus.waitSlaves = make(map[*slaveClient]struct{})
	server.masterStatus.onlineSlaves = make(map[*slaveClient]struct{})
	server.masterStatus.bgSaveState = bgSaveIdle
}

// currentReplOffset 返回主节点当前的复制偏移量（backlog 的已写入位置）。
// 说明：所有写命令都会经 AOF listener 追加进 backlog，因此它就是
// 「主节点已经产生、但仍需要副本确认」的最新位置。
func (server *Server) currentReplOffset() int64 {
	if server.masterStatus == nil || server.masterStatus.backlog == nil {
		return 0
	}
	server.masterStatus.mu.RLock()
	defer server.masterStatus.mu.RUnlock()
	return server.masterStatus.backlog.currentOffset
}

// execWait 实现 WAIT numreplicas timeout 命令。
// 参数：numreplicas 期望确认的副本数；timeout 超时毫秒数（0 表示无限等待）。
// 返回值：实际确认到当前 offset 的副本数（可能小于 numreplicas）。
//
// 语义细节（对齐 Redis）：
//   - 在从节点上执行 WAIT 直接返回 0；
//   - numreplicas <= 0 时立即返回当前已确认的副本数；
//   - 这里只统计「在线」副本，且 offset 必须 >= 调用时刻的主节点 offset，
//     避免刚连上、还没追平的副本被误算。
func (server *Server) execWait(args [][]byte) redis.Reply {
	if len(args) != 2 {
		return protocol.MakeArgNumErrReply("wait")
	}
	numReplicas, err := strconv.Atoi(string(args[0]))
	if err != nil || numReplicas < 0 {
		return protocol.MakeErrReply("ERR value is not an integer or out of range")
	}
	timeoutMs, err := strconv.Atoi(string(args[1]))
	if err != nil || timeoutMs < 0 {
		return protocol.MakeErrReply("ERR timeout is not an integer or out of range")
	}
	metrics.WaitTotal.Inc()
	if stdatomic.LoadInt32(&server.role) != masterRole {
		return protocol.MakeIntReply(0)
	}
	if server.masterStatus == nil {
		return protocol.MakeIntReply(0)
	}
	var acked int
	if numReplicas == 0 {
		acked = server.countAckedSlaves(server.currentReplOffset())
	} else {
		acked = server.Wait(numReplicas, timeoutMs)
	}
	if numReplicas > 0 && acked < numReplicas && timeoutMs > 0 {
		metrics.WaitTimeoutTotal.Inc()
	}
	return protocol.MakeIntReply(int64(acked))
}

// Wait 实现 Redis 的 WAIT 命令语义：
// 等待至少 numReplicas 个从节点确认到「调用时刻的主节点 offset」，超时返回已确认数。
// timeoutMs == 0 表示一直等到满足条件。
func (server *Server) Wait(numReplicas int, timeoutMs int) int {
	target := server.currentReplOffset()
	// 主动让副本立刻回 ACK，避免等下一次每秒心跳，显著降低 WAIT 的延迟。
	server.requestAckFromSlaves()

	var deadline time.Time
	if timeoutMs > 0 {
		deadline = time.Now().Add(time.Duration(timeoutMs) * time.Millisecond)
	}
	for {
		acked := server.countAckedSlaves(target)
		if acked >= numReplicas {
			return acked
		}
		if timeoutMs > 0 && time.Now().After(deadline) {
			return acked
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// requestAckFromSlaves 向所有在线副本发送 REPLCONF GETACK，要求它们立刻上报 ACK。
// 直接写连接（不进 backlog）：GETACK 只是控制命令，不应计入复制数据流。
func (server *Server) requestAckFromSlaves() {
	if server.masterStatus == nil {
		return
	}
	req := protocol.MakeMultiBulkReply(utils.ToCmdLine("REPLCONF", "GETACK", "*"))
	server.masterStatus.mu.RLock()
	conns := make([]redis.Connection, 0, len(server.masterStatus.onlineSlaves))
	for slave := range server.masterStatus.onlineSlaves {
		if slave.conn == nil {
			continue
		}
		conns = append(conns, slave.conn)
	}
	server.masterStatus.mu.RUnlock()
	for _, c := range conns {
		if _, err := c.Write(req.ToBytes()); err != nil {
			continue
		}
		// 主节点连接上的输出是带缓冲的，必须显式 Flush 才会真正发给副本。
		if f, ok := c.(interface{ Flush() error }); ok {
			_ = f.Flush()
		}
	}
}

// countAckedSlaves 统计已确认到 target offset 的在线从节点数。
func (server *Server) countAckedSlaves(target int64) int {
	server.masterStatus.mu.RLock()
	defer server.masterStatus.mu.RUnlock()
	n := 0
	for slave := range server.masterStatus.onlineSlaves {
		if slave.offset >= target {
			n++
		}
	}
	return n
}

// HasEnoughReplicas 判断「健康副本」数量是否达到 min。
// 健康 = 在线且最近一次 ACK 距今不超过 maxLagSec 秒（maxLagSec<=0 表示不检查延迟）。
func (server *Server) HasEnoughReplicas(min int, maxLagSec int) bool {
	if min <= 0 {
		return true
	}
	// 没有初始化复制状态（例如测试里的裸 Server）时，无法证明副本达标，
	// 保守地按「不满足」处理，避免误放行写入。
	if server.masterStatus == nil {
		return false
	}
	server.masterStatus.mu.RLock()
	defer server.masterStatus.mu.RUnlock()
	count := 0
	now := time.Now()
	for slave := range server.masterStatus.onlineSlaves {
		if maxLagSec > 0 && now.Sub(slave.lastAckTime) > time.Duration(maxLagSec)*time.Second {
			continue
		}
		count++
		if count >= min {
			return true
		}
	}
	return false
}

// ReplicationInfo 生成 INFO replication 段。
//
// 字段对齐 Redis 的习惯命名，方便现有监控直接采集：
//   - role: master / slave
//   - connected_slaves: 当前在线副本数
//   - slaveN: ip/port/state/offset/lag（每个在线副本一行）
//   - master_repl_offset: 主节点当前复制偏移量
//   - min_replicas_to_write / min_replicas_max_lag: 写约束配置，便于核对
func (server *Server) ReplicationInfo() []byte {
	var sb strings.Builder
	sb.WriteString("# Replication\r\n")
	if stdatomic.LoadInt32(&server.role) == slaveRole {
		sb.WriteString("role:slave\r\n")
	} else {
		sb.WriteString("role:master\r\n")
	}
	if server.masterStatus == nil {
		sb.WriteString("connected_slaves:0\r\n")
		sb.WriteString("master_repl_offset:0\r\n")
	} else {
		server.masterStatus.mu.RLock()
		sb.WriteString(fmt.Sprintf("connected_slaves:%d\r\n", len(server.masterStatus.onlineSlaves)))
		idx := 0
		now := time.Now()
		for slave := range server.masterStatus.onlineSlaves {
			ip := slave.announceIp
			port := slave.announcePort
			if slave.conn != nil && (ip == "" || port == 0) {
				// 没配置 announce 地址时，用 TCP 对端地址补齐缺失字段，
				// 方便运维定位。注意 ip / port 分别回退：
				// 副本通常只上报 listening-port，不会上报 ip-address。
				if host, portStr, err := net.SplitHostPort(slave.conn.RemoteAddr()); err == nil {
					if ip == "" {
						ip = host
					}
					if port == 0 {
						if p, err := strconv.Atoi(portStr); err == nil {
							port = p
						}
					}
				}
			}
			if ip == "" {
				ip = "-"
			}
			lag := int64(-1)
			if !slave.lastAckTime.IsZero() {
				lag = int64(now.Sub(slave.lastAckTime) / time.Second)
			}
			sb.WriteString(fmt.Sprintf(
				"slave%d:ip=%s,port=%d,state=online,offset=%d,lag=%d\r\n",
				idx, ip, port, slave.offset, lag))
			idx++
		}
		offset := int64(0)
		if server.masterStatus.backlog != nil {
			offset = server.masterStatus.backlog.currentOffset
		}
		sb.WriteString(fmt.Sprintf("master_repl_offset:%d\r\n", offset))
		server.masterStatus.mu.RUnlock()
	}
	sb.WriteString(fmt.Sprintf("min_replicas_to_write:%d\r\n", server.minReplicasToWrite))
	sb.WriteString(fmt.Sprintf("min_replicas_max_lag:%d\r\n", server.minReplicasMaxLag))
	return []byte(sb.String())
}
