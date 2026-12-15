/*
 * 主从复制——从节点(slave)视角。
 * 阶段定位：复制阶段。slave 执行 SLAVEOF host port 后：连接 master → 发 PSYNC →
 * 全量/增量同步 → 持续接收命令流并重放，从而与 master 保持一致。
 * 命名说明：
 *   slaveStatus —— 从节点的复制状态（master 地址、连接、offset、ctx 等）
 *   masterRole / slaveRole —— 本节点角色
 *   configChangedErr —— 配置被修改时用于中止正在进行的同步过程
 */
package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/ioutil"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/parser"
	"github.com/hdt3213/godis/redis/protocol"
	rdb "github.com/hdt3213/rdb/parser"
)

// 本节点角色
const (
	masterRole = iota
	slaveRole
)

// slaveStatus —— 命名含义：从节点复制状态。
type slaveStatus struct {
	mutex  sync.Mutex
	ctx    context.Context
	cancel context.CancelFunc

	// configVersion 记录配置版本：master 地址一变就自增，
	// 正在跑的同步流程发现版本变化就中止，从而支持“切换 master”。
	configVersion int32

	masterHost string // master 地址
	masterPort int

	masterConn   net.Conn               // 与 master 的连接
	masterChan   <-chan *parser.Payload // 从 master 收到的命令流
	replId       string                 // master 的复制 ID
	replOffset   int64                  // 已同步偏移量
	lastRecvTime time.Time              // 最近接收时间
	running      sync.WaitGroup         // 同步过程中的并发任务
}

// configChangedErr —— 配置变更导致同步中止的错误标记。
var configChangedErr = errors.New("slaveStatus config changed")

// initReplSlaveStatus —— 用途：初始化空的从节点状态。
func initReplSlaveStatus() *slaveStatus {
	return &slaveStatus{}
}

// execSlaveOf —— 用途：处理 SLAVEOF 命令。SLAVEOF no one 取消主从；否则记录，
// 切换角色为 slave，并在后台启动 setrMaster 建立复制。
func (server *Server) execSlaveOf(c redis.Connection, args [][]byte) redis.Reply {
	if strings.ToLower(string(args[0])) == "no" &&
		strings.ToLower(string(args[1])) == "one" {
		server.slaveOfNone()
		return protocol.MakeOkReply()
	}
	host := string(args[0])
	port, err := strconv.Atoi(string(args[1]))
	if err != nil {
		return protocol.MakeErrReply("ERR value is not an integer or out of range")
	}
	server.slaveStatus.mutex.Lock()
	atomic.StoreInt32(&server.role, slaveRole)
	server.slaveStatus.masterHost = host
	server.slaveStatus.masterPort = port
	atomic.AddInt32(&server.slaveStatus.configVersion, 1)
	server.slaveStatus.mutex.Unlock()
	go server.setupMaster()
	return protocol.MakeOkReply()
}

// slaveOfNone —— 用途：取消主从关系，清空 master 信息并恢复为 master 角色。
func (server *Server) slaveOfNone() {
	server.slaveStatus.mutex.Lock()
	defer server.slaveStatus.mutex.Unlock()
	server.slaveStatus.masterHost = ""
	server.slaveStatus.masterPort = 0
	server.slaveStatus.replId = ""
	server.slaveStatus.replOffset = -1
	server.slaveStatus.stopSlaveWithMutex()
	server.role = masterRole
}

// stopSlaveWithMutex stops in-progress connectWithMaster/fullSync/receiveAOF
// invoker should have slaveStatus mutex
func (repl *slaveStatus) stopSlaveWithMutex() {
	// update configVersion to stop connectWithMaster and fullSync
	atomic.AddInt32(&repl.configVersion, 1)
	// send cancel to receiveAOF
	if repl.cancel != nil {
		repl.cancel()
		repl.running.Wait()
	}
	repl.ctx = context.Background()
	repl.cancel = nil
	if repl.masterConn != nil {
		_ = repl.masterConn.Close() // parser.ParseStream will close masterChan
	}
	repl.masterConn = nil
	repl.masterChan = nil
}

func (repl *slaveStatus) close() error {
	repl.mutex.Lock()
	defer repl.mutex.Unlock()
	repl.stopSlaveWithMutex()
	return nil
}

// setupMaster connects to master and starts full sync.
// 连接/握手失败不改变角色也不清空 master 配置：保持 slave 身份，退避后重试，
// 避免 master 短暂不可达时副本静默变成独立 master 造成数据分叉。
func (server *Server) setupMaster() {
	defer func() {
		if err := recover(); err != nil {
			logger.Error(err)
		}
	}()
	for {
		server.slaveStatus.mutex.Lock()
		configVersion := server.slaveStatus.configVersion
		ctx, cancel := context.WithCancel(context.Background())
		server.slaveStatus.ctx = ctx
		server.slaveStatus.cancel = cancel
		server.slaveStatus.mutex.Unlock()

		isFullReSync, err := server.connectWithMaster(configVersion)
		if err == nil && isFullReSync {
			err = server.loadMasterRDB(configVersion)
		}
		if err == nil {
			err = server.receiveAOF(ctx, configVersion)
		}

		// 清理本次连接的上下文与连接；configVersion 变化说明 SLAVEOF 已切走。
		server.slaveStatus.mutex.Lock()
		changed := server.slaveStatus.configVersion != configVersion
		cancel()
		if server.slaveStatus.masterConn != nil {
			_ = server.slaveStatus.masterConn.Close()
		}
		server.slaveStatus.masterConn = nil
		server.slaveStatus.masterChan = nil
		server.slaveStatus.ctx = context.Background()
		server.slaveStatus.cancel = nil
		server.slaveStatus.lastRecvTime = time.Now()
		server.slaveStatus.mutex.Unlock()
		if changed || err == nil {
			return
		}
		logger.Error(err)
		time.Sleep(time.Second)
		server.slaveStatus.mutex.Lock()
		changed = server.slaveStatus.configVersion != configVersion
		server.slaveStatus.mutex.Unlock()
		if changed {
			return
		}
	}
}

// masterDialTimeout 是从节点连 master 的建连超时时间。
const masterDialTimeout = 5 * time.Second

// connectWithMaster finishes handshake with master
// returns: isFullReSync, error
func (server *Server) connectWithMaster(configVersion int32) (bool, error) {
	addr := server.slaveStatus.masterHost + ":" + strconv.Itoa(server.slaveStatus.masterPort)
	// 建连加超时，避免 master 不可达时握手一直阻塞
	conn, err := net.DialTimeout("tcp", addr, masterDialTimeout)
	if err != nil {
		return false, errors.New("connect master failed " + err.Error())
	}
	connected := false
	defer func() {
		if !connected {
			_ = conn.Close()
		}
	}()
	masterChan := parser.ParseStream(conn)

	// ping
	pingCmdLine := utils.ToCmdLine("ping")
	pingReq := protocol.MakeMultiBulkReply(pingCmdLine)
	_, err = conn.Write(pingReq.ToBytes())
	if err != nil {
		return false, errors.New("send failed " + err.Error())
	}
	pingResp := <-masterChan
	if pingResp.Err != nil {
		return false, errors.New("read response failed: " + pingResp.Err.Error())
	}
	switch reply := pingResp.Data.(type) {
	case *protocol.StandardErrReply:
		if !strings.HasPrefix(reply.Error(), "NOAUTH") &&
			!strings.HasPrefix(reply.Error(), "NOPERM") &&
			!strings.HasPrefix(reply.Error(), "ERR operation not permitted") {
			logger.Error("Error reply to PING from master: " + string(reply.ToBytes()))
			return false, errors.New("error reply to PING: " + string(reply.ToBytes()))
		}
	}

	// just to reduce duplication of code
	sendCmdToMaster := func(conn net.Conn, cmdLine CmdLine, masterChan <-chan *parser.Payload) error {
		req := protocol.MakeMultiBulkReply(cmdLine)
		_, err := conn.Write(req.ToBytes())
		if err != nil {
			return errors.New("send failed " + err.Error())
		}
		resp := <-masterChan
		if resp == nil {
			return errors.New("read response failed: channel closed")
		}
		if resp.Err != nil {
			return errors.New("read response failed: " + resp.Err.Error())
		}
		if !protocol.IsOKReply(resp.Data) {
			return errors.New("unexpected auth response: " + string(resp.Data.ToBytes()))
		}
		return nil
	}

	// auth
	if config.Properties.MasterAuth != "" {
		authCmdLine := utils.ToCmdLine("auth", config.Properties.MasterAuth)
		err = sendCmdToMaster(conn, authCmdLine, masterChan)
		if err != nil {
			return false, err
		}
	}

	// announce port
	var port int
	if config.Properties.SlaveAnnouncePort != 0 {
		port = config.Properties.SlaveAnnouncePort
	} else {
		port = config.Properties.Port
	}
	portCmdLine := utils.ToCmdLine("REPLCONF", "listening-port", strconv.Itoa(port))
	err = sendCmdToMaster(conn, portCmdLine, masterChan)
	if err != nil {
		return false, err
	}

	// announce ip
	if config.Properties.SlaveAnnounceIP != "" {
		ipCmdLine := utils.ToCmdLine("REPLCONF", "ip-address", config.Properties.SlaveAnnounceIP)
		err = sendCmdToMaster(conn, ipCmdLine, masterChan)
		if err != nil {
			return false, err
		}
	}

	// announce capacity
	capaCmdLine := utils.ToCmdLine("REPLCONF", "capa", "psync2")
	err = sendCmdToMaster(conn, capaCmdLine, masterChan)
	if err != nil {
		return false, err
	}

	// update connection
	server.slaveStatus.mutex.Lock()
	defer server.slaveStatus.mutex.Unlock()
	if server.slaveStatus.configVersion != configVersion {
		// slaveStatus conf changed during connecting and waiting mutex
		return false, configChangedErr
	}
	server.slaveStatus.masterConn = conn
	server.slaveStatus.masterChan = masterChan
	server.slaveStatus.lastRecvTime = time.Now()
	connected = true
	return server.psyncHandshake()
}

// psyncHandshake send `psync` to master and sync repl-id/offset with master
// invoker should provide with slaveStatus.mutex
func (server *Server) psyncHandshake() (bool, error) {
	replId := "?"
	var replOffset int64 = -1
	if server.slaveStatus.replId != "" {
		replId = server.slaveStatus.replId
		replOffset = server.slaveStatus.replOffset
	}
	psyncCmdLine := utils.ToCmdLine("psync", replId, strconv.FormatInt(replOffset, 10))
	psyncReq := protocol.MakeMultiBulkReply(psyncCmdLine)
	_, err := server.slaveStatus.masterConn.Write(psyncReq.ToBytes())
	if err != nil {
		return false, errors.New("send failed " + err.Error())
	}
	return server.parsePsyncHandshake()
}

func (server *Server) parsePsyncHandshake() (bool, error) {
	var err error
	psyncPayload := <-server.slaveStatus.masterChan
	if psyncPayload.Err != nil {
		return false, errors.New("read response failed: " + psyncPayload.Err.Error())
	}
	psyncHeader, ok := psyncPayload.Data.(*protocol.StatusReply)
	if !ok {
		return false, errors.New("illegal payload header not a status reply: " + string(psyncPayload.Data.ToBytes()))
	}
	headers := strings.Split(psyncHeader.Status, " ")
	if len(headers) != 3 && len(headers) != 2 {
		return false, errors.New("illegal payload header: " + psyncHeader.Status)
	}

	logger.Info("receive psync header from master")
	var isFullReSync bool
	if headers[0] == "FULLRESYNC" {
		logger.Info("full re-sync with master")
		server.slaveStatus.replId = headers[1]
		server.slaveStatus.replOffset, err = strconv.ParseInt(headers[2], 10, 64)
		isFullReSync = true
	} else if headers[0] == "CONTINUE" {
		logger.Info("continue partial sync")
		server.slaveStatus.replId = headers[1]
		isFullReSync = false
	} else {
		return false, errors.New("illegal psync resp: " + psyncHeader.Status)
	}

	if err != nil {
		return false, errors.New("get illegal repl offset: " + headers[2])
	}
	logger.Info(fmt.Sprintf("repl id: %s, current offset: %d", server.slaveStatus.replId, server.slaveStatus.replOffset))
	return isFullReSync, nil
}

func makeRdbLoader(upgradeAof bool) (*Server, string, *aof.Persister, error) {
	rdbLoader := MakeAuxiliaryServer()
	if !upgradeAof {
		return rdbLoader, "", nil, nil
	}
	// make aof handler to generate new aof file during loading rdb
	// 与 AOF 目标文件放在同一文件系统（工作目录/tmp），
	// 否则 os.Rename 跨设备会返回 EXDEV，导致全量同步失败。
	newAofFile, err := ioutil.TempFile(config.GetTmpDir(), "*.aof")
	if err != nil {
		return nil, "", nil, fmt.Errorf("create temp rdb failed: %v", err)
	}
	newAofFilename := newAofFile.Name()
	_ = newAofFile.Close()
	aofHandler, err := NewPersister(rdbLoader, newAofFilename, false, aof.FsyncNo)
	if err != nil {
		return nil, "", nil, err
	}
	rdbLoader.bindPersister(aofHandler)
	return rdbLoader, newAofFilename, aofHandler, nil
}

// loadMasterRDB downloads rdb after handshake has been done
func (server *Server) loadMasterRDB(configVersion int32) error {
	rdbPayload := <-server.slaveStatus.masterChan
	if rdbPayload.Err != nil {
		return errors.New("read response failed: " + rdbPayload.Err.Error())
	}
	rdbReply, ok := rdbPayload.Data.(*protocol.BulkReply)
	if !ok {
		return errors.New("illegal payload header: " + string(rdbPayload.Data.ToBytes()))
	}

	logger.Info(fmt.Sprintf("receive %d bytes of rdb from master", len(rdbReply.Arg)))
	rdbDec := rdb.NewDecoder(bytes.NewReader(rdbReply.Arg))

	rdbLoader, newAofFilename, loaderAof, err := makeRdbLoader(config.Properties.AppendOnly)
	if err != nil {
		return err
	}
	err = rdbLoader.LoadRDB(rdbDec)
	// 必须关闭临时 persister：它异步写 RDB 对应的 AOF，不 Close 会在 rename 之后
	// 继续向同一个 inode 写，且 goroutine/fd 泄漏。
	if loaderAof != nil {
		loaderAof.Close()
	}
	if err != nil {
		if newAofFilename != "" {
			_ = os.Remove(newAofFilename)
		}
		return errors.New("dump rdb failed: " + err.Error())
	}

	server.slaveStatus.mutex.Lock()
	defer server.slaveStatus.mutex.Unlock()
	if server.slaveStatus.configVersion != configVersion {
		// slaveStatus conf changed during connecting and waiting mutex
		return configChangedErr
	}
	for i, h := range rdbLoader.dbSet {
		newDB := h.Load().(*DB)
		server.loadDB(i, newDB)
	}

	if config.Properties.AppendOnly {
		// use new aof file
		server.persister.Close()
		err = os.Rename(newAofFilename, config.Properties.AppendFilename)
		if err != nil {
			return err
		}
		persister, err := NewPersister(server, config.Properties.AppendFilename, false, config.Properties.AppendFsync)
		if err != nil {
			return err
		}
		server.bindPersister(persister)
		// load=false 避免重复重放已从 RDB 加载的数据，但自动重写必须重新启用。
		persister.StartAutoRewrite()
	}

	return nil
}

func (server *Server) receiveAOF(ctx context.Context, configVersion int32) error {
	conn := connection.NewConn(server.slaveStatus.masterConn)
	conn.SetMaster()
	server.slaveStatus.running.Add(1)
	defer server.slaveStatus.running.Done()
	for {
		select {
		case payload, open := <-server.slaveStatus.masterChan:
			if !open {
				return errors.New("master channel unexpected close")
			}
			if payload.Err != nil {
				return payload.Err
			}
			cmdLine, ok := payload.Data.(*protocol.MultiBulkReply)
			if !ok {
				return errors.New("unexpected payload: " + string(payload.Data.ToBytes()))
			}
			server.slaveStatus.mutex.Lock()
			if server.slaveStatus.configVersion != configVersion {
				// slaveStatus conf changed during connecting and waiting mutex
				return configChangedErr
			}
			server.Exec(conn, cmdLine.Args)
			// 直接从参数计算 RESP 长度，避免为统计 offset 再序列化一次命令
			// （原实现每条复制命令 ToBytes() 两次，并且打 INFO 日志）。
			n := respMultiBulkLen(cmdLine.Args)
			server.slaveStatus.replOffset += int64(n)
			server.slaveStatus.lastRecvTime = time.Now()
			server.slaveStatus.mutex.Unlock()
		case <-ctx.Done():
			_ = conn.Close()
			return nil
		}
	}
}

func (server *Server) slaveCron() {
	repl := server.slaveStatus
	if repl.masterHost == "" {
		return
	}
	if repl.masterConn == nil {
		// 连接已断开（setupMaster 正在后台重试时会竞争，这里兜底触发重连）。
		_ = server.reconnectWithMaster()
		return
	}

	// check master timeout
	replTimeout := 60 * time.Second
	if config.Properties.ReplTimeout != 0 {
		replTimeout = time.Duration(config.Properties.ReplTimeout) * time.Second
	}
	minLastRecvTime := time.Now().Add(-replTimeout)
	if repl.lastRecvTime.Before(minLastRecvTime) {
		// reconnect with master
		err := server.reconnectWithMaster()
		if err != nil {
			logger.Error("send failed " + err.Error())
		}
		return
	}
	// send ack to master
	err := repl.sendAck2Master()
	if err != nil {
		logger.Error("send failed " + err.Error())
	}
}

// sendAck2Master 向主节点上报当前已应用的复制偏移量（REPLCONF ACK）。
//
// 并发说明：
//   - 接收主节点命令流的 goroutine 会在持有 mutex 的情况下更新 replOffset；
//   - 心跳/WAIT 触发的 ACK 可能来自其它 goroutine。
//
// 因此这里先短暂持锁取出 masterConn 与 offset 的快照，再在锁外做网络写，
// 避免「持锁做 IO」阻塞复制主循环。
func (repl *slaveStatus) sendAck2Master() error {
	repl.mutex.Lock()
	conn := repl.masterConn
	offset := repl.replOffset
	repl.mutex.Unlock()
	if conn == nil {
		return nil
	}
	psyncCmdLine := utils.ToCmdLine("REPLCONF", "ACK",
		strconv.FormatInt(offset, 10))
	psyncReq := protocol.MakeMultiBulkReply(psyncCmdLine)
	_, err := conn.Write(psyncReq.ToBytes())
	// logger.Info("send ack to master")
	return err
}

func (server *Server) reconnectWithMaster() error {
	logger.Info("reconnecting with master")
	server.slaveStatus.mutex.Lock()
	defer server.slaveStatus.mutex.Unlock()
	server.slaveStatus.stopSlaveWithMutex()
	go server.setupMaster()
	return nil
}

// ReplicationOffset 返回本节点当前的复制进度（已应用的字节偏移量），单位字节。
//
// 语义：
//   - 从节点：返回已从 master 接收并应用的 replOffset，反映「本节点的数据新到什么程度」；
//   - 主节点/未配置主从：返回 backlog 的当前写入偏移，若尚未初始化则返回 -1。
//
// 集群在故障转移选主时，用它比较各从节点的数据新鲜度，
// 避免提升一个落后太多、会丢数据的副本。
//
// 注意：这里刻意不在同一把锁里同时持有 slaveStatus 与 masterStatus 的锁，
// 以免与其它路径的加锁顺序相反而造成死锁。
func (server *Server) ReplicationOffset() int64 {
	if server.slaveStatus != nil {
		server.slaveStatus.mutex.Lock()
		offset := server.slaveStatus.replOffset
		server.slaveStatus.mutex.Unlock()
		if offset > 0 {
			return offset
		}
	}
	if server.masterStatus != nil {
		server.masterStatus.mu.RLock()
		defer server.masterStatus.mu.RUnlock()
		if server.masterStatus.backlog != nil {
			return server.masterStatus.backlog.currentOffset
		}
	}
	return -1
}

// respMultiBulkLen 计算一条 MultiBulk 命令的 RESP 字节长度。
// 复制 offset 需要精确字节数；这里直接按协议计算，避免构造/序列化整条命令。
func respMultiBulkLen(args [][]byte) int {
	n := 1 + decDigits(len(args)) + 2 // *<count>\r\n
	for _, arg := range args {
		n += 1 + decDigits(len(arg)) + 2 + len(arg) + 2 // $<len>\r\n<arg>\r\n
	}
	return n
}

func decDigits(n int) int {
	if n == 0 {
		return 1
	}
	d := 0
	for n > 0 {
		d++
		n /= 10
	}
	return d
}
