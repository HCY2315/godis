package database

import (
	"fmt"
	"os"
	"runtime/debug"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/pubsub"
	"github.com/hdt3213/godis/redis/protocol"
)

var godisVersion = "1.2.8" // do not modify

// Server —— 命名含义：单机版 redis 服务端（存储引擎的完整实现，实现 interface/database.DB）。
// 用途：统领多数据库、发布订阅、AOF 持久化、主从复制、慢日志等能力。
// 说明：dbSet 用 *atomic.Value 存 *DB，是为了支持 FLUSHDB 时“整库原子替换”。
type Server struct {
	dbSet []*atomic.Value // *DB 数组，下标即库号（默认 16 个）

	// hub —— 命名含义：发布订阅的中枢。
	hub *pubsub.Hub
	// persister —— 命名含义：AOF 持久化器（未开启 AOF 时为 nil）。
	persister *aof.Persister

	// 主从复制相关状态
	role         int32 // masterRole / slaveRole
	slaveStatus  *slaveStatus
	masterStatus *masterStatus

	// 键事件回调（供 pubsub / 集群等挂钩）
	insertCallback database.KeyEventCallback
	deleteCallback database.KeyEventCallback

	// slogLogger —— 命名含义：slow log，慢命令记录器。
	slogLogger *SlowLogger

	// closeChan 用于通知后台任务（如内存采样）退出
	closeChan chan struct{}
	// memoryOverLimit 为 1 表示当前内存已超过 maxmemory，应拒绝写命令（原子访问）
	memoryOverLimit int32

	// 写同步约束（构造时从配置读入，热路径不再访问全局 config）：
	minReplicasToWrite int
	minReplicasMaxLag  int

	// 内存上限与淘汰策略（构造时固化；0 表示不限制）。
	maxMemory       int64
	maxMemoryPolicy string
	// lastEvictNano 是上次由写路径触发淘汰的时间（UnixNano），用于节流。
	lastEvictNano int64
}

func fileExists(filename string) bool {
	info, err := os.Stat(filename)
	return err == nil && !info.IsDir()
}

// NewStandaloneServer —— 用途：构造单机存储引擎。步骤：建多库 → 建 pubsub hub →
// 视配置开启 AOF / 加载 RDB → 初始化主从状态 → 启动复制定时任务 → 建慢日志。
func NewStandaloneServer() *Server {
	server := &Server{}
	if config.Properties.Databases == 0 {
		config.Properties.Databases = 16
	}
	// creat tmp dir
	err := os.MkdirAll(config.GetTmpDir(), os.ModePerm)
	if err != nil {
		panic(fmt.Errorf("create tmp dir failed: %v", err))
	}
	// make db set
	server.dbSet = make([]*atomic.Value, config.Properties.Databases)
	for i := range server.dbSet {
		singleDB := makeDB()
		singleDB.index = i
		holder := &atomic.Value{}
		holder.Store(singleDB)
		server.dbSet[i] = holder
	}

	// 就是 Redis 发布订阅（Pub/Sub）的中枢——一张「频道 → 订阅者列表」的全局注册表
	server.hub = pubsub.MakeHub()

	// ========== AOF 初始化（持久化阶段）==========
	// AOF 思路：把“写命令”本身追加到文件，重启时重放命令即可恢复数据。
	// 这里做两件事：1) 若已有 AOF 文件，先重放它加载历史数据；2) 把每个 DB 的写命令接到 AOF。
	validAof := false // 记录“AOF 文件是否已存在”，用于决定要不要再读 RDB
	// 为什么集群模式也要创建 persister？
	// 因为主从复制（生成/发送 RDB、把写命令追加到 backlog）完全依赖 AOF Persister。
	// 若 appendonly=no 且没有 persister，主节点在 slave 请求全量同步时会 nil 解引用 panic。
	// 因此集群模式下强制启用 persister（等价于开启 AOF）。
	needPersister := config.Properties.AppendOnly || config.Properties.ClusterEnable
	if needPersister {
		if !config.Properties.AppendOnly {
			logger.Warn("cluster mode requires AOF persister for replication, enabling AOF automatically")
		}
		// 兜底：开启了 AOF 但没配置文件名时，使用默认名，
		// 避免打开空路径导致 panic（原实现会 panic: open : no such file or directory）。
		if config.Properties.AppendFilename == "" {
			config.Properties.AppendFilename = "appendonly.aof"
			logger.Warn("appendfilename is empty, fallback to 'appendonly.aof'")
		}
		// 文件已存在说明有历史数据可重放（首次启动则为新建）
		validAof = fileExists(config.Properties.AppendFilename)
		// NewPersister 第 3 个参数 load=true：构造时会立刻 LoadAof() 重放已有 AOF。
		// 它内部会：打开/创建 AOF 文件 -> 起后台 goroutine 串行写盘 -> 视策略每秒 fsync。
		aofHandler, err := NewPersister(server,
			config.Properties.AppendFilename, true, config.Properties.AppendFsync)
		if err != nil {
			panic(err)
		}
		// bindPersister：把每个 DB 的 addAof 回调接到 aofHandler，
		// 此后每次写命令都会经 db.addAof -> persister.SaveCmdLine 追加进 AOF 文件。
		server.bindPersister(aofHandler)
	}
	if !needPersister {
		// 开源版默认 appendonly=no（与 Redis 一致，兼容开发场景）。
		// 但生产环境必须显式开启，否则重启会丢掉全部数据。
		logger.Warn("appendonly is disabled: data will be lost on restart. " +
			"Set 'appendonly yes' for production (see example-production.conf)")
	}
	// RDB 加载条件：配置了 RDB 文件，且“没有有效的 AOF”。
	// 因为 AOF 通常比 RDB 更新，若两者都存在，以 AOF 为准，跳过 RDB，避免用旧快照覆盖新数据。
	if config.Properties.RDBFilename != "" && !validAof {
		// load rdb
		err := server.loadRdbFile()
		if err != nil {
			logger.Error(err)
		}
	}
	server.slaveStatus = initReplSlaveStatus()
	server.initMasterStatus()
	server.startReplCron()
	server.role = masterRole // The initialization process does not require atomicity
	// 写同步约束在启动时固化：避免每条写命令都去读全局配置，
	// 也避免运行期配置指针被替换造成数据竞争。
	server.minReplicasToWrite = config.Properties.MinReplicasToWrite
	server.minReplicasMaxLag = config.Properties.MinReplicasMaxLag
	server.maxMemory = config.Properties.MaxMemory
	server.maxMemoryPolicy = normalizeMaxMemoryPolicy(config.Properties.MaxMemoryPolicy)

	// 后台协程的统一退出信号；复制发送协程也依赖它。
	server.closeChan = make(chan struct{})
	// 内存保护：配置了 maxmemory 才启动采样协程（noeviction：超限后拒绝写）
	if config.Properties.MaxMemory > 0 {
		go server.memoryCron()
	}

	// record slow log
	server.slogLogger = NewSlowLogger(config.Properties.SlowLogMaxLen, config.Properties.SlowLogSlowerThan)

	return server
}

// Exec —— 命名含义：执行命令（interface/database.DB 的核心方法）。
// 用途：网络层解析出 cmdLine 后调用；本函数先处理一批“特殊命令”，
// 其余普通命令下派到对应 DB 的 execNormalCommand。
// 阶段定位：解析之后的“执行阶段”总入口。
// 注意：GodisExecCommandStartUnixTime 每次命令都取时间戳用于慢日志，是固定开销之一。
func (server *Server) Exec(c redis.Connection, cmdLine [][]byte) (result redis.Reply) {
	// 指标/慢日志埋点：
	//   - 只有启动了 /metrics 才记录命令级指标（未启动时连计数器都跳过）；
	//   - 只有慢日志真正启用时才取时间戳，避免每条命令一次 time.Now。
	// defer 必须在 recover 之前注册（Go defer 是 LIFO），
	// 这样 panic 被 recover 成错误回复后，指标仍能看到最终结果。
	var cmdName string
	var metricsLabel string
	metricsOn := metrics.IsEnabled()
	slogOn := server.slogLogger != nil && server.slogLogger.Enabled()
	var cmdStart time.Time
	if metricsOn || slogOn {
		cmdStart = time.Now()
	}
	defer func() {
		if !metricsOn {
			return
		}
		// 未知命令统一记为 other，防止客户端用随机命令名制造高基数指标。
		label := metricsLabel
		if label == "" {
			label = "other"
		}
		metrics.CommandsTotal.With(label).Inc()
		if result != nil && protocol.IsErrorReply(result) {
			metrics.CommandErrorsTotal.With(label).Inc()
		}
		metrics.CommandDurationSeconds.With(label).Observe(time.Since(cmdStart).Seconds())
	}()
	// 兜底 recover：任何命令 panic 都转成 UnknownErrReply，避免拖垮整个服务
	defer func() {
		if err := recover(); err != nil {
			logger.Warn(fmt.Sprintf("error occurs: %v\n%s", err, string(debug.Stack())))
			result = &protocol.UnknownErrReply{}
		}
	}()
	cmdName = lowerCommandName(cmdLine[0])
	metricsLabel = cmdName
	if _, ok := cmdTable[cmdName]; !ok {
		metricsLabel = "other"
	}
	// —— 特殊命令优先处理：这些命令不走普通 DB 执行路径 ——
	// ping
	if cmdName == "ping" {
		return Ping(c, cmdLine[1:])
	}
	// authenticate
	if cmdName == "auth" {
		return Auth(c, cmdLine[1:])
	}
	if !isAuthenticated(c) {
		return protocol.MakeErrReply("NOAUTH Authentication required")
	}
	// 内存保护：
	//   - noeviction：超过 maxmemory 时拒绝写命令，但放行读命令；
	//   - allkeys-*/volatile-*：写路径主动触发一小批淘汰，不拒绝写入。
	if atomic.LoadInt32(&server.memoryOverLimit) == 1 && IsDenyOOMCommand(cmdName) {
		if server.maxMemoryPolicy == policyNoEviction {
			metrics.WriteRejectedTotal.With("oom").Inc()
			return protocol.MakeErrReply("OOM command not allowed when used memory > 'maxmemory'")
		}
		server.maybeEvict()
	}
	// info
	if cmdName == "info" {
		return Info(server, cmdLine[1:])
	}

	// slowlog
	if cmdName == "slowlog" {
		return server.slogLogger.HandleSlowlogCommand(cmdLine)
	}

	if cmdName == "dbsize" {
		return DbSize(c, server)
	}
	if cmdName == "slaveof" {
		if c != nil && c.InMultiState() {
			return protocol.MakeErrReply("cannot use slave of database within multi")
		}
		if len(cmdLine) != 3 {
			return protocol.MakeArgNumErrReply("SLAVEOF")
		}
		return server.execSlaveOf(c, cmdLine[1:])
	} else if cmdName == "command" {
		return execCommand(cmdLine[1:])
	}

	// read only slave
	role := atomic.LoadInt32(&server.role)
	if role == slaveRole && !c.IsMaster() {
		// only allow read only command, forbid all special commands except `auth` and `slaveof`
		if !isReadOnlyCommand(cmdName) {
			metrics.WriteRejectedTotal.With("readonly_slave").Inc()
			return protocol.MakeErrReply("READONLY You can't write against a read only slave.")
		}
	}

	// 写同步约束（min-replicas-to-write）：
	// 主节点只有在「健康副本」数量达到要求时才接受写命令。
	// 目的：当副本全部掉线时，主节点继续写入会在主故障时丢掉这些数据；
	// Redis 的语义是返回 NOREPLICAS 错误，由业务决定重试或降级。
	// 注意：只约束「真正改数据」的命令（IsDataWriteCommand），
	// 否则会误伤 INFO/REPLCONF，导致副本无法 ACK、约束永远无法满足（死锁）。
	if role == masterRole && server.minReplicasToWrite > 0 &&
		IsDataWriteCommand(cmdName) &&
		!server.HasEnoughReplicas(server.minReplicasToWrite, server.minReplicasMaxLag) {
		metrics.WriteRejectedTotal.With("no_replicas").Inc()
		return protocol.MakeErrReply("NOREPLICAS Not enough good replicas to write.")
	}

	// WAIT：等待至少 N 个副本确认到当前 offset（Redis 语义）。
	// 从节点直接返回 0，主节点真正等待。
	if cmdName == "wait" {
		return server.execWait(cmdLine[1:])
	}

	// special commands which cannot execute within transaction
	if cmdName == "subscribe" {
		if len(cmdLine) < 2 {
			return protocol.MakeArgNumErrReply("subscribe")
		}
		return pubsub.Subscribe(server.hub, c, cmdLine[1:])
	} else if cmdName == "publish" {
		return pubsub.Publish(server.hub, cmdLine[1:])
	} else if cmdName == "unsubscribe" {
		return pubsub.UnSubscribe(server.hub, c, cmdLine[1:])
	} else if cmdName == "bgrewriteaof" {
		if !config.Properties.AppendOnly {
			return protocol.MakeErrReply("AppendOnly is false, you can't rewrite aof file")
		}
		// aof.go imports router.go, router.go cannot import BGRewriteAOF from aof.go
		return BGRewriteAOF(server, cmdLine[1:])
	} else if cmdName == "rewriteaof" {
		if !config.Properties.AppendOnly {
			return protocol.MakeErrReply("AppendOnly is false, you can't rewrite aof file")
		}
		return RewriteAOF(server, cmdLine[1:])
	} else if cmdName == "flushall" {
		return server.flushAll()
	} else if cmdName == "flushdb" {
		if !validateArity(1, cmdLine) {
			return protocol.MakeArgNumErrReply(cmdName)
		}
		if c.InMultiState() {
			return protocol.MakeErrReply("ERR command 'FlushDB' cannot be used in MULTI")
		}
		return server.execFlushDB(c.GetDBIndex())
	} else if cmdName == "save" {
		return SaveRDB(server, cmdLine[1:])
	} else if cmdName == "bgsave" {
		return BGSaveRDB(server, cmdLine[1:])
	} else if cmdName == "select" {
		if c != nil && c.InMultiState() {
			return protocol.MakeErrReply("cannot select database within multi")
		}
		if len(cmdLine) != 2 {
			return protocol.MakeArgNumErrReply("select")
		}
		return execSelect(c, server, cmdLine[1:])
	} else if cmdName == "copy" {
		if len(cmdLine) < 3 {
			return protocol.MakeArgNumErrReply("copy")
		}
		return execCopy(server, c, cmdLine[1:])
	} else if cmdName == "replconf" {
		return server.execReplConf(c, cmdLine[1:])
	} else if cmdName == "psync" {
		return server.execPSync(c, cmdLine[1:])
	}
	// todo: support multi database transaction

	// —— 普通命令：下派到连接当前选中的库执行 ——
	dbIndex := c.GetDBIndex()
	selectedDB, errReply := server.selectDB(dbIndex)
	if errReply != nil {
		return errReply
	}

	exec := selectedDB.Exec(c, cmdLine)
	// 记录慢查询日志供 SLOWLOG 查看（未启用时连 time.Since 都省略）
	if slogOn {
		server.slogLogger.Record(cmdStart, cmdLine, c.Name())
	}
	return exec
}

// AfterClientClose does some clean after client close connection
func (server *Server) AfterClientClose(c redis.Connection) {
	pubsub.UnsubscribeAll(server.hub, c)
	if c == nil || server.masterStatus == nil {
		return
	}
	// 副本断线后必须清理其在 master 侧的在线状态。
	// 否则旧连接会一直留在 onlineSlaves/slaveMap 里：
	//   - connected_slaves 出现同一个 ip:port 重复两条；
	//   - lastAckTime 不再更新，replication_max_lag_seconds 虚高；
	//   - 每次更新还会尝试往已关闭的连接写。
	server.masterStatus.mu.Lock()
	if slave, ok := server.masterStatus.slaveMap[c]; ok {
		delete(server.masterStatus.slaveMap, c)
		delete(server.masterStatus.waitSlaves, slave)
		delete(server.masterStatus.onlineSlaves, slave)
	}
	server.masterStatus.mu.Unlock()
}

// Close graceful shutdown database
func (server *Server) Close() {
	// 通知后台任务退出（只关闭一次；closeChan 可能未初始化，需判空）
	if server.closeChan != nil {
		select {
		case <-server.closeChan:
		default:
			close(server.closeChan)
		}
	}
	// stop slaveStatus first
	server.slaveStatus.close()
	if server.persister != nil {
		server.persister.Close()
	}
	server.stopMaster()
}

func execSelect(c redis.Connection, mdb *Server, args [][]byte) redis.Reply {
	dbIndex, err := strconv.Atoi(string(args[0]))
	if err != nil {
		return protocol.MakeErrReply("ERR invalid DB index")
	}
	if dbIndex >= len(mdb.dbSet) || dbIndex < 0 {
		return protocol.MakeErrReply("ERR DB index is out of range")
	}
	c.SelectDB(dbIndex)
	return protocol.MakeOkReply()
}

func (server *Server) execFlushDB(dbIndex int) redis.Reply {
	if server.persister != nil {
		server.persister.SaveCmdLine(dbIndex, utils.ToCmdLine("FlushDB"))
	}
	return server.flushDB(dbIndex)
}

// flushDB flushes the selected database
func (server *Server) flushDB(dbIndex int) redis.Reply {
	if dbIndex >= len(server.dbSet) || dbIndex < 0 {
		return protocol.MakeErrReply("ERR DB index is out of range")
	}
	newDB := makeDB()
	server.loadDB(dbIndex, newDB)
	return &protocol.OkReply{}
}

func (server *Server) loadDB(dbIndex int, newDB *DB) redis.Reply {
	if dbIndex >= len(server.dbSet) || dbIndex < 0 {
		return protocol.MakeErrReply("ERR DB index is out of range")
	}
	oldDB := server.mustSelectDB(dbIndex)
	newDB.index = dbIndex
	newDB.addAof = oldDB.addAof // inherit oldDB
	newDB.addAofOwned = oldDB.addAofOwned
	newDB.addAofTx = oldDB.addAofTx
	newDB.aofEnabled = oldDB.aofEnabled
	server.dbSet[dbIndex].Store(newDB)
	return &protocol.OkReply{}
}

// flushAll flushes all databases.
func (server *Server) flushAll() redis.Reply {
	for i := range server.dbSet {
		server.flushDB(i)
	}
	if server.persister != nil {
		server.persister.SaveCmdLine(0, utils.ToCmdLine("FlushAll"))
	}
	return &protocol.OkReply{}
}

// selectDB —— 用途：按库号取出 *DB；越界返回错误。注意是从 atomic.Value 读取，支持整库替换。
func (server *Server) selectDB(dbIndex int) (*DB, *protocol.StandardErrReply) {
	if dbIndex >= len(server.dbSet) || dbIndex < 0 {
		return nil, protocol.MakeErrReply("ERR DB index is out of range")
	}
	return server.dbSet[dbIndex].Load().(*DB), nil
}

// mustSelectDB is like selectDB, but panics if an error occurs.
func (server *Server) mustSelectDB(dbIndex int) *DB {
	selectedDB, err := server.selectDB(dbIndex)
	if err != nil {
		panic(err)
	}
	return selectedDB
}

// ForEach traverses all the keys in the given database
func (server *Server) ForEach(dbIndex int, cb func(key string, data *database.DataEntity, expiration *time.Time) bool) {
	server.mustSelectDB(dbIndex).ForEach(cb)
}

// GetEntity returns the data entity to the given key
func (server *Server) GetEntity(dbIndex int, key string) (*database.DataEntity, bool) {
	return server.mustSelectDB(dbIndex).GetEntity(key)
}

func (server *Server) GetExpiration(dbIndex int, key string) *time.Time {
	raw, ok := server.mustSelectDB(dbIndex).ttlMap.Get(key)
	if !ok {
		return nil
	}
	expireTime, _ := raw.(time.Time)
	return &expireTime
}

// ExecMulti executes multi commands transaction Atomically and Isolated
func (server *Server) ExecMulti(conn redis.Connection, watching map[string]uint32, cmdLines []CmdLine) redis.Reply {
	// 事务内命令绕过了 Server.Exec 的单命令检查，这里补一次写约束：
	// 只要事务里包含写命令，就要求当前健康副本数达标。
	if atomic.LoadInt32(&server.role) == masterRole && server.minReplicasToWrite > 0 {
		for _, cmdLine := range cmdLines {
			if len(cmdLine) == 0 || !IsDataWriteCommand(string(cmdLine[0])) {
				continue
			}
			if !server.HasEnoughReplicas(server.minReplicasToWrite, server.minReplicasMaxLag) {
				metrics.WriteRejectedTotal.With("no_replicas").Inc()
				return protocol.MakeErrReply("NOREPLICAS Not enough good replicas to write.")
			}
			break
		}
	}
	// maxmemory：noeviction 时事务里的写命令同样拒绝；淘汰策略则触发淘汰。
	if atomic.LoadInt32(&server.memoryOverLimit) == 1 {
		for _, cmdLine := range cmdLines {
			if len(cmdLine) == 0 {
				continue
			}
			name := string(cmdLine[0])
			if !IsDataWriteCommand(name) {
				continue
			}
			if server.maxMemoryPolicy == policyNoEviction {
				if !IsDenyOOMCommand(name) {
					continue // DEL/EXPIRE 等清理命令放行
				}
				metrics.WriteRejectedTotal.With("oom").Inc()
				return protocol.MakeErrReply("OOM command not allowed when used memory > 'maxmemory'")
			}
			server.maybeEvict()
			break
		}
	}
	selectedDB, errReply := server.selectDB(conn.GetDBIndex())
	if errReply != nil {
		return errReply
	}
	return selectedDB.ExecMulti(conn, watching, cmdLines)
}

// RWLocks lock keys for writing and reading
func (server *Server) RWLocks(dbIndex int, writeKeys []string, readKeys []string) {
	server.mustSelectDB(dbIndex).RWLocks(writeKeys, readKeys)
}

// RWUnLocks unlock keys for writing and reading
func (server *Server) RWUnLocks(dbIndex int, writeKeys []string, readKeys []string) {
	server.mustSelectDB(dbIndex).RWUnLocks(writeKeys, readKeys)
}

// GetUndoLogs return rollback commands
func (server *Server) GetUndoLogs(dbIndex int, cmdLine [][]byte) []CmdLine {
	return server.mustSelectDB(dbIndex).GetUndoLogs(cmdLine)
}

// TryRWLocks 尝试获取相关 key 的锁，失败立即返回 false（不阻塞）。
func (server *Server) TryRWLocks(dbIndex int, writeKeys []string, readKeys []string) bool {
	db, errReply := server.selectDB(dbIndex)
	if errReply != nil {
		return false
	}
	return db.TryRWLocks(writeKeys, readKeys)
}

// ExecWithLock executes normal commands, invoker should provide locks
func (server *Server) ExecWithLock(conn redis.Connection, cmdLine [][]byte) redis.Reply {
	db, errReply := server.selectDB(conn.GetDBIndex())
	if errReply != nil {
		return errReply
	}
	return db.execWithLock(cmdLine)
}

// BGRewriteAOF asynchronously rewrites Append-Only-File
func BGRewriteAOF(db *Server, args [][]byte) redis.Reply {
	go db.persister.Rewrite()
	return protocol.MakeStatusReply("Background append only file rewriting started")
}

// RewriteAOF start Append-Only-File rewriting and blocked until it finished
func RewriteAOF(db *Server, args [][]byte) redis.Reply {
	err := db.persister.Rewrite()
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return protocol.MakeOkReply()
}

// SaveRDB start RDB writing and blocked until it finished
func SaveRDB(db *Server, args [][]byte) redis.Reply {
	if db.persister == nil {
		return protocol.MakeErrReply("please enable aof before using save")
	}
	rdbFilename := config.Properties.RDBFilename
	if rdbFilename == "" {
		rdbFilename = "dump.rdb"
	}
	err := db.persister.GenerateRDB(rdbFilename)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return protocol.MakeOkReply()
}

// BGSaveRDB asynchronously save RDB
func BGSaveRDB(db *Server, args [][]byte) redis.Reply {
	if db.persister == nil {
		return protocol.MakeErrReply("please enable aof before using save")
	}
	go func() {
		defer func() {
			if err := recover(); err != nil {
				logger.Error(err)
			}
		}()
		rdbFilename := config.Properties.RDBFilename
		if rdbFilename == "" {
			rdbFilename = "dump.rdb"
		}
		err := db.persister.GenerateRDB(rdbFilename)
		if err != nil {
			logger.Error(err)
		}
	}()
	return protocol.MakeStatusReply("Background saving started")
}

// GetDBSize returns keys count and ttl key count
func (server *Server) GetDBSize(dbIndex int) (int, int) {
	db := server.mustSelectDB(dbIndex)
	return db.data.Len(), db.ttlMap.Len()
}

// startReplCron —— 用途：启动复制相关定时任务。
//
// 两个独立周期：
//   - 10s：主节点心跳(ping)、从节点超时检测（与原实现一致）；
//   - 1s ：从节点向主节点上报 REPLCONF ACK。
//
// 为什么 ACK 要独立成 1s：
//
//	min-replicas-to-write 的「健康」判定依赖 lastAckTime；如果 ACK 也要等 10s，
//	副本刚上线/轻微抖动就会被误判为不健康，写请求会被误拒。
func (server *Server) startReplCron() {
	go func(mdb *Server) {
		slowTicker := time.NewTicker(10 * time.Second)
		ackTicker := time.NewTicker(time.Second)
		metricsTicker := time.NewTicker(5 * time.Second)
		defer slowTicker.Stop()
		defer ackTicker.Stop()
		defer metricsTicker.Stop()
		for {
			select {
			case <-slowTicker.C:
				mdb.slaveCron()
				mdb.masterCron()
			case <-metricsTicker.C:
				mdb.updateMetrics()
			case <-ackTicker.C:
				if mdb.slaveStatus != nil {
					if err := mdb.slaveStatus.sendAck2Master(); err != nil {
						logger.Error("send replication ack failed: " + err.Error())
					}
				}
				mdb.trimBacklog()
			}
		}
	}(server)
}

// GetAvgTTL Calculate the average expiration time of keys
func (server *Server) GetAvgTTL(dbIndex, randomKeyCount int) int64 {
	var ttlCount int64
	db := server.mustSelectDB(dbIndex)
	keys := db.data.RandomKeys(randomKeyCount)
	for _, k := range keys {
		t := time.Now()
		rawExpireTime, ok := db.ttlMap.Get(k)
		if !ok {
			continue
		}
		expireTime, _ := rawExpireTime.(time.Time)
		// if the key has already reached its expiration time during calculation, ignore it
		if expireTime.Sub(t).Microseconds() > 0 {
			ttlCount += expireTime.Sub(t).Microseconds()
		}
	}
	return ttlCount / int64(len(keys))
}

func (server *Server) SetKeyInsertedCallback(cb database.KeyEventCallback) {
	server.insertCallback = cb
	for i := range server.dbSet {
		db := server.mustSelectDB(i)
		db.insertCallback = cb
	}

}

func (server *Server) SetKeyDeletedCallback(cb database.KeyEventCallback) {
	server.deleteCallback = cb
	for i := range server.dbSet {
		db := server.mustSelectDB(i)
		db.deleteCallback = cb
	}
}
