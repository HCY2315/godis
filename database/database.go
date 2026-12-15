// Package database is a memory database with redis compatible interface
package database

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/datastruct/dict"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/timewheel"
	"github.com/hdt3213/godis/redis/protocol"
)

// 字典分片数：传给 dict.MakeConcurrent 作为“初始分片数”（内部会向上取整到 2 的幂）。
//
// 历史原因这里曾是 1<<16，且每个 DB 都建 3 张这样的表：
//
//	16 DB × 3 表 × 65536 分片 = 300 多万个分片，
//
// 仅空实例的 Go 堆就接近 200MB，导致 maxmemory 设小一点就永远超限。
// 现在改成每张表 8192 分片（16 DB × 3 表 ≈ 39 万），空实例内存约 30MB；
// 相比 1024 分片能显著降低高并发下的锁竞争，同时远低于原来的 300 万。
const (
	dataDictSize = 1 << 13
	ttlDictSize  = 1 << 8
)

// coarseNowUnix 是「秒级粗粒度时钟」，供近似 LRU 使用。
//
// 为什么不用 time.Now()：
//
//	每条命令都会访问多个 key，如果每次访问都调 time.Now()（~几十 ns + 时钟读取），
//	在高 QPS 下会变成可观的固定开销。LRU 只需要秒级精度，
//	因此用一个后台协程每秒刷新一次，热路径只做一次原子读。
var coarseNowUnix int64 = time.Now().Unix()

func init() {
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			atomic.StoreInt64(&coarseNowUnix, time.Now().Unix())
		}
	}()
}

// DB —— 命名含义：单个数据库（redis 有 16 个，用下标区分）。
// 用途：存数据、执行命令、维护过期时间与 WATCH 版本号。
// 三个 dict 都用 ConcurrentDict（分片并发哈希），使不同 key 可并行访问。
type DB struct {
	index int
	// data —— 主数据表：key -> *DataEntity
	data *dict.ConcurrentDict
	// ttlMap —— 过期表：key -> expireTime (time.Time)
	ttlMap *dict.ConcurrentDict
	// versionMap —— 版本表：key -> version(uint32)，用于 WATCH 的乐观锁
	versionMap *dict.ConcurrentDict

	// addAof —— 命名含义：将命令追加到 AOF 的函数（未开启 AOF 时是空函数）。
	addAof func(CmdLine)
	// addAofOwned —— 与 addAof 相同，但允许在 AOF 真正写完后归还 CmdLine 切片。
	addAofOwned func(CmdLine, *[][]byte)
	// addAofTx —— 事务成功提交后一次性写入 MULTI ... EXEC 原子批次。
	addAofTx func([]CmdLine)
	// aofEnabled —— 是否真的需要写 AOF/复制 backlog。
	// 未开启时命令层可以跳过 ToCmdLine 的构造，省掉每条写命令的分配。
	aofEnabled bool

	// 键事件回调：键插入/删除时触发
	insertCallback database.KeyEventCallback
	deleteCallback database.KeyEventCallback
}

// ExecFunc is interface for command executor
// args don't include cmd line
type ExecFunc func(db *DB, args [][]byte) redis.Reply

// PreFunc analyses command line when queued command to `multi`
// returns related write keys and read keys
type PreFunc func(args [][]byte) ([]string, []string)

// CmdLine is alias for [][]byte, represents a command line
type CmdLine = [][]byte

// UndoFunc returns undo logs for the given command line
// execute from head to tail when undo
type UndoFunc func(db *DB, args [][]byte) []CmdLine

// makeDB —— 命名含义：创建一个数据库实例（带完整能力）。
// 用途：每个 DB 都由三张并发哈希表 + 一个 AOF 回调和若干键事件回调组成：
//   - data       主数据表：真正存 key -> *DataEntity；
//   - ttlMap     过期表：key -> 到期时间，配合 timewheel 实现过期删除；
//   - versionMap 版本表：key -> 版本号，WATCH/EXEC 的乐观锁依据；
//   - addAof     写命令落 AOF 的函数，此处先给一个空实现（未开启 AOF 时就是空函数，
//     开启后在 bindPersister 里被替换成真正的持久化调用）。
//
// 注意：三张表各自独立分片，浅并行；它们之间不做事务保证，一致性由“按 key 加锁”保证。
func makeDB() *DB {
	db := &DB{
		data:       dict.MakeConcurrent(dataDictSize),
		ttlMap:     dict.MakeConcurrent(ttlDictSize),
		versionMap: dict.MakeConcurrent(dataDictSize),
		addAof:     func(line CmdLine) {}, // 空 AOF 回调（占位，开启持久化后被替换）
		addAofTx:   func(lines []CmdLine) {},
	}
	return db
}

// makeBasicDB —— 命名含义：只带基本能力的 DB，供 AOF 重写等临时场景使用。
// 与 makeDB 的区别：不挂插入/删除回调（不参与 pubsub、集群迁移等），更轻量；
// 由 MakeAuxiliaryServer 使用，用一个空库来承载重写期间的数据。
func makeBasicDB() *DB {
	db := &DB{
		data:       dict.MakeConcurrent(dataDictSize),
		ttlMap:     dict.MakeConcurrent(ttlDictSize),
		versionMap: dict.MakeConcurrent(dataDictSize),
		addAof:     func(line CmdLine) {},
		addAofTx:   func(lines []CmdLine) {},
	}
	return db
}

// Exec —— 用途：在“单个数据库”内执行命令。
// 先拦截事务控制命令（MULTI/DISCARD/EXEC/WATCH），若处于 MULTI 中则改为入队，
// 否则走普通命令执行路径。
func (db *DB) Exec(c redis.Connection, cmdLine [][]byte) redis.Reply {
	// 事务控制命令及其它不能放入事务队列的命令
	cmdName := lowerCommandName(cmdLine[0])
	if cmdName == "multi" {
		if len(cmdLine) != 1 {
			return protocol.MakeArgNumErrReply(cmdName)
		}
		return StartMulti(c)
	} else if cmdName == "discard" {
		if len(cmdLine) != 1 {
			return protocol.MakeArgNumErrReply(cmdName)
		}
		return DiscardMulti(c)
	} else if cmdName == "exec" {
		if len(cmdLine) != 1 {
			return protocol.MakeArgNumErrReply(cmdName)
		}
		return execMulti(db, c)
	} else if cmdName == "watch" {
		if !validateArity(-2, cmdLine) {
			return protocol.MakeArgNumErrReply(cmdName)
		}
		return Watch(db, c, cmdLine[1:])
	}
	if c != nil && c.InMultiState() {
		return EnqueueCmd(c, cmdLine)
	}

	return db.execNormalCommand(cmdLine)
}

// execNormalCommand —— 用途：执行一条普通命令的完整流程。
// 流程：查表 → 校验参数 → 提取读写 key → 更新版本号 → 按 key 加锁 → 执行 → 解锁。
// 【性能关键点】这里的 addVersion + 构造写 key 的 map 锁是每条命令的固定开销。
func (db *DB) execNormalCommand(cmdLine [][]byte) redis.Reply {
	cmd, ok := lookupCommand(cmdLine[0])
	if !ok {
		cmdName := strings.ToLower(string(cmdLine[0]))
		return protocol.MakeErrReply("ERR unknown command '" + cmdName + "'")
	}
	if !validateArity(cmd.arity, cmdLine) {
		return protocol.MakeArgNumErrReply(cmd.name)
	}

	// 单 key 快路径：绝大多数命令只需要锁第一个参数对应的 key。
	// 省掉 prepare 返回的 []string、去重和排序，同时避免一次切片分配。
	if cmd.keyMode != 0 {
		if cmd.keyMode == 1 {
			key := string(cmdLine[1])
			db.addVersionOne(key)
			db.data.LockKey(key, true)
			defer db.data.UnlockKey(key, true)
		} else {
			// 读命令的 key 只用于加锁，不需要存进任何 map：
			// 直接按 []byte 计算分片并加锁，省掉 key string 分配。
			db.data.LockKeyBytes(cmdLine[1], false)
			defer db.data.UnlockKeyBytes(cmdLine[1], false)
		}
		return cmd.executor(db, cmdLine[1:])
	}

	// prepare 解析出该命令要写/读哪些 key
	prepare := cmd.prepare
	write, read := prepare(cmdLine[1:])
	// 为 WATCH 机制递增写 key 的版本号
	db.addVersion(write...)
	// 按 key 加读写锁（分片锁，不同 key 可并行，热点 key 会串行）
	db.RWLocks(write, read)
	defer db.RWUnLocks(write, read)
	// 真正执行命令
	fun := cmd.executor
	return fun(db, cmdLine[1:])
}

// execWithLock executes normal commands, invoker should provide locks
func (db *DB) execWithLock(cmdLine [][]byte) redis.Reply {
	cmdName := strings.ToLower(string(cmdLine[0]))
	cmd, ok := cmdTable[cmdName]
	if !ok {
		return protocol.MakeErrReply("ERR unknown command '" + cmdName + "'")
	}
	if !validateArity(cmd.arity, cmdLine) {
		return protocol.MakeArgNumErrReply(cmd.name)
	}
	fun := cmd.executor
	return fun(db, cmdLine[1:])
}

func validateArity(arity int, cmdArgs [][]byte) bool {
	argNum := len(cmdArgs)
	if arity >= 0 {
		return argNum == arity
	}
	return argNum >= -arity
}

/* ---- Data Access ----- */

// GetEntity returns DataEntity bind to given key
func (db *DB) GetEntity(key string) (*database.DataEntity, bool) {
	raw, ok := db.data.GetWithLock(key)
	if !ok {
		return nil, false
	}
	if db.IsExpired(key) {
		return nil, false
	}
	entity, _ := raw.(*database.DataEntity)
	// 近似 LRU：记录最近访问的「秒」，只在跨秒时写一次。
	now := atomic.LoadInt64(&coarseNowUnix)
	if now > atomic.LoadInt64(&entity.LastAccess) {
		atomic.StoreInt64(&entity.LastAccess, now)
	}
	return entity, true
}

// GetEntityBytes —— GetEntity 的 []byte key 版本，避免读路径构造 key string。
func (db *DB) GetEntityBytes(key []byte) (*database.DataEntity, bool) {
	raw, ok := db.data.GetWithLockBytes(key)
	if !ok {
		return nil, false
	}
	if db.isExpiredBytes(key) {
		return nil, false
	}
	entity, _ := raw.(*database.DataEntity)
	now := atomic.LoadInt64(&coarseNowUnix)
	if now > atomic.LoadInt64(&entity.LastAccess) {
		atomic.StoreInt64(&entity.LastAccess, now)
	}
	return entity, true
}

// isExpiredBytes —— IsExpired 的 []byte 版本；只有真正过期时才构造 key string 删除。
func (db *DB) isExpiredBytes(key []byte) bool {
	rawExpireTime, ok := db.ttlMap.GetWithLockBytes(key)
	if !ok {
		return false
	}
	expireTime, _ := rawExpireTime.(time.Time)
	if time.Now().After(expireTime) {
		db.Remove(string(key))
		return true
	}
	return false
}

// getAsXBytes helpers 放在各自类型文件里；这里提供通用 entity 读取。

// GetRawEntity 与 GetEntity 相同，但不会刷新 LastAccess。
// 供内存淘汰采样使用：采样本身不应把 key 变“新”，否则 LRU 会失真。
func (db *DB) GetRawEntity(key string) (*database.DataEntity, bool) {
	raw, ok := db.data.GetWithLock(key)
	if !ok {
		return nil, false
	}
	if db.IsExpired(key) {
		return nil, false
	}
	entity, _ := raw.(*database.DataEntity)
	return entity, true
}

// RandomKeys 返回至多 n 个随机 key（可能重复），用于内存淘汰与 TTL 统计。
func (db *DB) RandomKeys(n int) []string {
	return db.data.RandomKeys(n)
}

// PutEntity a DataEntity into DB
func (db *DB) PutEntity(key string, entity *database.DataEntity) int {
	entity.LastAccess = atomic.LoadInt64(&coarseNowUnix)
	ret := db.data.PutWithLock(key, entity)
	// db.insertCallback may be set as nil, during `if` and actually callback
	// so introduce a local variable `cb`
	if cb := db.insertCallback; ret > 0 && cb != nil {
		cb(db.index, key, entity)
	}
	return ret
}

// PutIfExists edit an existing DataEntity
func (db *DB) PutIfExists(key string, entity *database.DataEntity) int {
	entity.LastAccess = atomic.LoadInt64(&coarseNowUnix)
	return db.data.PutIfExistsWithLock(key, entity)
}

// PutIfAbsent insert an DataEntity only if the key not exists
func (db *DB) PutIfAbsent(key string, entity *database.DataEntity) int {
	entity.LastAccess = atomic.LoadInt64(&coarseNowUnix)
	ret := db.data.PutIfAbsentWithLock(key, entity)
	// db.insertCallback may be set as nil, during `if` and actually callback
	// so introduce a local variable `cb`
	if cb := db.insertCallback; ret > 0 && cb != nil {
		cb(db.index, key, entity)
	}
	return ret
}

// Remove the given key from db
func (db *DB) Remove(key string) {
	raw, deleted := db.data.RemoveWithLock(key)
	db.ttlMap.Remove(key)
	taskKey := genExpireTask(key)
	timewheel.Cancel(taskKey)
	if cb := db.deleteCallback; cb != nil {
		var entity *database.DataEntity
		if deleted > 0 {
			entity = raw.(*database.DataEntity)
		}
		cb(db.index, key, entity)
	}
}

// Removes the given keys from db
func (db *DB) Removes(keys ...string) (deleted int) {
	deleted = 0
	for _, key := range keys {
		_, exists := db.data.GetWithLock(key)
		if exists {
			db.Remove(key)
			deleted++
		}
	}
	return deleted
}

// Flush clean database
// deprecated
// for test only
func (db *DB) Flush() {
	db.data.Clear()
	db.ttlMap.Clear()
}

/* ---- Lock Function ----- */

// RWLocks lock keys for writing and reading
func (db *DB) RWLocks(writeKeys []string, readKeys []string) {
	db.data.RWLocks(writeKeys, readKeys)
}

// TryRWLocks 尝试获取相关 key 的锁，失败立即返回 false（不阻塞）。
func (db *DB) TryRWLocks(writeKeys []string, readKeys []string) bool {
	return db.data.TryRWLocks(writeKeys, readKeys)
}

// RWUnLocks unlock keys for writing and reading
func (db *DB) RWUnLocks(writeKeys []string, readKeys []string) {
	db.data.RWUnLocks(writeKeys, readKeys)
}

/* ---- TTL Functions ---- */

func genExpireTask(key string) string {
	return "expire:" + key
}

// Expire sets ttlCmd of key
func (db *DB) Expire(key string, expireTime time.Time) {
	db.ttlMap.Put(key, expireTime)
	taskKey := genExpireTask(key)
	timewheel.At(expireTime, taskKey, func() {
		keys := []string{key}
		db.RWLocks(keys, nil)
		defer db.RWUnLocks(keys, nil)
		// check-lock-check, ttl may be updated during waiting lock
		logger.Info("expire " + key)
		rawExpireTime, ok := db.ttlMap.Get(key)
		if !ok {
			return
		}
		expireTime, _ := rawExpireTime.(time.Time)
		expired := time.Now().After(expireTime)
		if expired {
			db.Remove(key)
		}
	})
}

// Persist cancel ttlCmd of key
func (db *DB) Persist(key string) {
	// 只有确实存在 TTL 时才需要拼 taskKey 并取消时间轮任务；
	// SET 等写命令每次都会调用 Persist，无 TTL 是常态，这里必须走快路径。
	if _, removed := db.ttlMap.Remove(key); removed > 0 {
		timewheel.Cancel(genExpireTask(key))
	}
}

// IsExpired check whether a key is expired
func (db *DB) IsExpired(key string) bool {
	rawExpireTime, ok := db.ttlMap.Get(key)
	if !ok {
		return false
	}
	expireTime, _ := rawExpireTime.(time.Time)
	expired := time.Now().After(expireTime)
	if expired {
		db.Remove(key)
	}
	return expired
}

/* --- add version --- */

// addVersionOne —— 单 key 版本的 addVersion，避免构造切片。
func (db *DB) addVersionOne(key string) {
	versionCode := db.GetVersion(key)
	db.versionMap.Put(key, versionCode+1)
}

func (db *DB) addVersion(keys ...string) {
	for _, key := range keys {
		versionCode := db.GetVersion(key)
		db.versionMap.Put(key, versionCode+1)
	}
}

// GetVersion returns version code for given key
func (db *DB) GetVersion(key string) uint32 {
	entity, ok := db.versionMap.Get(key)
	if !ok {
		return 0
	}
	return entity.(uint32)
}

// ForEach traverses all the keys in the database
func (db *DB) ForEach(cb func(key string, data *database.DataEntity, expiration *time.Time) bool) {
	db.data.ForEach(func(key string, raw interface{}) bool {
		entity, _ := raw.(*database.DataEntity)
		var expiration *time.Time
		rawExpireTime, ok := db.ttlMap.Get(key)
		if ok {
			expireTime, _ := rawExpireTime.(time.Time)
			expiration = &expireTime
		}

		return cb(key, entity, expiration)
	})
}
