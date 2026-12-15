/*
 * AOF（Append Only File）持久化。
 * 阶段定位：持久化阶段。每执行一条写命令，就把命令本身追加到 AOF 文件；
 * 重启时重放这些命令即可恢复数据。
 * 命名说明：
 *   Persister —— 持久化器，负责把命令写入文件
 *   payload   —— 投递给写盘 goroutine 的“一条待落盘命令”
 *   Listener  —— 监听者，命令落盘后可转发给从节点等
 * 三点核心机制：aofChan 异步队列、pausingAof 暂停锁（供重写用）、支持 always/everysec 两种 fsync。
 */
package aof

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	rdb "github.com/hdt3213/rdb/core"

	"github.com/hdt3213/godis/config"

	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/parser"
	"github.com/hdt3213/godis/redis/protocol"
)

// CmdLine is alias for [][]byte, represents a command line
type CmdLine = [][]byte

const (
	aofQueueSize = 1 << 16
)

/*
 * AOF 落盘策略（对应配置 appendfsync）。
 * 背景：file.Write() 只是写进操作系统的页缓存(内存)，不等于落盘；file.Sync()(即 fsync)
 * 才强制刷到物理磁盘。区别在于何时调用这个较慢的 fsync：
 *   always   —— 每条写命令后都 fsync（同步）。进程崩、断电都不丢，但每条命令都要等磁盘，最慢。
 *   everysec —— 后台每秒 fsync 一次。性能接近不刷盘，崩溃最多丢约 1 秒的写命令（推荐默认）。
 *   no       —— 从不主动 fsync，交给 OS 决定。最快，但断电可能丢较多数据。
 * 注意：进程崩溃时三种都不会丢（数据还在 OS 缓存）；fsync 主要防的是断电/系统崩溃。
 */
const (
	// FsyncAlways —— 每条命令都 fsync：最安全，但受磁盘 IOPS 限制，是性能杀手。
	FsyncAlways = "always"
	// FsyncEverySec —— 每秒 fsync 一次：性能与安全的折中。
	// 这也是 Redis 的默认值；Godis 示例配置采用同一策略，但属于各自独立的取舍。
	FsyncEverySec = "everysec"
	// FsyncNo —— 交给操作系统决定何时 fsync：最快，最不安全。
	FsyncNo = "no"
)

// payload —— 一条待写入 AOF 的命令载荷。
//
// 为什么用值类型而不是 *payload：
//   - channel 缓冲区会直接保存值，Send 不再需要为每条命令分配一个对象；
//   - payload 只在 AOF 写盘 goroutine 与 SaveCmdLine 之间传递，拷贝 32B 很便宜。
type payload struct {
	cmdLine CmdLine
	dbIndex int
	// lineBuf 非空表示 cmdLine 借自命令切片池，写盘 + listeners 后归还。
	lineBuf *[][]byte
	// txCmds 非空表示这是一次事务提交：写盘/复制时包成 MULTI ... EXEC。
	txCmds []CmdLine
}

func releasePayload(p *payload) {
	if p.lineBuf != nil {
		ReleaseLineBuf(p.lineBuf)
		p.lineBuf = nil
	}
}

// lineBufPool 复用 CmdLine 的 [][]byte 头部数组。
// 存 *[][]byte 而不是 [][]byte：避免把切片装箱进 interface 时再分配一次。
var lineBufPool = sync.Pool{
	New: func() interface{} {
		b := make([][]byte, 0, 8)
		return &b
	},
}

// AcquireLineBuf —— 借一个至少能放 size 个元素的 CmdLine 头部数组。
func AcquireLineBuf(size int) *[][]byte {
	buf := lineBufPool.Get().(*[][]byte)
	if cap(*buf) < size {
		*buf = make([][]byte, 0, size+4)
	}
	*buf = (*buf)[:size]
	return buf
}

// ReleaseLineBuf —— 清空引用后归还，避免池子延长请求缓冲的生命周期。
func ReleaseLineBuf(buf *[][]byte) {
	for i := range *buf {
		(*buf)[i] = nil
	}
	*buf = (*buf)[:0]
	lineBufPool.Put(buf)
}

// Listener will be called-back after receiving a aof payload
// with a listener we can forward the updates to slave nodes etc.
type Listener interface {
	// Callback will be called-back after receiving a aof payload
	Callback([]CmdLine)
}

// Persister —— 命名含义：AOF 持久化器。
// 用途：接收命令（SaveCmdLine）→ 入 aofChan 队列 → 后台 goroutine 串行写文件。
// 关键字段说明见下方注释。
type Persister struct {
	ctx        context.Context
	cancel     context.CancelFunc
	db         database.DBEngine        // 存储引擎（重写/加载时用）
	tmpDBMaker func() database.DBEngine // 生成临时库的工厂（重写时用）
	// aofChan —— 命名含义：接收待落盘命令的通道（listenCmd 从这里读）。
	// 缓冲 1<<16 条：对 1M QPS 也是约 65ms 的削峰能力，同时避免值类型 payload
	// 在超大缓冲下占用过多常驻内存。
	aofChan chan payload
	// aofFile —— AOF 文件句柄
	aofFile *os.File
	// aofFilename —— AOF 文件路径
	aofFilename string
	// aofFsync —— fsync 策略（always/everysec/no）
	aofFsync string
	// aofFinished —— 关闭时用来等待写盘 goroutine 处理完剩余命令
	aofFinished chan struct{}
	// pausingAof —— 重写 AOF 期间暂停正常写入用的锁
	pausingAof sync.Mutex
	// sendMu/closed —— 关闭保护。SaveCmdLineOwned 持 RLock 投递/写盘，
	// Close 持 Lock 后置 closed 并关闭 aofChan，避免关闭期间 panic: send on closed channel。
	sendMu    sync.RWMutex
	closed    bool
	currentDB int
	// listeners —— 命令落盘后的回调方（如主从复制的 master 向 slave 转发）
	listeners map[Listener]struct{}
	// buffer —— 复用的命令缓冲，减少分配
	buffer []CmdLine
	// writeBuf —— 复用的 RESP 字节缓冲，批量写 AOF 时避免逐条分配
	writeBuf []byte
	// aofBaseSize —— 上次重写/启动时的 AOF 大小，用于自动重写阈值（原子读写）。
	aofBaseSize int64
	// rewriting —— 防止自动/手动重写并发执行（用于自动重写检查和指标）。
	rewriting atomic.Bool
	// maintenance —— 串行化 AOF 重写、RDB 生成、复制全量快照等维护操作。
	maintenance sync.Mutex
	// 自动重写阈值在构造时固化，避免后台协程读取可变的全局配置。
	autoRewritePercentage int
	autoRewriteMinSize    int64
	autoRewriteOnce       sync.Once
}

// Size 返回当前 AOF 文件大小（字节）；文件不可用时返回 0。
// 供 /metrics 暴露 `godis_aof_size_bytes`，便于做磁盘容量告警。
func (persister *Persister) Size() int64 {
	if persister.aofFile == nil {
		return 0
	}
	info, err := persister.aofFile.Stat()
	if err != nil {
		return 0
	}
	return info.Size()
}

// BaseSize —— 上次重写/启动时的 AOF 大小。
func (persister *Persister) BaseSize() int64 {
	return atomic.LoadInt64(&persister.aofBaseSize)
}

// NewPersister —— 用途：创建一个 AOF 持久化器，是启用 AOF 的入口。
// 参数：
//
//	db          存储引擎（加载时重放命令、重写时用）
//	filename    AOF 文件路径
//	load        true=构造时立即重放已有 AOF 恢复数据（启动时用 true）
//	fsync       落盘策略：always/everysec/no
//	tmpDBMaker  生成临时库的工厂（AOF 重写时用）
//
// 流程：先（可选）LoadAof 重放旧命令 → 以追加方式打开文件 → 起后台 goroutine 串行写盘 →
// 若是 everysec 策略再起一个每秒 fsync 的定时任务。
// 它名义上叫"AOF 持久化器"，但实际是 Godis 的「写命令流中枢」：AOF 落盘、RDB 生成、AOF 重写、主从复制，四条链路都从它这里过。
func NewPersister(db database.DBEngine, filename string, load bool, fsync string, tmpDBMaker func() database.DBEngine) (*Persister, error) {
	persister := &Persister{}
	persister.aofFilename = filename
	persister.aofFsync = strings.ToLower(fsync)
	persister.db = db
	persister.tmpDBMaker = tmpDBMaker
	persister.currentDB = 0
	if config.Properties != nil {
		persister.autoRewritePercentage = config.Properties.AutoAofRewritePercentage
		persister.autoRewriteMinSize = config.Properties.AutoAofRewriteMinSize
	}
	// 【加载阶段】重放已有 AOF：把文件里的命令逐条 db.Exec 一遍，恢复全部数据
	if load {
		persister.LoadAof(0)
	}
	// 以“追加 + 创建 + 读写”方式打开文件（不存在则新建）
	aofFile, err := os.OpenFile(persister.aofFilename, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	persister.aofFile = aofFile
	if info, statErr := aofFile.Stat(); statErr == nil {
		atomic.StoreInt64(&persister.aofBaseSize, info.Size())
	}
	persister.aofChan = make(chan payload, aofQueueSize) // 写命令的异步队列
	persister.aofFinished = make(chan struct{})
	persister.listeners = make(map[Listener]struct{})
	// 【写入阶段】后台 goroutine：从 aofChan 取命令并串行写入文件（见 listenCmd/writeAof）
	go func() {
		persister.listenCmd()
	}()
	ctx, cancel := context.WithCancel(context.Background())
	persister.ctx = ctx
	persister.cancel = cancel
	// fsync every second if needed
	if persister.aofFsync == FsyncEverySec {
		persister.fsyncEverySecond()
	}
	// 主服务启动时直接开启自动重写；从节点全量同步后新建的 persister
	// 需要显式调用 StartAutoRewrite（load=false 是为了避免重复重放 RDB 数据）。
	if load {
		persister.StartAutoRewrite()
	}
	return persister, nil
}

// StartAutoRewrite 启动后台自动重写检查（幂等）。
// 供主从全量同步后重建 persister 时调用：若不启动，从节点的 AOF 会无限增长。
func (persister *Persister) StartAutoRewrite() {
	persister.autoRewriteOnce.Do(func() {
		if persister.autoRewritePercentage <= 0 || persister.autoRewriteMinSize <= 0 {
			return
		}
		go persister.autoRewriteLoop()
	})
}

// RemoveListener removes a listener from aof handler, so we can close the listener
func (persister *Persister) RemoveListener(listener Listener) {
	persister.pausingAof.Lock()
	defer persister.pausingAof.Unlock()
	delete(persister.listeners, listener)
}

// rawAppender 是支持直接追加原始复制流字节的 listener（如主节点心跳 ping）。
type rawAppender interface {
	AppendRaw(raw []byte)
}

// AppendRawToListeners 在暂停 AOF 写的临界区内把原始字节追加给所有 listener。
// 复制心跳必须走这里：如果直接改 masterStatus.backlog，backlog 重写期间
// 新 listener 的 backlog 会漏掉这段字节，导致新旧流 offset 错位。
func (persister *Persister) AppendRawToListeners(raw []byte) {
	persister.pausingAof.Lock()
	defer persister.pausingAof.Unlock()
	for listener := range persister.listeners {
		if a, ok := listener.(rawAppender); ok {
			a.AppendRaw(raw)
		}
	}
}

// ReplaceListener 在暂停 AOF 写的临界区内替换 listener，并执行 hook。
//
// 为什么需要这个原子操作：
//   - writeBatch 的加锁顺序是 pausingAof -> listener.Callback -> masterStatus.mu；
//   - 复制 backlog 重写需要同时替换 listener 和 backlog，如果调用方先持
//     masterStatus.mu 再调用 RemoveListener（内部要 pausingAof），就会与
//     writeBatch 形成 ABBA 死锁（压力测试中会把整个节点卡死）。
//   - 统一在这里按 pausingAof -> hook 的顺序执行，hook 里可以安全拿 masterStatus.mu。
func (persister *Persister) ReplaceListener(oldListener, newListener Listener, hook func()) {
	persister.pausingAof.Lock()
	defer persister.pausingAof.Unlock()
	if oldListener != nil {
		delete(persister.listeners, oldListener)
	}
	if newListener != nil {
		persister.listeners[newListener] = struct{}{}
	}
	if hook != nil {
		hook()
	}
}

// SaveCmdLine —— 用途：把一条命令交给 AOF 处理。
// always 策略：直接同步写（调用方阻塞）；其它策略：投进 channel 由后台 goroutine 写。
func (persister *Persister) SaveCmdLine(dbIndex int, cmdLine CmdLine) {
	persister.SaveCmdLineOwned(dbIndex, cmdLine, nil)
}

// SaveCmdLineOwned —— 与 SaveCmdLine 相同；lineBuf 非空时表示 cmdLine
// 借自池子，persister 在落盘和 listeners 处理完后负责归还。
func (persister *Persister) SaveCmdLineOwned(dbIndex int, cmdLine CmdLine, lineBuf *[][]byte) {
	p := payload{cmdLine: cmdLine, dbIndex: dbIndex, lineBuf: lineBuf}
	// 关闭保护：RLock 覆盖整个投递（包括可能阻塞的 channel send），
	// Close 必须等所有在途投递完成后才能关闭 aofChan / aofFile。
	persister.sendMu.RLock()
	defer persister.sendMu.RUnlock()
	if persister.closed {
		releasePayload(&p)
		return
	}
	// 加载 AOF 期间 aofChan 被临时置 nil，避免加载的命令又写回文件
	if persister.aofChan == nil {
		releasePayload(&p)
		return
	}

	if persister.aofFsync == FsyncAlways {
		persister.writeBatch([]payload{p})
		releasePayload(&p)
		return
	}

	// 异步：交给 listenCmd goroutine 串行写
	persister.aofChan <- p
}

// SaveTransaction —— 把一次成功提交的事务作为原子单元交给 AOF 与复制。
// cmdLines 必须是已经深拷贝、归 Persister 所有的命令切片。
// 写盘时编码为 MULTI + cmdLines + EXEC：即使崩溃截断在事务中间，
// AOF 重放也只会把已经解析到的命令留在 MULTI 队列里，不会执行半个事务。
func (persister *Persister) SaveTransaction(dbIndex int, cmdLines []CmdLine) {
	if len(cmdLines) == 0 {
		return
	}
	p := payload{dbIndex: dbIndex, txCmds: cmdLines}
	persister.sendMu.RLock()
	defer persister.sendMu.RUnlock()
	if persister.closed || persister.aofChan == nil {
		return
	}
	if persister.aofFsync == FsyncAlways {
		persister.writeBatch([]payload{p})
		return
	}
	persister.aofChan <- p
}

var (
	multiCmdLine = CmdLine{[]byte("MULTI")}
	execCmdLine  = CmdLine{[]byte("EXEC")}
)

// aofBatchSize 是单次 AOF 写入最多合并的命令数。
// 吞吐来自把「每条命令一次 write」变成「每批一次 write」；
// 上限避免一批占用过多内存/延迟过大。
const aofBatchSize = 256

// listenCmd —— 后台 goroutine：从 channel 取命令，攒批后一次写入。
func (persister *Persister) listenCmd() {
	batch := make([]payload, 0, aofBatchSize)
	closed := false
	for !closed {
		p, ok := <-persister.aofChan
		if !ok {
			break
		}
		batch = append(batch[:0], p)
		// 非阻塞地继续取，最多凑满 aofBatchSize 条。
	drain:
		for len(batch) < aofBatchSize {
			select {
			case p, ok := <-persister.aofChan:
				if !ok {
					closed = true
					break drain
				}
				batch = append(batch, p)
			default:
				break drain
			}
		}
		persister.writeBatch(batch)
		for i := range batch {
			releasePayload(&batch[i])
		}
	}
	persister.aofFinished <- struct{}{}
}

// writeBatch —— 把一批命令编码进同一个缓冲区，一次 Write 落盘。
// 同时把整批命令交给 listeners（主从复制）一次处理，减少回调次数。
func (persister *Persister) writeBatch(payloads []payload) {
	if len(payloads) == 0 {
		return
	}
	persister.pausingAof.Lock() // 阻止其它 goroutine 在此期间暂停/重写 AOF
	defer persister.pausingAof.Unlock()

	persister.buffer = persister.buffer[:0]     // 复用的命令列表
	persister.writeBuf = persister.writeBuf[:0] // 复用的 RESP 字节缓冲
	curDB := persister.currentDB
	for _, p := range payloads {
		// 保证 AOF 文件里当前库号正确
		if p.dbIndex != curDB {
			selectCmd := utils.ToCmdLine("SELECT", strconv.Itoa(p.dbIndex))
			persister.buffer = append(persister.buffer, selectCmd)
			persister.writeBuf = protocol.AppendMultiBulk(persister.writeBuf, selectCmd)
			curDB = p.dbIndex
		}
		if len(p.txCmds) > 0 {
			// 事务作为连续字节写入同一个 writeBuf：MULTI ... EXEC。
			persister.buffer = append(persister.buffer, multiCmdLine)
			persister.writeBuf = protocol.AppendMultiBulk(persister.writeBuf, multiCmdLine)
			for _, line := range p.txCmds {
				persister.buffer = append(persister.buffer, line)
				persister.writeBuf = protocol.AppendMultiBulk(persister.writeBuf, line)
			}
			persister.buffer = append(persister.buffer, execCmdLine)
			persister.writeBuf = protocol.AppendMultiBulk(persister.writeBuf, execCmdLine)
			continue
		}
		persister.buffer = append(persister.buffer, p.cmdLine)
		persister.writeBuf = protocol.AppendMultiBulk(persister.writeBuf, p.cmdLine)
	}

	if _, err := persister.aofFile.Write(persister.writeBuf); err != nil {
		logger.Warn(err)
	} else {
		// 只有写成功才推进 currentDB；否则下一批会重新补 SELECT，避免 AOF 库号错乱。
		persister.currentDB = curDB
	}

	// 复制 listener 一次接收整批命令，减少回调与加锁次数。
	for listener := range persister.listeners {
		listener.Callback(persister.buffer)
	}
	if persister.aofFsync == FsyncAlways {
		_ = persister.aofFile.Sync()
	}
}

// LoadAof —— 用途：启动时读取 AOF 文件并重放命令来恢复数据。
// 只能在 listenCmd 启动前调用。文件开头可能是一段 RDB（混合持久化），先按 RDB 解析，
// 失败则从头按命令流解析。
func (persister *Persister) LoadAof(maxBytes int) {
	// 【步骤1】临时把 aofChan 置 nil：
	// 重放命令会调用 persister.db.Exec，而 Exec 又可能触发 db.addAof -> SaveCmdLine；
	// 若 aofChan 还在，就会把“正在加载的命令”又写回 AOF 造成重复。置 nil 后 SaveCmdLine 直接返回。
	// defer 保证函数结束时恢复该 channel（此后进入正常写盘阶段）。
	aofChan := persister.aofChan
	persister.aofChan = nil
	defer func(aofChan chan payload) {
		persister.aofChan = aofChan
	}(aofChan)

	// 【步骤2】以只读方式打开 AOF 文件
	file, err := os.Open(persister.aofFilename)
	if err != nil {
		// 首次启动文件不存在(PathError)：没有历史数据，直接返回
		var pathError *os.PathError
		if errors.As(err, &pathError) {
			return
		}
		logger.Warn(err)
		return
	}
	defer file.Close()

	// 【步骤3】先尝试把文件开头当作 RDB 解析（混合持久化的 RDB 前缀）
	decoder := rdb.NewDecoder(file)
	err = persister.db.LoadRDB(decoder)
	if err != nil {
		// 不是 RDB 前缀（纯命令流）：把读指针拨回文件开头，从头按命令流解析
		file.Seek(0, io.SeekStart)
	} else {
		// 确实是 RDB 前缀：跳过已消费的 RDB 部分，从后面的命令流继续
		// +1 是跳过 RDB 结尾的分隔字节；并相应减少本次允许读取的字节数
		_, _ = file.Seek(int64(decoder.GetReadCount())+1, io.SeekStart)
		maxBytes = maxBytes - decoder.GetReadCount()
	}

	// 【步骤4】确定命令流的读取范围：
	// maxBytes>0 表示只加载文件前 maxBytes 字节（AOF 重写增量场景）；否则读整个文件
	var reader io.Reader
	if maxBytes > 0 {
		reader = io.LimitReader(file, int64(maxBytes))
	} else {
		reader = file
	}

	// 【步骤5】把 reader 解析成一条条命令（channel 方式异步产出）
	ch := parser.ParseStream(reader)
	// fakeConn：重放时只需要用它承载“当前选中哪个库(SELECT)”，不是真实客户端连接
	fakeConn := connection.NewFakeConn() // only used for save dbIndex
	// 【步骤6】逐条取出命令并重放
	for p := range ch {
		if p.Err != nil {
			if p.Err == io.EOF { // 正常读完，结束
				break
			}
			logger.Error("parse error: " + p.Err.Error())
			continue
		}
		if p.Data == nil {
			logger.Error("empty payload")
			continue
		}
		// 命令必须是多批量协议
		r, ok := p.Data.(*protocol.MultiBulkReply)
		if !ok {
			logger.Error("require multi bulk protocol")
			continue
		}
		// 【步骤6.1】真正重放：交给存储引擎执行这条命令，效果等同于当初执行它
		ret := persister.db.Exec(fakeConn, r.Args)
		if protocol.IsErrorReply(ret) {
			logger.Error("exec err", string(ret.ToBytes()))
		}
		// 【步骤6.2】维护当前库号：文件里用 SELECT 命令切换库，这里同步记录，
		// 因为后续继续写 AOF 时需要知道从哪个库接着写
		if strings.ToLower(string(r.Args[0])) == "select" {
			// execSelect success, here must be no error
			dbIndex, err := strconv.Atoi(string(r.Args[1]))
			if err == nil {
				persister.currentDB = dbIndex
			}
		}
	}
}

// Fsync —— 用途：把 AOF 文件从 OS 页缓存刷到物理磁盘（everysec/no 策略会调用它）。
func (persister *Persister) Fsync() {
	persister.pausingAof.Lock()
	if err := persister.aofFile.Sync(); err != nil {
		logger.Errorf("fsync failed: %v", err)
	}
	persister.pausingAof.Unlock()
}

// Close gracefully stops aof persistence procedure
func (persister *Persister) Close() {
	if persister == nil {
		return
	}
	// 先取消自动重写/fsync 协程，再等待正在进行的维护操作结束，
	// 避免 Close 与 Rewrite 同时关闭/使用 aofFile。
	if persister.cancel != nil {
		persister.cancel()
	}
	persister.maintenance.Lock()
	defer persister.maintenance.Unlock()
	// 排空在途 SaveCmdLineOwned 后再关闭 channel，避免 send on closed channel。
	persister.sendMu.Lock()
	if persister.closed {
		persister.sendMu.Unlock()
		return
	}
	persister.closed = true
	started := persister.aofChan != nil && persister.aofFile != nil
	if started {
		close(persister.aofChan)
	}
	persister.sendMu.Unlock()
	if started {
		<-persister.aofFinished // wait for aof finished
	}
	if persister.aofFile != nil {
		err := persister.aofFile.Close()
		if err != nil {
			logger.Warn(err)
		}
	}
}

// fsyncEverySecond —— 用途：everysec 策略的定时器，每秒 fsync 一次。
// 对性能影响很小（一次/秒），代价是崩溃时最多丢约 1 秒的写命令。
func (persister *Persister) fsyncEverySecond() {
	ticker := time.NewTicker(time.Second)
	go func() {
		for {
			select {
			case <-ticker.C:
				persister.Fsync()
			case <-persister.ctx.Done():
				return
			}
		}
	}()
}

func (persister *Persister) generateAof(ctx *RewriteCtx) error {
	// rewrite aof tmpFile
	tmpFile := ctx.tmpFile
	// load aof tmpFile
	tmpAof := persister.newRewriteHandler()
	tmpAof.LoadAof(int(ctx.fileSize))
	for i := 0; i < config.Properties.Databases; i++ {
		// select db
		data := protocol.MakeMultiBulkReply(utils.ToCmdLine("SELECT", strconv.Itoa(i))).ToBytes()
		_, err := tmpFile.Write(data)
		if err != nil {
			return err
		}
		// dump db
		tmpAof.db.ForEach(i, func(key string, entity *database.DataEntity, expiration *time.Time) bool {
			cmd := EntityToCmd(key, entity)
			if cmd != nil {
				_, _ = tmpFile.Write(cmd.ToBytes())
			}
			if expiration != nil {
				cmd := MakeExpireCmd(key, *expiration)
				if cmd != nil {
					_, _ = tmpFile.Write(cmd.ToBytes())
				}
			}
			return true
		})
	}
	return nil
}
