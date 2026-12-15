/*
 * AOF 重写：把不断变大的 AOF 文件压缩成“当前数据的最小命令集”。
 * 阶段定位：持久化阶段的“压缩/整理”。流程：StartRewrite（暂停写入、拿快照）→
 * DoRewrite（生成新文件，可用 RDB 前缀）→ FinishRewrite（切换文件、恢复写入）。
 * 命名说明：RewriteCtx 保存一次重写的上下文（临时文件、大小、当前库）。
 */
package aof

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

// ErrRewriteInProgress —— 已有重写在执行。
var ErrRewriteInProgress = errors.New("aof rewrite already in progress")

// newRewriteHandler —— 用途：创建一个只用于重写的临时 Persister（绑定临时库）。
func (persister *Persister) newRewriteHandler() *Persister {
	h := &Persister{}
	h.aofFilename = persister.aofFilename
	h.db = persister.tmpDBMaker()
	return h
}

// RewriteCtx —— 命名含义：一次 AOF 重写的上下文。
type RewriteCtx struct {
	tmpFile  *os.File // 重写用的临时文件句柄
	fileSize int64    // 开始时文件大小（用于只重放增量部分）
	dbIdx    int      // 开始重写时选中的库
}

// Rewrite —— 用途：完整执行一次 AOF 重写（开始→执行→结束）。
// 同一 Persister 同时只允许一个重写（自动/手动共用）。
func (persister *Persister) Rewrite() error {
	if !persister.rewriting.CompareAndSwap(false, true) {
		return ErrRewriteInProgress
	}
	return persister.rewriteReserved()
}

// rewriteReserved 执行重写；调用前必须已经用 CAS 占住 rewriting 标记。
// 标记必须在等 maintenance 锁之前就占住，否则自动重写协程会在等待期间
// 每秒重复触发并堆积 goroutine（压测日志中出现多个 base=0 的触发）。
func (persister *Persister) rewriteReserved() error {
	defer persister.rewriting.Store(false)
	persister.maintenance.Lock()
	defer persister.maintenance.Unlock()
	if persister.ctx != nil {
		select {
		case <-persister.ctx.Done():
			return errors.New("persister closed")
		default:
		}
	}
	metrics.AOFRewriteInProgress.Set(1)
	defer metrics.AOFRewriteInProgress.Set(0)

	ctx, err := persister.StartRewrite()
	if err != nil {
		metrics.AOFRewriteFailuresTotal.Inc()
		return err
	}
	err = persister.DoRewrite(ctx)
	if err != nil {
		metrics.AOFRewriteFailuresTotal.Inc()
		return err
	}

	persister.FinishRewrite(ctx)
	metrics.AOFRewriteTotal.Inc()
	return nil
}

// shouldAutoRewrite —— 纯函数，便于单测。
func shouldAutoRewrite(size, base, minSize int64, percentage int) bool {
	if size <= 0 || minSize <= 0 || percentage <= 0 {
		return false
	}
	if size < minSize {
		return false
	}
	if base <= 0 {
		return true
	}
	return size*100 >= base*int64(100+percentage)
}

// autoRewriteLoop —— 每秒检查一次，满足阈值时后台重写。
func (persister *Persister) autoRewriteLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-persister.ctx.Done():
			return
		case <-ticker.C:
			persister.maybeAutoRewrite()
		}
	}
}

func (persister *Persister) maybeAutoRewrite() {
	pct := persister.autoRewritePercentage
	minSize := persister.autoRewriteMinSize
	if pct <= 0 || minSize <= 0 {
		return
	}
	size := persister.Size()
	base := persister.BaseSize()
	if !shouldAutoRewrite(size, base, minSize, pct) {
		return
	}
	// 先占 rewriting 标记再起协程：等 maintenance 锁期间不会每秒重复触发。
	if !persister.rewriting.CompareAndSwap(false, true) {
		return
	}
	logger.Infof("auto AOF rewrite triggered: size=%d base=%d min=%d percent=%d", size, base, minSize, pct)
	go func() {
		if err := persister.rewriteReserved(); err != nil && !errors.Is(err, ErrRewriteInProgress) {
			logger.Warn("auto AOF rewrite failed: ", err)
		}
	}()
}

// DoRewrite —— 用途：生成新 AOF。可选两种前缀：RDB 二进制前缀（更快加载）或 AOF 命令前缀。
// 之所以 public 只是为了测试，正式调用请用 Rewrite。
func (persister *Persister) DoRewrite(ctx *RewriteCtx) (err error) {
	// start rewrite
	if !config.Properties.AofUseRdbPreamble {
		logger.Info("generate aof preamble")
		err = persister.generateAof(ctx)
	} else {
		logger.Info("generate rdb preamble")
		err = persister.generateRDB(ctx)
	}
	return err
}

// StartRewrite —— 用途：准备重写：暂停 AOF、开临时文件、记录当前状态。
func (persister *Persister) StartRewrite() (*RewriteCtx, error) {
	// pausing aof
	persister.pausingAof.Lock()
	defer persister.pausingAof.Unlock()

	err := persister.aofFile.Sync()
	if err != nil {
		logger.Warn("fsync failed")
		return nil, err
	}

	// get current aof file size
	fileInfo, _ := os.Stat(persister.aofFilename)
	filesize := fileInfo.Size()

	// create tmp file
	// 注意：临时文件必须与目标 AOF 在「同一个目录/文件系统」下创建，
	// 否则 os.Rename 可能因跨设备返回 EXDEV。原实现用 config.GetTmpDir()，
	// 当 AOF 文件不在该目录时存在跨设备风险。
	file, err := os.CreateTemp(filepath.Dir(persister.aofFilename), "*.aof")
	if err != nil {
		logger.Warn("tmp file create failed")
		return nil, err
	}
	return &RewriteCtx{
		tmpFile:  file,
		fileSize: filesize,
		dbIdx:    persister.currentDB,
	}, nil
}

// FinishRewrite finish rewrite procedure
func (persister *Persister) FinishRewrite(ctx *RewriteCtx) {
	persister.pausingAof.Lock() // pausing aof
	defer persister.pausingAof.Unlock()
	tmpFile := ctx.tmpFile

	// copy commands executed during rewriting to tmpFile
	errOccurs := func() bool {
		/* read write commands executed during rewriting */
		src, err := os.Open(persister.aofFilename)
		if err != nil {
			logger.Error("open aofFilename failed: " + err.Error())
			return true
		}
		defer func() {
			_ = src.Close()
		}()

		_, err = src.Seek(ctx.fileSize, 0)
		if err != nil {
			logger.Error("seek failed: " + err.Error())
			return true
		}
		// sync tmpFile's db index with online aofFile
		data := protocol.MakeMultiBulkReply(utils.ToCmdLine("SELECT", strconv.Itoa(ctx.dbIdx))).ToBytes()
		_, err = tmpFile.Write(data)
		if err != nil {
			logger.Error("tmp file rewrite failed: " + err.Error())
			return true
		}
		// copy data
		_, err = io.Copy(tmpFile, src)
		if err != nil {
			logger.Error("copy aof filed failed: " + err.Error())
			return true
		}
		return false
	}()
	if errOccurs {
		_ = tmpFile.Close()
		_ = os.Remove(tmpFile.Name())
		return
	}

	// replace current aof file by tmp file
	//
	// 崩溃安全的三步（与 Redis 的 AOF 重写收尾一致）：
	//   1. fsync(tmp)：确保新 AOF 的内容已经真正落盘（不只是写进页缓存）；
	//   2. rename：原子地把新文件替换成正式 AOF 文件名；
	//   3. fsync(dir)：确保「rename 这个目录项变更」也落盘。
	// 若缺少第 1 步，断电后可能出现「文件名已换、内容却是空的/截断的」AOF。
	if err := tmpFile.Sync(); err != nil {
		logger.Warn("fsync tmp aof failed: " + err.Error())
	}
	// 必须在 rename 前关闭 tmpFile；否则 Windows 上 rename 会失败，
	// 同时也能让错误在切换正式 AOF 前暴露出来。
	if err := tmpFile.Close(); err != nil {
		logger.Warn("close tmp aof failed: " + err.Error())
	}
	_ = persister.aofFile.Close()
	if err := os.Rename(tmpFile.Name(), persister.aofFilename); err != nil {
		logger.Warn(err)
	}
	if dir, err := os.Open(filepath.Dir(persister.aofFilename)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	// reopen aof file for further write
	aofFile, err := os.OpenFile(persister.aofFilename, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		panic(err)
	}
	persister.aofFile = aofFile

	// write select command again to resume aof file selected db
	// it should have the same db index with  persister.currentDB
	data := protocol.MakeMultiBulkReply(utils.ToCmdLine("SELECT", strconv.Itoa(persister.currentDB))).ToBytes()
	_, err = persister.aofFile.Write(data)
	if err != nil {
		panic(err)
	}
	if info, statErr := persister.aofFile.Stat(); statErr == nil {
		atomic.StoreInt64(&persister.aofBaseSize, info.Size())
	}
}
