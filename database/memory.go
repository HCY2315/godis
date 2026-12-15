package database

import (
	"runtime"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
)

// memoryCron 周期性采样 Go 堆内存，执行 maxmemory 策略。
//
// 支持两种模式：
//   - noeviction（默认）：超过上限后拒绝写命令（保留读），保证绝不主动丢数据；
//   - allkeys-*/volatile-*：按策略淘汰 key（近似 LRU / random / TTL），
//     写入继续可用；只有淘汰后仍然超限时才拒绝写。
//
// 注意（已知局限）：
//   - 使用 runtime.MemStats.HeapAlloc 估算，包含 Go 运行时/临时对象，比
//     「数据集本身大小」更大，属于偏保守的估算；
//   - 采样间隔 200ms，超限判断有最多 200ms 的滞后；
//   - LRU 是「随机采样 + 选最老」，不是 Redis 的全局精确 LRU，但内存/锁开销低。
func (server *Server) memoryCron() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	var m runtime.MemStats
	over := false        // 上一轮是否处于超限状态（用于减少日志噪音）
	loggedEvict := false // 本轮内存压力是否已经打印过“开始淘汰”
	var lastGC time.Time
	for {
		select {
		case <-server.closeChan:
			return
		case <-ticker.C:
			if server.maxMemory <= 0 {
				continue
			}
			runtime.ReadMemStats(&m)
			used := int64(m.HeapAlloc)
			// 超限时先做一次受节流的 GC 复核：HeapAlloc 含垃圾，
			// 且 noeviction 下 DEL/EXPIRE 释放引用后需要 GC 才能看到内存下降，
			// 否则会一直误判 OOM，无法恢复写。
			if used > server.maxMemory && time.Since(lastGC) >= time.Second {
				runtime.GC()
				runtime.ReadMemStats(&m)
				used = int64(m.HeapAlloc)
				lastGC = time.Now()
			}
			if used <= server.maxMemory {
				if over {
					logger.Info("used memory back below maxmemory, resume write commands")
					metrics.MemoryOverLimit.Set(0)
				}
				over = false
				loggedEvict = false
				atomic.StoreInt32(&server.memoryOverLimit, 0)
				continue
			}

			// noeviction：保持原有行为，直接拒绝写命令。
			if server.maxMemoryPolicy == policyNoEviction {
				if !over {
					logger.Warn("used memory exceeds maxmemory, reject write commands (noeviction)")
					metrics.MemoryOverLimit.Set(1)
				}
				over = true
				atomic.StoreInt32(&server.memoryOverLimit, 1)
				continue
			}

			// 淘汰策略：先 GC 一次（HeapAlloc 含未回收垃圾），再按批淘汰。
			runtime.GC()
			runtime.ReadMemStats(&m)
			evicted := 0
			// 每轮淘汰一批后 GC + 重新采样：HeapAlloc 含未回收垃圾，
			// 不 GC 就无法判断是否已经降到上限以下。
			for round := 0; round < 8 && int64(m.HeapAlloc) > server.maxMemory; round++ {
				n := server.evictBatch(server.maxMemoryPolicy)
				if n == 0 {
					break
				}
				evicted += n
				runtime.GC()
				runtime.ReadMemStats(&m)
			}
			if evicted > 0 && !loggedEvict {
				logger.Infof("maxmemory reached, evicted %d keys with policy %s", evicted, server.maxMemoryPolicy)
				loggedEvict = true
			}

			if int64(m.HeapAlloc) > server.maxMemory {
				// 淘汰后仍超限：可能没有可淘汰的 key，或数据量太大，退化为拒绝写。
				if !over {
					logger.Warn("maxmemory exceeded and eviction cannot free enough memory, reject write commands")
					metrics.MemoryOverLimit.Set(1)
				}
				over = true
				atomic.StoreInt32(&server.memoryOverLimit, 1)
			} else {
				if over {
					logger.Info("used memory back below maxmemory after eviction, resume write commands")
					metrics.MemoryOverLimit.Set(0)
				}
				over = false
				atomic.StoreInt32(&server.memoryOverLimit, 0)
			}
		}
	}
}
