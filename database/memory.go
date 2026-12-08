package database

import (
	"runtime"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/lib/logger"
)

// memoryCron 周期性采样 Go 堆内存，判断是否超过 maxmemory 配置。
//
// 采用与 Redis 的 noeviction 等价的策略：
//   - 超过上限：只拒绝写命令（由 Server.Exec 检查 memoryOverLimit），读命令放行；
//   - 不主动淘汰 key，避免在不知情的情况下丢数据。
//
// 注意（已知局限）：
//   - 这里用的是 runtime.MemStats.HeapAlloc，包含 Go 运行时/临时对象，
//     比「数据集本身大小」更大，属于偏保守的估算；
//   - 采样间隔 200ms，因此超限判断有最多 200ms 的滞后；
//   - 真正要做到精确，应像 Redis 一样接入分配器统计（cgo 或 arena），
//     或维护「数据集字节数」的原子计数器。
func (server *Server) memoryCron() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	var m runtime.MemStats
	for {
		select {
		case <-server.closeChan:
			return
		case <-ticker.C:
			runtime.ReadMemStats(&m)
			if int64(m.HeapAlloc) > config.Properties.MaxMemory {
				if atomic.CompareAndSwapInt32(&server.memoryOverLimit, 0, 1) {
					logger.Warn("used memory exceeds maxmemory, reject write commands (noeviction)")
				}
			} else if atomic.CompareAndSwapInt32(&server.memoryOverLimit, 1, 0) {
				logger.Info("used memory back below maxmemory, resume write commands")
			}
		}
	}
}
