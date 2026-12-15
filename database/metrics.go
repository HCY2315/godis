// metrics.go：把 Server 的复制/键空间状态同步到 Prometheus 指标。
package database

import (
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/lib/metrics"
)

// updateMetrics 周期性刷新与 Server 状态相关的 gauge（每 5s 一次）。
//
// 为什么不在 /metrics 抓取时现算：
//   - 计算 connected_slaves / max_lag 需要持有 masterStatus 锁，
//     放在抓取路径里会让 Prometheus 的抓取去抢复制路径的锁；
//   - 定期刷新可以把抓取成本固定为“读几个原子变量”。
func (server *Server) updateMetrics() {
	if atomic.LoadInt32(&server.role) == masterRole {
		metrics.ReplicationRoleMaster.Set(1)
	} else {
		metrics.ReplicationRoleMaster.Set(0)
	}
	metrics.MasterReplOffset.Set(server.currentReplOffset())

	connected := 0
	var maxLag int64
	if server.masterStatus != nil {
		server.masterStatus.mu.RLock()
		connected = len(server.masterStatus.onlineSlaves)
		now := time.Now()
		for slave := range server.masterStatus.onlineSlaves {
			if slave.lastAckTime.IsZero() {
				continue
			}
			lag := int64(now.Sub(slave.lastAckTime) / time.Second)
			if lag > maxLag {
				maxLag = lag
			}
		}
		server.masterStatus.mu.RUnlock()
	}
	metrics.ReplicationConnectedSlaves.Set(int64(connected))
	metrics.ReplicationMaxLagSeconds.Set(maxLag)

	// 键总数（16 个库逐个取 Len，成本很低）。
	var total int64
	for i := 0; i < len(server.dbSet); i++ {
		keys, _ := server.GetDBSize(i)
		total += int64(keys)
	}
	metrics.KeysTotal.Set(total)
	metrics.MaxMemoryBytes.Set(server.maxMemory)

	// AOF：是否开启 + 当前文件大小（磁盘容量告警用）。
	if server.persister != nil {
		metrics.AOFEnabled.Set(1)
		metrics.AOFSizeBytes.Set(server.persister.Size())
		metrics.AOFBaseSizeBytes.Set(server.persister.BaseSize())
	} else {
		metrics.AOFEnabled.Set(0)
		metrics.AOFSizeBytes.Set(0)
	}
}
