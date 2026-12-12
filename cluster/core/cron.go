// cron.go：集群后台定时任务。leader 每秒触发一次，负责探测负载并决定是否发起迁移等。
package core

import (
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
)

// clusterCron —— 用途：集群周期任务循环；只有 raft leader 会执行实际操作。
func (cluster *Cluster) clusterCron() {
	if cluster.config.noCron {
		return
	}
	ticker := time.NewTicker(time.Second)
	var running int32
	for {
		select {
		case <-ticker.C:
			if cluster.raftNode.State() == raft.Leader {
				// leader 自己就是元数据权威，写屏障永远放行
				atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().UnixNano())
				// leader 不发心跳，这里主动刷新自己的存活时间，
				// 避免 doFailoverCheck 把自己的节点误判为超时。
				cluster.replicaManager.mu.Lock()
				cluster.replicaManager.masterHeartbeats[cluster.SelfID()] = time.Now()
				cluster.replicaManager.mu.Unlock()
				if atomic.CompareAndSwapInt32(&running, 0, 1) {
					// Disable parallelism
					go func() {
						cluster.doFailoverCheck()
						cluster.doRebalance()
						// 恢复「已写入 Raft、但尚未在所有参与者完成」的 TCC 事务。
						cluster.doTccRecovery()
						atomic.StoreInt32(&running, 0)
					}()
				}
			} else {
				cluster.sendHearbeat()
			}
		case <-cluster.closeChan:
			ticker.Stop()
			return
		}
	}
}
