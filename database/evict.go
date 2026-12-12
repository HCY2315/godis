// evict.go：maxmemory 超限时的近似 LRU / Random / TTL 淘汰。
//
// 设计取舍：
//   - 不维护全局 LRU 链表：每次读写都移动链表节点会引入全局锁，吞吐代价太大；
//     改用 Redis 同款「随机采样 + 选最优」：每次从目标库随机取 10 个 key，
//     选 LastAccess 最老的淘汰，样本足够大时命中热 key 的误差很小。
//   - 淘汰必须遵守 2PL 的 key 锁：与命令并发时用 TryRWLocks，拿不到就跳过，
//     避免把另一个正在执行的事务的 key 删掉。
//   - 淘汰要写 AOF（DEL）：否则重启重放 AOF 会把已淘汰的 key 复活。
package database

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/metrics"
	"github.com/hdt3213/godis/lib/utils"
)

const (
	policyNoEviction     = "noeviction"
	policyAllKeysLRU     = "allkeys-lru"
	policyAllKeysRandom  = "allkeys-random"
	policyVolatileLRU    = "volatile-lru"
	policyVolatileRandom = "volatile-random"
	policyVolatileTTL    = "volatile-ttl"

	// 每次采样多少个 key 选一个淘汰目标。Redis 默认也是 5~10。
	evictionSampleSize = 10
	// 每轮每个 DB 最多淘汰多少个 key，避免一次删除过多造成明显卡顿。
	evictionBatchPerDB = 512
	// 超限时写路径触发淘汰的最小间隔（纳秒）。
	// 5ms × 每批最多 16*32=512 个 key，足够覆盖常见写入速率，
	// 同时避免每个写命令都做采样/加锁。
	evictMinInterval = 5 * 1000 * 1000
)

// normalizeMaxMemoryPolicy 校验并归一化策略名；非法值回退到 noeviction。
func normalizeMaxMemoryPolicy(policy string) string {
	p := strings.ToLower(strings.TrimSpace(policy))
	switch p {
	case "", policyNoEviction:
		return policyNoEviction
	case policyAllKeysLRU, policyAllKeysRandom,
		policyVolatileLRU, policyVolatileRandom, policyVolatileTTL:
		return p
	}
	logger.Warn("unknown maxmemory-policy '" + policy + "', fallback to noeviction")
	return policyNoEviction
}

func isVolatilePolicy(policy string) bool {
	return strings.HasPrefix(policy, "volatile-")
}

// pickEvictionVictim 在指定库中采样，返回应淘汰的 key。
func (server *Server) pickEvictionVictim(dbIndex int, policy string) (string, bool) {
	db := server.mustSelectDB(dbIndex)
	keys := db.RandomKeys(evictionSampleSize)
	if len(keys) == 0 {
		return "", false
	}
	volatile := isVolatilePolicy(policy)
	random := policy == policyAllKeysRandom || policy == policyVolatileRandom
	byTTL := policy == policyVolatileTTL

	bestKey := ""
	var bestScore int64
	for _, key := range keys {
		entity, ok := db.GetRawEntity(key)
		if !ok {
			continue
		}
		if random {
			return key, true
		}
		if volatile {
			rawTTL, ok := db.ttlMap.Get(key)
			if !ok {
				continue
			}
			ttl, ok := rawTTL.(time.Time)
			if !ok {
				continue
			}
			if byTTL {
				// TTL 越小越先过期，优先淘汰。
				score := ttl.Unix()
				if bestKey == "" || score < bestScore {
					bestKey, bestScore = key, score
				}
				continue
			}
		}
		// allkeys-lru / volatile-lru：LastAccess 越小越旧。
		score := atomic.LoadInt64(&entity.LastAccess)
		if bestKey == "" || score < bestScore {
			bestKey, bestScore = key, score
		}
	}
	return bestKey, bestKey != ""
}

// evictKey 在拿到 key 写锁后删除 key，并把 DEL 写入 AOF/复制流。
// 返回 false 表示当前无法淘汰（拿不到锁 / key 已不存在）。
func (server *Server) evictKey(dbIndex int, key string) bool {
	if key == "" {
		return false
	}
	if !server.TryRWLocks(dbIndex, []string{key}, nil) {
		return false
	}
	db := server.mustSelectDB(dbIndex)
	_, exists := db.GetRawEntity(key)
	if exists {
		db.Remove(key)
		// 淘汰不是客户端命令，必须显式写 AOF；否则重启重放会复活该 key。
		db.addAof(utils.ToCmdLine("DEL", key))
		metrics.EvictedKeysTotal.Inc()
	}
	server.RWUnLocks(dbIndex, []string{key}, nil)
	return exists
}

// evictBatch 在所有 DB 中执行一轮淘汰，返回实际删除的 key 数。
func (server *Server) evictBatch(policy string) int {
	evicted := 0
	for dbIndex := range server.dbSet {
		for i := 0; i < evictionBatchPerDB; i++ {
			key, ok := server.pickEvictionVictim(dbIndex, policy)
			if !ok {
				break
			}
			if server.evictKey(dbIndex, key) {
				evicted++
			}
		}
	}
	return evicted
}

// maybeEvict 在「已超限 + 淘汰策略」时由写路径调用：
// 用 CAS + 时间节流，避免高并发下每个写命令都触发一轮淘汰。
// 注意：它不保证此刻一定低于 maxmemory —— 精确判断需要 ReadMemStats（较慢），
// 由 memoryCron 负责周期性复核并清理超限标志。
func (server *Server) maybeEvict() {
	if server.maxMemory <= 0 || server.maxMemoryPolicy == policyNoEviction {
		return
	}
	now := time.Now().UnixNano()
	last := atomic.LoadInt64(&server.lastEvictNano)
	if now-last < evictMinInterval {
		return
	}
	if !atomic.CompareAndSwapInt64(&server.lastEvictNano, last, now) {
		return
	}
	server.evictBatch(server.maxMemoryPolicy)
}
