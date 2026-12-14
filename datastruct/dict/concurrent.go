package dict

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/lib/wildcard"
)

// ConcurrentDict —— 命名含义：并发字典。
// 用途：godis 的核心存储结构，线程安全的地图。
// 实现：把一个 map 拆成 N 个分片(shard)，每片一把读写锁；不同 key 落在不同分片时
// 可以真正并行读写，从而让多核得到利用（这也是它比 Redis 单线程强的地方）。
// 注意：Go 原生 map 并非并发安全，所以这里靠分片锁而不是自研哈希表。
type ConcurrentDict struct {
	table      []*shard // 分片数组
	count      int32    // 总键数（原子计数）
	shardCount int      // 分片数
}

// shard —— 命名含义：分片，一个带读写锁的小 map。
type shard struct {
	m     map[string]interface{}
	mutex sync.RWMutex
}

// computeCapacity —— 命名含义：计算实际分片容量。
// 用途：把调用方给的期望分片数向上取整到最近的“2 的幂”（最小 16）。
// 为什么必须是 2 的幂：spread() 里用 (len-1) & hashCode 取模，只有 2 的幂才能
// 用位与代替取模，既快又分布均匀。这段位移或运算就是经典的“向上取整到 2 的幂”技巧。
func computeCapacity(param int) (size int) {
	if param <= 16 {
		return 16
	}
	n := param - 1
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	if n < 0 {
		return math.MaxInt32
	}
	return n + 1
}

// MakeConcurrent —— 命名含义：创建一个并发字典。
// 用途：按给定“期望分片数”建好分片表，每个分片是一个独立的 map + RWMutex，
// 之后读写时按 key 哈希到某个分片，只锁那一片，从而让不同 key 的访问互不阻塞。
// 参数 shardCount 是期望值，内部会被 computeCapacity 规整成 2 的幂。
// 特例：shardCount==1 时不分片（spread 恒返回 0），用于确定单分片/便于测试的场景。
func MakeConcurrent(shardCount int) *ConcurrentDict {
	if shardCount == 1 {
		// 单分片：整张表一把锁，spread 恒为 0
		table := []*shard{
			{
				m: make(map[string]interface{}),
			},
		}
		return &ConcurrentDict{
			count:      0,
			table:      table,
			shardCount: shardCount,
		}
	}
	// 把期望分片数规整成 2 的幂，再依次创建各分片
	// example in:10 → out:16      17 → 32      100 → 128      16 → 16
	// shardCount = 65536 分片约 5.5MB
	shardCount = computeCapacity(shardCount)
	table := make([]*shard, shardCount)
	for i := 0; i < shardCount; i++ {
		table[i] = &shard{
			m: make(map[string]interface{}),
		}
	}
	d := &ConcurrentDict{
		count:      0,
		table:      table,
		shardCount: shardCount,
	}
	return d
}

const prime32 = uint32(16777619)

func fnv32(key string) uint32 {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash *= prime32
		hash ^= uint32(key[i])
	}
	return hash
}

func (dict *ConcurrentDict) spread(key string) uint32 {
	if dict == nil {
		panic("dict is nil")
	}
	if len(dict.table) == 1 {
		return 0
	}
	hashCode := fnv32(key)
	tableSize := uint32(len(dict.table))
	return (tableSize - 1) & hashCode
}

func (dict *ConcurrentDict) getShard(index uint32) *shard {
	if dict == nil {
		panic("dict is nil")
	}
	return dict.table[index]
}

// Get returns the binding value and whether the key is exist
func (dict *ConcurrentDict) Get(key string) (val interface{}, exists bool) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()
	val, exists = s.m[key]
	return
}

// GetBytes —— 与 Get 相同，但 key 用 []byte 传入，避免读路径构造 string。
func (dict *ConcurrentDict) GetBytes(key []byte) (val interface{}, exists bool) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spreadBytes(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()
	val, exists = s.m[string(key)]
	return
}

func (dict *ConcurrentDict) GetWithLock(key string) (val interface{}, exists bool) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	val, exists = s.m[key]
	return
}

// GetWithLockBytes —— 调用方已持有 key 锁时按 []byte 查找。
// map 索引使用 s.m[string(key)]，编译器对 map lookup 的字符串转换是免分配的。
func (dict *ConcurrentDict) GetWithLockBytes(key []byte) (val interface{}, exists bool) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spreadBytes(key)
	s := dict.getShard(index)
	val, exists = s.m[string(key)]
	return
}

// Len returns the number of dict
func (dict *ConcurrentDict) Len() int {
	if dict == nil {
		panic("dict is nil")
	}
	return int(atomic.LoadInt32(&dict.count))
}

// Put puts key value into dict and returns the number of new inserted key-value
func (dict *ConcurrentDict) Put(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, ok := s.m[key]; ok {
		s.m[key] = val
		return 0
	}
	dict.addCount()
	s.m[key] = val
	return 1
}

func (dict *ConcurrentDict) PutWithLock(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)

	if _, ok := s.m[key]; ok {
		s.m[key] = val
		return 0
	}
	dict.addCount()
	s.m[key] = val
	return 1
}

// PutIfAbsent puts value if the key is not exists and returns the number of updated key-value
func (dict *ConcurrentDict) PutIfAbsent(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, ok := s.m[key]; ok {
		return 0
	}
	s.m[key] = val
	dict.addCount()
	return 1
}

func (dict *ConcurrentDict) PutIfAbsentWithLock(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)

	if _, ok := s.m[key]; ok {
		return 0
	}
	s.m[key] = val
	dict.addCount()
	return 1
}

// PutIfExists puts value if the key is existed and returns the number of inserted key-value
func (dict *ConcurrentDict) PutIfExists(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, ok := s.m[key]; ok {
		s.m[key] = val
		return 1
	}
	return 0
}

func (dict *ConcurrentDict) PutIfExistsWithLock(key string, val interface{}) (result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)

	if _, ok := s.m[key]; ok {
		s.m[key] = val
		return 1
	}
	return 0
}

// Remove removes the key and return the number of deleted key-value
func (dict *ConcurrentDict) Remove(key string) (val interface{}, result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if val, ok := s.m[key]; ok {
		delete(s.m, key)
		dict.decreaseCount()
		return val, 1
	}
	return nil, 0
}

func (dict *ConcurrentDict) RemoveWithLock(key string) (val interface{}, result int) {
	if dict == nil {
		panic("dict is nil")
	}
	index := dict.spread(key)
	s := dict.getShard(index)

	if val, ok := s.m[key]; ok {
		delete(s.m, key)
		dict.decreaseCount()
		return val, 1
	}
	return val, 0
}

func (dict *ConcurrentDict) addCount() int32 {
	return atomic.AddInt32(&dict.count, 1)
}

func (dict *ConcurrentDict) decreaseCount() int32 {
	return atomic.AddInt32(&dict.count, -1)
}

// ForEach traversal the dict
// it may not visit new entry inserted during traversal
func (dict *ConcurrentDict) ForEach(consumer Consumer) {
	if dict == nil {
		panic("dict is nil")
	}

	for _, s := range dict.table {
		s.mutex.RLock()
		f := func() bool {
			defer s.mutex.RUnlock()
			for key, value := range s.m {
				continues := consumer(key, value)
				if !continues {
					return false
				}
			}
			return true
		}
		if !f() {
			break
		}
	}
}

// Keys returns all keys in dict
func (dict *ConcurrentDict) Keys() []string {
	keys := make([]string, dict.Len())
	i := 0
	dict.ForEach(func(key string, val interface{}) bool {
		if i < len(keys) {
			keys[i] = key
			i++
		} else {
			keys = append(keys, key)
		}
		return true
	})
	return keys
}

// RandomKey returns a key randomly
func (shard *shard) RandomKey() string {
	if shard == nil {
		panic("shard is nil")
	}
	shard.mutex.RLock()
	defer shard.mutex.RUnlock()

	for key := range shard.m {
		return key
	}
	return ""
}

// RandomKeys randomly returns keys of the given number, may contain duplicated key
func (dict *ConcurrentDict) RandomKeys(limit int) []string {
	size := dict.Len()
	if limit >= size {
		return dict.Keys()
	}
	shardCount := len(dict.table)

	result := make([]string, limit)
	nR := rand.New(rand.NewSource(time.Now().UnixNano()))
	for i := 0; i < limit; {
		s := dict.getShard(uint32(nR.Intn(shardCount)))
		if s == nil {
			continue
		}
		key := s.RandomKey()
		if key != "" {
			result[i] = key
			i++
		}
	}
	return result
}

// RandomDistinctKeys randomly returns keys of the given number, won't contain duplicated key
func (dict *ConcurrentDict) RandomDistinctKeys(limit int) []string {
	size := dict.Len()
	if limit >= size {
		return dict.Keys()
	}

	shardCount := len(dict.table)
	result := make(map[string]struct{})
	nR := rand.New(rand.NewSource(time.Now().UnixNano()))
	for len(result) < limit {
		shardIndex := uint32(nR.Intn(shardCount))
		s := dict.getShard(shardIndex)
		if s == nil {
			continue
		}
		key := s.RandomKey()
		if key != "" {
			if _, exists := result[key]; !exists {
				result[key] = struct{}{}
			}
		}
	}
	arr := make([]string, limit)
	i := 0
	for k := range result {
		arr[i] = k
		i++
	}
	return arr
}

// Clear removes all keys in dict
func (dict *ConcurrentDict) Clear() {
	*dict = *MakeConcurrent(dict.shardCount)
}

const stackLockKeys = 8

// appendLockIndices 把 keys 的分片下标去重后追加到 buf。
// 只在 buf 容量足够时使用，调用方用栈上的定长数组避免堆分配。
func (dict *ConcurrentDict) appendLockIndices(buf []uint32, keys []string) []uint32 {
	for _, key := range keys {
		idx := dict.spread(key)
		dup := false
		for _, x := range buf {
			if x == idx {
				dup = true
				break
			}
		}
		if !dup {
			buf = append(buf, idx)
		}
	}
	return buf
}

// sortUint32Asc —— 小数组插入排序，避免 sort.Slice 的反射/闭包开销。
func sortUint32Asc(s []uint32) {
	for i := 1; i < len(s); i++ {
		v := s[i]
		j := i - 1
		for j >= 0 && s[j] > v {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = v
	}
}

func containsUint32(s []uint32, v uint32) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func (dict *ConcurrentDict) toLockIndices(keys []string, reverse bool) []uint32 {
	indexMap := make(map[uint32]struct{})
	for _, key := range keys {
		index := dict.spread(key)
		indexMap[index] = struct{}{}
	}
	indices := make([]uint32, 0, len(indexMap))
	for index := range indexMap {
		indices = append(indices, index)
	}
	sort.Slice(indices, func(i, j int) bool {
		if !reverse {
			return indices[i] < indices[j]
		}
		return indices[i] > indices[j]
	})
	return indices
}

// spreadBytes —— 与 spread 相同，但直接对 []byte 做 FNV，避免为加锁构造 string。
func (dict *ConcurrentDict) spreadBytes(key []byte) uint32 {
	if dict == nil {
		panic("dict is nil")
	}
	if len(dict.table) == 1 {
		return 0
	}
	hashCode := fnv32Bytes(key)
	tableSize := uint32(len(dict.table))
	if tableSize&(tableSize-1) == 0 {
		return hashCode & (tableSize - 1)
	}
	return hashCode % tableSize
}

func fnv32Bytes(key []byte) uint32 {
	hash := uint32(2166136261)
	const prime32 = uint32(16777619)
	for _, b := range key {
		hash *= prime32
		hash ^= uint32(b)
	}
	return hash
}

// LockKeyBytes —— 读路径专用：直接按字节加锁，不构造 key string。
func (dict *ConcurrentDict) LockKeyBytes(key []byte, write bool) {
	index := dict.spreadBytes(key)
	mu := &dict.table[index].mutex
	if write {
		mu.Lock()
	} else {
		mu.RLock()
	}
}

func (dict *ConcurrentDict) UnlockKeyBytes(key []byte, write bool) {
	index := dict.spreadBytes(key)
	mu := &dict.table[index].mutex
	if write {
		mu.Unlock()
	} else {
		mu.RUnlock()
	}
}

// LockKey —— 单 key 加锁快路径，避免构造切片/去重/排序。
func (dict *ConcurrentDict) LockKey(key string, write bool) {
	index := dict.spread(key)
	mu := &dict.table[index].mutex
	if write {
		mu.Lock()
	} else {
		mu.RLock()
	}
}

// UnlockKey —— 与 LockKey 配对。
func (dict *ConcurrentDict) UnlockKey(key string, write bool) {
	index := dict.spread(key)
	mu := &dict.table[index].mutex
	if write {
		mu.Unlock()
	} else {
		mu.RUnlock()
	}
}

// RWLocks —— 用途：同时为一批写 key / 读 key 加锁。
// 关键细节：先把 key 映射成“分片下标”，去重并排序，再统一加锁，
// 保证多个命令以相同顺序加锁，避免死锁。这条路径每个命令都会走，是主要开销点。
func (dict *ConcurrentDict) RWLocks(writeKeys []string, readKeys []string) {
	total := len(writeKeys) + len(readKeys)
	if total == 0 {
		return
	}
	if total <= stackLockKeys {
		// 快路径：绝大多数命令只涉及 1~2 个 key。
		// 用栈数组做去重 + 插入排序，避免 map/slice/sort 的多次分配。
		var allBuf [stackLockKeys]uint32
		var writeBuf [stackLockKeys]uint32
		all := dict.appendLockIndices(allBuf[:0], writeKeys)
		all = dict.appendLockIndices(all, readKeys)
		writes := dict.appendLockIndices(writeBuf[:0], writeKeys)
		sortUint32Asc(all)
		for _, index := range all {
			mu := &dict.table[index].mutex
			if containsUint32(writes, index) {
				mu.Lock()
			} else {
				mu.RLock()
			}
		}
		return
	}

	keys := append(writeKeys, readKeys...)
	indices := dict.toLockIndices(keys, false)
	writeIndexSet := make(map[uint32]struct{}, len(writeKeys))
	for _, wKey := range writeKeys {
		idx := dict.spread(wKey)
		writeIndexSet[idx] = struct{}{}
	}
	for _, index := range indices {
		_, w := writeIndexSet[index]
		mu := &dict.table[index].mutex
		if w {
			mu.Lock()
		} else {
			mu.RLock()
		}
	}
}

// TryRWLocks 尝试一次性获取 writeKeys/readKeys 涉及的所有分片锁。
// 与 RWLocks 不同：任一锁被占用时不会阻塞，而是释放已获取的锁并返回 false，
// 供调用方实现「带超时的加锁」（如 TCC prepare 限时等待，避免永久阻塞）。
func (dict *ConcurrentDict) TryRWLocks(writeKeys []string, readKeys []string) bool {
	keys := append(writeKeys, readKeys...)
	indices := dict.toLockIndices(keys, false)
	writeIndexSet := make(map[uint32]struct{}, len(writeKeys))
	for _, wKey := range writeKeys {
		writeIndexSet[dict.spread(wKey)] = struct{}{}
	}
	acquired := make([]uint32, 0, len(indices))
	for _, index := range indices {
		_, w := writeIndexSet[index]
		mu := &dict.table[index].mutex
		var ok bool
		if w {
			ok = mu.TryLock()
		} else {
			ok = mu.TryRLock()
		}
		if !ok {
			// 逆序释放已获取的锁，避免死锁/泄漏
			for i := len(acquired) - 1; i >= 0; i-- {
				idx := acquired[i]
				if _, ww := writeIndexSet[idx]; ww {
					dict.table[idx].mutex.Unlock()
				} else {
					dict.table[idx].mutex.RUnlock()
				}
			}
			return false
		}
		acquired = append(acquired, index)
	}
	return true
}

// RWUnLocks unlocks write keys and read keys together. allow duplicate keys
func (dict *ConcurrentDict) RWUnLocks(writeKeys []string, readKeys []string) {
	total := len(writeKeys) + len(readKeys)
	if total == 0 {
		return
	}
	if total <= stackLockKeys {
		var allBuf [stackLockKeys]uint32
		var writeBuf [stackLockKeys]uint32
		all := dict.appendLockIndices(allBuf[:0], writeKeys)
		all = dict.appendLockIndices(all, readKeys)
		writes := dict.appendLockIndices(writeBuf[:0], writeKeys)
		sortUint32Asc(all)
		// 逆序释放，与加锁顺序相反。
		for i := len(all) - 1; i >= 0; i-- {
			index := all[i]
			mu := &dict.table[index].mutex
			if containsUint32(writes, index) {
				mu.Unlock()
			} else {
				mu.RUnlock()
			}
		}
		return
	}

	keys := append(writeKeys, readKeys...)
	indices := dict.toLockIndices(keys, true)
	writeIndexSet := make(map[uint32]struct{}, len(writeKeys))
	for _, wKey := range writeKeys {
		idx := dict.spread(wKey)
		writeIndexSet[idx] = struct{}{}
	}
	for _, index := range indices {
		_, w := writeIndexSet[index]
		mu := &dict.table[index].mutex
		if w {
			mu.Unlock()
		} else {
			mu.RUnlock()
		}
	}
}

func stringsToBytes(strSlice []string) [][]byte {
	byteSlice := make([][]byte, len(strSlice))
	for i, str := range strSlice {
		byteSlice[i] = []byte(str)
	}
	return byteSlice
}

func (dict *ConcurrentDict) DictScan(cursor int, count int, pattern string) ([][]byte, int) {
	size := dict.Len()
	result := make([][]byte, 0)

	if pattern == "*" && count >= size {
		return stringsToBytes(dict.Keys()), 0
	}

	matchKey, err := wildcard.CompilePattern(pattern)
	if err != nil {
		return result, -1
	}

	shardCount := len(dict.table)
	shardIndex := cursor

	for shardIndex < shardCount {
		shard := dict.table[shardIndex]
		shard.mutex.RLock()
		if len(result)+len(shard.m) > count && shardIndex > cursor {
			shard.mutex.RUnlock()
			return result, shardIndex
		}

		for key := range shard.m {
			if pattern == "*" || matchKey.IsMatch(key) {
				result = append(result, []byte(key))
			}
		}
		shard.mutex.RUnlock()
		shardIndex++
	}

	return result, 0
}
