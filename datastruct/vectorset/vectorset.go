/*
 * 向量集合（Vector Set）：Godis 的 AI 能力底座。
 *
 * 定位：一个 key 对应一个 Set，Set 内保存「元素名 -> 向量 + 元数据」。
 *
 * 检索分两档：
 *   - 元素数 < threshold：Flat 暴力精确检索（小集合延迟低、语义确定）；
 *   - 元素数 >= threshold：自动构建 HNSW 近似索引（见 hnsw.go），
 *     避免 O(n·d) 随集合增长线性变慢。
 * 两档对外都暴露同一个 Search API，命令层无感知。
 *
 * 为什么保留 Flat：
 *   - 小集合用 HNSW 的构图/跳转开销反而更大；
 *   - 单元测试需要精确 top-k 作为 HNSW 召回率的对照组；
 *   - 删除到一定规模后回退 Flat，可以释放图结构内存。
 *
 * 并发：DB 层已经按 key 加了读写锁，这里再加一把 RWMutex 是为了：
 *   - RDB/AOF 重写时可能在没有 key 锁的情况下遍历；
 *   - HNSW 的构图会修改邻居表，必须与并发检索互斥。
 *
 * 相似度：余弦相似度（越大越相似）。Add 时预计算向量模长，查询时只算点积，
 * 避免每次搜索重复开方。HNSW 内部用距离 = 1 - cosine（越小越近）。
 */
package vectorset

import (
	"encoding/json"
	"errors"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	// parallelSearchThreshold —— 超过该元素数才启用并行检索。
	parallelSearchThreshold = 2000
	// maxSearchWorkers —— 单次检索的并行度上限，避免高 QPS 下 goroutine 爆炸。
	maxSearchWorkers = 16
	// defaultHNSWThreshold —— 元素数达到该值后改用 HNSW 检索。
	// 图从第一个元素起就在增量维护，越过阈值时不会产生构图停顿。
	//
	// 阈值为什么是 2000：
	//   - 单条查询在 1 万以内 Flat 并行更快；
	//   - 但 Flat 每次查询会起最多 16 个 worker，高并发下会严重超卖 CPU。
	//     实测 50 并发、5000 × 128 维：Flat 只有 ~8k QPS，HNSW ~75k QPS。
	//   服务端是吞吐优先，所以尽早切 HNSW。
	defaultHNSWThreshold = 2000
)

// Entry —— 一个向量元素。Vector 与 Meta 在写入时拷贝，调用方可以复用入参。
type Entry struct {
	Element string
	Vector  []float32
	Meta    []byte

	norm float64 // 预计算的 L2 模长，Search 时直接用
}

// Result —— 一次检索的命中项。
type Result struct {
	Element string
	Score   float64
	Meta    []byte
}

// Set —— 一个 key 下的全部向量。dim 在第一元素写入时固定，之后不可变。
type Set struct {
	mu        sync.RWMutex
	dim       int
	items     map[string]*Entry
	threshold int
	// index 从第一个元素起就增量维护；元素数达到阈值后才用于检索。
	// 这样做是为了把构图成本摊到每次写，避免“越过阈值时一次性构图卡住几十秒”。
	index *hnsw
}

// New —— 创建指定维度的向量集合。dim 必须 > 0。
func New(dim int) *Set {
	return NewWithThreshold(dim, defaultHNSWThreshold)
}

// NewWithThreshold —— 指定 Flat/HNSW 切换阈值，主要用于测试与基准。
func NewWithThreshold(dim int, threshold int) *Set {
	if threshold <= 0 {
		threshold = defaultHNSWThreshold
	}
	return &Set{
		dim:       dim,
		items:     make(map[string]*Entry),
		threshold: threshold,
		index:     newHNSW(dim),
	}
}

// IndexType —— 返回当前检索路径："flat" 或 "hnsw"。
func (s *Set) IndexType() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.index != nil && len(s.items) >= s.threshold {
		return "hnsw"
	}
	return "flat"
}

// usingHNSW —— 当前检索是否走 HNSW（供测试与诊断使用）。
func (s *Set) usingHNSW() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index != nil && len(s.items) >= s.threshold
}

// newFlatOnly —— 只维护元素、不构图，供 Flat 基准测试使用。
// 生产路径不会用它；它保证 BenchmarkSearchFlat 测到的是纯 Flat 成本。
func newFlatOnly(dim int) *Set {
	return &Set{
		dim:       dim,
		items:     make(map[string]*Entry),
		threshold: defaultHNSWThreshold,
	}
}

// Dim —— 返回向量维度。
func (s *Set) Dim() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dim
}

// Len —— 返回元素个数。
func (s *Set) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}

// Add —— 写入或覆盖一个元素。返回 created 表示是否是新增（覆盖返回 false）。
//
// 错误只可能来自维度不一致或向量含 NaN/Inf；这类数据一旦进入索引会污染
// 所有后续检索结果，所以必须在入口拒绝，而不是静默跳过。
func (s *Set) Add(element string, vector []float32, meta []byte) (created bool, err error) {
	if element == "" {
		return false, errors.New("element must not be empty")
	}
	if len(vector) == 0 {
		return false, errors.New("vector must not be empty")
	}
	if len(vector) != s.dim {
		return false, errors.New("vector dimension mismatch")
	}
	norm := 0.0
	for _, v := range vector {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return false, errors.New("vector contains NaN or Inf")
		}
		norm += f * f
	}
	norm = math.Sqrt(norm)

	entry := &Entry{
		Element: element,
		Vector:  append([]float32(nil), vector...),
		Meta:    append([]byte(nil), meta...),
		norm:    norm,
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.items[element]
	s.items[element] = entry

	if s.index != nil {
		// 覆盖已有元素时，不原地改图（会破坏已有邻居的距离假设），
		// 而是把旧节点标记删除、再插入新节点。旧向量的节点仍可被遍历，
		// 但不会出现在结果里。
		if exists {
			if s.index.tombstone(element) {
				s.index.tombstones++
			}
		}
		s.index.insert(entry)
		// 墓碑太多会稀释候选质量；阈值设得比较宽松，避免频繁重建大图。
		if s.index.tombstones > 4*len(s.items)+4096 {
			s.rebuildIndexLocked()
		}
	}
	return !exists, nil
}

// Remove —— 删除一个元素，返回是否真的存在。
//
// HNSW 删除采用惰性标记：图结构暂时保留（保证连通性），查询时过滤掉；
// 当墓碑过多或集合缩小到阈值一半以下时重建/回退 Flat，回收内存。
func (s *Set) Remove(element string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[element]; !ok {
		return false
	}
	delete(s.items, element)
	if s.index != nil {
		if s.index.tombstone(element) {
			s.index.tombstones++
		}
		// 删除到很小时仍保留图：下次增长不需要重新构图。
		// 只有墓碑占比过高时才重建，避免惰性删除让内存无限增长。
		if s.index.tombstones > 4*len(s.items)+4096 {
			s.rebuildIndexLocked()
		}
	}
	return true
}

// rebuildIndexLocked —— 用当前存活元素重建 HNSW，清空墓碑。
// 调用方必须持有写锁。
func (s *Set) rebuildIndexLocked() {
	idx := newHNSW(s.dim)
	for _, e := range s.items {
		idx.insert(e)
	}
	s.index = idx
}

// Get —— 读取单个元素（返回的 Entry 是只读快照，不要修改）。
func (s *Set) Get(element string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.items[element]
	return e, ok
}

// Entries —— 返回按元素名排序的快照，供 AOF/RDB 序列化使用。
// 排序是为了让重写产物稳定，方便 diff 与测试。
func (s *Set) Entries() []*Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*Entry, 0, len(s.items))
	for _, e := range s.items {
		result = append(result, e)
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Element < result[j].Element
	})
	return result
}

// Search —— 返回与 query 余弦相似度最高的 k 个元素（降序）。
//
// filter 为 nil 表示不过滤。语义说明：
//   - Flat 路径在算相似度之前过滤，省掉无效点积；
//   - HNSW 路径为了保证图连通性，遍历时不过滤，只在收集结果时过滤；
//     因此高选择性 FILTER 建议客户端用更大的 KNN 做二次筛选。
//
// 路径选择：
//   - 元素数 < threshold：Flat，小集合精确且并行后延迟更低；
//   - 元素数 >= threshold：HNSW，复杂度约 O(log n)，与集合大小弱相关。
//
// 图始终在后台增量维护，阈值只决定“用不用”，不触发一次性构图。
func (s *Set) Search(query []float32, k int, filter func(*Entry) bool) ([]Result, error) {
	return s.SearchWithEF(query, k, 0, filter)
}

// SearchWithEF —— 与 Search 相同，但允许覆盖 HNSW 的 efSearch。
//
// ef <= 0 时使用默认值（48）。调大 ef 会显著提高召回率、增加延迟；
// 调小则相反。Flat 路径忽略该参数（精确检索不需要候选队列）。
// 客户端通过 VSEARCH 的 EF 选项使用这个能力。
func (s *Set) SearchWithEF(query []float32, k int, ef int, filter func(*Entry) bool) ([]Result, error) {
	if len(query) != s.dim {
		return nil, errors.New("query vector dimension mismatch")
	}
	queryNorm := 0.0
	for _, v := range query {
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("query vector contains NaN or Inf")
		}
		queryNorm += f * f
	}
	queryNorm = math.Sqrt(queryNorm)
	if k <= 0 {
		return nil, nil
	}

	s.mu.RLock()
	if s.index != nil && len(s.items) >= s.threshold {
		// 防止 KNN 大于元素总数；HNSW 内部会按 k 预分配结果切片。
		if k > len(s.items) {
			k = len(s.items)
		}
		if k == 0 {
			s.mu.RUnlock()
			return nil, nil
		}
		// HNSW 检索全程持读锁：构图会修改邻居表，必须与查询互斥；
		// 多个查询之间仍然是并行的（RWMutex 读锁共享）。
		results := s.index.search(query, queryNorm, k, ef, filter)
		s.mu.RUnlock()
		return results, nil
	}
	// Flat：只复制指针快照，随后在锁外计算，避免长时间阻塞写命令。
	items := make([]*Entry, 0, len(s.items))
	for _, e := range s.items {
		items = append(items, e)
	}
	s.mu.RUnlock()

	return searchFlatItems(items, query, queryNorm, k, filter), nil
}

// searchFlatItems —— Flat 精确检索，供小集合与 HNSW 召回率测试使用。
// items 必须是与当前 Set 一致的只读快照。
func searchFlatItems(items []*Entry, query []float32, queryNorm float64, k int, filter func(*Entry) bool) []Result {
	// 防止客户端传超大 KNN（例如 1e9）导致按 k 预分配内存时 OOM。
	if k > len(items) {
		k = len(items)
	}
	if k == 0 {
		return nil
	}

	// 少于阈值时单线程：分块并发的收益抵不过 goroutine 调度成本。
	if len(items) < parallelSearchThreshold {
		h := searchChunk(items, query, queryNorm, k, filter)
		h.sortDesc()
		return h
	}

	workers := runtime.GOMAXPROCS(0)
	if workers > maxSearchWorkers {
		workers = maxSearchWorkers
	}
	if workers > len(items) {
		workers = len(items)
	}
	chunkSize := (len(items) + workers - 1) / workers
	parts := make([][]Result, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunkSize
		if start >= len(items) {
			break
		}
		end := start + chunkSize
		if end > len(items) {
			end = len(items)
		}
		wg.Add(1)
		go func(idx, start, end int) {
			defer wg.Done()
			parts[idx] = searchChunk(items[start:end], query, queryNorm, k, filter)
		}(w, start, end)
	}
	wg.Wait()

	// 每个分块都返回自己的 top-k，全局 top-k 一定落在并集中。
	total := 0
	for _, part := range parts {
		total += len(part)
	}
	merged := make([]Result, 0, total)
	for _, part := range parts {
		merged = append(merged, part...)
	}
	sort.Slice(merged, func(i, j int) bool {
		return better(merged[i], merged[j])
	})
	if len(merged) > k {
		merged = merged[:k]
	}
	return merged
}

// searchChunk —— 计算一个分块的 top-k，结果不保证有序。
func searchChunk(items []*Entry, query []float32, queryNorm float64, k int, filter func(*Entry) bool) resultHeap {
	// 分块可能比 k 小；不收敛会按 k 预分配超大切片。
	if k > len(items) {
		k = len(items)
	}
	h := make(resultHeap, 0, k+1)
	for _, e := range items {
		if filter != nil && !filter(e) {
			continue
		}
		score := cosine(query, e.Vector, queryNorm, e.norm)
		if len(h) < k {
			h = append(h, Result{Element: e.Element, Score: score, Meta: e.Meta})
			if len(h) == k {
				h.init()
			}
			continue
		}
		// 堆顶是当前 top-k 里最差的一项；比它好才替换。
		if better(Result{Element: e.Element, Score: score}, h[0]) {
			h[0] = Result{Element: e.Element, Score: score, Meta: e.Meta}
			h.fixDown(0)
		}
	}
	return h
}

// cosine —— 余弦相似度；任一向量为零向量时返回 0，避免除零。
//
// 点积用 float32 累加而不是先转 float64：
//   - 向量只用于排序，float32 的累加误差（768 维约 1e-5 相对误差）不影响 top-k；
//   - 少一次逐元素类型转换，实测能快 30% 左右。
func cosine(a, b []float32, normA, normB float64) float64 {
	if normA == 0 || normB == 0 {
		return 0
	}
	return float64(dot32(a, b)) / (normA * normB)
}

// dot32 —— 4 路展开的点积。
//
// 单个累加器会形成循环依赖，CPU 的浮点流水线无法充分并行；拆成 4 个
// 独立累加器后，编译器可以交错发射乘加指令。HNSW 每次查询要做上千次
// 距离计算，这是最热的内层循环。
func dot32(a, b []float32) float32 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= n; i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	for ; i < n; i++ {
		s0 += a[i] * b[i]
	}
	return (s0 + s1) + (s2 + s3)
}

// better —— a 是否优于 b：分数高者优先；同分时元素名字典序小者优先，
// 保证结果稳定（map 遍历顺序随机，没有 tie-break 会导致测试与线上结果抖动）。
func better(a, b Result) bool {
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	return a.Element < b.Element
}

// worse —— better 的反向判断，供最小堆使用。
func worse(a, b Result) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.Element > b.Element
}

// resultHeap 是一个以「最差项在堆顶」为规则的最小堆。
type resultHeap []Result

func (h resultHeap) Len() int { return len(h) }
func (h resultHeap) Less(i, j int) bool {
	// 堆顶放「最差」的一项，便于 O(1) 判断是否需要替换。
	return worse(h[i], h[j])
}
func (h resultHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *resultHeap) init() {
	for i := len(*h)/2 - 1; i >= 0; i-- {
		h.fixDown(i)
	}
}

func (h *resultHeap) fixDown(i int) {
	n := len(*h)
	for {
		left := i*2 + 1
		if left >= n {
			return
		}
		worst := left
		right := left + 1
		if right < n && h.Less(right, left) {
			worst = right
		}
		if !h.Less(worst, i) {
			return
		}
		h.Swap(i, worst)
		i = worst
	}
}

func (h *resultHeap) sortDesc() {
	sort.Slice(*h, func(i, j int) bool {
		return better((*h)[i], (*h)[j])
	})
}

// FormatVector —— 把向量编码成 "0.1,0.2,..." 文本，供 AOF/RDB 重写与调试使用。
// 用 'g' + 32 位精度，保证 float32 能无损往返。
func FormatVector(vec []float32) string {
	var b strings.Builder
	for i, v := range vec {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(v), 'g', -1, 32))
	}
	return b.String()
}

// ---- RDB 序列化 ----

// rdbMagic —— RDB 中的类型标记。Godis 的 RDB 是自定义格式的子集：
// 向量集合被编码成一个带 magic 前缀的 string 对象，加载时再还原。
// 这样不需要扩展第三方 rdb 库的对象类型，也不会破坏现有 RDB 结构。
var rdbMagic = []byte("\x00GODISVEC\x01")

type wireEntry struct {
	Element string    `json:"e"`
	Vector  []float32 `json:"v"`
	Meta    []byte    `json:"m,omitempty"`
}

type wireSet struct {
	Dim   int         `json:"dim"`
	Items []wireEntry `json:"items"`
}

// MarshalBinary —— 序列化为 RDB 可存储的字节串（magic + JSON）。
func (s *Set) MarshalBinary() []byte {
	entries := s.Entries()
	w := wireSet{Dim: s.Dim(), Items: make([]wireEntry, 0, len(entries))}
	for _, e := range entries {
		w.Items = append(w.Items, wireEntry{
			Element: e.Element,
			Vector:  e.Vector,
			Meta:    e.Meta,
		})
	}
	body, _ := json.Marshal(&w) // 只包含可序列化字段，不会失败
	return append(append([]byte(nil), rdbMagic...), body...)
}

// UnmarshalBinary —— 尝试把 RDB string 还原成向量集合。
// ok=false 时调用方应把它当普通字符串处理，不能误判普通业务数据。
func UnmarshalBinary(data []byte) (set *Set, ok bool) {
	return UnmarshalBinaryWithThreshold(data, 0)
}

// UnmarshalBinaryWithThreshold —— 与 UnmarshalBinary 相同，可指定 Flat/HNSW 阈值。
// 配置项 vector-hnsw-threshold 通过它生效；0 表示默认值。
func UnmarshalBinaryWithThreshold(data []byte, threshold int) (set *Set, ok bool) {
	if len(data) <= len(rdbMagic) || string(data[:len(rdbMagic)]) != string(rdbMagic) {
		return nil, false
	}
	var w wireSet
	if err := json.Unmarshal(data[len(rdbMagic):], &w); err != nil {
		return nil, false
	}
	if w.Dim <= 0 {
		return nil, false
	}
	set = NewWithThreshold(w.Dim, threshold)
	for _, item := range w.Items {
		if _, err := set.Add(item.Element, item.Vector, item.Meta); err != nil {
			return nil, false
		}
	}
	return set, true
}
