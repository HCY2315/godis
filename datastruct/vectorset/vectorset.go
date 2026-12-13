/*
 * 向量集合（Vector Set）：Godis 的 AI 能力底座（P0 阶段，Flat 精确检索）。
 *
 * 定位：一个 key 对应一个 Set，Set 内保存「元素名 -> 向量 + 元数据」。
 * 为什么先做 Flat：
 *   - 暴力扫描没有索引构建/删除的复杂度，语义最容易验证；
 *   - 作为 HNSW 的对照组（召回率、延迟基线）；
 *   - 数据量不大（万级）时 Flat 的延迟已经可接受。
 *
 * 并发：DB 层已经按 key 加了读写锁，这里再加一把 RWMutex 是为了：
 *   - RDB/AOF 重写时可能在没有 key 锁的情况下遍历；
 *   - 防止未来调用方漏加锁导致数据竞争。
 *
 * 相似度：余弦相似度（越大越相似）。Add 时预计算向量模长，查询时只算点积，
 * 避免每次搜索重复开方。
 */
package vectorset

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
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
	mu    sync.RWMutex
	dim   int
	items map[string]*Entry
}

// New —— 创建指定维度的向量集合。dim 必须 > 0。
func New(dim int) *Set {
	return &Set{
		dim:   dim,
		items: make(map[string]*Entry),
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
	return !exists, nil
}

// Remove —— 删除一个元素，返回是否真的存在。
func (s *Set) Remove(element string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.items[element]; !ok {
		return false
	}
	delete(s.items, element)
	return true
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
// filter 为 nil 表示不过滤；它在计算相似度之前执行，避免为不可能命中的
// 元素浪费点积运算。实现用「大小为 k 的最小堆」而不是全量排序：
// 结果集通常 k 很小，堆能把额外内存从 O(n) 降到 O(k)，避免大集合搜索时
// 每次查询分配数 MB 的临时对象。
func (s *Set) Search(query []float32, k int, filter func(*Entry) bool) ([]Result, error) {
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
	defer s.mu.RUnlock()

	h := make(resultHeap, 0, k+1)
	for _, e := range s.items {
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
	h.sortDesc()
	return h, nil
}

// cosine —— 余弦相似度；任一向量为零向量时返回 0，避免除零。
func cosine(a, b []float32, normA, normB float64) float64 {
	if normA == 0 || normB == 0 {
		return 0
	}
	dot := 0.0
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
	}
	return dot / (normA * normB)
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
	set = New(w.Dim)
	for _, item := range w.Items {
		if _, err := set.Add(item.Element, item.Vector, item.Meta); err != nil {
			return nil, false
		}
	}
	return set, true
}
