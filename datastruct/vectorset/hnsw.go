/*
 * HNSW（Hierarchical Navigable Small World）近似最近邻索引。
 *
 * 为什么自己实现而不是引第三方库：
 *   - 依赖可控，不需要为向量检索再引入一个 CGO/大依赖；
 *   - 只需要余弦距离与「元素名 -> 向量」这一种模型，接口很小；
 *   - 便于把构图参数、墓碑清理策略和 Godis 的 key 锁模型对齐。
 *
 * 结构：
 *   - 每个节点至少出现在第 0 层，按指数分布随机获得更高层；
 *   - 高层稀疏、用于快速跳转，第 0 层稠密、用于精确收敛；
 *   - 插入时从最高层贪心下降到目标层，再在每层用 efConstruction 搜索邻居；
 *   - 查询时先贪心下降，再在第 0 层用 efSearch 收集候选。
 *
 * 距离：1 - cosine，越小越近。邻居表存 int32 下标，避免指针图在 GC 下的扫描开销。
 *
 * 删除：惰性墓碑。图结构保留（否则断开的邻居会显著降低召回），查询时跳过；
 * 墓碑过多时由 Set.rebuildIndexLocked 重建。
 */
package vectorset

import (
	"container/heap"
	"math"
	"math/rand"
	"sort"
)

const (
	hnswM              = 16  // 每个节点在高层保留的邻居数
	hnswMMax0          = 32  // 第 0 层邻居数上限（通常取 2M）
	hnswEfConstruction = 100 // 构图时的候选队列大小
	hnswEfSearch       = 64  // 查询时的候选队列大小
	hnswMaxLevel       = 32  // 层数上限，防止极端随机值
)

type hnswNode struct {
	entry     *Entry
	level     int
	neighbors [][]int32 // neighbors[l] 是第 l 层的邻居下标
	deleted   bool
}

type hnsw struct {
	dim        int
	nodes      []*hnswNode
	entryPoint int32 // 最高层入口，-1 表示空图
	maxLevel   int
	nodeOf     map[string]int32 // element -> 当前存活节点下标
	tombstones int
	rnd        *rand.Rand
	levelMul   float64
}

// newHNSW —— 创建空图。固定随机种子让构图可复现，便于定位召回率问题。
func newHNSW(dim int) *hnsw {
	return &hnsw{
		dim:        dim,
		entryPoint: -1,
		nodeOf:     make(map[string]int32),
		rnd:        rand.New(rand.NewSource(42)),
		levelMul:   1 / math.Log(float64(hnswM)),
	}
}

// maxM —— 第 level 层的邻居数上限。
func (h *hnsw) maxM(level int) int {
	if level == 0 {
		return hnswMMax0
	}
	return hnswM
}

// randomLevel —— 指数分布采样层数：越高层节点越少，形成“跳表式”骨架。
func (h *hnsw) randomLevel() int {
	r := h.rnd.Float64()
	if r <= 0 {
		r = 1e-12
	}
	level := int(math.Floor(-math.Log(r) * h.levelMul))
	if level > hnswMaxLevel {
		level = hnswMaxLevel
	}
	return level
}

// insert —— 插入一个元素。调用方必须持有 Set 的写锁。
func (h *hnsw) insert(entry *Entry) {
	level := h.randomLevel()
	idx := int32(len(h.nodes))
	node := &hnswNode{
		entry:     entry,
		level:     level,
		neighbors: make([][]int32, level+1),
	}
	h.nodes = append(h.nodes, node)
	h.nodeOf[entry.Element] = idx

	if h.entryPoint < 0 {
		h.entryPoint = idx
		h.maxLevel = level
		return
	}

	q := entry.Vector
	qNorm := entry.norm
	ep := h.entryPoint

	// 1. 从最高层贪心下降到新节点层数之上，只做“找最近入口”。
	for l := h.maxLevel; l > level; l-- {
		ep = h.greedy(ep, q, qNorm, l)
	}

	// 2. 在 [min(level, maxLevel), 0] 每层做 efConstruction 搜索并连边。
	eps := []int32{ep}
	top := level
	if top > h.maxLevel {
		top = h.maxLevel
	}
	for l := top; l >= 0; l-- {
		candidates := h.searchLayer(q, qNorm, eps, hnswEfConstruction, l)
		selected := selectNearest(candidates, h.maxM(l))
		node.neighbors[l] = selected
		for _, nb := range selected {
			h.connect(nb, idx, l)
		}
		// 下一层用本层的候选作为入口，保证跨层连续性。
		eps = pairIndexes(candidates)
	}

	if level > h.maxLevel {
		h.maxLevel = level
		h.entryPoint = idx
	}
}

// greedy —— 在第 level 层从 ep 出发，反复走向更近的邻居，直到局部最优。
func (h *hnsw) greedy(ep int32, query []float32, qNorm float64, level int) int32 {
	cur := ep
	curDist := h.distance(cur, query, qNorm)
	for {
		changed := false
		node := h.nodes[cur]
		if level >= len(node.neighbors) {
			return cur
		}
		for _, nb := range node.neighbors[level] {
			d := h.distance(nb, query, qNorm)
			if d < curDist {
				cur = nb
				curDist = d
				changed = true
			}
		}
		if !changed {
			return cur
		}
	}
}

// searchLayer —— 在指定层做 beam search（ef 为候选队列大小），返回候选集合。
func (h *hnsw) searchLayer(query []float32, qNorm float64, eps []int32, ef int, level int) []pair {
	visited := make(map[int32]struct{}, ef*2)
	candidates := &pairMinHeap{}
	results := &pairMaxHeap{}

	for _, e := range eps {
		if _, ok := visited[e]; ok {
			continue
		}
		visited[e] = struct{}{}
		d := h.distance(e, query, qNorm)
		heap.Push(candidates, pair{idx: e, dist: d})
		heap.Push(results, pair{idx: e, dist: d})
	}

	for candidates.Len() > 0 {
		c := heap.Pop(candidates).(pair)
		worst := (*results)[0].dist
		// 最近的候选都比当前结果集最差项还远，说明不可能再改进。
		if results.Len() >= ef && c.dist > worst {
			break
		}
		node := h.nodes[c.idx]
		if level >= len(node.neighbors) {
			continue
		}
		for _, nb := range node.neighbors[level] {
			if _, ok := visited[nb]; ok {
				continue
			}
			visited[nb] = struct{}{}
			d := h.distance(nb, query, qNorm)
			if results.Len() < ef || d < (*results)[0].dist {
				heap.Push(candidates, pair{idx: nb, dist: d})
				heap.Push(results, pair{idx: nb, dist: d})
				if results.Len() > ef {
					heap.Pop(results)
				}
			}
		}
	}

	out := make([]pair, results.Len())
	copy(out, *results)
	return out
}

// connect —— 建立 from -> to 的边，超过上限时保留距离最近的 maxM 个。
func (h *hnsw) connect(from, to int32, level int) {
	node := h.nodes[from]
	if level >= len(node.neighbors) {
		return
	}
	list := node.neighbors[level]
	for _, x := range list {
		if x == to {
			return
		}
	}
	list = append(list, to)
	if len(list) > h.maxM(level) {
		candidates := make([]pair, len(list))
		for i, nb := range list {
			candidates[i] = pair{idx: nb, dist: h.distanceBetween(from, nb)}
		}
		sort.Slice(candidates, func(i, j int) bool {
			return candidates[i].dist < candidates[j].dist
		})
		keep := h.maxM(level)
		pruned := make([]int32, keep)
		for i := 0; i < keep; i++ {
			pruned[i] = candidates[i].idx
		}
		list = pruned
	}
	node.neighbors[level] = list
}

// search —— HNSW 查询。调用方必须持有 Set 的读锁。
func (h *hnsw) search(query []float32, qNorm float64, k int, filter func(*Entry) bool) []Result {
	if h.entryPoint < 0 || k <= 0 {
		return nil
	}

	// 1. 从最高层贪心下降到第 1 层，找到第 0 层的入口。
	ep := h.entryPoint
	for l := h.maxLevel; l > 0; l-- {
		ep = h.greedy(ep, query, qNorm, l)
	}

	// 2. 第 0 层用 ef 收集候选；墓碑/过滤可能导致存活结果不足 k，
	//    此时逐步放大 ef 重试，最多到图规模。
	ef := hnswEfSearch
	if ef < k {
		ef = k
	}
	if ef > len(h.nodes) {
		ef = len(h.nodes)
	}
	results := make([]Result, 0, k)
	for {
		candidates := h.searchLayer(query, qNorm, []int32{ep}, ef, 0)
		results = results[:0]
		for _, c := range candidates {
			node := h.nodes[c.idx]
			if node.deleted {
				continue
			}
			if filter != nil && !filter(node.entry) {
				continue
			}
			results = append(results, Result{
				Element: node.entry.Element,
				Score:   1 - float64(c.dist),
				Meta:    node.entry.Meta,
			})
		}
		if len(results) >= k || ef >= len(h.nodes) || len(candidates) < ef {
			break
		}
		next := ef * 2
		if next > len(h.nodes) {
			next = len(h.nodes)
		}
		if next <= ef {
			break
		}
		ef = next
	}

	sort.Slice(results, func(i, j int) bool {
		return better(results[i], results[j])
	})
	if len(results) > k {
		results = results[:k]
	}
	return results
}

// tombstone —— 把元素当前节点标记删除。返回是否找到节点。
func (h *hnsw) tombstone(element string) bool {
	idx, ok := h.nodeOf[element]
	if !ok {
		return false
	}
	h.nodes[idx].deleted = true
	delete(h.nodeOf, element)
	return true
}

// distance —— 节点到查询向量的距离。
func (h *hnsw) distance(idx int32, query []float32, qNorm float64) float32 {
	e := h.nodes[idx].entry
	return clampDistance(1 - cosine(query, e.Vector, qNorm, e.norm))
}

// distanceBetween —— 两个节点之间的距离，用于邻居剪枝。
func (h *hnsw) distanceBetween(a, b int32) float32 {
	ea := h.nodes[a].entry
	eb := h.nodes[b].entry
	return clampDistance(1 - cosine(ea.Vector, eb.Vector, ea.norm, eb.norm))
}

// clampDistance —— float32 点积可能带来微小越界，夹到 [0,2]。
func clampDistance(d float64) float32 {
	if d < 0 {
		return 0
	}
	if d > 2 {
		return 2
	}
	return float32(d)
}

// pair —— (节点下标, 距离)。
type pair struct {
	idx  int32
	dist float32
}

// selectNearest —— 从候选中选距离最近的 m 个，返回下标。
func selectNearest(candidates []pair, m int) []int32 {
	if m > len(candidates) {
		m = len(candidates)
	}
	sorted := make([]pair, len(candidates))
	copy(sorted, candidates)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].dist < sorted[j].dist
	})
	out := make([]int32, m)
	for i := 0; i < m; i++ {
		out[i] = sorted[i].idx
	}
	return out
}

// pairIndexes —— 提取下标，作为下一层的入口集合。
func pairIndexes(candidates []pair) []int32 {
	out := make([]int32, len(candidates))
	for i, c := range candidates {
		out[i] = c.idx
	}
	return out
}

// ---- 候选队列 ----

type pairMinHeap []pair

func (h pairMinHeap) Len() int            { return len(h) }
func (h pairMinHeap) Less(i, j int) bool  { return h[i].dist < h[j].dist }
func (h pairMinHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *pairMinHeap) Push(x interface{}) { *h = append(*h, x.(pair)) }
func (h *pairMinHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type pairMaxHeap []pair

func (h pairMaxHeap) Len() int            { return len(h) }
func (h pairMaxHeap) Less(i, j int) bool  { return h[i].dist > h[j].dist }
func (h pairMaxHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *pairMaxHeap) Push(x interface{}) { *h = append(*h, x.(pair)) }
func (h *pairMaxHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}
