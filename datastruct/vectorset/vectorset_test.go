package vectorset

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
)

func TestAddAndSearch(t *testing.T) {
	set := New(3)
	items := []struct {
		name string
		vec  []float32
		meta string
	}{
		{"a", []float32{1, 0, 0}, `{"tag":"x"}`},
		{"b", []float32{0, 1, 0}, `{"tag":"y"}`},
		{"c", []float32{0, 0, 1}, `{"tag":"x"}`},
	}
	for _, it := range items {
		created, err := set.Add(it.name, it.vec, []byte(it.meta))
		if err != nil || !created {
			t.Fatalf("add %s: created=%v err=%v", it.name, created, err)
		}
	}
	if set.Len() != 3 || set.Dim() != 3 {
		t.Fatalf("unexpected len/dim: %d/%d", set.Len(), set.Dim())
	}

	results, err := set.Search([]float32{0.9, 0.1, 0}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || results[0].Element != "a" {
		t.Fatalf("unexpected results: %+v", results)
	}
	if math.Abs(results[0].Score-0.9938837) > 1e-4 {
		t.Fatalf("unexpected score: %f", results[0].Score)
	}
	// 分数必须降序
	if results[0].Score < results[1].Score {
		t.Fatalf("results not sorted: %+v", results)
	}

	// 超大 KNN 不能导致按 k 预分配内存，应自动收敛到元素总数
	results, err = set.Search([]float32{0.9, 0.1, 0}, 1<<30, nil)
	if err != nil || len(results) != 3 {
		t.Fatalf("oversized k: len=%d err=%v", len(results), err)
	}
}

func TestUpdateAndRemove(t *testing.T) {
	set := New(2)
	if created, _ := set.Add("a", []float32{1, 0}, nil); !created {
		t.Fatal("first add should create")
	}
	// 覆盖同一个元素：返回 created=false，长度不变
	if created, _ := set.Add("a", []float32{0, 1}, nil); created {
		t.Fatal("update should not create")
	}
	if set.Len() != 1 {
		t.Fatalf("unexpected len: %d", set.Len())
	}
	if !set.Remove("a") || set.Remove("a") {
		t.Fatal("remove semantics broken")
	}
	if set.Len() != 0 {
		t.Fatalf("unexpected len after remove: %d", set.Len())
	}
}

func TestDimensionAndInvalidVector(t *testing.T) {
	set := New(3)
	if _, err := set.Add("bad", []float32{1, 2}, nil); err == nil {
		t.Fatal("dimension mismatch should fail")
	}
	if _, err := set.Add("bad", []float32{1, float32(math.NaN()), 3}, nil); err == nil {
		t.Fatal("NaN should fail")
	}
	if _, err := set.Add("", []float32{1, 2, 3}, nil); err == nil {
		t.Fatal("empty element should fail")
	}
	if _, err := set.Search([]float32{1, 2}, 1, nil); err == nil {
		t.Fatal("query dimension mismatch should fail")
	}
}

func TestSearchFilterAndTieBreak(t *testing.T) {
	set := New(2)
	_, _ = set.Add("b", []float32{1, 0}, []byte(`{"tag":"x","n":1}`))
	_, _ = set.Add("a", []float32{1, 0}, []byte(`{"tag":"x","n":2}`))
	_, _ = set.Add("c", []float32{1, 0}, []byte(`{"tag":"y"}`))

	// b 与 a 分数相同，按元素名字典序 a 在前
	results, err := set.Search([]float32{1, 0}, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if results[0].Element != "a" || results[1].Element != "b" {
		t.Fatalf("tie-break broken: %+v", results)
	}

	filter := func(e *Entry) bool {
		return string(e.Meta) == `{"tag":"y"}`
	}
	results, err = set.Search([]float32{1, 0}, 10, filter)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Element != "c" {
		t.Fatalf("filter broken: %+v", results)
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	set := New(3)
	_, _ = set.Add("a", []float32{0.25, -1, 3.5}, []byte(`{"tag":"x"}`))
	_, _ = set.Add("b", []float32{1, 2, 3}, nil)

	data := set.MarshalBinary()
	restored, ok := UnmarshalBinary(data)
	if !ok {
		t.Fatal("unmarshal failed")
	}
	if restored.Dim() != 3 || restored.Len() != 2 {
		t.Fatalf("unexpected restored set: dim=%d len=%d", restored.Dim(), restored.Len())
	}
	// 普通字符串不能被误判为向量集合
	if _, ok := UnmarshalBinary([]byte("hello")); ok {
		t.Fatal("plain string should not be treated as vector set")
	}
}

// BenchmarkSearch 评估 HNSW 检索延迟（集合 >= 2000 时自动建索引）。
// 数据构造放在 b.Run 内，过滤子基准时不会白建其它规模的数据。
func BenchmarkSearch(b *testing.B) {
	for _, size := range []int{1000, 10000, 50000, 100000} {
		for _, dim := range []int{128, 768} {
			b.Run(fmt.Sprintf("n=%d/dim=%d", size, dim), func(b *testing.B) {
				rnd := rand.New(rand.NewSource(42))
				set := NewWithThreshold(dim, 1000)
				for i := 0; i < size; i++ {
					if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
						b.Fatal(err)
					}
				}
				query := randomVector(rnd, dim)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := set.Search(query, 10, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkSearchFlat 是 HNSW 的对照组（精确但 O(n*d)）。
func BenchmarkSearchFlat(b *testing.B) {
	for _, size := range []int{1000, 10000, 50000, 100000} {
		for _, dim := range []int{128, 768} {
			b.Run(fmt.Sprintf("n=%d/dim=%d", size, dim), func(b *testing.B) {
				rnd := rand.New(rand.NewSource(42))
				set := newFlatOnly(dim)
				for i := 0; i < size; i++ {
					if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
						b.Fatal(err)
					}
				}
				query := randomVector(rnd, dim)
				qNorm := vectorNorm(query)
				entries := set.Entries()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_ = searchFlatItems(entries, query, qNorm, 10, nil)
				}
			})
		}
	}
}

func randomVector(rnd *rand.Rand, dim int) []float32 {
	v := make([]float32, dim)
	for i := range v {
		v[i] = rnd.Float32()*2 - 1
	}
	return v
}

func vectorNorm(v []float32) float64 {
	sum := 0.0
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	return math.Sqrt(sum)
}

// TestHNSWRecall 用 Flat 精确结果作为 ground truth，验证 HNSW 的召回率。
// 随机数据下 M=16 / efC=100 / efS=64 的目标是 >= 0.95。
func TestHNSWRecall(t *testing.T) {
	const (
		dim   = 48
		n     = 3000
		k     = 10
		probe = 100
	)
	rnd := rand.New(rand.NewSource(1))
	set := NewWithThreshold(dim, 1000)
	for i := 0; i < n; i++ {
		vec := randomVector(rnd, dim)
		if _, err := set.Add(fmt.Sprintf("e%d", i), vec, nil); err != nil {
			t.Fatal(err)
		}
	}
	if !set.usingHNSW() {
		t.Fatal("search should use HNSW after threshold")
	}

	hit, efHit, total := 0, 0, 0
	entries := set.Entries()
	for p := 0; p < probe; p++ {
		q := randomVector(rnd, dim)
		qNorm := vectorNorm(q)
		exact := searchFlatItems(entries, q, qNorm, k, nil)
		got, err := set.Search(q, k, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != k {
			t.Fatalf("hnsw returned %d results, want %d", len(got), k)
		}
		// 结果必须按分数降序
		for i := 1; i < len(got); i++ {
			if got[i-1].Score < got[i].Score {
				t.Fatalf("results not sorted: %+v", got)
			}
		}
		want := make(map[string]struct{}, k)
		for _, r := range exact {
			want[r.Element] = struct{}{}
		}
		for _, r := range got {
			if _, ok := want[r.Element]; ok {
				hit++
			}
		}
		// 调大 EF 应显著提升召回率
		got, err = set.SearchWithEF(q, k, 256, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range got {
			if _, ok := want[r.Element]; ok {
				efHit++
			}
		}
		total += k
	}
	recall := float64(hit) / float64(total)
	if recall < 0.95 {
		t.Fatalf("recall@%d = %.3f, want >= 0.95", k, recall)
	}
	efRecall := float64(efHit) / float64(total)
	if efRecall < 0.99 {
		t.Fatalf("recall@%d with EF=256 = %.3f, want >= 0.99", k, efRecall)
	}
	t.Logf("recall@%d = %.4f, EF=256 recall = %.4f", k, recall, efRecall)
}

// TestHNSWRecallHighDim 验证更高维度（128）下召回率仍然达标，
// 避免只在 48 维上“过拟合”参数。
func TestHNSWRecallHighDim(t *testing.T) {
	const (
		dim   = 128
		n     = 2500
		k     = 10
		probe = 30
	)
	rnd := rand.New(rand.NewSource(11))
	set := NewWithThreshold(dim, 1000)
	for i := 0; i < n; i++ {
		if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
			t.Fatal(err)
		}
	}
	entries := set.Entries()
	hit, total := 0, 0
	for p := 0; p < probe; p++ {
		q := randomVector(rnd, dim)
		exact := searchFlatItems(entries, q, vectorNorm(q), k, nil)
		got, err := set.Search(q, k, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := make(map[string]struct{}, k)
		for _, r := range exact {
			want[r.Element] = struct{}{}
		}
		for _, r := range got {
			if _, ok := want[r.Element]; ok {
				hit++
			}
		}
		total += k
	}
	recall := float64(hit) / float64(total)
	if recall < 0.95 {
		t.Fatalf("128-dim recall@%d = %.3f, want >= 0.95", k, recall)
	}
	t.Logf("128-dim recall@%d = %.4f", k, recall)
}

// TestHNSWDeleteOverwriteAndFallback 覆盖 HNSW 的三种维护路径：
// 惰性删除、覆盖更新、缩小到阈值后回退 Flat。
func TestHNSWDeleteOverwriteAndFallback(t *testing.T) {
	const dim = 16
	rnd := rand.New(rand.NewSource(2))
	set := NewWithThreshold(dim, 1000)
	for i := 0; i < 2200; i++ {
		if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), []byte(`{"tag":"x"}`)); err != nil {
			t.Fatal(err)
		}
	}
	if !set.usingHNSW() {
		t.Fatal("search should use HNSW")
	}

	// 删除后不能出现在结果里
	deleted := fmt.Sprintf("e%d", 100)
	vec, _ := set.Get(deleted)
	if !set.Remove(deleted) {
		t.Fatal("remove should succeed")
	}
	got, err := set.Search(vec.Vector, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range got {
		if r.Element == deleted {
			t.Fatalf("deleted element returned: %+v", r)
		}
	}
	if set.Len() != 2199 {
		t.Fatalf("unexpected len: %d", set.Len())
	}

	// 覆盖更新：新向量必须能检索到新节点
	target := "e200"
	newVec := randomVector(rnd, dim)
	if _, err := set.Add(target, newVec, []byte(`{"tag":"y"}`)); err != nil {
		t.Fatal(err)
	}
	got, err = set.Search(newVec, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Element != target {
		t.Fatalf("overwrite not reflected: %+v", got)
	}
	// 过滤只在结果收集阶段生效
	got, err = set.Search(newVec, 20, func(e *Entry) bool { return string(e.Meta) == `{"tag":"y"}` })
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range got {
		if string(r.Meta) != `{"tag":"y"}` {
			t.Fatalf("filter leaked: %+v", r)
		}
	}

	// 删除到阈值以下，检索应回退 Flat（图保留，便于再次增长）
	for i := 0; i < 1300; i++ {
		set.Remove(fmt.Sprintf("e%d", i))
	}
	if set.usingHNSW() {
		t.Fatalf("search should fall back to flat, live=%d", set.Len())
	}
	if _, err := set.Search(newVec, 3, nil); err != nil {
		t.Fatalf("flat fallback search failed: %v", err)
	}
}

// TestHNSWConcurrentSearch 验证读写锁与图遍历在并发下没有数据竞争。
func TestHNSWConcurrentSearch(t *testing.T) {
	const dim = 24
	rnd := rand.New(rand.NewSource(3))
	set := NewWithThreshold(dim, 1000)
	for i := 0; i < 2100; i++ {
		if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
			t.Fatal(err)
		}
	}
	q := randomVector(rnd, dim)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := set.Search(q, 5, nil); err != nil {
					t.Errorf("search: %v", err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 2100; i < 2200; i++ {
			if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
				t.Errorf("add: %v", err)
				return
			}
		}
	}()
	wg.Wait()
}

// TestHNSWChurnAgainstFlat 在随机写入/覆盖/删除下持续对照 Flat 精确结果，
// 重点验证：墓碑不会让结果变少、覆盖后旧向量不会“复活”、删除后元素不再返回。
func TestHNSWChurnAgainstFlat(t *testing.T) {
	const (
		dim = 32
		n   = 2500
		k   = 10
	)
	rnd := rand.New(rand.NewSource(21))
	set := NewWithThreshold(dim, 1000)
	mirror := make(map[string][]float32, n)
	names := make([]string, 0, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("e%d", i)
		vec := randomVector(rnd, dim)
		if _, err := set.Add(name, vec, []byte(`{"tag":"init"}`)); err != nil {
			t.Fatal(err)
		}
		mirror[name] = vec
		names = append(names, name)
	}
	nextID := n

	check := func(round int) {
		entries := set.Entries()
		if len(entries) != len(mirror) {
			t.Fatalf("round %d: len=%d want %d", round, len(entries), len(mirror))
		}
		for q := 0; q < 5; q++ {
			query := randomVector(rnd, dim)
			exact := searchFlatItems(entries, query, vectorNorm(query), k, nil)
			got, err := set.Search(query, k, nil)
			if err != nil {
				t.Fatalf("round %d search: %v", round, err)
			}
			if len(got) == 0 {
				t.Fatalf("round %d: empty result", round)
			}
			want := make(map[string]struct{}, len(exact))
			for _, r := range exact {
				want[r.Element] = struct{}{}
			}
			if _, ok := want[got[0].Element]; !ok {
				t.Fatalf("round %d: top1 %q not in flat top-%d", round, got[0].Element, k)
			}
			for _, r := range got {
				if _, alive := mirror[r.Element]; !alive {
					t.Fatalf("round %d: deleted element %q returned", round, r.Element)
				}
			}
		}
	}

	for round := 0; round < 600; round++ {
		switch op := rnd.Intn(10); {
		case op < 6: // 新增
			name := fmt.Sprintf("n%d", nextID)
			nextID++
			vec := randomVector(rnd, dim)
			if _, err := set.Add(name, vec, nil); err != nil {
				t.Fatal(err)
			}
			mirror[name] = vec
			names = append(names, name)
		case op < 8: // 覆盖
			if len(names) == 0 {
				continue
			}
			i := rnd.Intn(len(names))
			name := names[i]
			vec := randomVector(rnd, dim)
			if _, err := set.Add(name, vec, []byte(`{"tag":"updated"}`)); err != nil {
				t.Fatal(err)
			}
			mirror[name] = vec
		default: // 删除
			if len(names) == 0 {
				continue
			}
			i := rnd.Intn(len(names))
			name := names[i]
			if !set.Remove(name) {
				t.Fatalf("round %d: remove %q failed", round, name)
			}
			delete(mirror, name)
			names[i] = names[len(names)-1]
			names = names[:len(names)-1]
		}
		if round%50 == 0 {
			check(round)
		}
	}
	check(600)
}

// TestUnmarshalRebuildsGraph 验证 RDB/AOF 加载路径：UnmarshalBinary 会逐条 Add，
// 即使元素数低于检索阈值，HNSW 图也必须已经重建（只是暂不用于查询）。
func TestUnmarshalRebuildsGraph(t *testing.T) {
	const dim = 8
	rnd := rand.New(rand.NewSource(31))
	set := New(dim) // 默认阈值 2 万
	for i := 0; i < 2500; i++ {
		if _, err := set.Add(fmt.Sprintf("e%d", i), randomVector(rnd, dim), nil); err != nil {
			t.Fatal(err)
		}
	}
	data := set.MarshalBinary()
	restored, ok := UnmarshalBinary(data)
	if !ok {
		t.Fatal("unmarshal failed")
	}
	if restored.index == nil || len(restored.index.nodes) != 2500 {
		t.Fatalf("graph not rebuilt: %d", len(restored.index.nodes))
	}
	// 临时降低阈值，验证重建后的图可以正常检索
	restored.threshold = 1000
	q := randomVector(rnd, dim)
	results, err := restored.Search(q, 10, nil)
	if err != nil || len(results) != 10 {
		t.Fatalf("search after unmarshal: len=%d err=%v", len(results), err)
	}
}
