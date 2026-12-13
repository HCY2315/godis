package vectorset

import (
	"fmt"
	"math"
	"math/rand"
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

// BenchmarkSearch 用于评估 Flat 检索的延迟基线。
// 说明：Flat 的复杂度是 O(n*d)，没有索引，n 很大时应改用 HNSW。
func BenchmarkSearch(b *testing.B) {
	for _, size := range []int{1000, 10000, 50000} {
		for _, dim := range []int{128, 768} {
			rnd := rand.New(rand.NewSource(42))
			set := New(dim)
			vec := make([]float32, dim)
			for i := 0; i < size; i++ {
				for j := range vec {
					vec[j] = rnd.Float32()
				}
				_, _ = set.Add(fmt.Sprintf("e%d", i), vec, nil)
			}
			query := make([]float32, dim)
			for j := range query {
				query[j] = rnd.Float32()
			}
			b.Run(fmt.Sprintf("n=%d/dim=%d", size, dim), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if _, err := set.Search(query, 10, nil); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
