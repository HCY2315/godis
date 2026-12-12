/*
 * 轻量级 Prometheus 指标库（零外部依赖）。
 *
 * 为什么不用 github.com/prometheus/client_golang：
 *   - godis 的依赖已经不少，而我们需要的东西很少（Counter/Gauge/Histogram + 文本输出）；
 *   - Prometheus 的文本 exposition 格式非常简单，手写几十行就能兼容抓取；
 *   - 避免把整个 client_golang 拖进 go.mod，影响编译速度和依赖审计。
 *
 * 设计要点：
 *   - 所有指标值都是原子操作，写入路径没有全局锁；
 *   - CounterVec/HistogramVec 用「读多写少」的 RWMutex + map，按标签取到指针后可无锁自增；
 *   - /metrics 输出按指标名排序，方便 diff 和测试。
 *
 * 支持的输出格式（Prometheus text format 0.0.4）：
 *
 *	# HELP godis_commands_total ...
 *	# TYPE godis_commands_total counter
 *	godis_commands_total{cmd="set"} 123
 *	# TYPE godis_command_duration_seconds histogram
 *	godis_command_duration_seconds_bucket{cmd="set",le="0.001"} 100
 *	godis_command_duration_seconds_sum{cmd="set"} 0.12
 *	godis_command_duration_seconds_count{cmd="set"} 123
 */
package metrics

import (
	"fmt"
	"math"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Counter —— 只增不减的计数器（线程安全）。
type Counter struct {
	v int64
}

// Inc 自增 1。
func (c *Counter) Inc() { atomic.AddInt64(&c.v, 1) }

// Add 增加 n（n 可以为负，但语义上 counter 不应减少）。
func (c *Counter) Add(n int64) { atomic.AddInt64(&c.v, n) }

// Value 返回当前值。
func (c *Counter) Value() int64 { return atomic.LoadInt64(&c.v) }

// Gauge —— 可增可减的瞬时值（线程安全）。
type Gauge struct {
	v int64
}

// Set 设置当前值。
func (g *Gauge) Set(n int64) { atomic.StoreInt64(&g.v, n) }

// Add 增减 n。
func (g *Gauge) Add(n int64) { atomic.AddInt64(&g.v, n) }

// Inc 自增 1。
func (g *Gauge) Inc() { atomic.AddInt64(&g.v, 1) }

// Dec 自减 1。
func (g *Gauge) Dec() { atomic.AddInt64(&g.v, -1) }

// Value 返回当前值。
func (g *Gauge) Value() int64 { return atomic.LoadInt64(&g.v) }

// Histogram —— 固定分桶的直方图（线程安全）。
//
// 存储的是「非累积」计数，输出时再累加，符合 Prometheus 的 le 语义。
type Histogram struct {
	bounds []float64
	counts []int64
	sum    uint64 // float64 的原子存储（math.Float64bits）
	count  int64
}

// NewHistogram 创建直方图；bounds 必须升序。
func NewHistogram(bounds []float64) *Histogram {
	return &Histogram{
		bounds: bounds,
		counts: make([]int64, len(bounds)+1),
	}
}

// Observe 记录一次观测值。
func (h *Histogram) Observe(v float64) {
	idx := sort.SearchFloat64s(h.bounds, v)
	atomic.AddInt64(&h.counts[idx], 1)
	atomic.AddInt64(&h.count, 1)
	// float64 的原子加法：CAS 循环
	for {
		old := atomic.LoadUint64(&h.sum)
		newVal := math.Float64frombits(old) + v
		if atomic.CompareAndSwapUint64(&h.sum, old, math.Float64bits(newVal)) {
			return
		}
	}
}

// CounterVec —— 带单个标签的 Counter 集合（例如按命令名）。
type CounterVec struct {
	name      string
	help      string
	labelName string
	mu        sync.RWMutex
	m         map[string]*Counter
}

// With 返回指定标签值的计数器；不存在时创建。
func (v *CounterVec) With(label string) *Counter {
	v.mu.RLock()
	c := v.m[label]
	v.mu.RUnlock()
	if c != nil {
		return c
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if c = v.m[label]; c == nil {
		c = &Counter{}
		v.m[label] = c
	}
	return c
}

func (v *CounterVec) write(b *strings.Builder) {
	v.mu.RLock()
	keys := make([]string, 0, len(v.m))
	for k := range v.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(b, "%s{%s=%q} %d\n", v.name, v.labelName, escapeLabel(k), v.m[k].Value())
	}
	v.mu.RUnlock()
}

// HistogramVec —— 带单个标签的 Histogram 集合（例如按命令名统计延迟）。
type HistogramVec struct {
	name      string
	help      string
	labelName string
	bounds    []float64
	mu        sync.RWMutex
	m         map[string]*Histogram
}

// With 返回指定标签值的直方图；不存在时创建。
func (v *HistogramVec) With(label string) *Histogram {
	v.mu.RLock()
	h := v.m[label]
	v.mu.RUnlock()
	if h != nil {
		return h
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if h = v.m[label]; h == nil {
		h = NewHistogram(v.bounds)
		v.m[label] = h
	}
	return h
}

func (v *HistogramVec) write(b *strings.Builder) {
	v.mu.RLock()
	keys := make([]string, 0, len(v.m))
	for k := range v.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h := v.m[k]
		label := escapeLabel(k)
		// 累积桶
		var cum int64
		for i, ub := range h.bounds {
			cum += atomic.LoadInt64(&h.counts[i])
			fmt.Fprintf(b, "%s_bucket{%s=%q,le=%q} %d\n",
				v.name, v.labelName, label, strconv.FormatFloat(ub, 'g', -1, 64), cum)
		}
		cum += atomic.LoadInt64(&h.counts[len(h.bounds)])
		fmt.Fprintf(b, "%s_bucket{%s=%q,le=\"+Inf\"} %d\n", v.name, v.labelName, label, cum)
		sum := math.Float64frombits(atomic.LoadUint64(&h.sum))
		fmt.Fprintf(b, "%s_sum{%s=%q} %v\n", v.name, v.labelName, label, sum)
		fmt.Fprintf(b, "%s_count{%s=%q} %d\n", v.name, v.labelName, label, atomic.LoadInt64(&h.count))
	}
	v.mu.RUnlock()
}

// family 是一个已注册的指标族（统一的 HELP/TYPE/样本输出）。
type family struct {
	name  string
	help  string
	typ   string
	write func(*strings.Builder)
}

// Registry —— 指标注册表。默认使用 Default。
type Registry struct {
	mu       sync.RWMutex
	families map[string]*family
}

// NewRegistry 创建空注册表。
func NewRegistry() *Registry {
	return &Registry{families: make(map[string]*family)}
}

// Default —— 全局默认注册表；业务代码统一使用它。
var Default = NewRegistry()

// enabled 表示是否启用「命令级埋点」。
// 只有配置了 metrics-address（启动了 /metrics）才会打开；
// 未启用时命令热路径完全跳过计数器和直方图，避免无意义的开销。
var enabled int32

// Enable 打开命令级指标埋点（在启动 metrics HTTP 服务时调用）。
func Enable() { atomic.StoreInt32(&enabled, 1) }

// IsEnabled 返回命令级埋点是否开启。
func IsEnabled() bool { return atomic.LoadInt32(&enabled) == 1 }

func (r *Registry) register(f *family) {
	r.mu.Lock()
	r.families[f.name] = f
	r.mu.Unlock()
}

// Counter 注册并返回一个 Counter。
func (r *Registry) Counter(name, help string) *Counter {
	c := &Counter{}
	r.register(&family{
		name: name, help: help, typ: "counter",
		write: func(b *strings.Builder) {
			fmt.Fprintf(b, "%s %d\n", name, c.Value())
		},
	})
	return c
}

// Gauge 注册并返回一个 Gauge。
func (r *Registry) Gauge(name, help string) *Gauge {
	g := &Gauge{}
	r.register(&family{
		name: name, help: help, typ: "gauge",
		write: func(b *strings.Builder) {
			fmt.Fprintf(b, "%s %d\n", name, g.Value())
		},
	})
	return g
}

// GaugeFunc 注册一个「抓取时才计算」的 Gauge，适合连接数、内存等运行时数据。
func (r *Registry) GaugeFunc(name, help string, fn func() int64) {
	r.register(&family{
		name: name, help: help, typ: "gauge",
		write: func(b *strings.Builder) {
			fmt.Fprintf(b, "%s %d\n", name, fn())
		},
	})
}

// CounterVec 注册并返回一个带单标签的 Counter 集合。
func (r *Registry) CounterVec(name, help, labelName string) *CounterVec {
	v := &CounterVec{name: name, help: help, labelName: labelName, m: make(map[string]*Counter)}
	r.register(&family{name: name, help: help, typ: "counter", write: v.write})
	return v
}

// HistogramVec 注册并返回一个带单标签的 Histogram 集合。
func (r *Registry) HistogramVec(name, help, labelName string, bounds []float64) *HistogramVec {
	v := &HistogramVec{name: name, help: help, labelName: labelName, bounds: bounds, m: make(map[string]*Histogram)}
	r.register(&family{name: name, help: help, typ: "histogram", write: v.write})
	return v
}

// escapeLabel 转义 Prometheus label 值中的特殊字符。
func escapeLabel(s string) string {
	if !strings.ContainsAny(s, "\\\"\n") {
		return s
	}
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}

// WriteTo 输出所有已注册指标（按名字排序，便于 diff）。
func (r *Registry) WriteTo(b *strings.Builder) {
	r.mu.RLock()
	families := make([]*family, 0, len(r.families))
	for _, f := range r.families {
		families = append(families, f)
	}
	r.mu.RUnlock()
	sort.Slice(families, func(i, j int) bool { return families[i].name < families[j].name })
	for _, f := range families {
		b.WriteString("# HELP ")
		b.WriteString(f.name)
		b.WriteString(" ")
		b.WriteString(f.help)
		b.WriteString("\n# TYPE ")
		b.WriteString(f.name)
		b.WriteString(" ")
		b.WriteString(f.typ)
		b.WriteString("\n")
		f.write(b)
	}
}

// writeRuntimeMetrics 输出 Go 运行时/进程级指标。
func writeRuntimeMetrics(b *strings.Builder) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	fmt.Fprintf(b, "# HELP go_goroutines Number of goroutines.\n# TYPE go_goroutines gauge\ngo_goroutines %d\n", runtime.NumGoroutine())
	fmt.Fprintf(b, "# HELP go_memstats_alloc_bytes Bytes allocated and still in use.\n# TYPE go_memstats_alloc_bytes gauge\ngo_memstats_alloc_bytes %d\n", m.Alloc)
	fmt.Fprintf(b, "# HELP go_memstats_sys_bytes Bytes obtained from system.\n# TYPE go_memstats_sys_bytes gauge\ngo_memstats_sys_bytes %d\n", m.Sys)
	fmt.Fprintf(b, "# HELP go_memstats_heap_inuse_bytes Bytes in in-use heap spans.\n# TYPE go_memstats_heap_inuse_bytes gauge\ngo_memstats_heap_inuse_bytes %d\n", m.HeapInuse)
	fmt.Fprintf(b, "# HELP go_memstats_next_gc_bytes Next GC target heap size.\n# TYPE go_memstats_next_gc_bytes gauge\ngo_memstats_next_gc_bytes %d\n", m.NextGC)
	fmt.Fprintf(b, "# HELP go_gc_cycles_total Number of completed GC cycles.\n# TYPE go_gc_cycles_total counter\ngo_gc_cycles_total %d\n", m.NumGC)
	fmt.Fprintf(b, "# HELP godis_used_memory_bytes Go heap in use (same basis as maxmemory).\n# TYPE godis_used_memory_bytes gauge\ngodis_used_memory_bytes %d\n", m.HeapAlloc)
}

// Handler 返回 /metrics 的 HTTP handler。
//
// 只响应 /metrics，其它路径返回 404，避免把内部状态误暴露到别的 endpoint。
func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/metrics" {
			http.NotFound(w, req)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		b := &strings.Builder{}
		b.Grow(16 * 1024)
		Default.WriteTo(b)
		writeRuntimeMetrics(b)
		_, _ = w.Write([]byte(b.String()))
	})
}
