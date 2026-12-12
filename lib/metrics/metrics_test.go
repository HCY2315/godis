package metrics

import (
	"strings"
	"testing"
)

// TestRegistryTextOutput 验证计数器/仪表/带标签计数器/直方图的文本输出。
func TestRegistryTextOutput(t *testing.T) {
	r := NewRegistry()
	c := r.Counter("test_total", "test counter")
	g := r.Gauge("test_gauge", "test gauge")
	cv := r.CounterVec("test_cmd_total", "per command", "cmd")
	hv := r.HistogramVec("test_latency_seconds", "latency", "cmd",
		[]float64{0.001, 0.01})
	gate := r.Gauge("test_gate", "gate")
	r.GaugeFunc("test_func", "dynamic", func() int64 { return 42 })

	c.Add(3)
	g.Set(7)
	cv.With("set").Add(2)
	cv.With("get").Inc()
	hv.With("set").Observe(0.0005)
	hv.With("set").Observe(0.005)
	gate.Set(1)

	b := &strings.Builder{}
	r.WriteTo(b)
	out := b.String()

	for _, want := range []string{
		"test_total 3",
		"test_gauge 7",
		`test_cmd_total{cmd="get"} 1`,
		`test_cmd_total{cmd="set"} 2`,
		`test_latency_seconds_bucket{cmd="set",le="0.001"} 1`,
		`test_latency_seconds_bucket{cmd="set",le="0.01"} 2`,
		`test_latency_seconds_bucket{cmd="set",le="+Inf"} 2`,
		`test_latency_seconds_count{cmd="set"} 2`,
		"test_func 42",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	}
	if !strings.Contains(out, "# TYPE test_total counter") {
		t.Errorf("missing TYPE line")
	}
	if !strings.Contains(out, "# TYPE test_latency_seconds histogram") {
		t.Errorf("missing histogram TYPE line")
	}
}

// TestEscapeLabel 验证 label 值转义，避免注入非法的 exposition 文本。
func TestEscapeLabel(t *testing.T) {
	cases := map[string]string{
		`plain`: `plain`,
		`a"b`:   `a\"b`,
		"a\nb":  `a\nb`,
		`a\b`:   `a\\b`,
	}
	for in, want := range cases {
		if got := escapeLabel(in); got != want {
			t.Errorf("escapeLabel(%q) = %q, want %q", in, got, want)
		}
	}
}
