package config

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	src := "bind 0.0.0.0\n" +
		"port 6399\n" +
		"appendonly yes\n" +
		"vector-hnsw-threshold 4096\n" +
		"cluster-disable-raw-relay yes\n" +
		"maxmemory 1280mb\n" +
		"auto-aof-rewrite-percentage 150\n" +
		"auto-aof-rewrite-min-size 128mb\n" +
		"peers a,b"
	p := parse(strings.NewReader(src))
	if p == nil {
		t.Error("cannot get result")
		return
	}
	if p.Bind != "0.0.0.0" {
		t.Error("string parse failed")
	}
	if p.Port != 6399 {
		t.Error("int parse failed")
	}
	if !p.AppendOnly {
		t.Error("bool parse failed")
	}
	if p.VectorHNSWThreshold != 4096 {
		t.Errorf("vector-hnsw-threshold parse failed: %d", p.VectorHNSWThreshold)
	}
	if !p.DisableRawRelay {
		t.Error("cluster-disable-raw-relay parse failed")
	}
	if p.MaxMemory != 1280<<20 {
		t.Errorf("maxmemory size parse failed: %d", p.MaxMemory)
	}
	if p.AutoAofRewritePercentage != 150 {
		t.Errorf("auto-aof-rewrite-percentage parse failed: %d", p.AutoAofRewritePercentage)
	}
	if p.AutoAofRewriteMinSize != 128<<20 {
		t.Errorf("auto-aof-rewrite-min-size parse failed: %d", p.AutoAofRewriteMinSize)
	}
}

func TestParseAutoRewriteDefaults(t *testing.T) {
	p := parse(strings.NewReader("bind 127.0.0.1\n"))
	if p.AutoAofRewritePercentage != 100 {
		t.Errorf("default auto-aof-rewrite-percentage = %d", p.AutoAofRewritePercentage)
	}
	if p.AutoAofRewriteMinSize != 64<<20 {
		t.Errorf("default auto-aof-rewrite-min-size = %d", p.AutoAofRewriteMinSize)
	}
}

func TestParseSize(t *testing.T) {
	cases := map[string]int64{
		"123": 123, "1kb": 1 << 10, "128mb": 128 << 20, "2gb": 2 << 30, "1TB": 1 << 40,
	}
	for in, want := range cases {
		got, err := parseSize(in)
		if err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := parseSize("12x"); err == nil {
		t.Error("parseSize should reject invalid suffix")
	}
}
