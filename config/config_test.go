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
}
