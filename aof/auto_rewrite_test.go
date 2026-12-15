package aof

import "testing"

func TestShouldAutoRewrite(t *testing.T) {
	cases := []struct {
		name       string
		size, base int64
		min        int64
		pct        int
		want       bool
	}{
		{"disabled pct", 1 << 30, 1, 1, 0, false},
		{"disabled min", 1 << 30, 1, 0, 100, false},
		{"below min", 10 << 20, 1, 64 << 20, 100, false},
		{"first growth", 64 << 20, 0, 64 << 20, 100, true},
		{"below percent", 150, 100, 1, 100, false},
		{"at percent", 200, 100, 1, 100, true},
		{"above percent", 250, 100, 1, 50, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := shouldAutoRewrite(c.size, c.base, c.min, c.pct); got != c.want {
				t.Fatalf("shouldAutoRewrite(%d,%d,%d,%d)=%v want %v", c.size, c.base, c.min, c.pct, got, c.want)
			}
		})
	}
}
