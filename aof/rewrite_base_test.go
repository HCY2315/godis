package aof_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/config"
	godb "github.com/hdt3213/godis/database"
	dbif "github.com/hdt3213/godis/interface/database"
)

func TestRewriteUpdatesBaseSize(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	dir := t.TempDir()
	config.Properties = &config.ServerProperties{
		Databases:         1,
		Dir:               dir,
		AppendOnly:        true,
		AppendFilename:    filepath.Join(dir, "appendonly.aof"),
		AofUseRdbPreamble: false,
	}
	db := godb.MakeAuxiliaryServer()
	p, err := aof.NewPersister(db, config.Properties.AppendFilename, false, "always", func() dbif.DBEngine {
		return godb.MakeAuxiliaryServer()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	cmd := [][]byte{[]byte("SET"), []byte("k"), []byte("v")}
	for i := 0; i < 100; i++ {
		p.SaveCmdLine(0, cmd)
	}
	time.Sleep(50 * time.Millisecond)
	before := p.Size()
	if before == 0 {
		t.Fatal("aof should have data")
	}
	if err := p.Rewrite(); err != nil {
		t.Fatal(err)
	}
	after := p.Size()
	if after >= before {
		t.Fatalf("rewrite did not compact: before=%d after=%d", before, after)
	}
	if p.BaseSize() != after {
		t.Fatalf("base size = %d, want %d", p.BaseSize(), after)
	}
}
