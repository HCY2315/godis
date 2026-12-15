package aof_test

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/config"
	godb "github.com/hdt3213/godis/database"
	dbif "github.com/hdt3213/godis/interface/database"
)

// TestPersisterCloseConcurrentSave 验证关闭与并发写命令不会触发
// panic: send on closed channel（优雅关闭 / 主从全量同步替换 AOF 时会并发）。
func TestPersisterCloseConcurrentSave(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	dir := t.TempDir()
	config.Properties = &config.ServerProperties{
		Databases:      1,
		Dir:            dir,
		AppendOnly:     true,
		AppendFilename: filepath.Join(dir, "appendonly.aof"),
	}
	db := godb.MakeAuxiliaryServer()
	p, err := aof.NewPersister(db, config.Properties.AppendFilename, false, "no", func() dbif.DBEngine {
		return godb.MakeAuxiliaryServer()
	})
	if err != nil {
		t.Fatal(err)
	}

	cmd := [][]byte{[]byte("SET"), []byte("k"), []byte("v")}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5000; j++ {
				p.SaveCmdLine(0, cmd)
			}
		}()
	}
	// 让写入先跑起来再关闭，制造并发。
	for i := 0; i < 100; i++ {
		p.SaveCmdLine(0, cmd)
	}
	p.Close()
	wg.Wait()
	// 关闭后再写入应被安全丢弃，不 panic。
	p.SaveCmdLine(0, cmd)
}
