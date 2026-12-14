package database

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
)

func TestDebugAofContent(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "a.aof")
	config.Properties = &config.ServerProperties{AppendOnly: true, AppendFilename: aofPath, AppendFsync: "everysec", Databases: 1}
	s := NewStandaloneServer()
	conn := connection.NewFakeConn()
	t.Logf("set: %s", s.Exec(conn, utils.ToCmdLine("SET", "k", "v", "EX", "10000")).ToBytes())
	time.Sleep(200 * time.Millisecond)
	s.Close()
	data, _ := os.ReadFile(aofPath)
	t.Logf("aof size=%d content=%q", len(data), string(data))
}
