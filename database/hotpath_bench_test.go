package database

import (
	"path/filepath"
	"strconv"
	"testing"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/lib/utils"
)

func benchDB() *DB {
	db := makeTestDB()
	db.Exec(nil, utils.ToCmdLine("SET", "bench:str", "value"))
	db.Exec(nil, utils.ToCmdLine("HSET", "bench:hash", "f", "value"))
	db.Exec(nil, utils.ToCmdLine("SADD", "bench:set", "member"))
	db.Exec(nil, utils.ToCmdLine("ZADD", "bench:zset", "1", "member"))
	db.Exec(nil, utils.ToCmdLine("LPUSH", "bench:list", "value"))
	return db
}

func BenchmarkExecSet(b *testing.B) {
	db := makeTestDB()
	cmd := utils.ToCmdLine("SET", "bench:str", "value")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecGet(b *testing.B) {
	db := benchDB()
	cmd := utils.ToCmdLine("GET", "bench:str")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecHSet(b *testing.B) {
	db := makeTestDB()
	cmd := utils.ToCmdLine("HSET", "bench:hash", "f", "value")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecZAdd(b *testing.B) {
	db := makeTestDB()
	cmd := utils.ToCmdLine("ZADD", "bench:zset", "1", "member")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecLPopEmpty(b *testing.B) {
	db := makeTestDB()
	cmd := utils.ToCmdLine("LPOP", "bench:missing")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecVectorSearch(b *testing.B) {
	// 不在这里建大集合；向量搜索基准见 datastruct/vectorset。
	_ = strconv.Itoa
	b.Skip("vector search benchmark lives in datastruct/vectorset")
}

func BenchmarkExecSetAOF(b *testing.B) {
	old := config.Properties
	defer func() { config.Properties = old }()
	dir := b.TempDir()
	config.Properties = &config.ServerProperties{
		Databases:      1,
		AppendOnly:     true,
		AppendFilename: filepath.Join(dir, "a.aof"),
		AppendFsync:    "everysec",
	}
	s := NewStandaloneServer()
	db := s.dbSet[0].Load().(*DB)
	cmd := utils.ToCmdLine("SET", "bench:aof", "value")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
	b.StopTimer()
	s.Close()
}

func BenchmarkExecHGet(b *testing.B) {
	db := benchDB()
	cmd := utils.ToCmdLine("HGET", "bench:hash", "f")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecSIsMember(b *testing.B) {
	db := benchDB()
	cmd := utils.ToCmdLine("SISMEMBER", "bench:set", "member")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecZScore(b *testing.B) {
	db := benchDB()
	cmd := utils.ToCmdLine("ZSCORE", "bench:zset", "member")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}

func BenchmarkExecLRange(b *testing.B) {
	db := benchDB()
	cmd := utils.ToCmdLine("LRANGE", "bench:list", "0", "-1")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Exec(nil, cmd)
	}
}
