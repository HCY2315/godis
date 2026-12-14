package database

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/datastruct/vectorset"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

func mustInt(t *testing.T, reply redis.Reply, want int64) {
	t.Helper()
	r, ok := reply.(*protocol.IntReply)
	if !ok {
		t.Fatalf("expect int reply, got %T %s", reply, reply.ToBytes())
	}
	if r.Code != want {
		t.Fatalf("expect %d, got %d", want, r.Code)
	}
}

func mustMultiBulk(t *testing.T, reply redis.Reply) [][]byte {
	t.Helper()
	if _, ok := reply.(*protocol.EmptyMultiBulkReply); ok {
		return nil
	}
	r, ok := reply.(*protocol.MultiBulkReply)
	if !ok {
		t.Fatalf("expect multi bulk reply, got %T %s", reply, reply.ToBytes())
	}
	return r.Args
}

func TestVAddAndVSearch(t *testing.T) {
	testDB.Flush()
	key := "vs:test"
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1,0,0", "META", `{"tag":"x"}`)), 1)
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VADD", key, "b", "0,1,0", "META", `{"tag":"y"}`)), 1)
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VADD", key, "c", "0,0,1")), 1)
	// 覆盖已有元素返回 0
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1,0,0", "META", `{"tag":"x"}`)), 0)

	args := mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "0.9,0.1,0", "KNN", "2")))
	if len(args) != 2 || string(args[0]) != "a" {
		t.Fatalf("unexpected search result: %q", args)
	}

	args = mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "0.9,0.1,0", "KNN", "2", "WITHSCORES")))
	if len(args) != 4 || string(args[0]) != "a" || string(args[2]) != "b" {
		t.Fatalf("unexpected WITHSCORES result: %q", args)
	}

	// EF 覆盖 HNSW 候选队列大小（Flat 路径忽略，但语法必须合法）
	args = mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0", "KNN", "2", "EF", "64")))
	if len(args) != 2 || string(args[0]) != "a" {
		t.Fatalf("unexpected EF result: %q", args)
	}
	reply := testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0", "KNN", "2", "EF", "0"))
	if _, ok := reply.(protocol.ErrorReply); !ok {
		t.Fatalf("expect invalid EF error, got %T", reply)
	}

	// FILTER 只返回 tag=x 的 a
	args = mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0", "KNN", "10", "FILTER", "tag", "x")))
	if len(args) != 1 || string(args[0]) != "a" {
		t.Fatalf("unexpected filter result: %q", args)
	}
}

func TestVAddErrors(t *testing.T) {
	testDB.Flush()
	key := "vs:err"
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1,0,0"))
	// 维度不一致
	reply := testDB.Exec(nil, utils.ToCmdLine("VADD", key, "b", "1,0"))
	if _, ok := reply.(protocol.ErrorReply); !ok {
		t.Fatalf("expect dimension error, got %T", reply)
	}
	// 非法向量
	reply = testDB.Exec(nil, utils.ToCmdLine("VADD", key, "b", "1,x,0"))
	if _, ok := reply.(protocol.ErrorReply); !ok {
		t.Fatalf("expect invalid vector error, got %T", reply)
	}
	// 类型错误
	testDB.Exec(nil, utils.ToCmdLine("SET", "vs:str", "hello"))
	reply = testDB.Exec(nil, utils.ToCmdLine("VADD", "vs:str", "a", "1,0,0"))
	if _, ok := reply.(*protocol.WrongTypeErrReply); !ok {
		t.Fatalf("expect wrong type, got %T", reply)
	}
	// VSEARCH 缺少 KNN
	reply = testDB.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0"))
	if _, ok := reply.(protocol.ErrorReply); !ok {
		t.Fatalf("expect KNN required error, got %T", reply)
	}
	// VADDM 的元素名为空：必须在写入前拒绝，避免半批数据落库
	reply = testDB.Exec(nil, utils.ToCmdLine("VADDM", "vs:bulk", "3", "", "1,2,3", ""))
	if _, ok := reply.(protocol.ErrorReply); !ok {
		t.Fatalf("expect empty element error, got %T", reply)
	}
	if got := string(testDB.Exec(nil, utils.ToCmdLine("EXISTS", "vs:bulk")).ToBytes()); got != ":0\r\n" {
		t.Fatalf("bulk key should not be created, got %q", got)
	}

	// 不存在的 key：语法合法时返回空数组，而不是报错
	args := mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", "vs:missing", "1,0,0", "KNN", "3")))
	if len(args) != 0 {
		t.Fatalf("expect empty result, got %q", args)
	}
}

func TestVRemAndType(t *testing.T) {
	testDB.Flush()
	key := "vs:rem"
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1,0,0"))
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "b", "0,1,0"))

	if got := string(testDB.Exec(nil, utils.ToCmdLine("TYPE", key)).ToBytes()); got != "+vectorset\r\n" {
		t.Fatalf("unexpected TYPE: %q", got)
	}
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VREM", key, "a")), 1)
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VREM", key, "a")), 0)
	// 删空后 key 自动消失
	mustInt(t, testDB.Exec(nil, utils.ToCmdLine("VREM", key, "b")), 1)
	if got := string(testDB.Exec(nil, utils.ToCmdLine("EXISTS", key)).ToBytes()); got != ":0\r\n" {
		t.Fatalf("key should be removed, got %q", got)
	}
}

func TestVInfo(t *testing.T) {
	testDB.Flush()
	key := "vs:info"
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1,2,3"))
	args := mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VINFO", key)))
	if len(args) != 8 {
		t.Fatalf("unexpected VINFO length: %q", args)
	}
	if string(args[0]) != "dim" || string(args[1]) != "3" || string(args[3]) != "1" || string(args[5]) != "flat" {
		t.Fatalf("unexpected VINFO: %q", args)
	}

	// 超过阈值后 VINFO 应报告 hnsw。
	// 默认阈值是 2 万，这里注入一个低阈值的集合，避免测试里造 2 万条数据。
	hnswKey := "vs:info:hnsw"
	testDB.PutEntity(hnswKey, &database.DataEntity{Data: vectorset.NewWithThreshold(2, 1000)})
	for i := 0; i < 2100; i++ {
		vec := fmt.Sprintf("%d,0", i%7+1)
		testDB.Exec(nil, utils.ToCmdLine("VADD", hnswKey, fmt.Sprintf("e%d", i), vec))
	}
	args = mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VINFO", hnswKey)))
	if string(args[5]) != "hnsw" || string(args[3]) != "2100" {
		t.Fatalf("unexpected HNSW VINFO: %q", args)
	}
	results := mustMultiBulk(t, testDB.Exec(nil, utils.ToCmdLine("VSEARCH", hnswKey, "1,0", "KNN", "5")))
	if len(results) != 5 {
		t.Fatalf("unexpected HNSW search results: %q", results)
	}
}

// TestVectorAofReplay 验证 AOF/RDB/集群迁移依赖的 EntityToCmd：
// 向量集合必须能被一条命令完整重建，否则重写会丢数据。
func TestVectorAofReplay(t *testing.T) {
	testDB.Flush()
	key := "vs:aof"
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "a", "1.5,0,0", "META", `{"tag":"x"}`))
	testDB.Exec(nil, utils.ToCmdLine("VADD", key, "b", "0,2.5,1", "META", `{"tag":"y"}`))

	entity, ok := testDB.GetEntity(key)
	if !ok {
		t.Fatal("entity not found")
	}
	cmd := aof.EntityToCmd(key, entity)
	if cmd == nil {
		t.Fatal("EntityToCmd returned nil")
	}

	fresh := makeTestDB()
	if reply := fresh.Exec(nil, cmd.Args); protocol.IsErrorReply(reply) {
		t.Fatalf("replay failed: %s", reply.ToBytes())
	}
	args := mustMultiBulk(t, fresh.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0", "KNN", "10")))
	if len(args) != 2 {
		t.Fatalf("replay lost elements: %q", args)
	}
	// 元数据也必须保留
	args = mustMultiBulk(t, fresh.Exec(nil, utils.ToCmdLine("VSEARCH", key, "1,0,0", "KNN", "10", "FILTER", "tag", "y")))
	if len(args) != 1 || string(args[0]) != "b" {
		t.Fatalf("replay lost meta: %q", args)
	}
}

// TestVectorRDB 验证向量集合能经过 AOF -> RDB -> 重新加载的完整链路。
// RDB 里向量集合被编码成带 magic 前缀的 string，加载时必须还原成
// *vectorset.Set，而不是普通字符串，否则 VSEARCH 会报 WRONGTYPE。
func TestVectorRDB(t *testing.T) {
	oldProps := config.Properties
	defer func() { config.Properties = oldProps }()

	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")
	rdbPath := filepath.Join(dir, "dump.rdb")

	config.Properties = &config.ServerProperties{
		Databases:      1,
		AppendOnly:     true,
		AppendFilename: aofPath,
		AppendFsync:    "always",
	}
	conn := connection.NewFakeConn()
	writeDB := NewStandaloneServer()
	writeDB.Exec(conn, utils.ToCmdLine("VADD", "vs:rdb", "a", "1,0,0", "META", `{"tag":"x"}`))
	writeDB.Exec(conn, utils.ToCmdLine("VADD", "vs:rdb", "b", "0,1,0", "META", `{"tag":"y"}`))
	// 超过 2000 条，验证 RDB 加载后会重建 HNSW，而不是退化成普通字符串
	for i := 0; i < 2100; i++ {
		vec := fmt.Sprintf("%d,0,0,0", i%7+1)
		writeDB.Exec(conn, utils.ToCmdLine("VADD", "vs:rdb:big", fmt.Sprintf("e%d", i), vec))
	}
	time.Sleep(200 * time.Millisecond) // 等 AOF 落盘
	config.Properties.RDBFilename = rdbPath
	if reply := writeDB.Exec(conn, utils.ToCmdLine("save")); protocol.IsErrorReply(reply) {
		t.Fatalf("save rdb failed: %s", reply.ToBytes())
	}
	writeDB.Close()

	// 关闭 AOF，只从 RDB 加载
	config.Properties = &config.ServerProperties{
		Databases:   1,
		AppendOnly:  false,
		RDBFilename: rdbPath,
	}
	readDB := NewStandaloneServer()
	defer readDB.Close()

	if got := string(readDB.Exec(conn, utils.ToCmdLine("TYPE", "vs:rdb")).ToBytes()); got != "+vectorset\r\n" {
		t.Fatalf("unexpected type after rdb load: %q", got)
	}
	args := mustMultiBulk(t, readDB.Exec(conn, utils.ToCmdLine("VSEARCH", "vs:rdb", "1,0,0", "KNN", "10")))
	if len(args) != 2 {
		t.Fatalf("rdb lost elements: %q", args)
	}
	args = mustMultiBulk(t, readDB.Exec(conn, utils.ToCmdLine("VSEARCH", "vs:rdb", "1,0,0", "KNN", "10", "FILTER", "tag", "y")))
	if len(args) != 1 || string(args[0]) != "b" {
		t.Fatalf("rdb lost meta: %q", args)
	}
	// 大集合：2100 条超过 2000 阈值，加载后应重建为 HNSW；
	// 关键是类型必须是 vectorset（而不是被当成普通 string），且检索可用。
	info := mustMultiBulk(t, readDB.Exec(conn, utils.ToCmdLine("VINFO", "vs:rdb:big")))
	if string(info[5]) != "hnsw" || string(info[3]) != "2100" {
		t.Fatalf("rdb big set info: %q", info)
	}
	if got := string(readDB.Exec(conn, utils.ToCmdLine("TYPE", "vs:rdb:big")).ToBytes()); got != "+vectorset\r\n" {
		t.Fatalf("rdb big set type: %q", got)
	}
	hits := mustMultiBulk(t, readDB.Exec(conn, utils.ToCmdLine("VSEARCH", "vs:rdb:big", "3,0,0,0", "KNN", "10")))
	if len(hits) != 10 {
		t.Fatalf("rdb big set search: %q", hits)
	}
}

// TestVectorThresholdConfig 验证 vector-hnsw-threshold 配置在命令路径生效。
func TestVectorThresholdConfig(t *testing.T) {
	old := config.Properties
	defer func() { config.Properties = old }()
	props := *old
	props.VectorHNSWThreshold = 1000
	config.Properties = &props

	db := makeTestDB()
	key := "vs:threshold"
	for i := 0; i < 1200; i++ {
		db.Exec(nil, utils.ToCmdLine("VADD", key, fmt.Sprintf("e%d", i), fmt.Sprintf("%d,0", i%7+1)))
	}
	info := mustMultiBulk(t, db.Exec(nil, utils.ToCmdLine("VINFO", key)))
	if string(info[5]) != "hnsw" {
		t.Fatalf("threshold config not applied: %q", info)
	}
}
