package database

import (
	"testing"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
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
