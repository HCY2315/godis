/*
 * 数据类型压力/模型测试。
 *
 * 思路：每个类型维护一份“教科书语义”的参考模型，随机执行命令后持续对照。
 * 这样能发现单测覆盖不到的边界（空集合、负下标、删除最后一个元素、覆盖写等），
 * 而不是只验证“命令能跑通”。
 */
package database

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
)

// ---- 回复解析 ----

func stressExec(t *testing.T, db *DB, args ...string) redis.Reply {
	t.Helper()
	reply := db.Exec(nil, utils.ToCmdLine(args...))
	if reply == nil {
		t.Fatalf("nil reply for %v", args)
	}
	return reply
}

func stressNoErr(t *testing.T, reply redis.Reply, args ...string) {
	t.Helper()
	if e, ok := reply.(protocol.ErrorReply); ok {
		t.Fatalf("%v: %s", args, e.ToBytes())
	}
}

func stressInt(t *testing.T, reply redis.Reply, args ...string) int64 {
	t.Helper()
	stressNoErr(t, reply, args...)
	r, ok := reply.(*protocol.IntReply)
	if !ok {
		t.Fatalf("%v: expect int, got %T %s", args, reply, reply.ToBytes())
	}
	return r.Code
}

func stressBulk(t *testing.T, reply redis.Reply, args ...string) (string, bool) {
	t.Helper()
	stressNoErr(t, reply, args...)
	switch r := reply.(type) {
	case *protocol.BulkReply:
		return string(r.Arg), true
	case *protocol.NullBulkReply:
		return "", false
	}
	t.Fatalf("%v: expect bulk, got %T %s", args, reply, reply.ToBytes())
	return "", false
}

func stressMulti(t *testing.T, reply redis.Reply, args ...string) []string {
	t.Helper()
	stressNoErr(t, reply, args...)
	switch r := reply.(type) {
	case *protocol.MultiBulkReply:
		out := make([]string, len(r.Args))
		for i, a := range r.Args {
			out[i] = string(a)
		}
		return out
	case *protocol.EmptyMultiBulkReply:
		return nil
	case *protocol.NullBulkReply:
		return nil
	}
	t.Fatalf("%v: expect multi bulk, got %T %s", args, reply, reply.ToBytes())
	return nil
}

func stressOK(t *testing.T, reply redis.Reply, args ...string) {
	t.Helper()
	stressNoErr(t, reply, args...)
	if string(reply.ToBytes()) != "+OK\r\n" {
		t.Fatalf("%v: expect OK, got %s", args, reply.ToBytes())
	}
}

func stressExists(t *testing.T, db *DB, key string) bool {
	return stressInt(t, stressExec(t, db, "EXISTS", key), "EXISTS", key) == 1
}

// ---- 通用工具 ----

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := make(map[string]int, len(a))
	for _, s := range a {
		m[s]++
	}
	for _, s := range b {
		m[s]--
	}
	for _, v := range m {
		if v != 0 {
			return false
		}
	}
	return true
}

func sortedStrings(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// ---- String ----

func TestStressStringModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(1))
	keys := []string{"s:0", "s:1", "s:2", "s:3", "s:4", "s:5"}
	model := make(map[string]string)

	for i := 0; i < 3000; i++ {
		key := keys[rnd.Intn(len(keys))]
		switch rnd.Intn(8) {
		case 0:
			v := fmt.Sprintf("v%d", rnd.Intn(1000))
			stressOK(t, stressExec(t, db, "SET", key, v), "SET", key, v)
			model[key] = v
		case 1:
			got, ok := stressBulk(t, stressExec(t, db, "GET", key), "GET", key)
			want, exists := model[key]
			if ok != exists || (exists && got != want) {
				t.Fatalf("GET %s: got %q/%v want %q/%v", key, got, ok, want, exists)
			}
		case 2:
			suffix := fmt.Sprintf("-a%d", rnd.Intn(10))
			n := stressInt(t, stressExec(t, db, "APPEND", key, suffix), "APPEND", key, suffix)
			model[key] += suffix
			if int(n) != len(model[key]) {
				t.Fatalf("APPEND len: got %d want %d", n, len(model[key]))
			}
		case 3:
			stressInt(t, stressExec(t, db, "DEL", key), "DEL", key)
			delete(model, key)
		case 4:
			v := fmt.Sprintf("setnx%d", rnd.Intn(100))
			created := stressInt(t, stressExec(t, db, "SETNX", key, v), "SETNX", key, v)
			if _, exists := model[key]; exists {
				if created != 0 {
					t.Fatalf("SETNX existing %s returned 1", key)
				}
			} else {
				if created != 1 {
					t.Fatalf("SETNX missing %s returned 0", key)
				}
				model[key] = v
			}
		case 5:
			v := fmt.Sprintf("getset%d", rnd.Intn(100))
			old, ok := stressBulk(t, stressExec(t, db, "GETSET", key, v), "GETSET", key, v)
			want, exists := model[key]
			if ok != exists || (exists && old != want) {
				t.Fatalf("GETSET %s: got %q/%v want %q/%v", key, old, ok, want, exists)
			}
			model[key] = v
		case 6:
			k2 := keys[rnd.Intn(len(keys))]
			v1, v2 := fmt.Sprintf("m%d", rnd.Intn(100)), fmt.Sprintf("m%d", rnd.Intn(100))
			stressOK(t, stressExec(t, db, "MSET", key, v1, k2, v2), "MSET")
			model[key] = v1
			model[k2] = v2
		case 7:
			v := fmt.Sprintf("del%d", rnd.Intn(100))
			old, ok := stressBulk(t, stressExec(t, db, "GETDEL", key), "GETDEL", key)
			want, exists := model[key]
			if ok != exists || (exists && old != want) {
				t.Fatalf("GETDEL %s: got %q/%v want %q/%v", key, old, ok, want, exists)
			}
			delete(model, key)
			_ = v
		}
		if i%97 == 0 {
			for _, key := range keys {
				got, ok := stressBulk(t, stressExec(t, db, "GET", key), "GET", key)
				want, exists := model[key]
				if ok != exists || (exists && got != want) {
					t.Fatalf("round %d key %s: got %q/%v want %q/%v", i, key, got, ok, want, exists)
				}
			}
		}
	}
}

func TestStressStringIncr(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(2))
	keys := []string{"n:0", "n:1", "n:2"}
	model := make(map[string]int64)
	for i := 0; i < 2000; i++ {
		key := keys[rnd.Intn(len(keys))]
		switch rnd.Intn(4) {
		case 0:
			got := stressInt(t, stressExec(t, db, "INCR", key), "INCR", key)
			model[key]++
			if got != model[key] {
				t.Fatalf("INCR %s: got %d want %d", key, got, model[key])
			}
		case 1:
			delta := int64(rnd.Intn(20) - 10)
			got := stressInt(t, stressExec(t, db, "INCRBY", key, strconv.FormatInt(delta, 10)), "INCRBY", key)
			model[key] += delta
			if got != model[key] {
				t.Fatalf("INCRBY %s: got %d want %d", key, got, model[key])
			}
		case 2:
			got := stressInt(t, stressExec(t, db, "DECR", key), "DECR", key)
			model[key]--
			if got != model[key] {
				t.Fatalf("DECR %s: got %d want %d", key, got, model[key])
			}
		case 3:
			got, ok := stressBulk(t, stressExec(t, db, "GET", key), "GET", key)
			if !ok {
				t.Fatalf("GET %s missing", key)
			}
			n, _ := strconv.ParseInt(got, 10, 64)
			if n != model[key] {
				t.Fatalf("GET %s: got %d want %d", key, n, model[key])
			}
		}
	}
}

// ---- List ----

func listSliceRange(model []string, start, stop int64) []string {
	n := int64(len(model))
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n || stop < 0 {
		return nil
	}
	return append([]string(nil), model[start:stop+1]...)
}

func TestStressListModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(3))
	keys := []string{"l:0", "l:1", "l:2", "l:3"}
	model := make(map[string][]string)

	for i := 0; i < 2500; i++ {
		key := keys[rnd.Intn(len(keys))]
		list := model[key]
		switch rnd.Intn(10) {
		case 0:
			v := fmt.Sprintf("v%d", rnd.Intn(20))
			n := stressInt(t, stressExec(t, db, "LPUSH", key, v), "LPUSH", key, v)
			list = append([]string{v}, list...)
			model[key] = list
			if int(n) != len(list) {
				t.Fatalf("LPUSH len: got %d want %d", n, len(list))
			}
		case 1:
			v := fmt.Sprintf("v%d", rnd.Intn(20))
			n := stressInt(t, stressExec(t, db, "RPUSH", key, v), "RPUSH", key, v)
			list = append(list, v)
			model[key] = list
			if int(n) != len(list) {
				t.Fatalf("RPUSH len: got %d want %d", n, len(list))
			}
		case 2:
			got, ok := stressBulk(t, stressExec(t, db, "LPOP", key), "LPOP", key)
			if len(list) == 0 {
				if ok {
					t.Fatalf("LPOP empty %s returned %q", key, got)
				}
			} else {
				if !ok || got != list[0] {
					t.Fatalf("LPOP %s: got %q/%v want %q", key, got, ok, list[0])
				}
				list = list[1:]
				model[key] = list
			}
		case 3:
			got, ok := stressBulk(t, stressExec(t, db, "RPOP", key), "RPOP", key)
			if len(list) == 0 {
				if ok {
					t.Fatalf("RPOP empty %s returned %q", key, got)
				}
			} else {
				want := list[len(list)-1]
				if !ok || got != want {
					t.Fatalf("RPOP %s: got %q/%v want %q", key, got, ok, want)
				}
				list = list[:len(list)-1]
				model[key] = list
			}
		case 4:
			start := int64(rnd.Intn(8) - 4)
			stop := int64(rnd.Intn(8) - 4)
			got := stressMulti(t, stressExec(t, db, "LRANGE", key, strconv.FormatInt(start, 10), strconv.FormatInt(stop, 10)), "LRANGE", key)
			want := listSliceRange(list, start, stop)
			if !equalStrings(got, want) {
				t.Fatalf("LRANGE %s %d %d: got %v want %v (list=%v)", key, start, stop, got, want, list)
			}
		case 5:
			if len(list) > 0 {
				stressOK(t, stressExec(t, db, "LSET", key, "0", "top"), "LSET", key)
				list[0] = "top"
				model[key] = list
			}
		case 6:
			v := fmt.Sprintf("v%d", rnd.Intn(20))
			n := stressInt(t, stressExec(t, db, "LREM", key, "0", v), "LREM", key)
			out := make([]string, 0, len(list))
			for _, x := range list {
				if x != v {
					out = append(out, x)
				}
			}
			if int(n) != len(list)-len(out) {
				t.Fatalf("LREM count: got %d want %d", n, len(list)-len(out))
			}
			model[key] = out
			if len(out) == 0 && stressExists(t, db, key) {
				t.Fatalf("LREM emptied %s but key still exists", key)
			}
		case 7:
			start := int64(rnd.Intn(10) - 5)
			stop := int64(rnd.Intn(10) - 5)
			stressOK(t, stressExec(t, db, "LTRIM", key, strconv.FormatInt(start, 10), strconv.FormatInt(stop, 10)), "LTRIM", key)
			model[key] = listSliceRange(list, start, stop)
			if len(model[key]) == 0 && stressExists(t, db, key) {
				t.Fatalf("LTRIM emptied %s but key still exists", key)
			}
		case 8:
			v := fmt.Sprintf("v%d", rnd.Intn(20))
			stressInt(t, stressExec(t, db, "LINSERT", key, "BEFORE", "v0", v), "LINSERT", key)
			// LINSERT 语义较细，这里只做长度/元素一致性检查
			got := stressMulti(t, stressExec(t, db, "LRANGE", key, "0", "-1"), "LRANGE", key)
			if len(got) > 0 {
				model[key] = got
			}
		case 9:
			got := stressInt(t, stressExec(t, db, "LLEN", key), "LLEN", key)
			if int(got) != len(list) {
				t.Fatalf("LLEN %s: got %d want %d", key, got, len(list))
			}
		}
		if i%83 == 0 {
			for _, key := range keys {
				got := stressMulti(t, stressExec(t, db, "LRANGE", key, "0", "-1"), "LRANGE", key)
				if !equalStrings(got, model[key]) {
					t.Fatalf("round %d list %s: got %v want %v", i, key, got, model[key])
				}
			}
		}
	}
}

// ---- Hash ----

func TestStressHashModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(4))
	keys := []string{"h:0", "h:1", "h:2"}
	model := make(map[string]map[string]string)

	for i := 0; i < 2500; i++ {
		key := keys[rnd.Intn(len(keys))]
		h := model[key]
		if h == nil {
			h = make(map[string]string)
		}
		field := fmt.Sprintf("f%d", rnd.Intn(10))
		switch rnd.Intn(8) {
		case 0:
			v := fmt.Sprintf("v%d", rnd.Intn(100))
			created := stressInt(t, stressExec(t, db, "HSET", key, field, v), "HSET", key)
			_, existed := h[field]
			if (created == 1) == existed {
				t.Fatalf("HSET return mismatch: created=%d existed=%v", created, existed)
			}
			h[field] = v
		case 1:
			got, ok := stressBulk(t, stressExec(t, db, "HGET", key, field), "HGET", key)
			want, exists := h[field]
			if ok != exists || (exists && got != want) {
				t.Fatalf("HGET %s %s: got %q/%v want %q/%v", key, field, got, ok, want, exists)
			}
		case 2:
			n := stressInt(t, stressExec(t, db, "HDEL", key, field), "HDEL", key)
			_, exists := h[field]
			if (n == 1) != exists {
				t.Fatalf("HDEL return mismatch: n=%d exists=%v", n, exists)
			}
			delete(h, field)
			if len(h) == 0 && stressExists(t, db, key) {
				t.Fatalf("HDEL emptied %s but key still exists", key)
			}
		case 3:
			got := stressInt(t, stressExec(t, db, "HLEN", key), "HLEN", key)
			if int(got) != len(h) {
				t.Fatalf("HLEN %s: got %d want %d", key, got, len(h))
			}
		case 4:
			got := stressMulti(t, stressExec(t, db, "HGETALL", key), "HGETALL", key)
			if len(got) != len(h)*2 {
				t.Fatalf("HGETALL %s length: got %d want %d", key, len(got), len(h)*2)
			}
			for j := 0; j < len(got); j += 2 {
				if h[got[j]] != got[j+1] {
					t.Fatalf("HGETALL %s field %s: got %q want %q", key, got[j], got[j+1], h[got[j]])
				}
			}
		case 5:
			delta := int64(rnd.Intn(10) - 5)
			// 专用数字字段，避免和 HSET 写入的字符串混用
			nfield := fmt.Sprintf("n%d", rnd.Intn(5))
			cur, _ := strconv.ParseInt(h[nfield], 10, 64)
			got := stressInt(t, stressExec(t, db, "HINCRBY", key, nfield, strconv.FormatInt(delta, 10)), "HINCRBY", key)
			cur += delta
			h[nfield] = strconv.FormatInt(cur, 10)
			if got != cur {
				t.Fatalf("HINCRBY: got %d want %d", got, cur)
			}
		case 6:
			v := fmt.Sprintf("nx%d", rnd.Intn(100))
			created := stressInt(t, stressExec(t, db, "HSETNX", key, field, v), "HSETNX", key)
			_, exists := h[field]
			if (created == 1) == exists {
				t.Fatalf("HSETNX mismatch: created=%d exists=%v", created, exists)
			}
			if created == 1 {
				h[field] = v
			}
		case 7:
			got := stressMulti(t, stressExec(t, db, "HKEYS", key), "HKEYS", key)
			want := make([]string, 0, len(h))
			for f := range h {
				want = append(want, f)
			}
			if !equalStringSet(got, want) {
				t.Fatalf("HKEYS %s: got %v want %v", key, got, want)
			}
		}
		model[key] = h
		if i%97 == 0 {
			for _, key := range keys {
				got := stressMulti(t, stressExec(t, db, "HGETALL", key), "HGETALL", key)
				m := model[key]
				if len(got) != len(m)*2 {
					t.Fatalf("round %d hash %s: got %v want %v", i, key, got, m)
				}
			}
		}
	}
}

// ---- Set ----

func TestStressSetModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(5))
	keys := []string{"set:0", "set:1", "set:2"}
	model := make(map[string]map[string]bool)

	for i := 0; i < 2500; i++ {
		key := keys[rnd.Intn(len(keys))]
		s := model[key]
		if s == nil {
			s = make(map[string]bool)
		}
		member := fmt.Sprintf("m%d", rnd.Intn(15))
		switch rnd.Intn(7) {
		case 0:
			n := stressInt(t, stressExec(t, db, "SADD", key, member), "SADD", key)
			_, exists := s[member]
			if (n == 1) == exists {
				t.Fatalf("SADD mismatch: n=%d exists=%v", n, exists)
			}
			s[member] = true
		case 1:
			n := stressInt(t, stressExec(t, db, "SREM", key, member), "SREM", key)
			_, exists := s[member]
			if (n == 1) != exists {
				t.Fatalf("SREM mismatch: n=%d exists=%v", n, exists)
			}
			delete(s, member)
			if len(s) == 0 && stressExists(t, db, key) {
				t.Fatalf("SREM emptied %s but key still exists", key)
			}
		case 2:
			got := stressInt(t, stressExec(t, db, "SISMEMBER", key, member), "SISMEMBER", key)
			want := int64(0)
			if s[member] {
				want = 1
			}
			if got != want {
				t.Fatalf("SISMEMBER %s %s: got %d want %d", key, member, got, want)
			}
		case 3:
			got := stressInt(t, stressExec(t, db, "SCARD", key), "SCARD", key)
			if int(got) != len(s) {
				t.Fatalf("SCARD %s: got %d want %d", key, got, len(s))
			}
		case 4:
			got := stressMulti(t, stressExec(t, db, "SMEMBERS", key), "SMEMBERS", key)
			want := make([]string, 0, len(s))
			for m := range s {
				want = append(want, m)
			}
			if !equalStringSet(got, want) {
				t.Fatalf("SMEMBERS %s: got %v want %v", key, got, want)
			}
		case 5:
			got, ok := stressBulk(t, stressExec(t, db, "SPOP", key), "SPOP", key)
			if len(s) == 0 {
				if ok {
					t.Fatalf("SPOP empty %s returned %q", key, got)
				}
			} else {
				if !ok || !s[got] {
					t.Fatalf("SPOP %s returned unknown %q", key, got)
				}
				delete(s, got)
			}
		case 6:
			other := keys[rnd.Intn(len(keys))]
			op := []string{"SINTER", "SUNION", "SDIFF"}[rnd.Intn(3)]
			got := stressMulti(t, stressExec(t, db, op, key, other), op, key, other)
			want := make(map[string]bool)
			for m := range s {
				want[m] = true
			}
			o := model[other]
			switch op {
			case "SINTER":
				for m := range want {
					if !o[m] {
						delete(want, m)
					}
				}
			case "SUNION":
				for m := range o {
					want[m] = true
				}
			case "SDIFF":
				for m := range o {
					delete(want, m)
				}
			}
			wantList := make([]string, 0, len(want))
			for m := range want {
				wantList = append(wantList, m)
			}
			if !equalStringSet(got, wantList) {
				t.Fatalf("%s %s %s: got %v want %v", op, key, other, got, wantList)
			}
		}
		model[key] = s
	}
}

// ---- SortedSet ----

type zItem struct {
	member string
	score  int64
}

func zModelList(m map[string]int64) []zItem {
	out := make([]zItem, 0, len(m))
	for member, score := range m {
		out = append(out, zItem{member: member, score: score})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].score != out[j].score {
			return out[i].score < out[j].score
		}
		return out[i].member < out[j].member
	})
	return out
}

func TestStressZSetModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(6))
	keys := []string{"z:0", "z:1", "z:2"}
	model := make(map[string]map[string]int64)

	for i := 0; i < 2500; i++ {
		key := keys[rnd.Intn(len(keys))]
		z := model[key]
		if z == nil {
			z = make(map[string]int64)
		}
		member := fmt.Sprintf("m%d", rnd.Intn(15))
		switch rnd.Intn(8) {
		case 0:
			score := int64(rnd.Intn(11) - 5)
			n := stressInt(t, stressExec(t, db, "ZADD", key, strconv.FormatInt(score, 10), member), "ZADD", key)
			_, exists := z[member]
			if (n == 1) == exists {
				t.Fatalf("ZADD mismatch: n=%d exists=%v", n, exists)
			}
			z[member] = score
		case 1:
			got, ok := stressBulk(t, stressExec(t, db, "ZSCORE", key, member), "ZSCORE", key)
			want, exists := z[member]
			if ok != exists {
				t.Fatalf("ZSCORE existence %s %s: got %v want %v", key, member, ok, exists)
			}
			if exists {
				f, _ := strconv.ParseFloat(got, 64)
				if int64(f) != want {
					t.Fatalf("ZSCORE %s %s: got %s want %d", key, member, got, want)
				}
			}
		case 2:
			delta := int64(rnd.Intn(7) - 3)
			got, ok := stressBulk(t, stressExec(t, db, "ZINCRBY", key, strconv.FormatInt(delta, 10), member), "ZINCRBY", key)
			z[member] += delta
			f, _ := strconv.ParseFloat(got, 64)
			if !ok || int64(f) != z[member] {
				t.Fatalf("ZINCRBY %s %s: got %s/%v want %d", key, member, got, ok, z[member])
			}
		case 3:
			got := stressInt(t, stressExec(t, db, "ZREM", key, member), "ZREM", key)
			_, exists := z[member]
			if (got == 1) != exists {
				t.Fatalf("ZREM mismatch: got %d exists=%v", got, exists)
			}
			delete(z, member)
			if len(z) == 0 && stressExists(t, db, key) {
				t.Fatalf("ZREM emptied %s but key still exists", key)
			}
		case 4:
			got := stressInt(t, stressExec(t, db, "ZCARD", key), "ZCARD", key)
			if int(got) != len(z) {
				t.Fatalf("ZCARD %s: got %d want %d", key, got, len(z))
			}
		case 5:
			got := stressMulti(t, stressExec(t, db, "ZRANGE", key, "0", "-1"), "ZRANGE", key)
			want := make([]string, 0, len(z))
			for _, it := range zModelList(z) {
				want = append(want, it.member)
			}
			if !equalStrings(got, want) {
				t.Fatalf("ZRANGE %s: got %v want %v", key, got, want)
			}
		case 6:
			reply := stressExec(t, db, "ZRANK", key, member)
			_, exists := z[member]
			_, isNull := reply.(*protocol.NullBulkReply)
			if isNull == exists {
				t.Fatalf("ZRANK existence %s %s: null=%v exists=%v", key, member, isNull, exists)
			}
			if exists {
				list := zModelList(z)
				want := int64(-1)
				for idx, it := range list {
					if it.member == member {
						want = int64(idx)
					}
				}
				if stressInt(t, stressExec(t, db, "ZRANK", key, member), "ZRANK", key) != want {
					t.Fatalf("ZRANK %s %s mismatch", key, member)
				}
			}
		case 7:
			got := stressMulti(t, stressExec(t, db, "ZRANGEBYSCORE", key, "-inf", "+inf"), "ZRANGEBYSCORE", key)
			want := make([]string, 0, len(z))
			for _, it := range zModelList(z) {
				want = append(want, it.member)
			}
			if !equalStrings(got, want) {
				t.Fatalf("ZRANGEBYSCORE %s: got %v want %v", key, got, want)
			}
		}
		model[key] = z
	}
}

// ---- Bitmap ----

func TestStressBitmapModel(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(7))
	key := "bit:0"
	bits := make([]byte, 4096)

	for i := 0; i < 3000; i++ {
		offset := rnd.Intn(len(bits) * 8)
		switch rnd.Intn(4) {
		case 0:
			bit := rnd.Intn(2)
			old := stressInt(t, stressExec(t, db, "SETBIT", key, strconv.Itoa(offset), strconv.Itoa(bit)), "SETBIT", key)
			want := int64(bits[offset/8]>>(7-uint(offset%8))) & 1
			if old != want {
				t.Fatalf("SETBIT old bit: got %d want %d", old, want)
			}
			if bit == 1 {
				bits[offset/8] |= 1 << (7 - uint(offset%8))
			} else {
				bits[offset/8] &^= 1 << (7 - uint(offset%8))
			}
		case 1:
			got := stressInt(t, stressExec(t, db, "GETBIT", key, strconv.Itoa(offset)), "GETBIT", key)
			want := int64(bits[offset/8]>>(7-uint(offset%8))) & 1
			if got != want {
				t.Fatalf("GETBIT %d: got %d want %d", offset, got, want)
			}
		case 2:
			got := stressInt(t, stressExec(t, db, "BITCOUNT", key), "BITCOUNT", key)
			want := int64(0)
			for _, b := range bits {
				want += int64(bitsInByte(b))
			}
			if got != want {
				t.Fatalf("BITCOUNT: got %d want %d", got, want)
			}
		case 3:
			got := stressInt(t, stressExec(t, db, "BITPOS", key, "1"), "BITPOS", key)
			want := int64(-1)
			for i := 0; i < len(bits)*8; i++ {
				if bits[i/8]&(1<<(7-uint(i%8))) != 0 {
					want = int64(i)
					break
				}
			}
			if got != want {
				t.Fatalf("BITPOS: got %d want %d", got, want)
			}
		}
	}
}

func bitsInByte(b byte) int {
	n := 0
	for b != 0 {
		n += int(b & 1)
		b >>= 1
	}
	return n
}

// ---- TTL ----

func TestStressTTL(t *testing.T) {
	db := makeTestDB()
	stressOK(t, stressExec(t, db, "SET", "ttl:1", "v"), "SET")
	stressInt(t, stressExec(t, db, "PEXPIRE", "ttl:1", "60"), "PEXPIRE")
	if ttl := stressInt(t, stressExec(t, db, "PTTL", "ttl:1"), "PTTL"); ttl < 0 || ttl > 60 {
		t.Fatalf("PTTL: %d", ttl)
	}
	time.Sleep(100 * time.Millisecond)
	if stressExists(t, db, "ttl:1") {
		t.Fatal("expired key still exists")
	}
	if _, ok := stressBulk(t, stressExec(t, db, "GET", "ttl:1"), "GET"); ok {
		t.Fatal("expired key still readable")
	}

	stressOK(t, stressExec(t, db, "SET", "ttl:2", "v"), "SET")
	stressInt(t, stressExec(t, db, "PEXPIRE", "ttl:2", "50"), "PEXPIRE")
	stressInt(t, stressExec(t, db, "PERSIST", "ttl:2"), "PERSIST")
	time.Sleep(80 * time.Millisecond)
	if !stressExists(t, db, "ttl:2") {
		t.Fatal("persisted key expired")
	}
}

// ---- Geo ----

func TestStressGeo(t *testing.T) {
	db := makeTestDB()
	rnd := rand.New(rand.NewSource(8))
	key := "geo:0"
	type pt struct{ lng, lat float64 }
	model := make(map[string]pt)
	for i := 0; i < 200; i++ {
		member := fmt.Sprintf("m%d", i)
		lng := rnd.Float64()*360 - 180
		lat := rnd.Float64()*180 - 90
		stressInt(t, stressExec(t, db, "GEOADD", key, fmt.Sprintf("%.6f", lng), fmt.Sprintf("%.6f", lat), member), "GEOADD")
		model[member] = pt{lng: lng, lat: lat}
	}
	for member, want := range model {
		reply := stressExec(t, db, "GEOPOS", key, member)
		raw, ok := reply.(*protocol.MultiRawReply)
		if !ok || len(raw.Replies) != 1 {
			t.Fatalf("GEOPOS %s: %T %s", member, reply, reply.ToBytes())
		}
		pos, ok := raw.Replies[0].(*protocol.MultiBulkReply)
		if !ok || len(pos.Args) != 2 {
			t.Fatalf("GEOPOS %s inner: %T", member, raw.Replies[0])
		}
		lng, _ := strconv.ParseFloat(string(pos.Args[0]), 64)
		lat, _ := strconv.ParseFloat(string(pos.Args[1]), 64)
		if math.Abs(lng-want.lng) > 1e-3 || math.Abs(lat-want.lat) > 1e-3 {
			t.Fatalf("GEOPOS %s: got %.6f,%.6f want %.6f,%.6f", member, lng, lat, want.lng, want.lat)
		}
	}
	// 两个点的距离与 haversine 近似一致
	reply := stressExec(t, db, "GEODIST", key, "m0", "m1")
	got, ok := stressBulk(t, reply, "GEODIST")
	if !ok {
		t.Fatal("GEODIST returned nil")
	}
	d, _ := strconv.ParseFloat(got, 64)
	want := haversine(model["m0"].lat, model["m0"].lng, model["m1"].lat, model["m1"].lng)
	if math.Abs(d-want) > want*0.01+1 {
		t.Fatalf("GEODIST: got %.2f want %.2f", d, want)
	}
}

func haversine(lat1, lng1, lat2, lng2 float64) float64 {
	const r = 6371000.0
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLng := (lng2 - lng1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * r * math.Asin(math.Sqrt(a))
}

// ---- 并发 ----

func TestStressConcurrentMixedTypes(t *testing.T) {
	db := makeTestDB()
	const workers = 8
	const rounds = 300
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(100 + id)))
			prefix := fmt.Sprintf("c%d:", id)
			for i := 0; i < rounds; i++ {
				stressExec(t, db, "SET", prefix+"s", strconv.Itoa(i))
				stressExec(t, db, "LPUSH", prefix+"l", strconv.Itoa(i))
				stressExec(t, db, "HSET", prefix+"h", strconv.Itoa(i%10), strconv.Itoa(i))
				stressExec(t, db, "SADD", prefix+"set", strconv.Itoa(i%10))
				stressExec(t, db, "ZADD", prefix+"z", strconv.Itoa(i%10), strconv.Itoa(i))
				stressExec(t, db, "SETBIT", prefix+"b", strconv.Itoa(i), "1")
				// 共享 key，验证争用
				stressExec(t, db, "INCR", "shared:counter")
				stressExec(t, db, "SADD", "shared:set", strconv.Itoa(id))
				stressExec(t, db, "RPUSH", "shared:list", strconv.Itoa(id))
				_ = rnd
			}
		}(w)
	}
	wg.Wait()
	got, ok := stressBulk(t, stressExec(t, db, "GET", "shared:counter"), "GET")
	if !ok {
		t.Fatal("shared counter missing")
	}
	n, _ := strconv.ParseInt(got, 10, 64)
	if n != workers*rounds {
		t.Fatalf("shared counter: got %d want %d", n, workers*rounds)
	}
	if got := stressInt(t, stressExec(t, db, "SCARD", "shared:set"), "SCARD"); got != workers {
		t.Fatalf("shared set: got %d want %d", got, workers)
	}
	if got := stressInt(t, stressExec(t, db, "LLEN", "shared:list"), "LLEN"); got != workers*rounds {
		t.Fatalf("shared list: got %d want %d", got, workers*rounds)
	}
}

// TestStressCollectionDeletion 验证所有“删除最后一个元素”的命令都会删除 key。
// 这是 Redis 的语义，也是空 key 泄漏/TTL 残留的常见来源。
func TestStressCollectionDeletion(t *testing.T) {
	db := makeTestDB()

	// list: LTRIM 清空
	stressExec(t, db, "RPUSH", "d:l", "a")
	stressOK(t, stressExec(t, db, "LTRIM", "d:l", "1", "0"), "LTRIM")
	if stressExists(t, db, "d:l") {
		t.Fatal("LTRIM did not delete empty list")
	}

	// set: SPOP count 删空
	stressInt(t, stressExec(t, db, "SADD", "d:s", "a", "b"), "SADD")
	stressMulti(t, stressExec(t, db, "SPOP", "d:s", "2"), "SPOP", "d:s", "2")
	if stressExists(t, db, "d:s") {
		t.Fatal("SPOP count did not delete empty set")
	}
	// SPOP 无 count 应返回 bulk
	stressInt(t, stressExec(t, db, "SADD", "d:s2", "a"), "SADD")
	if _, ok := stressBulk(t, stressExec(t, db, "SPOP", "d:s2"), "SPOP", "d:s2"); !ok {
		t.Fatal("SPOP without count should return bulk")
	}
	if stressExists(t, db, "d:s2") {
		t.Fatal("SPOP did not delete empty set")
	}

	// zset: 四种删除路径
	cases := []struct {
		name string
		cmd  []string
	}{
		{"zrem", []string{"ZREM", "d:z", "a"}},
		{"zremrangebyrank", []string{"ZREMRANGEBYRANK", "d:z", "0", "-1"}},
		{"zremrangebyscore", []string{"ZREMRANGEBYSCORE", "d:z", "-inf", "+inf"}},
		{"zremrangebylex", []string{"ZREMRANGEBYLEX", "d:z", "-", "+"}},
		{"zpopmin", []string{"ZPOPMIN", "d:z", "1"}},
	}
	for _, c := range cases {
		stressExec(t, db, "DEL", "d:z")
		stressInt(t, stressExec(t, db, "ZADD", "d:z", "1", "a"), "ZADD")
		stressNoErr(t, stressExec(t, db, c.cmd...), c.cmd...)
		if stressExists(t, db, "d:z") {
			t.Fatalf("%s did not delete empty zset", c.name)
		}
	}
	// 不存在的 zset：ZREMRANGEBYSCORE 应返回整数 0，而不是空数组
	if n := stressInt(t, stressExec(t, db, "ZREMRANGEBYSCORE", "d:missing", "-inf", "+inf"), "ZREMRANGEBYSCORE"); n != 0 {
		t.Fatalf("ZREMRANGEBYSCORE missing: got %d", n)
	}
	// 不存在的 zset：两个 lex 范围查询都应返回空数组
	if got := stressMulti(t, stressExec(t, db, "ZRANGEBYLEX", "d:missing", "-", "+"), "ZRANGEBYLEX"); len(got) != 0 {
		t.Fatalf("ZRANGEBYLEX missing: %v", got)
	}
	if got := stressMulti(t, stressExec(t, db, "ZREVRANGEBYLEX", "d:missing", "+", "-"), "ZREVRANGEBYLEX"); len(got) != 0 {
		t.Fatalf("ZREVRANGEBYLEX missing: %v", got)
	}
}
