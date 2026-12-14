/*
 * Vector Set 命令：VADD / VADDM / VREM / VSEARCH / VINFO。
 *
 * 阶段定位：命令执行阶段，底层由 datastruct/vectorset 提供 Flat 精确检索。
 *
 * 为什么参数用「逗号分隔的十进制浮点」而不是二进制：
 *   - RESP2 只有 bulk string，文本格式便于 redis-cli / curl 直接调试；
 *   - AOF 重放、RDB 导出、集群 DumpKey 都能复用同一份文本；
 *   - P0 先保证可读与正确，二进制编码留到 HNSW 阶段再评估。
 *
 * 为什么不直接叫 Redis 8 的 VSIM：Godis 的语法是自洽的子集，不承诺与
 * Redis 向量命令兼容，避免客户端误以为可以无缝替换。
 */
package database

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/datastruct/vectorset"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/redis/protocol"
)

// maxVectorDim —— 单条向量的维度上限。
// 768/1536 是常见 embedding 维度；给到 65536 足够覆盖实验场景，
// 同时防止恶意客户端用超大维度一次性吃光内存。
const maxVectorDim = 65536

func (db *DB) getAsVectorSet(key string) (*vectorset.Set, protocol.ErrorReply) {
	entity, ok := db.GetEntity(key)
	if !ok {
		return nil, nil
	}
	set, ok := entity.Data.(*vectorset.Set)
	if !ok {
		return nil, &protocol.WrongTypeErrReply{}
	}
	return set, nil
}

// parseVectorArg —— 把 "0.1,0.2,0.3" 解析成 []float32。
// 允许逗号或空白分隔，方便不同客户端拼接；空串、非数字、NaN/Inf 一律拒绝。
func parseVectorArg(arg []byte) ([]float32, error) {
	parts := strings.FieldsFunc(string(arg), func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
	if len(parts) == 0 {
		return nil, errors.New("empty vector")
	}
	if len(parts) > maxVectorDim {
		return nil, fmt.Errorf("vector dimension exceeds limit %d", maxVectorDim)
	}
	vec := make([]float32, len(parts))
	for i, p := range parts {
		f, err := strconv.ParseFloat(p, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid float %q", p)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("vector contains NaN or Inf")
		}
		vec[i] = float32(f)
	}
	return vec, nil
}

// validateMeta —— 元数据必须是 JSON 对象，便于 VSEARCH FILTER 按字段过滤。
// 允许空（等价于无元数据）。
func validateMeta(meta []byte) error {
	if len(meta) == 0 {
		return nil
	}
	if !json.Valid(meta) {
		return errors.New("meta must be valid JSON")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(meta, &obj); err != nil {
		return errors.New("meta must be a JSON object")
	}
	return nil
}

// execVAdd 语法：VADD key element <v1,v2,...> [META <json>]
// 返回 1 表示新增，0 表示覆盖已有元素。
func execVAdd(db *DB, args [][]byte) redis.Reply {
	key := string(args[0])
	element := string(args[1])
	vec, err := parseVectorArg(args[2])
	if err != nil {
		return protocol.MakeErrReply("ERR invalid vector: " + err.Error())
	}

	var meta []byte
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "META":
			if i+1 >= len(args) {
				return &protocol.SyntaxErrReply{}
			}
			meta = args[i+1]
			if err := validateMeta(meta); err != nil {
				return protocol.MakeErrReply("ERR " + err.Error())
			}
			i++
		default:
			return &protocol.SyntaxErrReply{}
		}
	}

	set, errReply := db.getAsVectorSet(key)
	if errReply != nil {
		return errReply
	}
	createdKey := false
	if set == nil {
		set = vectorset.NewWithThreshold(len(vec), config.Properties.VectorHNSWThreshold)
		createdKey = true
	} else if set.Dim() != len(vec) {
		return protocol.MakeErrReply(fmt.Sprintf(
			"ERR vector dimension mismatch: expect %d, got %d", set.Dim(), len(vec)))
	}

	created, err := set.Add(element, vec, meta)
	if err != nil {
		if createdKey {
			db.Remove(key)
		}
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	if createdKey {
		db.PutEntity(key, &database.DataEntity{Data: set})
	}
	db.addAofCmd("vadd", args...)
	if created {
		return protocol.MakeIntReply(1)
	}
	return protocol.MakeIntReply(0)
}

// execVAddM 语法：VADDM key dim e1 v1 [meta1] e2 v2 [meta2] ...
//
// 这是给 AOF 重写 / RDB / 集群 DumpKey 用的批量装载命令：
// EntityToCmd 只能返回一条命令，而一个向量集合通常包含多个元素，
// 所以需要一条「一次写入多个元素」的命令。普通客户端也可以用它做批量导入。
func execVAddM(db *DB, args [][]byte) redis.Reply {
	if len(args) < 4 {
		return protocol.MakeArgNumErrReply("vaddm")
	}
	key := string(args[0])
	dim, err := strconv.Atoi(string(args[1]))
	if err != nil || dim <= 0 || dim > maxVectorDim {
		return protocol.MakeErrReply("ERR invalid dimension")
	}
	rest := args[2:]
	if len(rest)%3 != 0 {
		return &protocol.SyntaxErrReply{}
	}

	parsed := make([][]float32, 0, len(rest)/3)
	for i := 0; i < len(rest); i += 3 {
		if len(rest[i]) == 0 {
			return protocol.MakeErrReply("ERR element must not be empty")
		}
		vec, err := parseVectorArg(rest[i+1])
		if err != nil {
			return protocol.MakeErrReply("ERR invalid vector: " + err.Error())
		}
		if len(vec) != dim {
			return protocol.MakeErrReply(fmt.Sprintf(
				"ERR vector dimension mismatch: expect %d, got %d", dim, len(vec)))
		}
		if err := validateMeta(rest[i+2]); err != nil {
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		parsed = append(parsed, vec)
	}

	set, errReply := db.getAsVectorSet(key)
	if errReply != nil {
		return errReply
	}
	createdKey := false
	if set == nil {
		set = vectorset.NewWithThreshold(dim, config.Properties.VectorHNSWThreshold)
		createdKey = true
	} else if set.Dim() != dim {
		return protocol.MakeErrReply(fmt.Sprintf(
			"ERR vector dimension mismatch: expect %d, got %d", set.Dim(), dim))
	}

	added := int64(0)
	for i, vec := range parsed {
		created, err := set.Add(string(rest[i*3]), vec, rest[i*3+2])
		if err != nil {
			if createdKey {
				db.Remove(key)
			}
			return protocol.MakeErrReply("ERR " + err.Error())
		}
		if created {
			added++
		}
	}
	if createdKey {
		db.PutEntity(key, &database.DataEntity{Data: set})
	}
	db.addAofCmd("vaddm", args...)
	return protocol.MakeIntReply(added)
}

// execVRem 语法：VREM key element [element ...]
// 集合被删空时自动删除 key（与 Redis 对空集合的语义保持一致）。
func execVRem(db *DB, args [][]byte) redis.Reply {
	key := string(args[0])
	set, errReply := db.getAsVectorSet(key)
	if errReply != nil {
		return errReply
	}
	if set == nil {
		return protocol.MakeIntReply(0)
	}
	removed := int64(0)
	for _, raw := range args[1:] {
		if set.Remove(string(raw)) {
			removed++
		}
	}
	if removed > 0 {
		db.addAofCmd("vrem", args...)
		if set.Len() == 0 {
			db.Remove(key)
		}
	}
	return protocol.MakeIntReply(removed)
}

// execVInfo 语法：VINFO key
// 返回扁平的 field/value 数组，便于客户端解析：
//
//	dim / count / index(flat) / metric(cosine)
func execVInfo(db *DB, args [][]byte) redis.Reply {
	key := string(args[0])
	set, errReply := db.getAsVectorSet(key)
	if errReply != nil {
		return errReply
	}
	if set == nil {
		return protocol.MakeEmptyMultiBulkReply()
	}
	return protocol.MakeMultiBulkReply([][]byte{
		[]byte("dim"), []byte(strconv.Itoa(set.Dim())),
		[]byte("count"), []byte(strconv.Itoa(set.Len())),
		[]byte("index"), []byte(set.IndexType()),
		[]byte("metric"), []byte("cosine"),
	})
}

// parseFilter —— 解析 FILTER field value，返回按元数据过滤的谓词。
// 只在需要时解析 JSON：没有 FILTER 的检索走零额外开销路径。
func parseFilter(field, value string) func(*vectorset.Entry) bool {
	return func(e *vectorset.Entry) bool {
		if len(e.Meta) == 0 {
			return false
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(e.Meta, &obj); err != nil {
			return false
		}
		raw, ok := obj[field]
		if !ok {
			return false
		}
		var v interface{}
		if err := json.Unmarshal(raw, &v); err != nil {
			return false
		}
		return fmt.Sprint(v) == value
	}
}

// execVSearch 语法：
//
//	VSEARCH key <v1,v2,...> KNN <k> [EF <n>] [FILTER <field> <value>] [WITHSCORES]
//
// 返回：默认是元素名数组；WITHSCORES 时是 element, score, element, score...
// 分数为余弦相似度（越大越相似），保留 6 位小数。
func execVSearch(db *DB, args [][]byte) redis.Reply {
	key := string(args[0])
	set, errReply := db.getAsVectorSet(key)
	if errReply != nil {
		return errReply
	}

	query, err := parseVectorArg(args[1])
	if err != nil {
		return protocol.MakeErrReply("ERR invalid vector: " + err.Error())
	}

	k := -1
	ef := 0
	withScores := false
	var filter func(*vectorset.Entry) bool
	for i := 2; i < len(args); i++ {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "KNN":
			if i+1 >= len(args) {
				return &protocol.SyntaxErrReply{}
			}
			k, err = strconv.Atoi(string(args[i+1]))
			if err != nil || k <= 0 {
				return protocol.MakeErrReply("ERR KNN must be a positive integer")
			}
			i++
		case "EF":
			// HNSW 的候选队列大小：调大提高召回率，调小降低延迟。
			if i+1 >= len(args) {
				return &protocol.SyntaxErrReply{}
			}
			ef, err = strconv.Atoi(string(args[i+1]))
			if err != nil || ef <= 0 {
				return protocol.MakeErrReply("ERR EF must be a positive integer")
			}
			i++
		case "FILTER":
			if i+2 >= len(args) {
				return &protocol.SyntaxErrReply{}
			}
			filter = parseFilter(string(args[i+1]), string(args[i+2]))
			i += 2
		case "WITHSCORES":
			withScores = true
		default:
			return &protocol.SyntaxErrReply{}
		}
	}
	if k <= 0 {
		return protocol.MakeErrReply("ERR KNN is required")
	}

	if set == nil {
		return protocol.MakeEmptyMultiBulkReply()
	}
	if len(query) != set.Dim() {
		return protocol.MakeErrReply(fmt.Sprintf(
			"ERR vector dimension mismatch: expect %d, got %d", set.Dim(), len(query)))
	}

	results, err := set.SearchWithEF(query, k, ef, filter)
	if err != nil {
		return protocol.MakeErrReply("ERR " + err.Error())
	}
	if !withScores {
		out := make([][]byte, len(results))
		for i, r := range results {
			out[i] = []byte(r.Element)
		}
		return protocol.MakeMultiBulkReply(out)
	}
	out := make([][]byte, 0, len(results)*2)
	for _, r := range results {
		out = append(out, []byte(r.Element))
		out = append(out, []byte(strconv.FormatFloat(r.Score, 'f', 6, 64)))
	}
	return protocol.MakeMultiBulkReply(out)
}

func init() {
	registerCommand("VAdd", execVAdd, writeFirstKey, rollbackFirstKey, -4, flagWrite).
		attachCommandExtra([]string{redisFlagWrite, redisFlagDenyOOM}, 1, 1, 1)
	registerCommand("VAddM", execVAddM, writeFirstKey, rollbackFirstKey, -6, flagWrite).
		attachCommandExtra([]string{redisFlagWrite, redisFlagDenyOOM}, 1, 1, 1)
	registerCommand("VRem", execVRem, writeFirstKey, rollbackFirstKey, -3, flagWrite).
		attachCommandExtra([]string{redisFlagWrite}, 1, 1, 1)
	registerCommand("VSearch", execVSearch, readFirstKey, nil, -5, flagReadOnly).
		attachCommandExtra([]string{redisFlagReadonly}, 1, 1, 1)
	registerCommand("VInfo", execVInfo, readFirstKey, nil, 2, flagReadOnly).
		attachCommandExtra([]string{redisFlagReadonly}, 1, 1, 1)
}
