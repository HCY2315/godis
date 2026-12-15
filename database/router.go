/*
 * 命令注册表（路由）。
 * 阶段定位：命令执行阶段的“入口分派”——按命令名找到对应的执行函数。
 * 命名说明：
 *   command      —— 一条命令的元信息（执行函数、键提取函数、回滚函数、参数个数等）
 *   cmdTable     —— 命令名 -> *command 的全局表，各文件用 init() 注册
 *   ExecFunc     —— 真正干活的函数，签名 func(db, args) Reply
 *   PreFunc      —— 执行前分析命令涉及哪些 key（用于加锁 / 集群路由）
 *   UndoFunc     —— 为事务回滚生成逆操作
 *   arity        —— 参数个数约束，负数表示“至少”
 */
package database

import (
	"reflect"
	"strings"

	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/redis/protocol"
)

// cmdTable —— 命名含义：command table，命令查找表（全局单例）。
var cmdTable = make(map[string]*command)

// command —— 命名含义：一条命令的注册信息。
type command struct {
	name     string   // 命令名（小写）
	executor ExecFunc // 执行函数
	// prepare 返回该命令涉及的写 key 和读 key（用于加锁、集群路由）
	prepare PreFunc
	// undo 生成撤销日志，供事务回滚使用
	undo UndoFunc
	// arity 允许的参数个数；arity<0 表示 len(args) >= -arity。
	// 例如 get 的 arity=2，mget 的 arity=-2
	arity int
	flags int
	extra *commandExtra
	// keyMode：0=通用 prepare；1=第一个参数是写 key；2=第一个参数是读 key。
	// 用于绕过通用路径的切片/去重/排序开销（绝大多数命令都属于这两类）。
	keyMode uint8
}

// commandExtra —— 命名含义：命令的额外元信息（面向 COMMAND GETKEYS 等自省命令）。
type commandExtra struct {
	signs    []string // 命令标志（readonly/write/...，字符串形式）
	firstKey int      // 第一个 key 的位置
	lastKey  int      // 最后一个 key 的位置
	keyStep  int      // key 的步长
}

const flagWrite = 0

const (
	flagReadOnly = 1 << iota
	flagSpecial  // 命名含义：特殊命令，在主 Server.Exec 里直接处理，不走 DB.execNormalCommand
)

// registerCommand —— 用途：注册一条“普通命令”（只读写有限个 key 的命令）。
// 各命令文件（string.go/list.go/...）在各自的 init() 里调用它。
func registerCommand(name string, executor ExecFunc, prepare PreFunc, rollback UndoFunc, arity int, flags int) *command {
	name = strings.ToLower(name)
	cmd := &command{
		name:     name,
		executor: executor,
		prepare:  prepare,
		undo:     rollback,
		arity:    arity,
		flags:    flags,
	}
	// 一次性识别标准 prepare 函数，运行时只走 O(1) 的单 key 快路径。
	if prepare != nil {
		switch reflect.ValueOf(prepare).Pointer() {
		case reflect.ValueOf(writeFirstKey).Pointer():
			cmd.keyMode = 1
		case reflect.ValueOf(readFirstKey).Pointer():
			cmd.keyMode = 2
		}
	}
	cmdTable[name] = cmd
	return cmd
}

// lookupCommand —— 大小写不敏感的命令查找，不分配字符串。
//
// 实现要点：
//   - 命令名都是 ASCII，手工转小写；
//   - cmdTable[string(buf[:n])] 是 Go 编译器特化的 map 查询，不会为临时
//     string 分配内存；
//   - 未知命令才回退到 strings.ToLower（错误路径，可接受一次分配）。
func lookupCommand(raw []byte) (*command, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	const maxCommandLen = 32
	if len(raw) > maxCommandLen {
		cmd, ok := cmdTable[strings.ToLower(string(raw))]
		return cmd, ok
	}
	var buf [maxCommandLen]byte
	for i, b := range raw {
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		buf[i] = b
	}
	cmd, ok := cmdTable[string(buf[:len(raw)])]
	return cmd, ok
}

// lowerCommandName —— 返回小写命令名；已知命令直接复用注册表里的字符串，零分配。
func lowerCommandName(raw []byte) string {
	if cmd, ok := lookupCommand(raw); ok {
		return cmd.name
	}
	return strings.ToLower(string(raw))
}

// registerSpecialCommand registers a special command, such as publish, select, keys, flushAll
func registerSpecialCommand(name string, arity int, flags int) *command {
	name = strings.ToLower(name)
	flags |= flagSpecial
	cmd := &command{
		name:  name,
		arity: arity,
		flags: flags,
	}
	cmdTable[name] = cmd
	return cmd
}

func isReadOnlyCommand(name string) bool {
	name = strings.ToLower(name)
	cmd := cmdTable[name]
	if cmd == nil {
		return false
	}
	return cmd.flags&flagReadOnly > 0
}

// IsWriteCommand 判断一条命令是否为「写命令」（会修改数据）。
//
// 用途：集群写屏障（fencing）、maxmemory 保护等需要在「执行前」拦截写命令的场景。
// 未知命令返回 false（交由正常流程报 unknown command）。
func IsWriteCommand(name string) bool {
	name = strings.ToLower(name)
	cmd := cmdTable[name]
	if cmd == nil {
		return false
	}
	return cmd.flags&flagReadOnly == 0
}

// IsDenyOOMCommand 判断命令在 maxmemory + noeviction 下是否应被拒绝。
// 与 Redis 一致：只有带 denyoom 标志的命令（SET/HSET/LPUSH/...）被拒绝；
// DEL/HDEL/SREM/LPOP/EXPIRE/PERSIST 等清理命令仍然允许，否则超限后无法自救。
func IsDenyOOMCommand(name string) bool {
	name = strings.ToLower(name)
	cmd := cmdTable[name]
	if cmd == nil {
		return false
	}
	if cmd.extra == nil {
		// 特殊命令（flushall/flushdb 等）不拒绝；没有元信息的普通写命令保守拒绝。
		if cmd.flags&flagSpecial != 0 {
			return false
		}
		return cmd.flags&flagReadOnly == 0
	}
	for _, sign := range cmd.extra.signs {
		if sign == redisFlagDenyOOM {
			return true
		}
	}
	return false
}

// IsDataWriteCommand 判断命令是否「真的会修改数据」。
//
// 与 IsWriteCommand 的差别：
//   - 特殊命令（flagSpecial）默认不算写命令，因为其中大部分是 INFO/AUTH/REPLCONF
//     这类元命令；只有 FLUSHALL/FLUSHDB 确实修改数据，单独放行。
//   - 这样 min-replicas-to-write 之类的「写约束」就不会误伤 INFO/REPLCONF，
//     否则副本无法 ACK、监控无法读取，反而把集群拖死。
func IsDataWriteCommand(name string) bool {
	name = strings.ToLower(name)
	cmd := cmdTable[name]
	if cmd == nil {
		return false
	}
	if cmd.flags&flagSpecial != 0 {
		switch name {
		case "flushall", "flushdb":
			return true
		}
		return false
	}
	return cmd.flags&flagReadOnly == 0
}

func (cmd *command) toDescReply() redis.Reply {
	args := make([]redis.Reply, 0, 6)
	args = append(args,
		protocol.MakeBulkReply([]byte(cmd.name)),
		protocol.MakeIntReply(int64(cmd.arity)))
	if cmd.extra != nil {
		signs := make([][]byte, len(cmd.extra.signs))
		for i, v := range cmd.extra.signs {
			signs[i] = []byte(v)
		}
		args = append(args,
			protocol.MakeMultiBulkReply(signs),
			protocol.MakeIntReply(int64(cmd.extra.firstKey)),
			protocol.MakeIntReply(int64(cmd.extra.lastKey)),
			protocol.MakeIntReply(int64(cmd.extra.keyStep)),
		)
	}
	return protocol.MakeMultiRawReply(args)
}

func (cmd *command) attachCommandExtra(signs []string, firstKey int, lastKey int, keyStep int) {
	cmd.extra = &commandExtra{
		signs:    signs,
		firstKey: firstKey,
		lastKey:  lastKey,
		keyStep:  keyStep,
	}
}
