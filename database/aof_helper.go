/*
 * AOF 命令构造的快速入口。
 *
 * 为什么需要它：
 *   - 写命令原来无条件调用 utils.ToCmdLine3 构造 AOF 命令；
 *   - 但 appendonly=no 且没有副本时，这个命令对象最终被空回调丢掉；
 *   - SET/ZADD 等热路径每条命令因此多分配 100~200B。
 * addAofCmd 先判断 aofEnabled，未开启时直接返回，避免无谓分配。
 */
package database

import (
	"sync"

	"github.com/hdt3213/godis/aof"
	"github.com/hdt3213/godis/redis/protocol"
)

// aofNames —— 命令名 -> 只读 []byte 缓存。
// 命令名是固定的几十个小写标识符；缓存后每条写命令不再分配一份 []byte(name)。
var (
	aofNamesOnce sync.Once
	aofNames     map[string][]byte
)

func aofNameBytes(name string) []byte {
	aofNamesOnce.Do(func() {
		aofNames = make(map[string][]byte, len(cmdTable))
		for n := range cmdTable {
			aofNames[n] = []byte(n)
		}
	})
	if b, ok := aofNames[name]; ok {
		return b
	}
	b := []byte(name)
	aofNames[name] = b
	return b
}

// addAofCmd —— 只在启用 AOF/复制时构造命令并追加。
func (db *DB) addAofCmd(name string, args ...[]byte) {
	if !db.aofEnabled {
		return
	}
	size := len(args) + 1
	if db.addAofOwned == nil {
		// 没有归还通道时不能池化，按普通路径构造。
		line := make([][]byte, size)
		line[0] = aofNameBytes(name)
		copy(line[1:], args)
		db.addAof(line)
		return
	}
	buf := aof.AcquireLineBuf(size)
	line := *buf
	line[0] = aofNameBytes(name)
	copy(line[1:], args)
	// 在命令协程预编码 RESP：写盘协程只做 append/write，避免单核编码瓶颈。
	encBuf := aof.AcquireEncBuf()
	encoded := protocol.AppendMultiBulk((*encBuf)[:0], line)
	*encBuf = encoded
	db.addAofOwned(line, buf, encoded, encBuf)
}
