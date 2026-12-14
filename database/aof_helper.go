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
)

// aofLinePool 复用 CmdLine 切片（[][]byte 头部数组）。
// 注意：切片里的 args 仍引用请求缓冲，release 时要清空，避免延长大对象生命周期。
var aofLinePool = sync.Pool{
	New: func() interface{} {
		b := make([][]byte, 0, 8)
		return &b
	},
}

func releaseAofLine(buf *[][]byte) {
	for i := range *buf {
		(*buf)[i] = nil
	}
	*buf = (*buf)[:0]
	aofLinePool.Put(buf)
}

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
	// 理论上所有 addAofCmd 的名字都已注册；保留兜底，避免空名。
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
		// 没有 release 通道时不能池化，按普通路径构造。
		line := make([][]byte, size)
		line[0] = aofNameBytes(name)
		copy(line[1:], args)
		db.addAof(line)
		return
	}
	buf := aofLinePool.Get().(*[][]byte)
	if cap(*buf) < size {
		*buf = make([][]byte, 0, size+4)
	}
	line := (*buf)[:size]
	line[0] = aofNameBytes(name)
	copy(line[1:], args)
	*buf = line
	db.addAofOwned(line, func() { releaseAofLine(buf) })
}
