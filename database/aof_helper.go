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

import "github.com/hdt3213/godis/lib/utils"

// addAofCmd —— 只在启用 AOF/复制时构造命令并追加。
func (db *DB) addAofCmd(name string, args ...[]byte) {
	if !db.aofEnabled {
		return
	}
	db.addAof(utils.ToCmdLine3(name, args...))
}
