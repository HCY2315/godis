/*
 * 集群事务：同 slot 的 MULTI/EXEC/DISCARD/WATCH。
 *
 * 语义：
 *   - 事务里所有命令涉及的 key（以及 WATCH 的 key）必须属于同一个 slot，
 *     否则返回 CROSSSLOT（与 Redis Cluster 一致，可用 {hashtag} 保证同 slot）；
 *   - 直连模式（cluster-redirect yes）：EXEC/WATCH 在非 owner 节点返回 MOVED；
 *   - 代理模式（cluster-redirect no）：EXEC 通过内部命令整体转发给 owner 原子执行；
 *     WATCH 从 owner 读取 key 版本号后保存在本连接，EXEC 时带到 owner 校验；
 *   - 真正的事务执行复用单机 database.Server.ExecMulti，因此共享同一套
 *     键锁、WATCH 版本校验、undo 回滚与 AOF MULTI..EXEC 原子提交。
 */
package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

const (
	clusterTxExecCommand  = "cluster.txexec"
	clusterTxWatchCommand = "cluster.txwatch"
)

type clusterTxExecReq struct {
	DBIndex  int
	Watching map[string]uint32
	CmdLines [][][]byte
}

type clusterTxWatchReq struct {
	DBIndex int
	Keys    []string
}

func init() {
	RegisterCmd("multi", execTxMulti)
	RegisterCmd("exec", execTxExec)
	RegisterCmd("discard", execTxDiscard)
	RegisterCmd("watch", execTxWatch)
	RegisterCmd(clusterTxExecCommand, execClusterTxExec)
	RegisterCmd(clusterTxWatchCommand, execClusterTxWatch)
}

func execTxMulti(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 1 {
		return protocol.MakeArgNumErrReply("multi")
	}
	return database.StartMulti(c)
}

func execTxDiscard(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 1 {
		return protocol.MakeArgNumErrReply("discard")
	}
	return database.DiscardMulti(c)
}

// collectTxKeys 收集 WATCH key 与事务内所有命令的读写 key。
func collectTxKeys(watching map[string]uint32, cmdLines [][][]byte) []string {
	keys := make([]string, 0, len(watching)+len(cmdLines)*2)
	for key := range watching {
		keys = append(keys, key)
	}
	for _, cmdLine := range cmdLines {
		if len(cmdLine) == 0 {
			continue
		}
		write, read := database.GetRelatedKeys(cmdLine)
		keys = append(keys, write...)
		keys = append(keys, read...)
	}
	return keys
}

// singleSlotKeys 返回所有 key 所属 slot；只要出现两个不同 slot 就返回 false。
func (cluster *Cluster) singleSlotKeys(keys []string) (uint32, bool) {
	if len(keys) == 0 {
		return 0, true
	}
	slot := cluster.GetSlot(keys[0])
	for _, key := range keys[1:] {
		if cluster.GetSlot(key) != slot {
			return 0, false
		}
	}
	return slot, true
}

// localVersions 读取本节点 DB 中若干 key 的版本号（WATCH 用）。
// 复用 GETVER 命令避免给 DBEngine 接口增加方法。
func (cluster *Cluster) localVersions(dbIndex int, keys []string) ([]uint32, error) {
	versions := make([]uint32, len(keys))
	fakeConn := connection.NewFakeConn()
	fakeConn.SelectDB(dbIndex)
	for i, key := range keys {
		reply := cluster.db.Exec(fakeConn, utils.ToCmdLine("getver", key))
		if err := protocol.Try2ErrorReply(reply); err != nil {
			return nil, err
		}
		intReply, ok := reply.(*protocol.IntReply)
		if !ok {
			return nil, fmt.Errorf("unexpected GETVER reply: %s", string(reply.ToBytes()))
		}
		versions[i] = uint32(intReply.Code)
	}
	return versions, nil
}

func (cluster *Cluster) remoteVersions(peer string, dbIndex int, keys []string) ([]uint32, error) {
	req := clusterTxWatchReq{DBIndex: dbIndex, Keys: keys}
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	cli, err := cluster.connections.BorrowPeerClient(peer)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cluster.connections.ReturnPeerClient(cli) }()
	reply := cli.Send(utils.ToCmdLine(clusterTxWatchCommand, string(data)))
	if err := protocol.Try2ErrorReply(reply); err != nil {
		return nil, err
	}
	bulk, ok := reply.(*protocol.BulkReply)
	if !ok {
		return nil, fmt.Errorf("unexpected txwatch reply: %s", string(reply.ToBytes()))
	}
	var versions []uint32
	if err := json.Unmarshal(bulk.Arg, &versions); err != nil {
		return nil, err
	}
	if len(versions) != len(keys) {
		return nil, errors.New("txwatch version count mismatch")
	}
	return versions, nil
}

// sendPeerRaw 向对端发送一条内部命令并保留原始 RESP 回复（避免嵌套数组类型丢失）。
func (cluster *Cluster) sendPeerRaw(peer string, cmdLine CmdLine) redis.Reply {
	if config.Properties == nil || !config.Properties.DisableRawRelay {
		if factory, ok := cluster.connections.(rawConnectionFactory); ok {
			cli, err := factory.BorrowRawPeerClient(peer)
			if err != nil {
				return protocol.MakeErrReply(err.Error())
			}
			defer func() { _ = factory.ReturnRawPeerClient(cli) }()
			raw, err := cli.SendRaw(cmdLine)
			if err != nil {
				return protocol.MakeErrReply(err.Error())
			}
			return protocol.MakeRawReply(raw)
		}
	}
	cli, err := cluster.connections.BorrowPeerClient(peer)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	defer func() { _ = cluster.connections.ReturnPeerClient(cli) }()
	return cli.Send(cmdLine)
}

func execTxWatch(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) < 2 {
		return protocol.MakeArgNumErrReply("watch")
	}
	if c.InMultiState() {
		return protocol.MakeErrReply("ERR WATCH inside MULTI is not allowed")
	}
	watching := c.GetWatching()
	newKeys := make([]string, 0, len(cmdLine)-1)
	for _, raw := range cmdLine[1:] {
		newKeys = append(newKeys, string(raw))
	}
	// 已有的 WATCH key 与新 key 也必须同 slot，否则 EXEC 时无法在单个 owner 校验。
	allKeys := make([]string, 0, len(watching)+len(newKeys))
	for key := range watching {
		allKeys = append(allKeys, key)
	}
	allKeys = append(allKeys, newKeys...)
	if len(allKeys) == 0 {
		return protocol.MakeOkReply()
	}
	slot, sameSlot := cluster.singleSlotKeys(allKeys)
	if !sameSlot {
		return cluster.CrossSlotReply()
	}
	dbIndex := c.GetDBIndex()
	var versions []uint32
	var err error
	if cluster.PickNode(slot) == cluster.SelfID() {
		versions, err = cluster.localVersions(dbIndex, newKeys)
	} else if cluster.redirect {
		return cluster.MovedReply(slot)
	} else {
		versions, err = cluster.remoteVersions(cluster.PickNode(slot), dbIndex, newKeys)
	}
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	for i, key := range newKeys {
		watching[key] = versions[i]
	}
	return protocol.MakeOkReply()
}

func execTxExec(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 1 {
		return protocol.MakeArgNumErrReply("exec")
	}
	if !c.InMultiState() {
		return protocol.MakeErrReply("ERR EXEC without MULTI")
	}
	defer c.SetMultiState(false)
	if len(c.GetTxErrors()) > 0 {
		return protocol.MakeErrReply("EXECABORT Transaction discarded because of previous errors.")
	}
	cmdLines := c.GetQueuedCmdLine()
	watching := c.GetWatching()
	keys := collectTxKeys(watching, cmdLines)
	slot, sameSlot := cluster.singleSlotKeys(keys)
	if !sameSlot {
		return cluster.CrossSlotReply()
	}
	// 写屏障：事务里只要包含写命令，就要求本节点没有失联。
	for _, queued := range cmdLines {
		if len(queued) == 0 {
			continue
		}
		name := strings.ToLower(string(queued[0]))
		if database.IsWriteCommand(name) {
			if errReply := cluster.checkFencing(name); errReply != nil {
				return errReply
			}
			break
		}
	}

	dbIndex := c.GetDBIndex()
	if len(keys) == 0 {
		return cluster.db.ExecMulti(c, watching, cmdLines)
	}
	owner := cluster.PickNode(slot)
	if owner == cluster.SelfID() {
		return cluster.db.ExecMulti(c, watching, cmdLines)
	}
	if cluster.redirect {
		return cluster.MovedReply(slot)
	}
	// 代理模式：把事务整体发到 owner，不逐条转发，保证原子性。
	req := clusterTxExecReq{
		DBIndex:  dbIndex,
		Watching: watching,
		CmdLines: cmdLines,
	}
	data, err := json.Marshal(req)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return cluster.sendPeerRaw(owner, utils.ToCmdLine(clusterTxExecCommand, string(data)))
}

func execClusterTxExec(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(clusterTxExecCommand)
	}
	req := clusterTxExecReq{}
	if err := json.Unmarshal(cmdLine[1], &req); err != nil {
		return protocol.MakeErrReply("ERR invalid tx payload: " + err.Error())
	}
	fakeConn := connection.NewFakeConn()
	fakeConn.SelectDB(req.DBIndex)
	return cluster.db.ExecMulti(fakeConn, req.Watching, req.CmdLines)
}

func execClusterTxWatch(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) != 2 {
		return protocol.MakeArgNumErrReply(clusterTxWatchCommand)
	}
	req := clusterTxWatchReq{}
	if err := json.Unmarshal(cmdLine[1], &req); err != nil {
		return protocol.MakeErrReply("ERR invalid txwatch payload: " + err.Error())
	}
	versions, err := cluster.localVersions(req.DBIndex, req.Keys)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	data, err := json.Marshal(versions)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return protocol.MakeBulkReply(data)
}
