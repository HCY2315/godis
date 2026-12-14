/*
 * 集群公共工具：slot 计算、内部命令（如获取 raft 已提交位置）等。
 * 命名说明：slot 是 key 的归属分片。为兼容主流 Redis 客户端，
 * 使用 Redis Cluster 规范：CRC16(key) % 16384（支持 {hashtag}）。
 */
package core

import (
	"errors"
	"net"

	"github.com/hdt3213/godis/config"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/connection"
	"github.com/hdt3213/godis/redis/protocol"
)

// SlotCount —— 命名含义：slot 总数。
// 与 Redis Cluster 保持一致（16384），否则标准客户端的 slot 计算无法对上服务端路由。
const SlotCount int = utils.RedisSlotCount

const getCommittedIndexCommand = "raft.committedindex"

func init() {
	RegisterCmd(getCommittedIndexCommand, execRaftCommittedIndex)
}

// relay function relays command to peer or calls cluster.Exec
func (cluster *Cluster) Relay(peerId string, c redis.Connection, cmdLine [][]byte) redis.Reply {
	// use a variable to allow injecting stub for testing, see defaultRelayImpl
	if peerId == cluster.SelfID() {
		// to self db
		return cluster.Exec(c, cmdLine)
	}
	// peerId is peer.Addr
	if config.Properties == nil || !config.Properties.DisableRawRelay {
		if factory, ok := cluster.connections.(rawConnectionFactory); ok {
			cli, err := factory.BorrowRawPeerClient(peerId)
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
	cli, err := cluster.connections.BorrowPeerClient(peerId)
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	defer func() {
		_ = cluster.connections.ReturnPeerClient(cli)
	}()
	return cli.Send(cmdLine)
}

// LocalExec executes command at local node
func (cluster *Cluster) LocalExec(c redis.Connection, cmdLine [][]byte) redis.Reply {
	return cluster.db.Exec(c, cmdLine)
}

// LocalExec executes command at local node
func (cluster *Cluster) LocalExecWithinLock(c redis.Connection, cmdLine [][]byte) redis.Reply {
	return cluster.db.ExecWithLock(c, cmdLine)
}

func (cluster *Cluster) SlaveOf(master string) error {
	host, port, err := net.SplitHostPort(master)
	if err != nil {
		return errors.New("invalid master address")
	}
	c := connection.NewFakeConn()
	reply := cluster.db.Exec(c, utils.ToCmdLine("slaveof", host, port))
	if err := protocol.Try2ErrorReply(reply); err != nil {
		return err
	}
	return nil
}

// GetPartitionKey extract hashtag（保留此函数供测试/兼容使用，实现已迁移到 lib/utils）。
func GetPartitionKey(key string) string {
	return utils.RedisPartitionKey(key)
}

func defaultGetSlotImpl(cluster *Cluster, key string) uint32 {
	return utils.RedisClusterSlot(key)
}

func (cluster *Cluster) GetSlot(key string) uint32 {
	return cluster.getSlotImpl(key)
}

func defaultPickNodeImpl(cluster *Cluster, slotID uint32) string {
	return cluster.raftNode.FSM.PickNode(slotID)
}

// pickNode returns the node id hosting the given slot.
// If the slot is migrating, return the node which is exporting the slot
func (cluster *Cluster) PickNode(slotID uint32) string {
	return cluster.pickNodeImpl(slotID)
}

// format: raft.committedindex
func execRaftCommittedIndex(cluster *Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	index, err := cluster.raftNode.CommittedIndex()
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return protocol.MakeIntReply(int64(index))
}

// LocalExists returns existed ones from `keys` in local node
func (cluster *Cluster) LocalExists(keys []string) []string {
	var exists []string
	for _, key := range keys {
		_, ok := cluster.db.GetEntity(0, key)
		if ok {
			exists = append(exists, key)
		}
	}
	return exists
}
