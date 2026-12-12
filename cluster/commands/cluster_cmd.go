package commands

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"

	"github.com/hdt3213/godis/cluster/core"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/redis/protocol"
)

func init() {
	core.RegisterCmd("cluster", execCluster)
	// WAIT 不带 key，无法按 slot 路由：直接在「收到命令的节点」执行，
	// 等待该节点自己的副本确认。若业务需要多节点共同确认，
	// 应对每个 slot 的 owner 分别调用 WAIT。
	core.RegisterCmd("wait", execWait)
}

// execWait 在本地（当前节点）执行 WAIT，语义与单机一致。
func execWait(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	return cluster.LocalExec(c, cmdLine)
}

// execCluster 实现 CLUSTER 自省命令。
// 支持：KEYSLOT / SLOTS / INFO / NODES。
// 集群感知的客户端（如 go-redis 的 ClusterClient）靠这些命令构建 slot 路由表。
func execCluster(cluster *core.Cluster, c redis.Connection, cmdLine CmdLine) redis.Reply {
	if len(cmdLine) < 2 {
		return protocol.MakeArgNumErrReply("cluster")
	}
	sub := strings.ToLower(string(cmdLine[1]))
	switch sub {
	case "keyslot":
		if len(cmdLine) != 3 {
			return protocol.MakeArgNumErrReply("cluster keyslot")
		}
		return protocol.MakeIntReply(int64(cluster.GetSlot(string(cmdLine[2]))))
	case "slots":
		return clusterSlotsReply(cluster)
	case "shards":
		return clusterShardsReply(cluster)
	case "info":
		return clusterInfoReply(cluster)
	case "nodes":
		return clusterNodesReply(cluster)
	case "migrations":
		return clusterMigrationsReply(cluster)
	case "rebalance":
		if len(cmdLine) != 2 {
			return protocol.MakeArgNumErrReply("cluster rebalance")
		}
		return errToReply(cluster.ForceRebalance())
	case "decommission":
		if len(cmdLine) != 3 {
			return protocol.MakeArgNumErrReply("cluster decommission <node-id>")
		}
		return errToReply(cluster.DecommissionNode(string(cmdLine[2])))
	case "forget":
		if len(cmdLine) != 3 {
			return protocol.MakeArgNumErrReply("cluster forget <node-id>")
		}
		return errToReply(cluster.ForgetNode(string(cmdLine[2])))
	}
	return protocol.MakeErrReply("ERR unknown subcommand '" + sub + "' for CLUSTER")
}

// clusterSlotsReply 输出 Redis 标准的 CLUSTER SLOTS 结构：
//
//	*N
//	  *3 [起始slot, 结束slot, *3 [ip, port, nodeID]]
//
// 把每个节点负责的连续 slot 合并成一个区间。
func clusterSlotsReply(cluster *core.Cluster) redis.Reply {
	byNode := cluster.SlotsByNode()
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)

	items := make([]redis.Reply, 0, len(nodes))
	for _, node := range nodes {
		slots := byNode[node]
		if len(slots) == 0 {
			continue
		}
		ip, portStr, err := net.SplitHostPort(node)
		if err != nil {
			continue
		}
		port, _ := strconv.Atoi(portStr)

		emit := func(start, end uint32) {
			items = append(items, protocol.MakeMultiRawReply([]redis.Reply{
				protocol.MakeIntReply(int64(start)),
				protocol.MakeIntReply(int64(end)),
				protocol.MakeMultiRawReply([]redis.Reply{
					protocol.MakeBulkReply([]byte(ip)),
					protocol.MakeIntReply(int64(port)),
					protocol.MakeBulkReply([]byte(node)),
				}),
			}))
		}

		start, prev := slots[0], slots[0]
		for _, s := range slots[1:] {
			if s == prev+1 {
				prev = s
				continue
			}
			emit(start, prev)
			start, prev = s, s
		}
		emit(start, prev)
	}
	return protocol.MakeMultiRawReply(items)
}

// clusterShardsReply 输出 Redis 7 的 CLUSTER SHARDS 结构。
// 新版客户端（如 go-redis v9）优先用它构建路由表。
//
//	*N                        每个分片一项
//	  *4 ["slots", [起,止,...], "nodes", [节点描述...]]
//	节点描述为 key/value 数组：id/port/ip/endpoint/role/replication-offset/health
func clusterShardsReply(cluster *core.Cluster) redis.Reply {
	byNode := cluster.SlotsByNode()
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)

	shards := make([]redis.Reply, 0, len(nodes))
	for _, node := range nodes {
		slots := byNode[node]
		if len(slots) == 0 {
			continue
		}
		ip, portStr, err := net.SplitHostPort(node)
		if err != nil {
			continue
		}
		port, _ := strconv.Atoi(portStr)

		// slots 平铺成 [start1,end1,start2,end2,...]
		slotArr := make([]redis.Reply, 0, 2)
		for _, r := range mergeRanges(slots) {
			slotArr = append(slotArr,
				protocol.MakeIntReply(int64(r[0])),
				protocol.MakeIntReply(int64(r[1])))
		}

		nodeDesc := protocol.MakeMultiRawReply([]redis.Reply{
			protocol.MakeBulkReply([]byte("id")),
			protocol.MakeBulkReply([]byte(node)),
			protocol.MakeBulkReply([]byte("port")),
			protocol.MakeIntReply(int64(port)),
			protocol.MakeBulkReply([]byte("ip")),
			protocol.MakeBulkReply([]byte(ip)),
			protocol.MakeBulkReply([]byte("endpoint")),
			protocol.MakeBulkReply([]byte(ip)),
			protocol.MakeBulkReply([]byte("role")),
			protocol.MakeBulkReply([]byte("master")),
			protocol.MakeBulkReply([]byte("replication-offset")),
			protocol.MakeIntReply(0),
			protocol.MakeBulkReply([]byte("health")),
			protocol.MakeBulkReply([]byte("online")),
		})

		shards = append(shards, protocol.MakeMultiRawReply([]redis.Reply{
			protocol.MakeBulkReply([]byte("slots")),
			protocol.MakeMultiRawReply(slotArr),
			protocol.MakeBulkReply([]byte("nodes")),
			protocol.MakeMultiRawReply([]redis.Reply{nodeDesc}),
		}))
	}
	return protocol.MakeMultiRawReply(shards)
}

// clusterNodesReply 输出 Redis 风格的 CLUSTER NODES 文本。
//
// 每行格式：
//
//	<id> <ip:port>@<bus-port> <flags> <master-id|-> 0 0 1 connected [slot ranges]
//
// master 会带自己负责的 slot 区间；slave 的 master-id 指向其主节点。
// 之前只输出有 slot 的 master，导致运维看不到副本，也无法直接观察故障转移结果。
func clusterNodesReply(cluster *core.Cluster) redis.Reply {
	masters, slaves := cluster.Topology()
	self := cluster.SelfID()

	masterIDs := make([]string, 0, len(masters))
	for id := range masters {
		masterIDs = append(masterIDs, id)
	}
	sort.Strings(masterIDs)
	slaveIDs := make([]string, 0, len(slaves))
	for id := range slaves {
		slaveIDs = append(slaveIDs, id)
	}
	sort.Strings(slaveIDs)

	var sb strings.Builder
	writeLine := func(id, flags, masterID string, slots []uint32) {
		host, portStr, err := net.SplitHostPort(id)
		if err != nil {
			return
		}
		port, _ := strconv.Atoi(portStr)
		sb.WriteString(id)
		sb.WriteString(" ")
		sb.WriteString(host + ":" + portStr)
		sb.WriteString("@")
		sb.WriteString(strconv.Itoa(port + 10000))
		sb.WriteString(" ")
		sb.WriteString(flags)
		sb.WriteString(" ")
		sb.WriteString(masterID)
		sb.WriteString(" 0 0 1 connected")
		for _, r := range mergeRanges(slots) {
			sb.WriteString(" ")
			if r[0] == r[1] {
				sb.WriteString(strconv.Itoa(int(r[0])))
			} else {
				sb.WriteString(strconv.Itoa(int(r[0])) + "-" + strconv.Itoa(int(r[1])))
			}
		}
		sb.WriteString("\n")
	}
	for _, id := range masterIDs {
		flags := "master"
		if id == self {
			flags = "myself,master"
		}
		writeLine(id, flags, "-", masters[id])
	}
	for _, id := range slaveIDs {
		flags := "slave"
		if id == self {
			flags = "myself,slave"
		}
		writeLine(id, flags, slaves[id], nil)
	}
	return protocol.MakeBulkReply([]byte(sb.String()))
}

// mergeRanges 把有序 slot 列表合并为连续区间。
func mergeRanges(slots []uint32) [][2]uint32 {
	var out [][2]uint32
	if len(slots) == 0 {
		return out
	}
	start, prev := slots[0], slots[0]
	for _, s := range slots[1:] {
		if s == prev+1 {
			prev = s
			continue
		}
		out = append(out, [2]uint32{start, prev})
		start, prev = s, s
	}
	out = append(out, [2]uint32{start, prev})
	return out
}

// errToReply 把运维方法返回的 error 转成 RESP 回复。
func errToReply(err error) redis.Reply {
	if err != nil {
		return protocol.MakeErrReply(err.Error())
	}
	return protocol.MakeOkReply()
}

// clusterInfoReply 输出集群健康与进度信息，供监控/运维使用。
func clusterInfoReply(cluster *core.Cluster) redis.Reply {
	st := cluster.Stats()
	state := "ok"
	if st.SlotsAssigned != core.SlotCount {
		state = "fail"
	}
	text := fmt.Sprintf("# Cluster\r\n"+
		"cluster_enabled:1\r\n"+
		"cluster_state:%s\r\n"+
		"cluster_slots_assigned:%d\r\n"+
		"cluster_known_nodes:%d\r\n"+
		"cluster_size:%d\r\n"+
		"cluster_migrating_tasks:%d\r\n"+
		"cluster_tcc_pending:%d\r\n",
		state, st.SlotsAssigned, st.KnownNodes, st.Masters, st.Migrating, st.TccPending)
	return protocol.MakeBulkReply([]byte(text))
}

// clusterMigrationsReply 输出当前迁移任务与进度。
func clusterMigrationsReply(cluster *core.Cluster) redis.Reply {
	tasks := cluster.ListMigratingTasks()
	if len(tasks) == 0 {
		return protocol.MakeBulkReply([]byte("no migrating tasks\r\n"))
	}
	var sb strings.Builder
	for _, t := range tasks {
		if len(t.Slots) == 0 {
			continue
		}
		minSlot, maxSlot := t.Slots[0], t.Slots[0]
		for _, s := range t.Slots[1:] {
			if s < minSlot {
				minSlot = s
			}
			if s > maxSlot {
				maxSlot = s
			}
		}
		fmt.Fprintf(&sb, "%s %s -> %s slots=%d range=%d-%d\r\n",
			t.ID, t.SrcNode, t.TargetNode, len(t.Slots), minSlot, maxSlot)
	}
	return protocol.MakeBulkReply([]byte(sb.String()))
}
