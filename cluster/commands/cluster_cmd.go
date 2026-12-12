package commands

import (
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
	case "info":
		return protocol.MakeBulkReply([]byte(
			"# Cluster\r\ncluster_enabled:1\r\ncluster_state:ok\r\n"))
	case "nodes":
		return clusterNodesReply(cluster)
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

// clusterNodesReply 输出简化的 CLUSTER NODES 文本。
// 每行：<id> <ip:port>@<cport> myself,master - 0 0 <epoch> connected <slot区间>
func clusterNodesReply(cluster *core.Cluster) redis.Reply {
	byNode := cluster.SlotsByNode()
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)

	var sb strings.Builder
	for _, node := range nodes {
		slots := byNode[node]
		ip, portStr, err := net.SplitHostPort(node)
		if err != nil {
			continue
		}
		port, _ := strconv.Atoi(portStr)
		flags := "master"
		if node == cluster.SelfID() {
			flags = "myself,master"
		}
		sb.WriteString(node) // node id
		sb.WriteString(" ")
		sb.WriteString(ip + ":" + portStr) // address
		sb.WriteString("@")
		sb.WriteString(strconv.Itoa(port + 10000)) // cluster bus（占位）
		sb.WriteString(" ")
		sb.WriteString(flags)
		sb.WriteString(" - 0 0 1 connected")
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
