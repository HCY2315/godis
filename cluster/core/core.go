/*
 * 集群核心实现（Cluster 类型）。
 * 阶段定位：集群模式下的“命令执行阶段”。它同样实现 interface/database.DB，
 * 但执行命令前会先根据 key 算出所属 slot，再路由到负责该 slot 的节点；
 * 若目标就是本节点则落到本地 db，否则通过内部客户端转发给对端。
 * 命名说明：
 *   raftNode        —— 集群元数据的一致性存储（slot 归属、节点列表等走 raft 复制）
 *   slotsManager    —— slot 与节点的映射管理
 *   rebalanceManger —— 负载均衡/迁移管理
 *   transactions    —— 分布式事务(TCC)管理
 *   replicaManager  —— 集群内副本管理
 */
package core

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/hdt3213/godis/cluster/raft"
	"github.com/hdt3213/godis/config"
	dbimpl "github.com/hdt3213/godis/database"
	"github.com/hdt3213/godis/interface/database"
	"github.com/hdt3213/godis/interface/redis"
	"github.com/hdt3213/godis/lib/logger"
	"github.com/hdt3213/godis/lib/utils"
	"github.com/hdt3213/godis/redis/protocol"
	rdbcore "github.com/hdt3213/rdb/core"
)

// Cluster —— 命名含义：集群节点。
type Cluster struct {
	raftNode    *raft.Node        // raft 一致性节点
	db          database.DBEngine // 本地存储引擎（单机 Server）
	connections ConnectionFactory // 节点间连接的工厂
	config      *Config

	slotsManager    *slotsManager       // slot 分配
	rebalanceManger *rebalanceManager   // 迁移/均衡
	transactions    *TransactionManager // 分布式事务
	replicaManager  *replicaManager     // 副本管理

	closeChan chan struct{}

	// 路由实现可注入（测试时替换）；默认见 defaultGetSlotImpl / defaultPickNodeImpl
	getSlotImpl  func(key string) uint32
	pickNodeImpl func(slotID uint32) string
	// getReplOffsetImpl 查询节点复制进度；可注入以便测试选主逻辑
	getReplOffsetImpl func(addr string) (int64, error)
	id_               string // 仅测试用

	// lastLeaderContact 最近一次成功联系到 raft leader 的时间（UnixNano，原子访问）。
	// tccFinishCh 异步批量提交「事务已完成」事件，避免每条跨节点事务
	// 都在客户端路径上多做一次 Raft 共识。
	tccFinishCh chan string
	// tccDecisionCh 把并发事务的「提交决定」攒批写 Raft：
	// 每条跨 slot 事务一次共识太贵，合并后可以把共识成本摊薄。
	tccDecisionCh chan *tccDecisionRequest

	// 写屏障（fencing）用它判断本节点是否可能已被网络隔离。
	lastLeaderContact int64
	// fencingTimeout 写屏障超时；<=0 表示关闭写屏障。
	fencingTimeout time.Duration
	// redirect 为 true 时，跨 slot 请求返回 -MOVED 而不是代理转发。
	redirect bool
	// draining 为 1 表示正在执行人工下线（DECOMMISSION），
	// 期间暂停自动 rebalance，避免自动计划与人工迁移互相抢占。
	draining int32

	// 慢日志
	slogLogger *dbimpl.SlowLogger
}

// Config —— 命名含义：集群启动配置（内嵌 raft 配置 + 加入集群相关参数）。
type Config struct {
	raft.RaftConfig
	StartAsSeed    bool              // 是否作为种子引导新集群
	JoinAddress    string            // 加入集群时联系的seed地址
	Master         string            // 以副本身份加入时指向的主节点
	Redirect       bool              // 是否启用 MOVED 重定向（客户端直连）
	connectionStub ConnectionFactory // 测试用
	noCron         bool              // 测试用：不启动后台定时任务
}

// SelfID —— 用途：返回本节点 ID（优先取 raft 配置里的）。
func (c *Cluster) SelfID() string {
	if c.raftNode == nil {
		return c.id_
	}
	return c.raftNode.Cfg.ID()
}

// NewCluster —— 用途：创建集群节点：建本地 db、启动 raft、初始化各管理器，
// 然后根据是否已有本地状态决定“引导新集群 / 加入已有集群 / 作为副本加入”。
func NewCluster(cfg *Config) (*Cluster, error) {
	var connections ConnectionFactory
	if cfg.connectionStub != nil {
		connections = cfg.connectionStub
	} else {
		connections = newDefaultClientFactory()
	}
	db := dbimpl.NewStandaloneServer()
	raftNode, err := raft.StartNode(&cfg.RaftConfig)
	if err != nil {
		return nil, err
	}

	cluster := &Cluster{
		raftNode:        raftNode,
		db:              db,
		connections:     connections,
		config:          cfg,
		rebalanceManger: newRebalanceManager(),
		slotsManager:    newSlotsManager(),
		transactions:    newTransactionManager(),
		replicaManager:  newReplicaManager(),
		closeChan:       make(chan struct{}),
		tccFinishCh:     make(chan string, 16384),
		tccDecisionCh:   make(chan *tccDecisionRequest, 4096),
	}
	cluster.pickNodeImpl = func(slotID uint32) string {
		return defaultPickNodeImpl(cluster, slotID)
	}
	cluster.getSlotImpl = func(key string) uint32 {
		return defaultGetSlotImpl(cluster, key)
	}
	cluster.getReplOffsetImpl = func(addr string) (int64, error) {
		return cluster.queryReplicationOffset(addr)
	}
	// 写屏障：从配置读取超时，并记录启动时间作为初始「最近联系时间」，
	// 避免刚启动就被误判为失联。
	cluster.redirect = cfg.Redirect
	cluster.fencingTimeout = time.Duration(config.Properties.ClusterFencingTimeout) * time.Second
	atomic.StoreInt64(&cluster.lastLeaderContact, time.Now().UnixNano())
	cluster.injectInsertCallback()
	cluster.injectDeleteCallback()
	cluster.registerOnFailover()

	// setup
	hasState, err := raftNode.HasExistingState()
	if err != nil {
		return nil, err
	}
	if !hasState {
		if cfg.StartAsSeed {
			err = raftNode.BootstrapCluster(SlotCount)
			if err != nil {
				return nil, err
			}
		} else {
			// 加入集群必须带重试：K8s 里多个 Pod 会同时启动，seed 可能还没选出 leader，
			// 或 leader 正在处理并发 AddVoter。若第一次失败就直接 panic，节点会带着
			// 「raft 配置里已加入、本地却没有状态」的半成品状态反复重启（实测会把
			// seed 的 quorum 打散）。这里重试到超时，交给 K8s 重启兜底。
			deadline := time.Now().Add(joinRetryTimeout)
			for {
				err = cluster.joinCluster(cfg)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					return nil, fmt.Errorf("join cluster timeout after %s: %w", joinRetryTimeout, err)
				}
				logger.Warn(fmt.Sprintf("join cluster failed: %v, retrying", err))
				time.Sleep(time.Second)
			}
		}
	} else {
		masterAddr := cluster.raftNode.FSM.GetMaster(cluster.SelfID())
		if masterAddr != "" {
			// 副本重启时主节点可能也在滚动重启；短暂重试，避免整个集群因
			// quorum 成员缺席而无法恢复。
			deadline := time.Now().Add(joinRetryTimeout)
			for {
				err := cluster.SlaveOf(masterAddr)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					return nil, fmt.Errorf("start replication from %s timeout: %w", masterAddr, err)
				}
				logger.Warn(fmt.Sprintf("start replication from %s failed: %v, retrying", masterAddr, err))
				time.Sleep(time.Second)
			}
		}
	}

	// 兼容性校验：老版本集群使用 1024 个 slot（CRC32），新版本改为 Redis 标准的
	// 16384 个 slot（CRC16）。两者无法原地平滑升级：客户端按 16384 计算 slot，
	// 旧元数据只覆盖 0..1023，会导致大量 "Hash slot not served"。
	// 这里直接拒绝启动并给出明确指引，避免生产静默错乱。
	if err := validateClusterSlotLayout(raftNode.FSM); err != nil {
		return nil, err
	}

	// record slow log
	cluster.slogLogger = dbimpl.NewSlowLogger(config.Properties.SlowLogMaxLen, config.Properties.SlowLogSlowerThan)

	go cluster.clusterCron()
	go cluster.tccFinishLoop()
	go cluster.tccRecoveryLoop()
	go cluster.tccDecisionBatcher()
	return cluster, nil
}

// AfterClientClose does some clean after client close connection
func (cluster *Cluster) AfterClientClose(c redis.Connection) {
	cluster.db.AfterClientClose(c)
}

func (cluster *Cluster) Close() {
	close(cluster.closeChan)
	cluster.db.Close()
	err := cluster.raftNode.Close()
	if err != nil {
		panic(err)
	}
}

// LoadRDB real implementation of loading rdb file
func (cluster *Cluster) LoadRDB(dec *rdbcore.Decoder) error {
	return cluster.db.LoadRDB(dec)
}

// joinRetryTimeout 是加入集群/恢复复制的重试窗口。
// 覆盖 K8s 多 Pod 同时启动、leader 选举、滚动重启等场景。
const joinRetryTimeout = 60 * time.Second

// joinCluster 向 seed 发送一次加入请求；副本还会在元数据写入后启动复制。
// 该函数可重复调用：AddToRaft 对已存在的节点返回成功，FSM 的 join 事件也是幂等的。
func (cluster *Cluster) joinCluster(cfg *Config) error {
	conn, err := cluster.connections.BorrowPeerClient(cfg.JoinAddress)
	if err != nil {
		return err
	}
	defer cluster.connections.ReturnPeerClient(conn)
	joinCmdLine := utils.ToCmdLine(joinClusterCommand, cfg.RedisAdvertiseAddr, cfg.RaftAdvertiseAddr)
	if cfg.Master != "" {
		joinCmdLine = append(joinCmdLine, []byte(cfg.Master))
	}
	logger.Infof("send join cluster request to %s", cfg.JoinAddress)
	result := conn.Send(joinCmdLine)
	if err := protocol.Try2ErrorReply(result); err != nil {
		return err
	}
	// 关键：以副本身份加入时，raft 元数据里只记录了「谁是它的主」，
	// 但本地不会自动开始复制。必须在这里真正执行一次 slaveof，
	// 否则该节点会一直空转、replOffset 永远是 0（故障转移时也就无从比较数据新鲜度）。
	if cfg.Master != "" {
		return cluster.SlaveOf(cfg.Master)
	}
	return nil
}

// validateClusterSlotLayout 检查现有 Raft 元数据是否使用当前版本的 slot 布局。
//
// 说明：
//   - 新集群初始化后恰好有 SlotCount 个 slot；
//   - 迁移过程中 Slot2Node 仍然覆盖全部 slot（owner 在迁移完成前不变）；
//   - 旧版本集群只有 1024 个 slot，直接拒绝启动。
func validateClusterSlotLayout(fsm *raft.FSM) error {
	total := 0
	fsm.WithReadLock(func(f *raft.FSM) {
		total = len(f.Slot2Node)
	})
	if total == 0 || total == SlotCount {
		return nil
	}
	return fmt.Errorf("incompatible cluster metadata: found %d slots, this build requires %d "+
		"(Redis-compatible CRC16/16384). Existing 1024-slot clusters cannot be upgraded in place; "+
		"backup data, stop all nodes, remove the raft data directory on every node, and recreate the cluster",
		total, SlotCount)
}
