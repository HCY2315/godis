# Godis 集群设计文档

> 版本：v1.1（含故障转移选主改造）
> 适用代码：`cluster/`、`database/replication_*.go`
> 阅读建议：先读「1. 总体架构」，再按你关心的环节跳到对应章节。

---

## 1. 定位与总体架构

Godis 集群是一种 **服务端集群（Server-side Cluster）**：

- 客户端可连接**任意节点**，由节点负责把命令路由到正确的节点；
- 数据按 **slot 分片**，每个 slot 同一时间只归属一个主节点；
- **元数据**（slot 归属、节点列表、迁移/故障转移事件）通过 **Raft** 复制，保证全集群一致；
- **用户数据**不走 Raft，而是靠「分片 + 主从异步复制」；
- 跨 slot 的多 key 操作通过 **TCC** 分布式事务保证原子性。

### 1.1 总体架构图

```
                        ┌────────────────────────────────────┐
                        │            客户端 (redis-cli)        │
                        │      可连接任意节点，无需感知分片      │
                        └───────────────┬────────────────────┘
                                        │ RESP 协议
                    ┌───────────────────┼───────────────────┐
                    ▼                   ▼                   ▼
        ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
        │      Node A      │  │      Node B      │  │      Node C      │
        │  (Raft Leader)   │  │   (Follower)     │  │   (Follower)     │
        ├──────────────────┤  ├──────────────────┤  ├──────────────────┤
        │ cluster.Cluster  │  │ cluster.Cluster  │  │ cluster.Cluster  │
        │  ├─ Exec / Relay │  │  ├─ Exec / Relay │  │  ├─ Exec / Relay │
        │  ├─ slotsManager │  │  ├─ slotsManager │  │  ├─ slotsManager │
        │  ├─ replicaMgr   │  │  ├─ replicaMgr   │  │  ├─ replicaMgr   │
        │  ├─ rebalanceMgr │  │  ├─ rebalanceMgr │  │  ├─ rebalanceMgr │
        │  └─ TCC Manager  │  │  └─ TCC Manager  │  │  └─ TCC Manager  │
        ├──────────────────┤  ├──────────────────┤  ├──────────────────┤
        │   raft.Node+FSM  │◄─┤   raft.Node+FSM  │◄─┤   raft.Node+FSM  │
        │  (只复制元数据)    │  │  (只复制元数据)    │  │  (只复制元数据)    │
        ├──────────────────┤  ├──────────────────┤  ├──────────────────┤
        │ database.Server  │  │ database.Server  │  │ database.Server  │
        │  ├─ 16 个 DB     │  │  ├─ 16 个 DB     │  │  ├─ 16 个 DB     │
        │  ├─ AOF / RDB    │  │  ├─ AOF / RDB    │  │  ├─ AOF / RDB    │
        │  └─ 主从复制      │  │  └─ 主从复制      │  │  └─ 主从复制      │
        └────────┬─────────┘  └────────┬─────────┘  └────────┬─────────┘
                 │  slot 0~5460       │  slot 5461~10922     │  slot 10923~16383
                 └────────────────────┴──────────────────────┘
                        节点间内部命令（cluster.* / slaveof / psync）
```

### 1.2 与 Redis Cluster 的对比

| 维度 | Godis | Redis Cluster |
|---|---|---|
| Slot 数量 | **16384** | 16384 |
| Slot 计算 | **CRC16 % 16384**（与 Redis 一致） | CRC16 % 16384 |
| 元数据同步 | **Raft（强一致）** | Gossip（最终一致） |
| 路由方式 | 默认**服务端代理转发**；可开启 MOVED/ASK 客户端直连 | 客户端 MOVED/ASK 重定向 |
| 数据复制 | 主从异步 | 主从异步 |
| 跨节点事务 | TCC | 不支持（限同 slot） |
| 故障转移选主 | **按复制 offset 选最优副本** | 按 configEpoch + offset 排名 |

> 设计取舍：Raft 让拓扑变更更简单、更好推理；代理转发让客户端无需改造，
> 代价是多一跳网络延迟。

---

## 2. 组件职责

| 组件 | 文件 | 职责 |
|---|---|---|
| `Cluster` | `cluster/core/core.go` | 集群节点门面，实现 `database.DB` |
| `raft.Node` / `FSM` | `cluster/raft/` | 元数据共识与状态机 |
| `slotsManager` | `cluster/core/migration.go` | slot 状态、迁移中的 dirty key 记录 |
| `rebalanceManager` | `cluster/core/node_manager.go` | slot 在节点间迁移 |
| `replicaManager` | `cluster/core/replica_manager.go` | 主从心跳、故障检测与转移 |
| `TransactionManager` | `cluster/core/tcc.go` | TCC 分布式事务 |
| `ConnectionFactory` | `cluster/core/connection.go` | 节点间连接池与流式连接 |
| `database.Server` | `database/` | 本地存储引擎（单机） |

---

## 3. 分片与路由

### 3.1 Slot 计算

```go
// lib/utils/slot.go（实现）
const RedisSlotCount = 16384

// cluster/core/utils.go
const SlotCount int = utils.RedisSlotCount

func defaultGetSlotImpl(cluster *Cluster, key string) uint32 {
    // CRC16(partitionKey) % 16384，与 Redis Cluster / go-redis 完全一致
    return utils.RedisClusterSlot(key)
}
```

> 兼容性：旧版本使用 1024 slot（CRC32），标准客户端按 16384 计算 slot，
> 会出现大量 `Hash slot not served`。本版本已对齐 Redis；
> 旧集群元数据无法原地升级，启动时会检测并拒绝，需要重建集群（见 e2e README）。

**Hashtag 的作用**：让多个 key 强制落在同一 slot，从而使多 key 命令（`MSET`/`RENAME`）
可以在单节点内完成，避免跨节点事务。

### 3.2 命令路由流程

```mermaid
flowchart TD
    A[客户端发送命令] --> B{解析命令}
    B -->|auth/ping/info/slowlog| C[本地直接处理]
    B -->|普通命令| D[按 key 计算 slot]
    D --> E[PickNode: 查 raft FSM 的 Slot2Node]
    E --> F{目标节点 == 本节点?}
    F -->|是| G[本地 db.Exec]
    F -->|否| H[Relay: 借出对端连接并转发]
    H --> I[对端执行并返回结果]
    G --> J[返回客户端]
    I --> J
```

对应代码：

```go
// cluster/core/utils.go
func (cluster *Cluster) Relay(peerId string, c redis.Connection, cmdLine [][]byte) redis.Reply {
    if peerId == cluster.SelfID() {
        return cluster.Exec(c, cmdLine)      // 本地执行
    }
    cli, err := cluster.connections.BorrowPeerClient(peerId)
    ...
    return cli.Send(cmdLine)                 // 转发给对端
}
```

---

## 4. 元数据与 Raft

### 4.1 FSM 状态

```go
type FSM struct {
    Node2Slot    map[string][]uint32       // 节点 -> slot 列表
    Slot2Node    map[uint32]string         // slot -> 节点（路由核心表）
    Migratings   map[string]*MigratingTask // 进行中的迁移
    MasterSlaves map[string]*MasterSlave   // 主从关系
    SlaveMasters map[string]string         // 从 -> 主
    Failovers    map[string]*FailoverTask  // 故障转移任务
}
```

### 4.2 事件类型

| 事件 | 含义 | 产生时机 |
|---|---|---|
| `EventSeedStart` | 初始化集群（分配 slot） | 种子节点引导 |
| `EventJoin` | 新节点加入 | `cluster.join` |
| `EventStartMigrate` | 开始迁移 slot | `triggerMigrationTask` |
| `EventFinishMigrate` | 迁移完成，切换路由 | `execMigrationChangeRoute` |
| `EventFinishFailover` | 故障转移完成，切换路由 | `triggerFailover` |

**关键点**：同一份 Raft 日志在每个节点重放出**相同**的 FSM 状态，
这就是「全集群对拓扑认知一致」的来源。

---

## 5. 复制与故障转移

### 5.1 主从复制（数据库层）

```
Master                                    Slave
  │                                         │
  │  写命令                                  │
  ├─→ 追加到 backlog (replId, offset)         │
  │                                         │
  ├──── backlog 字节流（不等 ACK）───────────→│
  │                                         ├─→ 应用命令，replOffset += n
  │                                         │
  │←──── REPLCONF ACK <offset>（周期性）──────┤
  │                                         │
  └─ 记录 slave.offset，用于增量同步判断      │
```

- **PSYNC**：全量同步发 RDB，增量同步发 backlog；
- **异步**：主节点写完就回客户端，**不等从节点确认**；
- 因此主节点宕机可能丢失「尚未传到从节点」的写入。

### 5.2 故障检测

- 非 Leader 节点每秒向 Leader 发送 `cluster.heartbeat <nodeId>`；
- Leader 在 `doFailoverCheck` 中检查 `masterHeartbeats`，
  超过 **`followerTimeout = 10s`** 未心跳则判定主节点失联。

### 5.3 故障转移时序（本次改造后）

```mermaid
sequenceDiagram
    participant L as Raft Leader
    participant S1 as Slave-1
    participant S2 as Slave-2
    participant R as Raft Group
    participant O as 其它节点

    L->>L: doFailoverCheck 发现 Master 超时
    Note over L: selectNewMaster（新增）
    L->>S1: cluster.reploffset
    S1-->>L: offset=100
    L->>S2: cluster.reploffset
    S2-->>L: offset=900
    Note over L: 选择 offset 最大的 S2
    L->>S2: slaveof no one
    S2-->>L: OK（成为新主）
    L->>R: Propose(EventFinishFailover)
    R-->>O: 日志复制到所有节点
    O->>O: FSM.Apply 更新 Slot2Node
    O->>S2: slaveof <newMaster>（改为新主的从）
```

### 5.4 选主策略：改造前 vs 改造后

| | 改造前 | 改造后 |
|---|---|---|
| 选主依据 | `failed.Slaves[0]`（列表第一个） | **复制 offset 最大者** |
| 数据新鲜度 | 不保证 | 优先最新 |
| 候选查询失败 | 无处理 | 跳过该候选，继续比较 |
| 全部查询失败 | — | 回退到 `Slaves[0]`，保证转移可推进 |
| 无候选 | 可能 panic | 返回错误 |

对应 Redis 语义：`clusterSelectSlaveRank` —— 按复制进度给候选从节点排名。

---

## 6. Slot 迁移（Rebalance）

```
 1. Leader 触发迁移任务
 2. Leader 提议 EventStartMigrate，并通知目标节点
 3. 目标节点执行 doImports
 4. 目标节点向源节点发送 exportCommand
 5. 源节点从 raft 获知迁移任务
 6. 源节点在 slotsManager 中登记任务，开始记录 dirtyKeys
 7. 源节点把存量数据 dump 给目标节点
 8. 目标节点回传 migrationDoneCommand
 9. 源节点 execFinishExport：**锁住该 slot 的写**
10. 源节点把 dirtyKeys 补传给目标节点
11. 源节点向 Leader 发送 migrationChangeRouteCommand
12. Leader 提议 EventFinishMigrate，等待源/目标都收到
13. 源节点结束导出、解锁、清理本地数据
14. 目标节点结束导入、解锁、开始对外服务
```

**不丢写的关键**：迁移期间所有被修改的 key 记入 `dirtyKeys`，
收尾时**在写锁内补传**，因此迁移窗口内的写入不会丢失。

---

## 7. 分布式事务（TCC）

```
Try      → 各节点预执行（记录 undo 信息）
   ├─ 全部成功 → Confirm（正式提交）
   └─ 任一失败 → Cancel（按 undo 回滚）
```

- 用于 `MSET` / `MSETNX` / `DEL` / `RENAME` 跨 slot 场景；
- **补偿式**，不是数据库 2PC 锁；
- ⚠️ 已知限制：协调者在 Confirm/Cancel 前崩溃可能留下中间态，
  生产化需要把事务状态持久化到 Raft 以便恢复。

---

## 8. 一致性与可靠性保证矩阵

| 能力 | 是否保证 | 依据 |
|---|---|---|
| 集群拓扑一致 | ✅ 强一致 | Raft 日志复制 |
| slot 迁移不丢写 | ✅ | dirtyKeys + 写锁补传 |
| 单机崩溃不丢 | ⚠️ 取决配置 | AOF `always/everysec/no`，**默认 `appendonly no`** |
| 主从数据一致 | ❌ 最终一致 | 异步复制、不等 ACK |
| 故障转移零丢失 | ❌ | 异步复制存在窗口（选主已优化为最新副本） |
| 跨节点事务原子 | ⚠️ 补偿式 | TCC，协调者崩溃需恢复机制 |
| 脑裂期间不写丢 | ❌ | 旧主在分区期间仍可接受写（**待做：写屏障**） |

---

## 9. 本次改造记录（v1.1）

| # | 变更 | 文件 | 说明 |
|---|---|---|---|
| 1 | 新增 `Server.ReplicationOffset()` | `database/replication_slave.go` | 暴露复制进度，供集群选主使用；避免同时持有主从两把锁 |
| 2 | 新增内部命令 `cluster.reploffset` | `cluster/core/replica_manager.go` | 远程查询节点复制进度 |
| 3 | 新增 `selectNewMaster` | 同上 | 按 offset 选最优副本；失败跳过、全失败回退 |
| 4 | `triggerFailover` 使用新选主逻辑 | 同上 | 增加无候选时的错误返回 |
| 5 | 修复心跳判断 | 同上 | `lastTime.Second()==0` → `lastTime.IsZero()`，消除每分钟误判 |
| 6 | 修复锁使用 | 同上 | `RLock` → `Lock`（该函数会写 map） |
| 7 | 注入点 `getReplOffsetImpl` | `cluster/core/core.go` | 便于单元测试替换网络查询 |
| 8 | 建连超时 | `cluster/core/connection.go`、`redis/client/client.go`、`database/replication_slave.go` | `net.Dial` → `net.DialTimeout(..., 5s)` |
| 9 | 单元测试 | `cluster/core/replica_manager_test.go` | 6 个用例覆盖选主各分支 |

### 设计取舍

- **为什么不直接等从节点追平？**
  旧主已失联，无法确定「追平点」。先选最新副本是**收益最大、风险最小**的一步；
  完整的「等待追平 + 拒绝写入」需要配合写屏障（见第 10 节）。
- **为什么全失败时回退到 `Slaves[0]`？**
  故障转移的目标是**恢复可用性**。当所有候选都不可达时，
  选择停滞比选择一个可能落后的节点更危险（服务长时间不可用）。
- **为什么 offset 查询用同步串行？**
  候选数量通常 1~3 个，且建连已有 5s 超时；串行实现简单、易推理。
  若未来副本数增多，可改为并发查询。

---

## 10. 生产化剩余路线

| 优先级 | 事项 | 价值 |
|---|---|---|
| P0 | **写屏障（fencing）**：失联旧主降级只读 | 防止脑裂期间写丢失 |
| P0 | AOF 默认开启；rewrite 前 `fsync(tmp)` + `fsync(dir)` | 崩溃不丢 |
| P0 | AOF 以 `MULTI/EXEC` 包装事务 | 事务崩溃安全 |
| P1 | `WAIT` 命令 / `min-replicas-to-write` | 客户端可选同步复制 |
| P1 | `maxclients` 真正生效、`maxmemory` + 淘汰 | 资源保护 |
| P1 | TCC 状态持久化到 Raft | 协调者崩溃可恢复 |
| P1 | 迁移中断恢复 | 运维安全 |
| P2 | ACL / TLS / metrics | 对外服务必备 |
| P2 | `boltdb/bolt` → `bbolt` | 消除 `-race` 下 checkptr 崩溃 |

---

## 11. 压力测试方案

### 11.1 基准测试（单机）

```bash
# 启动
CONFIG=example.conf ./godis-linux &

# 使用 redis-benchmark（同一工具、同一参数，便于横向参考）
redis-benchmark -p 6399 -c 50 -n 1000000 -t set,get,incr,lpush,rpop,sadd,zadd
redis-benchmark -p 6399 -c 50 -n 1000000 -P 16 -t set,get   # pipeline
```

**关注指标**：QPS、p50 / p99 延迟、内存占用、goroutine 数。

### 11.2 与 Redis 的横向参考（非等价对比）

> ⚠️ 这里的对比**只用于量级参考**，不能当作「谁更好」的结论：
> Godis 是多协程并发、Redis 是单线程执行命令；两者的部署形态、内存模型、命令子集都不同。
> 真要比较，必须保证：同机器、同客户端、同 value 大小、同 pipeline 深度，且双方都关闭持久化。

同样参数对 Redis 官方服务器跑一遍，记录：

| 命令 | Godis QPS | Redis QPS | Godis p99 | Redis p99 |
|---|---|---|---|---|
| SET | | | | |
| GET | | | | |
| INCR | | | | |
| LPUSH | | | | |
| ZADD | | | | |

### 11.3 集群压测

```bash
# 两节点集群
CONFIG=node1.conf ./godis-linux &
CONFIG=node2.conf ./godis-linux &

# 跨 slot 写入，观察转发开销
redis-benchmark -p 6399 -c 50 -n 500000 -t set,get
```

重点对比：**同 slot（本地执行）** vs **跨 slot（代理转发）** 的 QPS 差异。

### 11.4 故障场景压测（最重要）

在持续写入的同时注入故障，验证「不丢、不错、可恢复」：

| 场景 | 操作 | 预期 |
|---|---|---|
| 主节点宕机 | 写入中 kill 主节点 | 自动 failover，新主为 offset 最大副本；记录丢失条数 |
| 网络分区 | iptables 隔离主节点 | 旧主应停止写（**需先实现写屏障**） |
| 迁移中压测 | 持续写 + 触发 rebalance | 无写失败、无数据丢失 |
| 磁盘写失败 | AOF 目录只读 | 应报错而非静默丢数据 |
| 进程崩溃恢复 | kill -9 后重启 | AOF 重放后数据完整 |

**验收口径**：
- 写入总量 = 客户端成功 ACK 数；
- 恢复后实际存在的数据条数 ≥ ACK 数 − 允许的丢失窗口；
- 不允许出现「键存在但值错误」。

### 11.5 稳定性

```bash
go test -race -count=1 ./...      # 竞态
go test -count=20 ./cluster/...   # 反复跑，排查 flaky
```

> 注：`cluster/core` 在 `-race` 下会因 `boltdb/bolt v1.3.1` 触发 checkptr 崩溃，
> 需先升级 bbolt。

---

## 12. 实测压测结果

> 测试环境：本机 Linux / amd64，Godis 由 `go build` 本地构建。
> 压测工具：自研 RESP 直连客户端（并发连接 + 延迟分位统计），
> 避免引入 `redis-benchmark` 之外的变量；数值为**本机参考值**，不代表生产硬件水平。
>
> 本章数据均为 **Godis 自身测量，未与 Redis 横向对比**；跨实现对比只能作量级参考（见 11.2）。

### 12.1 单机（50 并发，value=100B，keySpace=10000）

| 场景 | 请求数 | QPS | p50 | p95 | p99 | max |
|---|---|---|---|---|---|---|
| SET（无 AOF） | 200,000 | **104,230** | 436µs | 936µs | 1.49ms | 14.4ms |
| GET（无 AOF） | 200,000 | **109,542** | 398µs | 926µs | 1.76ms | 11.9ms |
| 混合 90% 读（无 AOF） | 200,000 | 99,696 | 444µs | 1.01ms | 1.65ms | 11.3ms |
| SET + AOF `everysec` | 100,000 | **47,022** | 761µs | 3.12ms | 5.50ms | 40.5ms |
| SET + AOF `always` | 20,000 | **37,522** | 847µs | 3.54ms | 7.83ms | 27.1ms |

**结论**：
- 纯内存读写约 **10 万 QPS**，p99 在 1.5~1.8ms；
- 开启 AOF 后吞吐**下降约 55%**，且**尾延迟明显变差**（p99 从 1.5ms → 5.5ms）；
- `always` 每条 fsync 进一步下降，但在本机磁盘上仍可接受。

### 12.2 集群（2 节点，各 512 slot，50 并发）

| 场景 | 请求数 | QPS | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 单机 SET（对照） | 100,000 | **105,460** | 423µs | 884µs | 1.60ms |
| 集群 SET（约 50% 转发） | 100,000 | **56,221** | 735µs | 1.96ms | 3.15ms |
| 集群 GET | 100,000 | **57,252** | 704µs | 2.00ms | 3.71ms |

**结论**：代理转发使吞吐**下降约 47%**，p99 约翻倍。
这与「约一半命令需要多一跳」的预期一致，是**服务端代理模式的固有成本**。
若业务可接受，建议用 **hashtag 让相关 key 同 slot**，把跨节点命令降下来。

### 12.3 本次改造的端到端验证

```bash
$ go run reploffset 127.0.0.1:7401 127.0.0.1:7402
127.0.0.1:7401 -> cluster.reploffset 原始回复: ":0\r\n"
127.0.0.1:7402 -> cluster.reploffset 原始回复: ":0\r\n"
```

- 新增内部命令 `cluster.reploffset` 在真实集群上**可用且返回整数**；
- 此处为 0 是因为：纯主节点在没有复制需求时 backlog 不累积；
  真正参与选主比较的是**从节点的 `slaveStatus.replOffset`**。

### 12.4 压测中发现的额外问题

| 问题 | 现象 | 建议 |
|---|---|---|
| 缺少 `appendfilename` 时直接 panic | `panic: open : no such file or directory`（`database/server.go:88`） | 配置校验：AOF 开启但未配置文件名时给出明确错误，而不是 panic |
| `maxclients` 未生效 | 配置 128 也能建立更多连接 | 需要在 accept 路径真正校验 |

### 12.5 尚未覆盖的压测项

以下需要「带副本的集群」环境，留待下一轮：

- 持续写入中 kill 主节点 → 验证新主是 offset 最大副本、统计丢失条数；
- 网络分区下旧主是否仍接受写（需先实现写屏障）；
- rebalance 迁移期间的写入成功率；
- 长时间运行的 goroutine / 内存泄漏检测。

---

## 13. 生产化改造（v1.2）

本轮以「修问题 + 补齐生产化短板」为目标，并通过真实 3 节点集群做了故障转移压测。

### 13.1 修复的缺陷清单

| # | 缺陷 | 影响 | 修复 |
|---|---|---|---|
| 1 | 集群未注册 `slaveof` | 故障转移必然失败（unknown command） | `node_manager.go` 注册 |
| 2 | 集群未注册 `replconf` / `psync` | 从节点无法完成复制握手 | 同上，统一委托给 db |
| 3 | 以副本身份加入后不启动复制 | 副本永远空转、offset=0 | 加入成功后显式 `SlaveOf` |
| 4 | 集群 + `appendonly no` 时 persister 为 nil | 主节点全量同步时 panic | 集群模式自动启用 persister |
| 5 | `addAof` 用 `AppendOnly` 标志判断 | **写入既不落 AOF、也不进复制 backlog**（复制形同虚设） | 改为判断 `persister != nil` |
| 6 | leader 从不发心跳、新 leader 心跳表为空 | leader 兼任主节点时宕机无法触发 failover | `seedHeartbeats` + leader 自刷新 |
| 7 | 故障转移固定取 `Slaves[0]` | 可能提升最落后副本，丢数据更多 | 按 `repl_offset` 选最优 |
| 8 | 心跳判断写成 `lastTime.Second()==0` | 每分钟误判一次 | 改为 `IsZero()`；并修正 RLock→Lock |
| 9 | 连接池 finalizer 断言成值类型 | 被淘汰连接**从不关闭** → 连接泄漏打满 maxclients | 断言改为 `*client.Client` |
| 10 | `nodeConnections` 用非并发字典 | 并发下重复建池、连接泄漏 | 改用 `dict.MakeConcurrent` |
| 11 | `tcp.ClientCounter++` 非原子 | 与原子读写构成数据竞争 | 改为 `atomic.AddInt32` |
| 12 | AOF 重写 tmp 未 fsync、且可能跨设备 rename | 断电可能得到空 AOF / EXDEV | tmp 放同目录 + `Sync()` + fsync 目录 |
| 13 | 缺 `appendfilename` 直接 panic | 启动崩溃 | 回退默认名并告警 |
| 14 | `maxclients` 配置不生效 | 连接数无上限 | accept 路径真正校验（std + gnet） |
| 15 | 无内存上限 | OOM 风险 | `maxmemory` + noeviction 拒绝写 |
| 16 | 无脑裂防护 | 分区期间旧主继续写 → 丢数据 | `cluster-fencing-timeout` 写屏障 |
| 17 | `boltdb/bolt v1.3.1` 在 `-race` 下 checkptr 崩溃 | 无法做竞态检测 | 升级 `raft-boltdb/v2` + `bbolt` |
| 18 | rebalance 一次向同一目标节点并发发起多个迁移 | 目标节点只允许一个导入，其余报 `another migrating task in progress` | 每轮只触发一个任务，并检查 FSM 中是否有进行中的迁移 |
| 19 | `importingTask` 被 `execExport` 误用且**从不清理** | 节点成功迁移一次后，永久拒绝后续导出/导入（第 3 个节点永远分不到 slot） | 新增 `exportingTask` 字段；导出/导入结束后 `defer` 清空 |
| 20 | `client.Close()` 非幂等，重连失败与上层关闭并发调用 | `panic: close of closed channel` → **整个节点进程崩溃** | `sync.Once` + 状态检查 + heartbeat 退出通道 |
| 21 | TCC 按 Go map 随机顺序向各节点 `prepare` 加锁 | 两笔并发事务加锁顺序相反 → 分布式死锁，请求永久挂起 | `prepare`/`commit`/`rollback` 统一按排序后的节点顺序执行 |
| 22 | `Try2ErrorReply` 把错误回复尾部的 `\r\n` 当成消息内容 | 上层再包装后写出 `-msg\r\n\r\n`，多出的空行让客户端**协议错位/断连** | 去掉开头 `-` 和结尾 CRLF |
| 23 | TCC 事务 prepare 后若协调者崩溃/网络异常，锁无人释放 | 节点被"僵尸事务"永久锁死，后续命令全部挂起 | 增加 30s 超时看门狗，自动解锁并清理事务 |
| 24 | TCC `prepare` 用阻塞式 `RWLocks` 加锁 | 遇到长事务/僵尸事务时无限等待，压测表现为请求挂死 | 新增 `TryRWLocks`（TryLock + 失败回滚），TCC 改为 5s 限时重试 |

### 13.2 故障转移压测（3 节点）

拓扑：f1（master + raft leader）、f2（f1 的副本）、f3（另一个分片主）。

| 步骤 | 结果 |
|---|---|
| 写入 20000 key 到 f1 | 20000 成功，0 错误 |
| 副本同步进度 | `replOffset = 1,428,664`（与 AOF 大小一致，**完全追平**） |
| `kill -9` f1 | — |
| 故障转移耗时 | **约 13 秒**（raft 选举 + 10s 心跳超时） |
| 新主选择 | f2，`replOffset=1428664`（选中最新的副本） |
| **数据校验（经新主 7402）** | **20000/20000 存活，丢失 0（100%）** |
| 数据校验（经 7403） | 20000/20000，路由正确 |

对比改造前（同样场景）：**仅 10.7% 存活**。修复前后差异主要来自 #4/#5/#7。

### 13.3 新增配置项

| 配置 | 默认 | 说明 |
|---|---|---|
| `maxmemory` | 0 | 字节；超限后拒绝写命令（noeviction）。注意基于 `HeapAlloc`，偏保守 |
| `cluster-fencing-timeout` | 0 | 秒；>0 时启用写屏障，失联超过该时长则拒绝写 |

> 建议生产配置：`appendonly yes`、`appendfsync everysec`、`maxmemory` 按内存 70% 设置、
> `cluster-fencing-timeout 30`。

### 13.4 已知局限（下一轮）

| 项 | 说明 |
|---|---|
| `maxmemory` 精度 | 用 `runtime.MemStats.HeapAlloc`，含运行时开销；应改为数据集字节计数 |
| 写屏障默认关闭 | 需显式配置才生效；且依赖心跳，脑裂检测窗口 = fencing 超时 |
| 复制仍为异步 | 已能追平，但主节点在「写入后、发送前」崩溃仍会丢尾部；需 `WAIT` / quorum |
| 连接池 | 修复了泄漏，但仍是 `MaxActive=16 / MaxIdle=1` 的简单实现，可考虑按 peer 动态调整 |
| TCC 状态未持久化 | 协调者崩溃仍可能留下中间态 |
| 测试环境依赖 | `TestClient` 等仍依赖本机 6379；`cluster` 的 `-race` 已修复 |

---

## 14. 性能极限分析：瓶颈在 OS 还是程序？

> 环境：本机 20 核 Linux；Godis 单机、`appendonly no`；压测客户端同机。
> 分析方法：pipeline 扫描 + CPU 利用率 + `pprof` 热点 + syscall 占比。

### 14.1 各数据类型吞吐（c=50，value=100B）

| 操作 | QPS（P=32） | p50 | p99 |
|---|---|---|---|
| SET | 429,610 | 111µs | 205µs |
| GET | 651,205 | 57µs | 302µs |
| HSET | 595,313 | 57µs | 357µs |
| ZADD | 614,602 | 58µs | 331µs |
| SADD | 652,780 | 51µs | 341µs |
| LPUSH | ~145,000（P=1） | 308µs | 1.15ms |

### 14.2 判别实验一：pipeline 深度扫描（优化前）

| P | QPS |
|---|---|
| 1 | 126,681 |
| 2 | 174,837 |
| 4 | 210,981 |
| 8 | 214,886 |
| 16 | 231,845 |
| 32 | 237,807 |
| 64 | 242,181 |

**观察**：P=1→64 提升 1.9 倍后**饱和在 24 万**。说明有相当一部分成本是「每请求固定开销」。

### 14.3 判别实验二：CPU 与热点

- 饱和时进程 CPU **904%（约 9/20 核）** → **CPU 密集，不是在等 IO**；
- `pprof` 显示：**`Syscall6` 占 49.7%**，`futex/lock2/chansend` 等约 15%。

**结论**：瓶颈是「每条回复一次 `write` 系统调用」。这是**程序设计问题**（输出未缓冲），
而不是 OS 本身太慢 —— OS 只是执行了我们让它执行的 24 万次/秒 `write`。

### 14.4 修复：输出缓冲 + 批量 flush

- `connection.Connection` 增加 `bufio.Writer`（16KB）与写锁；
- `Handler.Handle` 在「没有更多待处理请求」时统一 `Flush`；
- 发布订阅路径单独 `Flush`（服务端主动推送）；
- 顺带修复了 `Close` 并发调用导致的竞态与对象池重复归还。

| 场景 | 优化前 | 优化后 | 提升 |
|---|---|---|---|
| SET P=1 | 126,681 | 138,407 | +9% |
| SET P=16 | 231,845 | 419,756 | **+81%** |
| SET P=32 | 237,807 | 468,188 | **+97%** |
| GET P=16 | — | 664,240 | — |

优化后 `pprof`：`Syscall6` 从 **49.7% 降到 9.4%**，热点变为
`futex`(7.3%)、`lock2`(11.4% cum)、`chansend`(12.2% cum)、`mallocgc`、`mapaccess`。

**新瓶颈 = Go 运行时开销**（互斥锁、解析 goroutine→Handle 的 channel、调度、GC），
仍属「程序」范畴；要再上一个量级需要：无锁数据结构、减少解析层 channel、
对象复用（sync.Pool）、甚至换 gnet 事件驱动。

### 14.5 其它极限

| 维度 | 结果 |
|---|---|
| 并发拐点（P=1） | c=1: 25k；c=10: 96k；c=50: 136k；c=200: 175k；c=400: 186k（p99 已 5.8ms） |
| 大 value（P=16） | 10B: 510k；1KB: 339k；10KB: 138k；100KB: **28k（≈2.8 GB/s）** |
| 每 key 内存 | 1M keys（20B key + 100B value）增量约 **559 字节/key**（净数据 120B，约 4.7 倍） |
| `maxclients=10` | 同时开 20 连接：10 成功、**10 被拒绝**，行为正确 |
| `maxmemory=50MB` | 超限后 SET 返回 `-OOM ...`，GET 仍可用；但 RSS 实测 **252MB**（HeapAlloc 口径 + Go 不归还 OS） |

### 14.6 结论

1. **原始极限（~24 万 QPS）主要不是 OS 的问题，而是程序每条回复一次 syscall**；
2. 修复后达到 **43 万（SET）/ 65 万（GET）**，此时瓶颈是 Go 运行时的锁/通道/调度/GC；
3. 真正的 OS 层面极限（网络栈/内存带宽）在 100KB 大 value 时才显现（≈2.8 GB/s）；
4. 若要继续提升，优先级：减少解析层 channel → 无锁/分片字典 → 对象池 → 事件驱动网络层。

### 14.7 已知限制

- gnet 网络层在 `-race` 下会报 gnet 库自身的竞态（`Engine.Stop` vs 内部协程），与 Godis 代码无关；
- `maxmemory` 基于 `HeapAlloc`，RSS 可能远高于配置值；
- 压测客户端与服务端同机，会互相争抢 CPU，绝对数值仅供横向对比。

### 14.8 集群转发优化：连接池

原配置：

```go
var connectionPoolConfig = pool.Config{
    MaxIdle:   1,
    MaxActive: 16,
}
```

问题：

- `MaxActive=16`：并发转发超过 16 个就要**阻塞排队**等连接；
- `MaxIdle=1`：突发结束后大部分连接被销毁，下次重新建 TCP（churn）。

调整为 `MaxIdle=64 / MaxActive=256` 后（c=50，从 node1 打，P=32）：

| 操作 | 优化前 | 优化后 | 提升 |
|---|---|---|---|
| SET | 40,437 | **80,706** | +100% |
| GET | 48,120 | **100,643** | +109% |
| HSET | 43,315 | 95,467 | +120% |
| SADD | 49,814 | 108,749 | +118% |
| ZADD | 50,954 | 100,509 | +97% |
| LPUSH | 50,878 | 96,293 | +89% |

P=1 场景提升更明显：

| 操作 | 优化前 | 优化后 |
|---|---|---|
| SET | 12,290 | **44,518**（3.6x） |
| GET | 15,233 | **48,566**（3.2x） |

3 节点并行（各打自己，SET P=32）：

```
优化前合计 ≈ 43,170 QPS
优化后合计 ≈ 88,732 QPS   （2x）
```

仍然低于单机（20 万+），因为「服务端代理」模型下每条跨节点命令都多一次同步往返。
要进一步接近单机，需要客户端按 slot 直连（MOVED）或把转发批量化。





---

## 15. 客户端直连模式（MOVED 重定向）

默认模式是「服务端代理转发」：客户端连任意节点，节点内部转发到正确节点。
这种方式对客户端透明，但每条跨节点命令多一次同步往返，吞吐只有单机的 1/4~1/3。

为此增加了**可选**的客户端直连模式（类似 Redis Cluster 的 MOVED 行为）：

```ini
# 默认 no（保持代理模式）；yes 时返回 -MOVED 由客户端重定向
cluster-redirect yes
```

### 15.1 行为

| 场景 | 返回 |
|---|---|
| key 属于本节点 | 正常执行 |
| key 属于其它节点 | `-MOVED <slot> <目标地址>` |
| 多键命令、key 在同一 slot 但属其它节点 | `-MOVED <slot> <目标地址>` |
| 多键命令、key 跨多个 slot | `-CROSSSLOT Keys in request don't hash to the same slot` |
| 未开启直连 | 与之前一致：内部 `Relay` 转发 |

### 15.2 集群自省命令

| 命令 | 作用 |
|---|---|
| `CLUSTER KEYSLOT <key>` | 返回 key 所属 slot |
| `CLUSTER SLOTS` | 返回 slot 区间 → 节点（集群客户端用它建路由表） |
| `CLUSTER NODES` | 返回节点列表与负责的 slot 区间 |
| `CLUSTER INFO` | 返回集群状态 |

示例：

```bash
$ CLUSTER NODES
127.0.0.1:7401 ... myself,master ... connected 682-1023
127.0.0.1:7402 ... master ... connected 170-511
127.0.0.1:7403 ... master ... connected 0-169 512-681

$ SET a v
-MOVED 579 127.0.0.1:7403     # 客户端改连 7403 重试
$ MSET m1 v1 m2 v2
-CROSSSLOT Keys in request don't hash to the same slot
$ MSET {t}:a v1 {t}:b v2      # hashtag 让 key 同 slot
-MOVED 680 127.0.0.1:7403
```

### 15.3 实测（同机 3 节点，共享 20 核）

| 模式 | SET | GET |
|---|---|---|
| 代理转发（P=1, c=50） | 44,518 | 48,566 |
| **按 slot 直连（c=50）** | **70,704** | — |
| **按 slot 直连（c=150）** | **106,139** | **126,864** |

直连约比代理快 **1.6~2 倍**，并省掉一次服务端转发。

### 15.4 注意

- 直连模式要求客户端**支持 MOVED**（redis-cli -c、go-redis ClusterClient 等）；
  普通单机客户端会直接看到 `-MOVED` 错误，因此**默认关闭**。
- 仍然推荐用 hashtag 把相关 key 放到同一 slot：既避免 CROSSSLOT，也避免跨节点事务。
- slot 迁移窗口内，各节点元数据 apply 存在毫秒级差异，客户端可能短暂收到
  来回 `MOVED`；建议客户端 `MaxRedirects` 设为 5~10 并做有限重试。
- 迁移收尾阶段已实现 **ASK/ASKING**：源节点完成脏数据补传后进入 ASK 状态，
  客户端带 `ASKING` 到目标节点执行；目标节点在导入完成前返回 `TRYAGAIN`，
  客户端自动退避重试。
- 迁移期间 slot 归属仍以 Raft 中的当前 owner 为准，客户端可能收到一次 MOVED 后重试成功。

### 15.5 迁移与 ASK/ASKING

迁移分两阶段：

```
1) 源节点导出全量快照 -> 目标节点导入
2) 源节点加迁移屏障：阻塞在途命令 -> 补传脏数据 -> 标记 slot 为 ASKING
   -> 返回 -ASK 给直连客户端 -> 目标节点带 ASKING 执行
   -> Raft 切换路由 -> 源节点清理旧数据
```

关键点：

- 屏障使用 per-slot `routeMu`：命令执行持读锁，切换时持写锁，
  保证「补传完成后不会再有写落到源节点」；
- 目标节点只有收到完整数据（`importReady`）后才接受 ASKING 命令，
  否则返回 `TRYAGAIN`（go-redis 会自动退避重试）；
- 源节点在路由切换失败时**不删除数据**，避免丢数据；
- 只在 `cluster-redirect yes` 下启用；代理模式客户端不支持 ASK，保持原有行为。

e2e 用例 `TestClusterAskDuringMigration` 会在 3→4 节点扩容期间持续读写，
并断言迁移过程中确实产生了 ASK 且客户端零错误。

---

## 16. 数据可靠性（P0）

复制可靠性相关的能力（`WAIT`、`min-replicas-to-write`、ACK/offset 记账、
全量同步 Flush 死锁修复、故障演练）已单独整理在
[reliability.md](./reliability.md)。

要点：

- `min-replicas-to-write 1` 时，健康副本不足的节点会拒绝写命令（`NOREPLICAS`）；
- `WAIT n timeout` 可等待至少 n 个副本确认到当前 offset；
- 副本每秒 ACK 一次，`WAIT` 还会主动 `GETACK` 降低等待延迟；
- `master_repl_offset` 只反映“已产生”的复制流，`slaveN:offset` 才是“已确认”位置。

跨节点 TCC 事务的提交决定已经写入 Raft：协调者在 commit 阶段崩溃时，
leader 会继续把所有参与者提交完，避免“部分提交”；参与者重启后也能从
Raft 状态机里找回真实命令补做。详见 [reliability.md](./reliability.md) 第 4.5 节。

集群状态（raft leader、TCC pending、迁移任务、MOVED/CROSSSLOT、写屏障拒绝）
都可以通过 Prometheus 指标监控，见 [monitoring.md](./monitoring.md)。

---

## 17. 集群运维命令

新增了可观察、可干预的运维入口：

| 命令 | 作用 |
|---|---|
| `CLUSTER INFO` | slot 覆盖、节点数、迁移任务、TCC pending |
| `CLUSTER MIGRATIONS` | 当前迁移任务与进度 |
| `CLUSTER REBALANCE` | 立即触发一轮 rebalance |
| `CLUSTER DECOMMISSION <node>` | 迁移走该节点全部 slot，然后移出元数据/Raft |
| `CLUSTER FORGET <node>` | 移除没有 slot/副本的节点 |

安全规则：

- 所有写操作只在 Raft leader 执行，其它节点自动转发；
- `DECOMMISSION` 要求节点没有副本，slot 按每批 512 个迁移；
- `FORGET` 拒绝有 slot、有副本、当前节点、最后一个 voter；
- 迁移期间自动 rebalance 暂停（`godis_cluster_draining=1`）。

完整操作手册见 [cluster-ops.md](./cluster-ops.md)。
