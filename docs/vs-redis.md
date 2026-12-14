# Godis 与 Redis 的差异

> **结论先说**：Godis 不是 Redis 的 Go 移植，而是一个**受 Redis 协议与数据模型启发**的独立实现。
> 它对客户端**协议兼容**（RESP），但**行为语义不保证与 Redis 一致**，且功能是 Redis 的子集。
> 本文只列事实，方便判断「哪些能照搬 Redis 的经验、哪些不能」。
>
> **表述约定**：本项目其它文档/注释里出现的「Redis 默认」「与 Redis 一致/相同」「参照 Redis」，
> 一律理解为**参考或事实陈述**，不代表 Godis 的行为与 Redis 等同；
> 一切以 Godis 代码与本文差异表为准。

---

## 1. 定位差异

| | Godis | Redis |
|---|---|---|
| 是什么 | 用 Go 写的、可读性优先的教学/工程示例型 Redis 服务 | 生产级内存数据库 |
| 目标 | 把核心机制实现清楚（RDB/AOF、复制、集群、事务） | 功能完备、极致性能与稳定性 |
| 兼容性目标 | RESP 协议可连，命令为子集 | 事实标准 |

---

## 2. 架构与并发模型

| 维度 | Godis | Redis |
|---|---|---|
| 语言/运行时 | Go（goroutine + GC） | C（无 GC） |
| 命令执行 | **多协程并发执行**（每连接一个 goroutine） | **单线程执行命令**（6.0+ 可开 I/O 线程，执行仍是单线程） |
| 并发控制 | 分片字典（2^n 分片，每片 RWMutex）+ 键级锁 `lock.Locks` | 单线程，天然无需锁 |
| 网络层 | 可切换：std（协程）/ gnet（epoll 事件驱动） | 自带事件循环 |
| 多核利用 | 靠分片 + 多协程 | 主要靠单核（多实例/Cluster 扩展） |

---

## 3. 数据结构

| 维度 | Godis | Redis |
|---|---|---|
| 字典 | 分片 map + RWMutex（`datastruct/dict`） | 渐进式 rehash 的自研 dict |
| List | quicklist，**pageSize = 1024** | quicklist/listpack，页大小可配（默认 8KB） |
| SortedSet | 跳表 **maxLevel = 16** + 字典 | 跳表 **maxLevel = 32** + 字典 |
| Set | 并发字典 | intset / listpack / dict 自适应 |
| Vector Set | **Flat + HNSW 余弦检索**（`VADD/VSEARCH`，支持 META + FILTER） | Redis 8 Vector Set（HNSW/量化，语法不同） |
| Stream | **未实现命令**（仅 RDB 解析库能解析） | 支持 |
| Bitmap/GEO | 有 | 有 |
| 内存编码自适应 | 无（RDB 解析层支持 ziplist/listpack，但内存里统一用上述结构） | ziplist/listpack/intset 等按阈值切换 |

---

## 4. 事务语义（最容易踩坑）

| | Godis | Redis |
|---|---|---|
| MULTI/EXEC | 有 | 有 |
| WATCH | 基于 key 版本号 | 基于 key 修改标记 |
| 执行中某条命令失败 | **回滚已执行的命令**（undo log 逆序重放），返回 EXECABORT | **不回滚**，其余命令继续执行/已执行的保留 |
| 崩溃时 | undo 日志丢失，无法回滚 | 无回滚概念 |

> ⚠️ 所以「Godis 事务和 Redis 事务一样」是**错误假设**：Godis 提供的是更强的回滚语义，
> 但依赖内存 undo，崩溃时不保证。

---

## 5. 持久化

| 维度 | Godis | Redis |
|---|---|---|
| AOF | 自实现：`aofChan` 异步队列 + always/everysec/no | 类似机制 |
| **默认 `appendonly`** | 示例配置为 `no`；**但集群模式下会自动创建 persister（等价于开启 AOF）**，这是 Godis 自己的取舍 | `no` |
| AOF 重写 | 临时文件 `fsync → rename → fsync(dir)` | 同思路 |
| RDB | 生成/加载自实现，**解析依赖第三方库** `hdt3213/rdb` | 自研 |
| 混合持久化 | 有开关 `aof-use-rdb-preamble` | 有 |
| 崩溃恢复 | AOF 重放 / RDB 加载 | 同 |

---

## 6. 复制与高可用

| 维度 | Godis | Redis |
|---|---|---|
| 复制协议 | 自定义的 PSYNC 子集（replId + offset + backlog，**backlog 上限 10MB**） | PSYNC2，backlog 可配 |
| 同步方式 | 异步，主节点不等 ACK | 异步（可 WAIT 等待） |
| `WAIT` 命令 | **无** | 有 |
| 故障转移 | 集群 `replicaManager`：心跳超时 10s → **按 repl_offset 选最新副本** → Raft 切路由 | Sentinel / Cluster 选主 |
| 防脑裂 | `cluster-fencing-timeout` 写屏障（可选） | 依赖 quorum/epoch |
| 从节点只读 | 有（READONLY） | 有 |

---

## 7. 集群

| 维度 | Godis | Redis Cluster |
|---|---|---|
| slot 数 | **16384** | **16384** |
| slot 计算 | **CRC16 % 16384**，支持 `{hashtag}` | CRC16 % 16384 |
| 元数据一致性 | **Raft**（slot/节点/主从/迁移事件） | Gossip |
| 客户端模型 | 默认服务端代理；`cluster-redirect yes` 时支持 MOVED 直连 | 客户端按 `MOVED/ASK` 重定向 |
| 跨 slot 多 key | **TCC 分布式事务**（mset/del/rename） | 多数要求同 slot，否则报错 |
| 在线迁移 | dirtyKeys 记录 + 收尾加锁补传 | 有 |
| 跨节点 Pub/Sub | **未实现**（PUBLISH 只在本节点生效） | 有（cluster bus 广播） |

---

## 8. 资源与运维

| 维度 | Godis | Redis |
|---|---|---|
| `maxclients` | 生效（accept 时拒绝） | 生效 |
| `maxmemory` | 基于 `runtime.MemStats.HeapAlloc`，**偏保守**，RSS 可能远高于阈值 | 基于分配器精确统计 |
| 淘汰策略 | **仅 noeviction**（超限拒绝写） | 8 种（LRU/LFU/random/ttl…） |
| ACL | **无**（仅全局 `requirepass`） | 6.0+ 有 |
| TLS | **无** | 6.0+ 有 |
| Lua / EVAL | **无** | 有 |
| Redis Modules | **无** | 有 |
| 慢日志 | 有 | 有 |
| 监控指标 | INFO + 可选 pprof（`PPROF=1`） | INFO + 丰富指标/Prometheus 生态 |
| 命令数 | 约 110+（含集群内部辅助命令） | 200+ |

---

## 9. 对使用者的实际含义

1. **客户端能连 ≠ 行为一致**：RESP 兼容只保证帧格式，不保证语义、错误码、边界行为。
2. **不要用 Redis 的测试用例直接验 Godis**：事务回滚、过期、集群重定向、淘汰策略都会不同。
3. **迁移/替换需逐条对齐**：至少核对：事务、TTL、复制、集群路由、maxmemory、错误码。
4. **压测数值不可直接对比**：Godis 多线程、Redis 单线程，且部署形态不同（见
   `docs/cluster-design.md` 第 14 节）。

---

## 10. 什么情况下可以把它当 Redis 用

| 场景 | 是否合适 |
|---|---|
| 单机、命令子集、可容忍异步复制丢尾部 | ✅ 基本可用 |
| 需要 Lua、Stream、ACL、TLS | ❌ 不支持 |
| 需要 Redis Cluster 客户端（MOVED） | ❌ 协议模型不同 |
| 需要强一致、零丢失 | ❌ 见一致性矩阵 |
| 学习/二次开发/内网工具 | ✅ 推荐 |

> 更细的上线门槛与差距清单见 `docs/production-readiness.md`；
> AI/向量方向见 `docs/ai-direction.md`。

---

## 附：本文结论来源

| 结论 | 代码位置 |
|---|---|
| 无 Lua / Stream / ACL / TLS | 全仓搜索无相关实现 |
| MOVED/ASK 已支持（ASKING 一次性标记） | `cluster/core/{redirect,asking}.go`、`cluster/commands/cluster_cmd.go` |
| 事务回滚 | `database/transaction.go` `undoCmdLines` |
| slot = 16384（CRC16） | `lib/utils/slot.go`、`cluster/core/utils.go` `SlotCount` |
| 跳表 maxLevel = 16 | `datastruct/sortedset/skiplist.go` |
| quicklist pageSize = 1024 | `datastruct/list/quicklist.go` |
| maxmemory 用 HeapAlloc | `database/memory.go` |
| backlog 上限 10MB | `database/replication_master.go` `maxBacklogSize` |

---

## 11. 本机实测吞吐（2026-12）

同一台 20 核机器、`--network host`、无 AOF、value 100B：

| 操作 | Godis P=1 | Redis P=1 | Godis P=32 | Redis P=32 |
|---|---:|---:|---:|---:|
| SET | 187,583 | 66,966 | 553,142 | 565,361 |
| GET | 249,774 | 70,036 | 1,490,751 | 669,993 |
| HSET | 235,111 | 97,931 | 1,259,429 | 566,505 |
| SADD | 212,282 | 67,274 | 1,477,506 | 692,928 |
| ZADD | 213,632 | 73,024 | 897,188 | 651,206 |
| VSEARCH | 54,767 | n/a（Redis 7） | 61,650 | n/a |

解读：

- **Godis 的优势是多核吞吐**：P=1 约为 Redis 的 2–4 倍，P=32 多数类型仍有
  1.5–3 倍；`SET` 持平，说明写路径的锁/分配开销已经接近单线程 Redis 的上限。
- **Redis 的优势是尾延迟与成熟度**：部分写命令 P32 p99 更稳（ZADD ~15ms vs
  Godis ~27ms），且功能/生态/工具链完整。
- 数字受 Docker、CPU 降频、客户端实现影响，只用于同机相对比较；
  详细方法与 Bug 清单见 `docs/datatype-stress.md`。
