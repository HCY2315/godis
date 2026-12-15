# Godis 生产就绪度评估

> 结论先说：**可以作为「内部工具 / 缓存旁路 / 教学与自研替代」上线，但还不适合直接替换
> 核心交易链路上的 Redis**。差距不在 QPS，而在协议完备度、运维面、极端故障下的确定性。
> 本文把差距拆成可执行清单，避免「跑分高 = 能上生产」的误判。

---

## 1. 已达标的项

| 维度 | 现状 | 证据 |
|---|---|---|
| 协议 | RESP2 兼容，go-redis 可直连 | `tests/e2e` |
| 单机性能 | 单机 GET ~2.5M QPS（P=32，同机） | `docs/benchmark.md` |
| 多核扩展 | 分片字典 + 键级锁，非单线程 | `datastruct/dict`、`lib/lock` |
| 持久化 | AOF（always/everysec/no）+ RDB + 混合持久化 | `aof/`、`database/persister.go` |
| 崩溃恢复 | AOF 重放、RDB 加载、临时文件原子 rename | 崩溃演练 |
| 复制 | 全量 + 增量（backlog 10MB）、`WAIT` | `cluster/replication` |
| 集群 | 3 主 3 从、Raft 元数据、slot 迁移、MOVED/ASK | `docs/cluster-ops.md` |
| 跨 slot 原子 | TCC + Raft 决策日志，失败可恢复 | `docs/reliability.md` |
| 内存保护 | `maxmemory` + noeviction/LRU/random/TTL，支持 `1280mb` 单位 | `docs/maxmemory.md` |
| AOF 运维 | 自动重写阈值、base-size 指标、重写并发保护 | `docs/monitoring.md` |
| 可观测 | Prometheus 指标、慢日志、Grafana 面板 | `docs/monitoring.md` |
| 工程质量 | CI（build/vet/race/test/e2e/混沌）、真实客户端 e2e | `scripts/ci.sh` |
| 网络层 | std / gnet 双实现，pipeline 已修复 | `docs/internals.md` §2.2 |

---

## 2. 与 Redis 的关键差距

### 2.1 功能面（会直接卡住迁移）

| 能力 | Redis | Godis | 影响 |
|---|---|---|---|
| Lua / EVAL | 有 | **无** | 依赖脚本的业务无法迁移 |
| Streams（XADD/XREAD） | 有 | **无** | 消息队列类用法不可用 |
| RESP3 / 客户端缓存 | 有 | **无** | 新客户端高级特性不可用 |
| ACL 用户权限 | 有 | **无** | 多租户、最小权限无法落地 |
| TLS | 有 | **无** | 公网/跨机房必须加代理或 stunnel |
| Modules / Vector | 有 | 自研 Vector Set（Flat + HNSW），语法与 Redis 不同 | AI 检索可用，但客户端需适配（见 `docs/ai-direction.md`） |
| 命令覆盖 | 200+ | 常用子集 | 冷门命令需逐个确认 |
| 主从协议 | PSYNC2 | PSYNC 子集 | 不能与原生 Redis 混部 |

### 2.2 运行面（出事时最致命）

| 维度 | 风险 | 建议 |
|---|---|---|
| Go GC | 大 value / 高写入时停顿与内存放大 | 上线前做 24h 长稳 + `GOGC`/`GOMEMLIMIT` 调参 |
| 内存碎片 | 无 jemalloc，长期运行 RSS 上涨 | 监控 `go_memstats_*`，定期滚动重启 |
| 故障转移 | Raft 选主依赖时钟/网络，单机多进程演练不代表跨机 | 必须做跨机断电、网络分区演练 |
| 脑裂 | 客户端直连旧主可能写入 | 确认 `min-replicas-to-write` 与代理层路由 |
| 慢查询 | 大 key 删除/迁移会阻塞 event-loop | 上线前扫描大 key，限制单 value 大小 |
| 升级 | 无官方滚动升级流程 | 先副本、再主节点，配合 `CLUSTER DECOMMISSION` |
| 备份 | 无自动备份/恢复演练 | 定期 RDB 备份 + 恢复演练 |

### 2.3 性能认知

- 本机 2.5M QPS 是 **pipeline + 多核 + 无 AOF** 的上限，不代表线上单请求延迟；
- P=1 时约 30–40 万 QPS，与 Redis 单线程同量级，但 p99 受 Go GC 影响更大；
- 集群代理模式已通过原始字节转发优化到与直连基本持平（P=32 约 1.3M QPS）；
  跨 slot 多键仍建议使用 `{hashtag}` 减少 TCC 开销；
- AOF `everysec` 会明显压低写入上限，生产要按业务选择 `always` / `everysec`。

---

## 3. 上线门槛（Go / No-Go）

满足以下条件才建议承载**非核心**在线流量：

- [ ] 24h 长稳：无 RSS 持续上涨、无 goroutine 泄漏、p99 无毛刺放大；
- [ ] 跨机 3 主 3 从：断网、杀主、磁盘满、时钟漂移四类演练通过；
- [ ] 全量命令回归：业务用到的命令逐条比对 Redis 语义（尤其 TTL、事务、过期）；
- [ ] 大 key / 热 key 扫描完成，单 value 与集合大小有上限；
- [ ] 监控告警接入：连接数、内存、AOF 延迟、复制延迟、迁移任务数、Raft leader；
- [ ] 备份恢复演练：从 RDB/AOF 在空集群恢复并校验数据；
- [ ] 回滚方案：保留 Redis 双写或可快速切回。

**核心交易链路**还需要：Lua/TLS/ACL 中至少补齐业务强依赖项，并完成跨机房容灾演练。

---

## 4. 建议的补齐顺序

1. **P0 稳定性**：长稳、跨机故障演练、内存上限与 GC 调参、大 key 治理；
2. **P1 运维**：TLS、ACL、慢日志聚合、自动备份、滚动升级脚本；
3. **P2 兼容**：Lua（可用 gopher-lua）、RESP3、更多命令；
4. **P3 差异化**：向量检索已落地（Flat + HNSW），下一步 MCP / 语义缓存 / 运维 Copilot。

> 一句话：Godis 现在更像「可控、可改、性能足够」的自研缓存底座，
> 而不是「Redis 的等价替代品」。把它放在能接受最终一致与人工兜底的位置，才是安全的用法。
