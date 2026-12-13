# 压测指南（单机 / 集群 / 多机）

> 目标：用可复现的方式测出 godis 的**单机基线**、**集群代理模式**与
> **按 slot 直连模式**的差距，并给出多机扩展性的正确测法。

压测工具在 `cmd/godis-bench`，零外部依赖，支持 pipeline 与集群感知路由。

---

## 1. 快速开始

```bash
# 构建
go build -o bin/godis-bench ./cmd/godis-bench

# 单机 / 代理模式
bin/godis-bench -addr 127.0.0.1:7399 -mode proxy -op set -c 50 -P 32 -n 200000

# 集群按 slot 直连（需要 cluster-redirect yes 或至少支持 CLUSTER NODES）
bin/godis-bench -addr 127.0.0.1:7401 -mode cluster -op get -c 200 -P 64 -n 1000000

# 或使用包装脚本
MODE=cluster OPS="set get mset mget" C=200 P=64 N=1000000 ./scripts/bench-cluster.sh
```

### 参数含义

| 参数 | 含义 | 建议 |
|---|---|---|
| `-c` | 并发连接数 | 加压最直接；先 50 → 200 → 500 |
| `-P` | pipeline 深度（一次写 N 条再统一读） | 测吞吐上限；1 测交互延迟 |
| `-n` | 总命令数 | 越大越稳定，CI 用 20 万，长稳压 100 万+ |
| `-keys` | key 空间 | 太小时锁/TCC 冲突会放大 |
| `-size` | value 字节数 | 100B 测 CPU/系统调用，10KB+ 测带宽 |
| `-mset-keys` | mset/mget 每条命令的 key 数 | 跨 slot 时建议 3~10 |
| `-mode` | `proxy` 单入口 / `cluster` 按 slot 直连 | 对比两种部署形态 |

输出示例：

```
set  mode=cluster c=100  P=32  n=200000   qps=242158  p50=6.07ms  p99=34.39ms err=0 moved=0
routes: 127.0.0.1:7401=67900 127.0.0.1:7402=66100 127.0.0.1:7403=66000
```

- `routes` 显示实际打到各节点的命令数，直连模式下应基本均衡；
- `moved` 统计服务端返回 `MOVED` 的次数，直连模式正常应为 0；
- `err_sample` 会打印第一条错误文本（如 TCC 的 `commit pending`）。

---

## 2. 单机基线（20 核同机，c=50，P=32）

| 操作 | QPS | p99 |
|---|---|---|
| ping | 671,873 | 0.32ms |
| set | 369,568 | 0.43ms |
| get | 483,846 | 0.41ms |
| incr | 500,048 | 0.39ms |
| hset / hget | 456,639 / 517,373 | ~0.45ms |
| sadd / sismember | 446,035 / 499,504 | ~0.41ms |
| zadd / zscore | 455,231 / 564,937 | ~0.39ms |
| lpush / rpush | 419,179 / 443,708 | ~0.5ms |
| mset / mget | 282,534 / 358,818 | ~0.6ms |
| del | 513,973 | 0.31ms |

> 数字随机器/内核/Go 版本波动，关注量级与相对关系即可。

---

## 3. 集群：代理 vs 直连

同一台机器起 3 个节点（共享 20 核）时：

| 模式 | SET | GET |
|---|---|---|
| 代理（`-mode proxy`，c=50） | ~99,000 | ~114,000 |
| 直连（`-mode cluster`，c=100） | ~242,000 | ~304,000 |

直连优势来自少一次服务端转发（少两次 syscall + 一次序列化）。
**生产追求扩展性时建议：`cluster-redirect yes` + 支持 MOVED 的客户端。**

> 兼容性：服务端已使用 Redis 标准的 `CRC16 % 16384` slot 计算，
> 官方 `go-redis ClusterClient` 可以直接使用（MOVED、pipeline、hashtag 均已验证）。
> 端到端用例见 `tests/e2e/`，运行 `./scripts/e2e.sh`。

### 跨 slot 多键

`mset/mget` 跨 slot 时走 TCC，每次事务需要一次 Raft 共识：

| 操作 | 代理模式 | 说明 |
|---|---|---|
| mset（5 keys，c=50 P=8） | ~4,000 | p99 可达 70ms，偶发 `commit pending` |
| mget（5 keys，c=50 P=8） | ~10,000 | 只读，仍要加锁协调 |

建议：

- 生产尽量用 `{hashtag}` 把 key 放同一 slot，走单节点快路径；
- 跨 slot 事务在高并发下可能出现 `commit pending, will be retried`：
  决定已写入 Raft，服务端会最终提交，客户端重试是幂等的；
- 压测时把 `-keys` 调大，避免 key 冲突把 TCC 锁竞争放大。

---

## 4. 多机压测（正确测扩展性）

单机跑 3 个节点只能测「资源竞争」，不能测线性扩展。正确做法：

### 4.1 部署

- 每台服务器 1 个节点（3 主或 3 主 3 从），千兆/万兆网络；
- `cluster-redirect yes`（直连模式）；
- 关闭不必要的干扰：不要在压测机上跑服务端，压测客户端单独用一台/多台机器；
- 确认机器间时钟大致同步（看日志时间时有用）。

### 4.2 单客户端

```bash
go build -o bin/godis-bench ./cmd/godis-bench

bin/godis-bench -addr 10.0.0.11:7401 -mode cluster \
  -op set -c 200 -P 64 -n 1000000
```

先只跑一个客户端，观察：

- 客户端 CPU / 网卡是否打满（`top`、`sar -n DEV 1`）；
- 服务端每节点 CPU；
- `p99` 是否随 `-c` 增大而恶化（若有，先降 `-c` 找拐点）。

### 4.3 多客户端并行

在 N 台客户端机器上同时执行同一命令（`SEED` 指向任意节点），
总吞吐 = 各客户端 QPS 之和：

```bash
# 客户端 A/B/C 同时执行
bin/godis-bench -addr 10.0.0.11:7401 -mode cluster \
  -op set -c 100 -P 64 -n 500000
```

汇总示例：

| 客户端 | SET QPS |
|---|---|
| A | 180,000 |
| B | 175,000 |
| C | 178,000 |
| **合计** | **533,000** |

判断扩展性：

- 3 节点总吞吐 ≈ 单机 × 3（允许 70%~85% 的效率）；
- 若远低于该比例，检查：网络带宽、TCC/跨 slot 比例、热点 key、客户端瓶颈。

### 4.4 长稳压测

```bash
# 100 万条，观察 p99 / 错误率 / 内存
bin/godis-bench -addr 10.0.0.11:7401 -mode cluster \
  -op set -c 200 -P 64 -n 1000000
```

同时抓取 Prometheus 指标（`godis_command_duration_seconds`、`tcc_pending`、
`replication_max_lag_seconds`）观察是否劣化。

---

## 5. 结果解读与常见坑

1. **P=1 vs P=32**
   - P=1 接近单条请求真实延迟；
   - P=32 把 syscall 摊薄，测服务端吞吐上限；
   - P 很大时 p99 会因批内排队而失真，报告时注明 P。
2. **客户端先成为瓶颈**：先看客户端 CPU；占满就加客户端机器。
3. **不要把 3 节点和压测客户端挤在同一台机器**，否则 CPU 竞争会让扩展性结论失真。
4. **key 空间太小**：TCC 锁冲突、热点 key、单节点倾斜都会被放大。
5. **直连模式需要路由**：`CLUSTER NODES` 解析失败会回退到 seed，看输出 `warn`。
6. **proxy 模式是单入口**：吞吐上限接近单节点，不是集群扩展性指标。

---

## 6. 工具实现要点（便于扩展）

| 文件 | 说明 |
|---|---|
| `cmd/godis-bench/main.go` | RESP 编解码、slot 路由、pipeline、MOVED 重试、延迟统计 |
| `scripts/bench-cluster.sh` | 常用参数封装 |

扩展新命令：在 `buildArgs` 里增加 case 即可；多 key 命令默认按第一个 key 路由。

---

## 7. 最新基线（2026-12，单机 20 vCPU / 30GB，3 节点同机）

> 说明：3 个节点共享同一台 20 核机器，**不代表真实多机线性扩展**，
> 只用于比较「代理 vs 直连」的代码路径差异。value=100B，c=200，P=64。
> P=64 的 p99 包含批内排队，真实交互延迟请看 P=1。

### 7.1 单机（无 AOF）

> 2026-12 关键优化：std 服务器改用 **同步 parser.ParseNext**（去除解析 goroutine/channel），
> 并在输入缓冲区耗尽时统一 Flush。此前 GET 的 syscall 占 CPU 49%。

| 操作 | QPS | 操作 | QPS |
|---|---:|---|---:|
| ping | 4,533,530 | lpush / lpop | 836,101 / 1,948,576 |
| set | **683,327** | rpush / rpop | 1,210,746 / 2,272,158 |
| get | **1,993,435** | del | 2,387,214 |
| incr | 1,750,592 | mset / mget | 452,172 / 876,354 |
| hset / hget | 1,342,909 / 1,797,794 | zadd / zscore | 1,068,833 / 1,991,957 |
| sadd / sismember | 1,459,780 / 1,564,936 | 1KB set / get | 416,224 / 978,663 |

P=1：set 197,242、get 279,551（p50 <1ms，p99 ~3~4ms）。

### 7.2 单机（AOF everysec）

> AOF 批量写 + 同步解析后，AOF 与无 AOF 的写性能基本持平。

| 操作 | QPS |
|---|---:|
| set | **631,643** |
| get | 1,872,517 |
| 1KB set / get | 406,666 / 1,021,622 |

### 7.3 集群代理模式（3 主，AOF）

| 操作 | QPS |
|---|---:|
| set | **136,408** |
| get | **160,711** |
| hset / hget | 151,294 / 165,704 |
| mset（跨 slot TCC） | **15,880** |
| mget（跨 slot TCC） | **19,156** |

代理模式约为单机的 1/5，主要成本是多一次服务端转发。

### 7.4 集群直连模式（3 主，AOF，`cluster-redirect yes`）

| 操作 | QPS |
|---|---:|
| set | **581,774** |
| get | **942,082** |
| hset / hget | 645,876 / 848,710 |
| P=1 set / get | 172,756 / 165,469 |

- 流量均匀分布到 3 个节点；
- 跨 slot MSET 返回 `CROSSSLOT`（与 Redis 一致）；
- 直连约为代理的 **4.3x（SET）/ 5.9x（GET）**。

### 7.5 3 主 3 从（直连，稳定后）

| 操作 | QPS |
|---|---:|
| set | **473,130** |
| get | **882,820** |
| hset | 447,842 |
| hget | 653,840 |

说明：

- 必须在 **rebalance 完全结束**（每个 master 都有 slot、`cluster_migrating_tasks=0`、
  `CLUSTER NODES` 连续稳定）后再开始压测；
- 3 个副本共享同一台 20 核机器，仍能达到 3 主直连的约 80%；
- 对比优化前：3 主 3 从 SET ~19 万 → **47 万**，GET ~27 万 → **88 万**。

### 7.6 关键优化前后对比

| 场景 | 优化前 | 优化后 |
|---|---:|---:|
| 单机 SET | 390,280 | **683,327** |
| 单机 GET | 518,640 | **1,993,435** |
| 单机 AOF SET | 384,671 | **631,643** |
| 3 主直连 SET | 285,203 | **581,774** |
| 3 主直连 GET | 376,381 | **942,082** |
| 3 主代理 SET | 76,738 | **136,408** |
| 3 主 3 从直连 SET | ~238,000 | **473,130** |
| 跨 slot mset | 9,569 | **15,880** |

### 7.7 gnet 网络层（修复 pipeline 后）

`use-gnet yes` 使用同一份存储引擎，只替换网络层。修复前 `OnTraffic` 每次只解析
**一条**命令，pipeline / 多命令同包时会留下未消费字节，且没有新事件触发，表现为
「只回一条、其余读超时」。修复后同机对比（单机、无 AOF、20 vCPU）：

| 场景 | std（协程） | gnet（epoll） |
|---|---:|---:|
| SET P=1 c=100 | 298,039 | 299,223 |
| GET P=1 c=100 | 378,520 | 400,333 |
| GET P=32 c=200 | 2,472,568 | 2,331,790 |
| GET P=64 c=200 | 2,659,324 | 2,645,778 |

结论：

- 修复后 gnet 与 std **基本持平**（P=32 略低约 6%，P=64 持平），p99 反而更稳；
- gnet 不再有「pipeline 卡死」的正确性问题，可安全用于压测/连接数敏感场景；
- **默认仍推荐 std**：代码更简单、无第三方事件循环的 `-race` 噪音，且性能没有代差；
- 之前 gnet P=32 出现的 `qps=625 / i/o timeout` 正是旧实现单条解析导致的假死，
  不是 gnet 框架本身的问题。
