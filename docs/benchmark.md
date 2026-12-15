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

### 7.3 集群代理模式（3 主，AOF，历史数据）

> 以下数字是「原始字节转发」优化前的历史基线；最新数据见 §7.11。

| 操作 | QPS |
|---|---:|
| set | **136,408** |
| get | **160,711** |
| hset / hget | 151,294 / 165,704 |
| mset（跨 slot TCC） | **15,880** |
| mget（跨 slot TCC） | **19,156** |

当时代理模式约为单机的 1/5，主要成本是 Relay 的解析/重编码与 client 协程通道；
§7.11 的原始字节转发已经把这部分开销基本消除。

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
| 3 主代理 SET（历史） | 76,738 | **136,408**（原始字节转发前） |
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
| GET P=32 c=200 | 2,472,568 | ~2.55M–2.80M |
| GET P=64 c=200 | 2,659,324 | ~2.32M–2.92M |

> P=32/64 的绝对值受客户端与调度噪声影响较大，多轮结果在 ±15% 波动，应看量级而非单次数字。

结论：

- 修复后 gnet 与 std **基本持平**（差异在噪声范围内），p99 反而更稳；
- gnet 不再有「pipeline 卡死」的正确性问题，可安全用于压测/连接数敏感场景；
- **默认仍推荐 std**：代码更简单、无第三方事件循环的 `-race` 噪音，且性能没有代差；
- 之前 gnet P=32 出现的 `qps=625 / i/o timeout` 正是旧实现单条解析导致的假死，
  不是 gnet 框架本身的问题。

### 7.8 向量检索（Flat + HNSW）

`datastruct/vectorset` 的策略：元素数 < 2000 用 Flat（并行精确），≥ 2000 用 HNSW。
HNSW 参数：M=16、Mmax0=32、efConstruction=32、efSearch=96（可通过 `VSEARCH ... EF n` 覆盖）。

纯检索微基准（Top-10，i7-12700H，单机，点积 4 路展开）：

| 规模 | Flat | HNSW（ef=96） | 生产路径 |
|---|---:|---:|---|
| 1 万 × 128 维 | ~0.40 ms | ~0.80 ms | HNSW |
| 1 万 × 768 维 | ~1.5 ms | ~2.6 ms | HNSW |
| 5 万 × 128 维 | ~1.5 ms | ~0.83 ms | HNSW |
| 5 万 × 768 维 | ~8.8–10.2 ms | ~3.4–4.1 ms | HNSW |
| 10 万 × 128 维 | ~4.8 ms | ~1.5 ms | HNSW |
| 10 万 × 768 维 | ~15.5–19.7 ms | ~2.2–4.1 ms | HNSW |

说明：

- Flat 用最多 16 个 worker 并行；HNSW 单次查询是单线程的，因此**单条查询**
  在 1 万以内 Flat 略快；
- 但 Flat 的高并发会超卖 CPU：实测 5000 × 128 维、50 并发，Flat ≈8k QPS，
  HNSW ≈75k QPS，所以生产阈值取 2000；
- 随机数据 `recall@10 = 0.996`（3000 × 48 维）、`0.980`（2500 × 128 维）；
- 10 万 × 768 维 Top-10 单次查询约 2–4 ms，满足 P1 目标（<10 ms）；
- 笔记本长时间压测会降频，5 万/10 万的绝对值有 ±30% 波动，趋势与量级稳定；
- 点积用 float32 + 4 个累加器，768 维误差约 1e-5，只影响排序、不影响 top-k；
- HNSW 构图是增量摊薄的，768 维单条插入约 1–3 ms，批量导入建议按 hashtag 分片；
- 以上不含网络往返与 RESP 解析，端到端延迟需再加 ~0.1–0.3ms。

端到端补充（单连接、含 RESP 编解码与本地 RTT，10k 元素，Top-10）：

| 规模 | p50 | p99 | 导入耗时 | 生产路径 |
|---|---:|---:|---:|---|
| 1 万 × 128 维 | 0.76 ms | 1.38 ms | 3.58 s | HNSW |
| 1 万 × 768 维 | 2.23 ms | 4.40 ms | 16.18 s | HNSW |
| 5 万 × 128 维 | 1.64 ms | 3.34 ms | 28.29 s | HNSW |

说明：

- 端到端包含 Python 客户端格式化查询向量、RESP 编解码、命令执行与网络往返，
  因此比纯检索微基准高（服务端内部延迟以第 7.8 节上半部分为准）；
- 导入使用 `VADDM` 批量写（每批 100 条），HNSW 构图会随元素增加而变慢，
  768 维 1 万条约 13 秒，符合「单条约 1–3ms」的预期；
- 1 万条已超过 2000 阈值，端到端走 HNSW；5 万条端到端 p99 仍只有 3.3 ms。

### 7.9 各数据类型 QPS 与 Redis 对比

完整的方法、Bug 清单与 Godis vs Redis 7.4.12 的同机 QPS 见
[`docs/datatype-stress.md`](./datatype-stress.md)。摘要：

| 操作 | Godis P=1 | Redis P=1 | Godis P=32 | Redis P=32 |
|---|---:|---:|---:|---:|
| SET | 254,259 | 66,966 | 2,304,464 | 565,361 |
| GET | 333,757 | 70,036 | 3,223,099 | 669,993 |
| HSET | 249,259 | 97,931 | 2,043,705 | 566,505 |
| ZADD | 297,083 | 73,024 | 1,928,946 | 651,206 |
| VSEARCH | 90,475 | n/a | 94,711 | n/a |

压力测试还发现并修复了 7 个类型边界 bug（LTRIM/SPOP/ZREM 等空 key 泄漏、
HINCRBY 返回类型、SPOP 无 count 返回类型、ZREMRANGEBYLEX 不写 AOF），
详见该文档。


### 7.10 命令热路径优化

针对 P32 写路径的分配与锁开销，做了 5 处优化（单 key 锁快路径、零分配命令查找、
AOF 关闭时跳过命令构造、Persist 快路径、单 key 版本号）。单命令基准：

| 命令 | 优化前 | 优化后 | 提升 |
|---|---:|---:|---:|
| SET | 1543 ns / 16 allocs | **349 ns / 4 allocs** | 4.4× |
| GET | 638 ns / 14 allocs | **125.8 ns / 1 alloc** | 5.1× |
| HSET | 876 ns / 15 allocs | **364 ns / 4 allocs** | 2.4× |
| ZADD | 1128 ns / 17 allocs | **384 ns / 3 allocs** | 2.9× |
| LPOP（空 key） | 701 ns / 11 allocs | **253 ns / 2 allocs** | 2.8× |

端到端 P=32：SET 553k → **2.30M**、GET 1.49M → **3.22M**、HSET 1.26M → **2.04M**、
ZADD 897k → **1.93M**、VSEARCH 62k → **95k**。

ZADD 额外优化：跳表 insert/remove 用栈数组、节点层改 `[]Level` 值切片、
dict 与 skiplist 共享同一个内嵌 `Element`、单成员快路径；分配 96B/6 次 → **32B/3 次**。


### 7.11 代理模式：原始字节转发

优化前 Relay 走 `redis/client`：请求入 channel、独立写协程、回复解析成 protocol 对象，
外层再编码一次。现在代理模式改用池化的 raw 连接：

- 直接把对端完整 RESP 回复字节返回给客户端，不做语义解析；
- 每条连接一次只服务一个请求，出错立即关闭，归还时由池丢弃；
- 控制类命令（Raft/迁移/复制）仍走类型化 client；
- 配置 `cluster-disable-raw-relay yes` 可回退。

3 主、`cluster-redirect no`、AOF 开启、同机：

| 场景 | 优化前 | 优化后 |
|---|---:|---:|
| 代理 SET P=1 | 141,081（类型化 client） | **254,692** |
| 代理 SET P=32 | 345,703（类型化 client） | **1,325,481** |
| 直连 SET P=32 | — | 1,279,620–1,328,302 |

结论：代理模式 P=32 提升 **约 3.8 倍**，已经与直连模式基本持平；
P=1 也与单机 SET（约 254k）持平，转发层不再是瓶颈。


### 7.12 AOF 写路径分配优化

AOF 开启后，每条写命令除了数据写入，还要构造 AOF 命令、入队、编码、批量落盘。
本轮把命令侧分配降到与「无 AOF」相同：

| 指标 | 优化前 | 优化后 | 无 AOF |
|---|---:|---:|---:|
| SET 单命令 | 559 ns / 224B / 7 allocs | **524 ns / 80B / 5 allocs** | 340 ns / 80B / 4 allocs |

做法：

- `aofChan` 从 `chan *payload` 改成 `chan payload`，去掉每条命令的 payload 分配；
- AOF 命令名缓存为只读 `[]byte`；
- `CmdLine` 头部数组池化，persister 在写盘 + 复制 listener 回调后归还。

结论：

- 命令侧分配已不再是 AOF 的瓶颈；
- AOF P=32 仍在约 **1.28–1.35M QPS**，瓶颈转为单一写盘协程、编码与 syscall；
- 下一步若继续提升，需要「命令协程预编码 + 写协程只拼接/写盘」或并行 AOF 分段。


### 7.13 读路径 []byte 化

GET/HGET/SISMEMBER/ZSCORE/LRANGE 的 key/field 原来都会做 `string(args[i])`，
每条读命令多 1–2 次分配。现在改为：

- 读锁直接按 `[]byte` 计算 FNV 分片（`LockKeyBytes`），不再构造 key string；
- 数据表/过期表新增 `GetWithLockBytes`，`map[string(key)]` 查询由编译器免分配；
- 各类型提供 `GetBytes/HasBytes`，GET 使用 `GetEntityBytes/isExpiredBytes`；
- 只有真正过期需要删除时才构造一次 string。

单命令基准：

| 命令 | 优化前 | 优化后 |
|---|---:|---:|
| GET | 190.6 ns / 56B / 3 allocs | **125.8 ns / 24B / 1 alloc** |
| HGET | — | **140.9 ns / 24B / 1 alloc** |
| SISMEMBER | — | **129.4 ns / 0B / 0 alloc** |
| ZSCORE | — | **215.1 ns / 32B / 2 allocs** |
| LRANGE | — | **224.8 ns / 88B / 4 allocs** |

端到端（P=32）：GET 2.78M → **3.22M**、HGET 2.33M → **2.74M**、
ZSCORE 2.44M → **2.49M**、LRANGE 0.89M → **1.19M**。


### 7.14 k3s 单节点（AOF + PVC）

镜像 `godis:local`，Namespace `godis`，AOF everysec，PVC local-path，
压测客户端在宿主直连 Pod IP。

CPU limit 的影响：

| 配置 | SET P=32 | GET P=32 |
|---|---:|---:|
| limit 2 CPU | 377k | 698k |
| limit 8 CPU | **1.16M** | **2.15M** |

limit=8 时 P=1：SET 293k、GET 251k、HSET 231k、ZADD 277k。
服务端命令直方图 p99 ≈ 0.38 ms；客户端 p99 的 15–28 ms 主要是 NodePort 与
pipeline 排队。

部署与监控接入见 `deploy/k3s/README.md`。


### 7.15 k3s 单节点第二轮重压测

| 场景 | 结果 |
|---|---|
| SET c=200 P=64 | 1.08M QPS |
| GET c=200 P=64 | 2.18M QPS |
| 4KB SET / GET | 502k / 434k |
| 200k key SET / GET | 1.05M / 1.86M |
| 20k × 128 VSEARCH P=1 | 88k QPS，p50 0.30ms |
| AOF rewrite | 644MB → 32MB |
| 重启恢复 | 285,002 → 285,002 keys |
| 服务端 p99 | ≈0.5ms |

补充结论：

- `c=400, P=64` 时客户端/宿主调度成为瓶颈，QPS 反而低于 200 连接；
- 容器 CPU limit 从 2 提到 8 是吞吐提升的主要原因；
- AOF/PVC 路径必须显式配置，否则 scratch 镜像会把 AOF 写到容器层。


### 7.16 本地单节点（非 k8s，AOF everysec）

宿主机直接运行，AOF 写本地盘，无容器 CPU limit：

| 操作 | P=1 c=50 | P=32 c=100 | P=64 c=200 |
|---|---:|---:|---:|
| SET | 217,774 | 836,774 | **1,003,287** |
| GET | 245,421 | 1,631,981 | **2,123,700** |
| HSET | 174,599 | 790,926 | — |
| HGET | 217,185 | 1,726,244 | — |
| SADD | 181,545 | 911,010 | — |
| SISMEMBER | 176,083 | 1,547,888 | — |
| ZADD | 154,279 | 751,075 | — |
| ZSCORE | 165,309 | 1,900,983 | — |
| LRANGE | 186,182 | 903,883 | — |

补充：

- 4KB value：SET 502k / GET 418k；
- 200k key 空间：SET 749k / GET 1.69M；
- 20k × 128 向量：P=1 91.6k、P=32 181.4k QPS；
- `kill -9` 后重启：320,001 keys → **320,001 keys**，抽样 key 完整；
- 700MB AOF 启动恢复约 **8 秒**；
- `BGREWRITEAOF`：726MB → **98MB**。

与 k3s（limit=8）相比，本地 P32 SET/GET 在 c=100/P=32 时略低、在
c=200/P=64 时接近；差异主要来自长时压测的热降频、宿主其它负载和 AOF 大小。
两者都验证了 AOF 路径与重启恢复。


### 7.17 本地单节点 Godis vs Redis 7.4.12（AOF everysec）

同机、AOF everysec、value 100B；Godis 与 Redis 的 AOF 都放在 tmpfs，
Redis 使用官方 `redis:7-alpine`、host 网络、单 IO 线程。

P=1，c=50：

| 操作 | Godis | Redis | Godis / Redis |
|---|---:|---:|---:|
| SET | 217,774 | 89,717 | 2.43× |
| GET | 245,421 | 96,950 | 2.53× |
| HSET | 174,599 | 81,946 | 2.13× |
| HGET | 217,185 | 86,590 | 2.51× |
| SADD | 181,545 | 68,642 | 2.65× |
| SISMEMBER | 176,083 | 86,206 | 2.04× |
| ZADD | 154,279 | 105,331 | 1.46× |
| ZSCORE | 165,309 | 77,403 | 2.14× |
| LRANGE | 186,182 | 79,476 | 2.34× |

P=32，c=100：

| 操作 | Godis | Redis | Godis / Redis |
|---|---:|---:|---:|
| SET | 836,774 | 427,843 | 1.96× |
| GET | 1,631,981 | 786,739 | 2.07× |
| HSET | 790,926 | 401,915 | 1.97× |
| HGET | 1,726,244 | 684,451 | 2.52× |
| SADD | 911,010 | 599,743 | 1.52× |
| SISMEMBER | 1,547,888 | 768,590 | 2.01× |
| ZADD | 751,075 | 579,297 | 1.30× |
| ZSCORE | 1,900,983 | 808,132 | 2.35× |
| LRANGE | 903,883 | 352,187 | 2.57× |

P=64，c=200：

| 操作 | Godis | Redis | 倍数 |
|---|---:|---:|---:|
| SET | 1,003,287 | 450,886 | 2.22× |
| GET | 2,123,700 | 959,664 | 2.21× |

大 value / 大 key：

| 场景 | Godis | Redis | 倍数 |
|---|---:|---:|---:|
| 4KB SET | 501,539 | 98,875 | 5.07× |
| 4KB GET | 417,954 | 267,603 | 1.56× |
| 200k key SET | 749,292 | 392,573 | 1.91× |
| 200k key GET | 1,689,337 | 824,461 | 2.05× |

说明：

- 核心差异是 **Godis 多核 vs Redis 单线程执行**；Redis 未开启 io-threads；
- 两者都开 AOF everysec，Redis 也已切到 tmpfs，避免磁盘差异；
- Godis 数据来自长时间连续压测后，Redis 是新一轮进程，有热降频/噪声影响；
- Redis 7 没有向量集合，向量项无法同条件对比。


### 7.18 本地 3 主 3 从长稳压测（2026-12-15）

部署：本机直接启 6 个二进制进程（3 master + 3 slave），
`cluster-redirect no`，AOF everysec，`auto-aof-rewrite 100% / 64MB`，
`maxmemory 1280mb`（对齐 k3s 配置），16384 slot 基本均分
（5462 / 5462 / 5460）。

压测客户端 `cmd/godis-bench`，`cluster` 直连模式，c=100，P=32。

#### 阶段 A：连接频繁建立/退出的短压测

20 轮 × 200k 命令，256B value，10 轮 SET + 10 轮 GET：

| 操作 | QPS 均值 | QPS 范围 | p99（首/中/末） |
|---|---:|---:|---:|
| SET | 508,610 | 343,690 – 601,971 | 31.8 / 42.8 / 57.9 ms |
| GET | 909,720 | 659,584 – 1,100,447 | 31.8 / 15.0 / 20.1 ms |

错误数 0；每轮后检查 3 个 master 均正常响应。

#### 阶段 B：持续混合读写（约 5 分 20 秒）

100 轮 × 1,000,000 命令，128B value，key 空间 300k，
50 轮 SET + 50 轮 GET，共 1 亿次操作：

| 操作 | 命令数 | QPS 均值 | QPS 范围 | p50 范围 | p99 范围 |
|---|---:|---:|---:|---:|---:|
| SET | 50,000,000 | 496,369 | 283,983 – 702,964 | 2.15 – 3.41 ms | 19.1 – 28.7 ms |
| GET | 50,000,000 | 852,856 | 541,920 – 1,158,271 | 1.62 – 2.58 ms | 8.6 – 14.9 ms |

- 全程 `err=0`、节点无卡死/无请求超时；
- 3 个 master 的 `godis_aof_rewrite_total` 最终 16 / 17 / 17，
  从节点 16~17，`rewrite_failures_total=0`；
- `godis_memory_over_limit=0`，无 OOM 写拒绝；
- 峰值 `HeapAlloc`：master 最高约 926MB（maxmemory 1280MB），
  进程 RSS 最高约 1.13GB；
- 每个 master `connected_slaves=1`，全量同步/增量流无 `unexpected payload`；
- 压测结束主从 offset 完全一致（每对 3.95GB 复制流，`lag=0`），
  每个节点 266.5k keys，主从 key 数一致。

#### 压测中顺带做的故障转移演练

- 12:45:03 `kill -9` 主节点 node2（7403），同时保持 20k/轮写负载；
- 约 11 秒后 `CLUSTER NODES` 更新：原副本 replica2（7413）提升为新主，
  原主 node2 标记为 7413 的 slave；
- 客户端在新拓扑生效前（约 6 秒）有连接错误（bench 只在 MOVED 时刷新路由），
  拓扑更新后 `err=0`，写入在新主上继续；
- 重启旧主 node2：修复 `FSM.changed` 回调后自动降级为 slave，
  向新主全量同步（7.46MB RDB）并进入 online，`dbsize` 与新主一致，
  新主写入可正常复制到旧主。

#### 这轮长稳压测发现并修复的问题

1. **AOF 写盘协程 vs 复制 backlog 重写的 ABBA 死锁**：节点写入高峰卡死，
   AOF 队列写满后分片锁被占，读命令也阻塞；
2. **复制 backlog 重写 offset 归零 + 心跳 ping 绕过 listener**：
   新旧流字节错位，副本解析到 `$128` 后复制流中断；
3. **AOF 写盘同步做副本网络 IO**：慢副本会反压卡死主节点写路径，
   改为独立发送协程 + 写超时 + 64MB FIFO backlog 裁剪；
4. **AOF Close 与并发写产生 `send on closed channel`**；
5. **副本断线后未清理 onlineSlaves**（重复 `connected_slaves`、lag 虚高）；
6. **副本全量同步后 AOF 自动重写未启动 / 临时 persister 未关闭**；
   连接失败会把副本静默降级成 master（`slaveOfNone`）且不重试；
7. **集群并发 join 时 seed 失去 leader 导致加入失败且无重试**；
   `AddToRaft` 非幂等、无 leader 时报错模糊；
8. **故障转移旧主重启后不降级**：`FSM.changed -> watcher` 回调未接线；
9. **maxmemory 监控的是 Go `HeapAlloc`**：AOF 重写瞬间的临时分配可能短暂触发
   OOM（`docs/maxmemory.md` 已注明需要为容器留 30%~40% 余量）。
