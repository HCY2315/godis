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

> 2026-12 优化：未配置 `metrics-address` 时不记录命令级指标，
> 慢日志关闭时不取时间戳。SET +8%、GET +20%、HSET +10%、HGET +18%。

| 操作 | QPS | 操作 | QPS |
|---|---:|---|---:|
| ping | 664,343 | lpush | 452,418 |
| set | **390,280** | lpop | 339,262 |
| get | **518,640** | rpush | 445,957 |
| incr | 405,025 | rpop | 424,304 |
| hset / hget | **434,114 / 517,230** | del | 540,283 |
| sadd / sismember | 384,948 / 401,883 | mset / mget | 217,451 / 307,450 |
| zadd / zscore | 340,327 / 367,647 | 1KB set / get | 340,032 / 299,893 |

P=1：set 109,638、get 121,942（p50 ~1~1.5ms，p99 ~5.8~9.4ms）。

### 7.2 单机（AOF everysec）

> 2026-12 优化：AOF 改为**批量写**（最多 256 条/次），
> 同时复制 listener 按批回调。

| 操作 | QPS |
|---|---:|
| set | **384,671**（+20.8%） |
| get | 463,773 |
| 1KB set / get | **304,428 / 414,435** |

批量写后 AOF everysec 与无 AOF 的差距明显缩小。

### 7.3 集群代理模式（3 主，AOF）

| 操作 | QPS | 操作 | QPS |
|---|---:|---|---:|
| set | 76,738 | lpush / lpop | 96,570 / 95,788 |
| get | 89,053 | rpush / rpop | 99,502 / 96,003 |
| incr | 85,410 | del | 106,414 |
| hset / hget | 77,660 / 86,529 | mset（跨 slot TCC） | **10,445** |
| sadd / sismember | 82,675 / 88,517 | mget（跨 slot TCC） | **12,488** |
| zadd / zscore | 82,019 / 91,030 | P=1 set / get | 62,933 / 58,362 |

1KB set / get：75,232 / 82,058。

### 7.4 集群直连模式（3 主，AOF，`cluster-redirect yes`）

| 操作 | QPS | 操作 | QPS |
|---|---:|---|---:|
| set | 285,203 | lpush / lpop | 234,752 / 318,398 |
| get | 376,381 | rpush / rpop | 251,844 / 326,680 |
| incr | 299,491 | del | 281,993 |
| hset / hget | 255,958 / 324,657 | 同 slot mset / mget | 163,784 / 153,667 |
| sadd / sismember | 282,275 / 319,779 | P=1 set / get | 102,251 / 103,709 |
| zadd / zscore | 250,258 / 365,906 | 1KB set / get | 182,960 / 230,653 |

- 流量均匀分布到 3 个节点（各约 10 万条）；
- 跨 slot MSET 返回 `CROSSSLOT`（与 Redis 一致）；
- 直连模式约为代理模式的 **3.7x（SET）/ 4.2x（GET）**，
  SET 达到单机基线的 ~79%（3 节点共享 20 核）。

### 7.5 3 主 3 从（直连，稳定后）

| 操作 | QPS |
|---|---:|
| set | **218,000 ~ 238,000** |
| get | **308,000 ~ 328,000** |
| hset | ~217,000 |
| hget | ~265,000 |

说明：

- 必须在 **rebalance 完全结束**（每个 master 都有 slot、`cluster_migrating_tasks=0`、
  `CLUSTER NODES` 连续稳定）后再开始压测，否则会看到大量 MOVED/ASK，
  以及流量严重倾斜；
- 复制路径已移除「每条命令打 INFO 日志」，日志从数万行降到几十行；
- AOF 批量写 + 复制 listener 批量回调，3 主 3 从 SET/GET 提升约 **15%~25%**；
- 同机 6 个进程共享 20 核，3 个副本会显著占用 CPU，因此低于 3 主直连属正常。
