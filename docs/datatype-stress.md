# 数据类型压力测试与 QPS

> 目的：用「参考模型 + 随机操作 + 并发」找出各类型的边界 bug，并在同一台机器上
> 对比 Godis 与真实 Redis 的吞吐。所有数字都是本机实测，不代表其它硬件。

---

## 1. 测试方法

### 1.1 正确性：模型对照

`database/stress_test.go` 为每个类型维护一份“教科书语义”的参考模型：

| 类型 | 随机操作 |
|---|---|
| String | SET/GET/APPEND/SETNX/GETSET/GETDEL/MSET/INCR/DECR/INCRBY |
| List | LPUSH/RPUSH/LPOP/RPOP/LRANGE/LSET/LREM/LTRIM/LINSERT/LLEN |
| Hash | HSET/HSETNX/HGET/HDEL/HLEN/HGETALL/HKEYS/HINCRBY |
| Set | SADD/SREM/SISMEMBER/SCARD/SMEMBERS/SPOP/SINTER/SUNION/SDIFF |
| ZSet | ZADD/ZSCORE/ZINCRBY/ZREM/ZCARD/ZRANGE/ZRANK/ZRANGEBYSCORE |
| Bitmap | SETBIT/GETBIT/BITCOUNT/BITPOS |
| Geo | GEOADD/GEOPOS/GEODIST（坐标与 haversine 对照） |
| TTL | PEXPIRE/PERSIST/PTTL/过期后的 EXISTS/GET |
| Vector | 已有的 Flat/HNSW 对照、churn、并发用例 |

每个类型执行 2000–3000 次随机操作，并周期性全量对照；并发用例让 8 个 worker
同时读写 8 组独立 key 和 3 个共享 key，最终检查计数/长度/集合大小。

### 1.2 QPS：同一台机器

- Godis：std 网络层、单机、`appendonly no`、`maxclients 5000`；
- Redis：7.4.12，Docker `--network host`，`appendonly no`、`save ""`；
- 客户端：`bin/godis-bench`，value 100B、key 空间 1 万；
- 读命令先通过 `preload` 铺数据，避免“查不存在的 key”虚高；
- P=1 用 50 连接（延迟优先），P=32 用 100 连接（吞吐优先）。

> P=32 的 p99 包含同批次内的排队时间，不能与 P=1 的 p99 直接比较。

---

## 2. 发现并修复的 Bug

| 问题 | 影响 | 修复 |
|---|---|---|
| `LTRIM` 清空列表后不删除 key | 空列表 + 残留 TTL，`EXISTS/TYPE` 与 Redis 不一致 | `list.go`：`Len()==0` 时 `db.Remove(key)` |
| `HINCRBY` 返回 bulk string | 标准客户端按整数解析会失败，违反 RESP 语义 | `hash.go`：返回 `IntReply` |
| `SPOP key` 返回单元素数组 | Redis 语义是 bulk string；所有客户端反序列化错误 | `set.go`：无 count 返回 bulk，有 count 返回数组 |
| `SPOP` 删空后不删除 key | 空集合泄漏 | 删空时 `db.Remove(key)` |
| `ZREM`/`ZREMRANGEBYRANK`/`ZREMRANGEBYSCORE`/`ZREMRANGEBYLEX`/`ZPOPMIN` 删空后不删除 key | 空 zset 泄漏、TTL 残留 | 各命令在 `Len()==0` 时删除 key |
| `ZREMRANGEBYSCORE` 对不存在的 key 返回空数组 | 返回类型与 Redis（整数 0）不一致 | 改为 `IntReply(0)` |
| `ZREMRANGEBYLEX` 不写 AOF | **持久化/主从丢命令**，重启后数据复活 | 补 `db.addAof(...)` |
| `ZRANGEBYLEX`/`ZREVRANGEBYLEX` 对不存在的 key 返回整数 0 | 客户端按数组解析会报错 | 改为空数组 |

回归用例：`TestStressCollectionDeletion` 覆盖了上述所有“删最后一个元素”的路径。

---

## 3. 各类型 QPS（本机实测）

Godis vs Redis 7.4.12（同机、host 网络、无 AOF、value 100B）：

| 操作 | Godis P=1 | Redis P=1 | Godis P=32 | Redis P=32 |
|---|---:|---:|---:|---:|
| SET | 187,583 | 66,966 | 553,142 | 565,361 |
| GET | 249,774 | 70,036 | **1,490,751** | 669,993 |
| LPUSH | 200,738 | 78,177 | **1,450,988** | 429,903 |
| LRANGE | 200,674 | 78,271 | **744,785** | 266,623 |
| HSET | 235,111 | 97,931 | **1,259,429** | 566,505 |
| HGET | 205,962 | 66,414 | **1,865,038** | 717,632 |
| SADD | 212,282 | 67,274 | **1,477,506** | 692,928 |
| SISMEMBER | 220,032 | 72,465 | **1,502,426** | 703,068 |
| ZADD | 213,632 | 73,024 | **897,188** | 651,206 |
| ZSCORE | 208,816 | 99,520 | **1,825,884** | 719,833 |
| SETBIT | 182,786 | 56,040 | **1,455,459** | 608,160 |
| GETBIT | 227,762 | 76,275 | **1,313,804** | 825,262 |
| GEOADD | 199,288 | 59,835 | **845,872** | 275,656 |
| GEOPOS | 196,836 | 72,494 | **1,235,286** | 403,179 |
| VADD | 107,205 | n/a（Redis 7 无向量） | 94,938 | n/a |
| VSEARCH | 54,767 | n/a | 61,650 | n/a |

向量条件：5000 × 128 维、Top-10、默认 `efSearch=96`。

结论：

- **Godis 在 P=1 时约为 Redis 的 2–4 倍**，因为命令执行是多核并行的；
- P=32 时多数类型仍有 1.5–3 倍优势，但 `SET` 已与 Redis 基本持平（写路径的
  锁/版本号/分配开销更重）；
- Redis 的 p99 在部分写命令上更稳（例如 ZADD：Redis ~15ms vs Godis ~27ms），
  这是 Go GC + 全局分配带来的尾延迟；
- 向量类型 Redis 7 没有；Redis 8 的 Vector Set 语法与 Godis 不同，本轮未做对比。

---

## 4. 与 Redis 相比的优缺点

### 优点

1. **多核吞吐**：分片字典 + 键级锁，P=1/P=32 多数场景明显高于单线程 Redis。
2. **服务端集群**：代理模式客户端无感，直连模式支持 MOVED/ASK；跨 slot 有 TCC。
3. **内置向量检索**：Flat + HNSW，无需额外向量库；10 万 × 768 维 Top-10 约 2–4ms。
4. **可读可改**：Go 单二进制，便于二次开发和定制（如按需加命令/索引）。
5. **可观测**：Prometheus 指标、慢日志、Grafana 面板内置。

### 缺点

1. **尾延迟**：Go GC 与运行时调度让 P32 的 p99 不如 Redis 稳定，尤其是 ZADD/写入。
2. **功能子集**：没有 Lua/EVAL、Streams、ACL、TLS、RESP3、Modules。
3. **协议/集群兼容性**：RESP2 子集，Cluster 协议是自研 Raft + 代理，不是 Redis
   Cluster 的完整替代；不能和原生 Redis 混部。
4. **持久化/复制成熟度**：AOF/RDB/PSYNC 子集，缺少 Redis 多年的线上验证与工具链。
5. **向量生态**：语法与 Redis 8 Vector Set 不兼容，客户端需要适配。

### 选型建议

- 追求**单机吞吐/多核利用率**、能接受功能子集：Godis 合适；
- 追求**生态、功能完整、尾延迟稳定**：优先 Redis；
- 需要**内置向量检索**且希望可控可改：Godis 的 Vector Set 是可用的自研底座，
  但生产前要按 `docs/production-readiness.md` 做长稳与故障演练。

---

## 5. 复现

```bash
# 正确性
go test ./database/ -run TestStress -count=1
go test ./database/ -run TestStress -race -count=1

# QPS（单机）
bin/godis-bench -addr 127.0.0.1:7399 -mode proxy -op set -c 50 -P 1 -n 50000
bin/godis-bench -addr 127.0.0.1:7399 -mode proxy -op hget -c 100 -P 32 -n 200000

# 向量
bin/godis-bench -addr 127.0.0.1:7399 -mode proxy -op vsearch \
  -c 50 -P 1 -n 50000 -vdim 128 -vcount 5000
```
