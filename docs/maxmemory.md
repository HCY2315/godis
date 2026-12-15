# maxmemory 与淘汰策略

> Godis 的 `maxmemory` 支持两种行为：
>
> - `noeviction`（默认）：超限后**拒绝写命令**，绝不主动丢数据；
> - `allkeys-*` / `volatile-*`：超限后按策略**淘汰 key**，写入继续可用。

---

## 1. 配置

```ini
# 最大内存（字节，0=不限制）
# 支持字节数或单位：1gb / 1280mb / 64kb
maxmemory 1280mb

# 淘汰策略：
#   noeviction（默认）—— 拒绝写命令
#   allkeys-lru        —— 所有 key 中淘汰最久未访问的
#   allkeys-random     —— 所有 key 中随机淘汰
#   volatile-lru       —— 只在设置了 TTL 的 key 中按 LRU 淘汰
#   volatile-random    —— 只在设置了 TTL 的 key 中随机淘汰
#   volatile-ttl       —— 只在设置了 TTL 的 key 中优先淘汰最早过期的
maxmemory-policy allkeys-lru
```

非法策略名会记录警告并回退到 `noeviction`。

---

## 2. 行为

| 策略 | 超限时 | 数据安全 | 适用 |
|---|---|---|---|
| `noeviction` | 写返回 `OOM command not allowed...` | 不丢数据 | 数据库/关键数据 |
| `allkeys-lru` / `allkeys-random` | 淘汰任意 key | 可能丢最近最少使用的数据 | 纯缓存 |
| `volatile-*` | 只淘汰带 TTL 的 key | 无 TTL 的 key 永不淘汰 | 混合负载 |

读命令永远放行（即使超限），保证监控/查询可用。
`noeviction` 超限时按 `denyoom` 命令标志拒绝写入：`SET/HSET/LPUSH/VADD` 等会被拒绝，
但 `DEL/HDEL/SREM/ZREM/EXPIRE/PERSIST/FLUSHDB` 等清理命令仍然允许，避免超限后无法自救。
超限期间 background 每 1 秒做一次 GC 复核，删除 key 后可以恢复写入。

> 注意：`used_memory` 取的是 Go `HeapAlloc`，包含 AOF 重写、复制 backlog、解析缓冲等
> 临时分配与尚未回收的垃圾。压测中在 1GB 上限下，高写入+AOF 重写瞬间可能出现
> 短暂超限（随后 GC 复核恢复）。生产部署建议 `maxmemory` 只占容器内存的
> 60%~70%（例如 2Gi 容器配 1280mb），给 Go 运行时和临时分配留余量。

---

## 3. 实现细节

### 3.1 近似 LRU（随机采样）

不维护全局 LRU 链表（每次访问移动链表会引入全局锁），而是采用 Redis 同款策略：

1. 从目标库随机取 10 个 key；
2. 选 `LastAccess` 最老的淘汰；
3. 重复直到内存回到上限以下。

`LastAccess` 记录在 `DataEntity` 上，读路径（`GetEntity`）会刷新它。

为了降低热路径开销：

- 使用**秒级粗粒度时钟**（后台协程每秒刷新一次原子变量），
  读路径只做一次原子读，跨秒才写一次；
- 采样使用 `GetRawEntity`，不会把被采样的 key 变“新”。

### 3.2 锁与并发

淘汰同样遵守 2PL 的 key 锁：

- 先 `TryRWLocks`，拿不到就跳过（说明该 key 正被命令使用）；
- 删除后把 `DEL` 写入 AOF / 复制流，避免重启重放 AOF 时让已淘汰 key 复活；
- 删除会触发正常的 key 删除回调（集群/发布订阅等）。

### 3.3 淘汰节奏

| 场景 | 行为 |
|---|---|
| 后台（memoryCron，200ms） | 每次最多 8 轮，每轮每库最多淘汰 512 个 key，GC 后复核 |
| 写路径（超限时） | 最多每 5ms 触发一轮淘汰，避免每个写命令都采样加锁 |
| 淘汰后仍超限 | 退化为 `noeviction`：拒绝写命令并告警 |

### 3.4 字典分片调整（重要）

原实现每个 DB 建 3 张 65536 分片的并发字典：

```
16 DB × 3 表 × 65536 = 300 多万个分片 → 空实例 HeapAlloc ≈ 197MB
```

这会导致 `maxmemory` 设小一点就永远超限。现已调整为 **8192 分片/表**：

- 空实例内存从 ~197MB 降到 ~34MB；
- 实测单机 SET 性能基本不变（~378k vs ~385k QPS，c=50/P=32）；
- 仍然远高于并发需求（16 DB × 3 表 ≈ 39 万分片）。

---

## 4. 指标

| 指标 | 说明 |
|---|---|
| `godis_used_memory_bytes` | 当前 HeapAlloc（与 maxmemory 同口径） |
| `godis_maxmemory_bytes` | 配置的上限 |
| `godis_memory_over_limit` | 1=当前已超限（noeviction 下写被拒） |
| `godis_evicted_keys_total` | 累计淘汰 key 数 |

Grafana 面板已包含内存与淘汰曲线。

---

## 5. 已知边界

1. **淘汰基于 HeapAlloc**：包含 Go 运行时、AOF 队列/缓冲、临时对象，
   比「数据集本身大小」大。压测中 50MB 上限下，实际数据可能只有 7~20MB；
   生产建议把 `maxmemory` 设为「业务数据预算 + 200MB 余量」，或直接用 noeviction。
2. **不是精确 LRU**：采样 10 个 key，热点误差在小样本下存在；
   要精确 LRU 需要全局链表/更重的数据结构，成本不划算。
3. **未实现 LFU**（`allkeys-lfu` / `volatile-lfu`）；如需 LFU 可在
   `DataEntity` 上加访问计数，采样时取最小。
4. **多 DB 场景**：淘汰会遍历所有 DB（每库每轮最多 512 个），
   但采样随机，不保证各 DB 按比例淘汰。
5. **超限瞬间会短暂超过上限**：写路径淘汰是异步/节流的，
   高写入速率下可能出现几十 MB 的瞬时超额，随后回落。
6. **集群模式**：每个节点独立执行淘汰；某个分片的内存压力不会转移给其它节点。

---

## 6. 相关代码

| 文件 | 作用 |
|---|---|
| `database/evict.go` | 策略归一化、采样选 victim、加锁淘汰、写 DEL |
| `database/memory.go` | memoryCron：超限检测、GC、批量淘汰、OOM 退化 |
| `database/database.go` | `LastAccess` 刷新、粗粒度时钟、字典分片 |
| `database/server.go` | 写路径超限处理（noeviction 拒绝 / 淘汰策略触发淘汰） |
| `database/evict_test.go` | LRU/random/volatile/TTL/锁行为单测 |
| `lib/metrics/defs.go` | 淘汰相关指标 |
