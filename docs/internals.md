# Godis 技术实现细节

> 配套：整体架构见 `docs/architecture.md`，集群设计见 `docs/cluster-design.md`。
> 本文只讲「具体怎么实现的、为什么这么实现」，并给出代码位置。

---

## 1. 一条命令的完整旅程

```
socket 数据
  → tcp.accept（检查 maxclients）
  → 连接协程：parser.ParseNext（bufio 同步解析 RESP，无额外 goroutine/channel）
  → 鉴权 / 写屏障 / maxmemory 检查
  → db.Exec → cmdTable 查表 → prepare 提取读写 key
  → RWLocks(写key, 读key)（去重 + 排序，防死锁）
  → 命令实现：修改 datastruct → addVersion → addAof
  → RWUnLocks（逆序解锁）
  → Reply 编码 → 写入 bufio（16KB）
  → 批处理结束 Flush → 一次 write() syscall
```

---

## 2. 并发模型

### 2.1 std 网络层：一连接一协程

`tcp/server.go` 的 accept 循环：

```go
conn, err := listener.Accept()
if limit := atomic.LoadInt32(&MaxClients); limit > 0 && ClientCounter >= limit {
    conn.Write([]byte("-ERR max number of clients reached\r\n")); conn.Close(); continue
}
atomic.AddInt32(&ClientCounter, 1)
go func() { defer atomic.AddInt32(&ClientCounter, -1); handler.Handle(ctx, conn) }()
```

- 每个连接一个 goroutine，阻塞读；
- 底层由 **Go runtime netpoller**（epoll）驱动，阻塞的 goroutine 不占线程；
- 连接数受 `maxclients` 限制，超限立即拒绝。

### 2.2 gnet 网络层：事件驱动

`redis/server/gnet/server.go` 重写 4 个回调：`OnBoot / OnOpen / OnTraffic / OnClose`，
gnet 内部维护「每核一个 event-loop」，`OnTraffic` 里同步完成解析+执行+写回。

**pipeline 为什么必须循环解析**：TCP 是字节流，一次 `OnTraffic` 可能带来多条命令，
也可能只有半条。旧实现调用 `parser.ParseV2(c)` 只解析一条，剩下字节留在 gnet 缓冲区，
但没有新事件就不会再进入 `OnTraffic`，客户端会一直等回复（表现为 pipeline 读超时）。
现在的流程是：

1. `c.InboundBuffered()` 取当前可读字节数；
2. `c.Peek(n)` 拿到完整缓冲（不消费）；
3. `parser.ParseCommands(data)` 循环解析**所有完整命令**，返回命令列表和已消费字节数；
4. `c.Discard(consumed)` 只丢弃完整命令，半条命令留在缓冲区等下一次事件；
5. 逐条 `db.Exec`，回复合并到同一个 `[]byte`，最后 `c.Write` 一次，减少 syscall。

这样半条命令不会被误消费，pipeline 也不会因为「没有下一条事件」而卡住。
`ParseCommands` 的回归测试覆盖了完整 pipeline、半条尾部、空输入三种情况。

### 2.3 引擎内部并发：分片字典 + 键级锁

两条独立的正交设计：

| 机制 | 目的 | 实现 |
|---|---|---|
| 分片字典 `dict.ConcurrentDict` | 数据本身线程安全 | N 个 shard，每片一把 `sync.RWMutex` |
| 键级锁 `lock.Locks` | 保证「命令级原子性」 | key → FNV → 分片锁，多 key 时排序加锁 |

### 2.4 向量集合：Flat + HNSW 双层检索

`datastruct/vectorset` 是 AI 能力的第一块积木。检索分两档，命令层无感知：

| 元素数 | 路径 | 原因 |
|---|---|---|
| < 2000 | Flat（并行分块） | 小集合全量点积更快，且结果精确 |
| ≥ 2000 | HNSW | 避免 O(n·d)，且高并发下不会超卖 CPU |

> 阈值默认 2000（配置项 `vector-hnsw-threshold`），而不是按单查询延迟取 2 万：Flat 每次查询最多起 16 个 worker，
> 50 并发时会放大成 800 个 goroutine。实测 5000 × 128 维：Flat ≈8k QPS，
> HNSW ≈75k QPS。服务端是吞吐优先，所以尽早切 HNSW。

**Flat 路径**：

- 一个 key 一个 `Set`，`element -> Entry{Vector, Meta, norm}`；
- 写入时校验维度、拒绝 NaN/Inf，预计算模长；
- 余弦相似度 = 点积 / (|a|·|b|)，点积用 float32 累加；
- 按 `GOMAXPROCS`（上限 16）分块，每块维护大小为 k 的最小堆，最后合并 top-k。

**HNSW 路径**（`hnsw.go`）：

- 每个节点按指数分布随机获得层数，高层稀疏、第 0 层稠密；
- 参数：`M=16`、`Mmax0=32`、`efConstruction=32`、`efSearch=96`；
- 插入：从最高层贪心下降，每层用 efConstruction 搜索并选最近 M 个邻居，
  邻居超限时按距离剪枝；
- 查询：先贪心下降到第 0 层，再用 efSearch 收集候选，结果按余弦排序；
- 距离用 `1 - cosine`，邻居表存 `int32` 下标，减少 GC 扫描；
- 手写 min/max 二叉堆 + 代际标记的 visited 位图，单次查询只有约 10 次分配；
- 删除采用惰性墓碑（保持图连通），墓碑超过 `4*live+4096` 时重建；
- 图从第一个元素起增量维护，越过 2000 时**不会**出现一次性构图停顿；
- 图不持久化：AOF/RDB 加载时按元素重新增量构图。

实测（i7-12700H，Top-10）：

| 规模 | Flat | HNSW（ef=96） | 生产路径 |
|---|---:|---:|---|
| 1 万 × 128 维 | ~0.40 ms | ~0.80 ms | HNSW |
| 1 万 × 768 维 | ~1.5 ms | ~2.6 ms | HNSW |
| 5 万 × 128 维 | ~1.5 ms | ~0.83 ms | HNSW |
| 5 万 × 768 维 | ~8.8–10.2 ms | ~3.4–4.1 ms | HNSW |
| 10 万 × 768 维 | ~15.5–19.7 ms | ~2.2–4.1 ms | HNSW |

随机数据下 `recall@10 = 0.996`（3000 × 48 维）与 `0.980`（2500 × 128 维），对照 Flat 精确结果。
高并发下 HNSW 从 2000 条起就更有优势；10 万 × 768 维约 2–4 ms，而 Flat 需要 15–20 ms。单条查询在 1 万以内仍是 Flat 略快。

持久化上，`VADDM` 作为批量装载命令被 `EntityToCmd` 使用；RDB 则把向量集合编码成
带 magic 前缀的 string，加载时再还原，避免扩展第三方 rdb 库的对象类型。

### 2.5 命令热路径优化

压测发现单命令执行有 10+ 次分配，P32 写吞吐被 GC/锁开销限制。优化点：

| 优化 | 做法 |
|---|---|
| 命令查找 | ASCII 手工转小写到栈缓冲；`cmdTable[string(buf[:n])]` 免分配查询；已知命令直接复用注册表小写名 |
| 单 key 锁 | `keyMode` 元数据直接 `LockKey/UnlockKey`；批量锁用栈数组去重 + 插入排序 |
| AOF 构造 | `aofEnabled=false` 时 `addAofCmd` 直接返回，不构造 `ToCmdLine3` |
| TTL 清理 | `Persist` 先看 `ttlMap.Remove` 是否真的删掉，无 TTL 时不拼 taskKey |
| 版本号 | `addVersionOne` 避免构造 `[]string` |

效果：SET 1543→349 ns、GET 638→186 ns、ZADD 1128→384 ns；P32 SET 553k→2.30M QPS。

ZSET 额外优化：跳表每层用值切片而不是 `[]*Level`、insert/remove 的 `update/rank`
改栈数组（`maxLevel=16`）、dict 直接指向跳表节点内嵌的 `Element`。
ZADD 分配 96B/6 次 → 32B/3 次，P32 1.38M → 1.93M。

读路径额外优化：`LockKeyBytes` 直接对 `[]byte` 做 FNV，`GetWithLockBytes` 用
`map[string(key)]` 免分配查询；只有过期删除时才构造 string。GET 从 56B/3 allocs
降到 24B/1 alloc，P32 2.78M → 3.22M。
注意：`Server.flushDB` 替换 DB 时必须继承 `aofEnabled`、`addAof` 和
`addAofOwned`，否则 AOF 会静默失效或退化成非池化路径
（`aofEnabled` 漏继承的问题由 `TestAof` 捕获）。

另一个压测抓到的坑：`bindPersister` 的闭包原来捕获了 `singleDB` 指针，
`FLUSHDB` 替换 DB 后，新 DB 继承的回调仍引用旧 DB，导致旧 DB 整张数据表
无法被 GC（空库仍占 160MB+）。现在闭包只捕获 `dbIndex`。

### 2.6 代理转发：原始字节透传

`cluster-redirect no` 时，非本节点 key 通过 `Relay` 转发。旧实现走 `redis/client`：

```
命令 -> channel -> 写协程 -> socket -> 读协程 -> parser 解析成 Reply -> 外层再编码
```

代理模式多出「解析 + 构造 Reply 对象 + 再编码」，P32 只有约 346k QPS。

现在改为 raw 连接池（`cluster/core/raw_connection.go`）：

- 每个对端一个 `pool.Pool`，借出的 `rawClient` 独占连接；
- `SendRaw` 编码命令后读取**完整 RESP 字节**，只识别协议边界，不建对象；
- 返回 `protocol.RawReply`，外层直接写客户端；
- 连接出错立即关闭，归还时 `Discard`，下次重建；
- 控制类命令（Raft/迁移/复制）仍走类型化 client，TCC 只依赖 `IsErrorReply`，兼容。

实测：代理 SET P32 345k → **1.33M**，与直连 1.28–1.33M 持平；P1 141k → 255k。
回滚开关：`cluster-disable-raw-relay yes`。

### 2.7 AOF 自动重写与容量保护

- 配置：`auto-aof-rewrite-percentage`（默认 100，0 关闭）、
  `auto-aof-rewrite-min-size`（默认 64mb，支持 128mb 等单位）；
- 基线 `aofBaseSize` 在启动和每次重写完成后更新；
- `Rewrite()` 用 `rewriting` 原子标记防止自动/手动并发；
  `maintenance` 互斥锁串行化 AOF 重写、SAVE/BGSAVE、复制 RDB；
- 自动重写失败/成功/进行中通过 `godis_aof_rewrite_*` 指标暴露；
- 重写收尾修复：tmpFile 必须先 `Sync()` 再 `Close()`，之后才能 `rename`，
  否则 fsync 失败且 rename 前没有落盘保证；
- `maxmemory` 支持 `1280mb` 等大小单位；k3s 配置设为 1280mb
  （容器 limit 2Gi，留出 Go 运行时与 AOF 缓冲余量）；
- noeviction 只拒绝带 `denyoom` 标志的命令，`DEL/HDEL/SREM/EXPIRE/FLUSHDB`
  等清理命令仍允许；超限期间每秒 GC 复核，删除数据后可恢复写。

### 2.8 AOF 命令池

AOF 开启时每条写命令都要构造 `CmdLine`、入队、批量编码。优化后：

- `payload` 改为值类型放进 channel，避免每条命令一个对象；
- 命令名用只读 `[]byte` 缓存；
- `CmdLine` 的 `[][]byte` 头部数组池化（`aof.AcquireLineBuf/ReleaseLineBuf`），
  persister 在写盘和复制 listener 回调完成后归还；
- `aofEnabled=false` 时整条命令构造直接跳过。

结果：AOF 命令侧 224B/7 allocs → **80B/5 allocs**，与无 AOF 的字节数相同；
AOF P32 仍约 1.3M QPS，说明瓶颈已转到写盘协程/编码/syscall。

---|---:|
| 1 万 × 128 维 | ~0.56 ms |
| 1 万 × 768 维 | ~1.7 ms |
| 5 万 × 768 维 | ~7.2 ms |
| 10 万 × 768 维 | ~13.9 ms |

Flat 的复杂度是 O(n·d)，所以更大的集合必须走 HNSW（`docs/ai-direction.md`）。
持久化上，`VADDM` 作为批量装载命令被 `EntityToCmd` 使用；RDB 则把向量集合编码成
带 magic 前缀的 string，加载时再还原，避免扩展第三方 rdb 库的对象类型。

### 2.5 命令热路径优化

压测发现单命令执行有 10+ 次分配，P32 写吞吐被 GC/锁开销限制。优化点：

| 优化 | 做法 |
|---|---|
| 命令查找 | ASCII 手工转小写到栈缓冲；`cmdTable[string(buf[:n])]` 免分配查询；已知命令直接复用注册表小写名 |
| 单 key 锁 | `keyMode` 元数据直接 `LockKey/UnlockKey`；批量锁用栈数组去重 + 插入排序 |
| AOF 构造 | `aofEnabled=false` 时 `addAofCmd` 直接返回，不构造 `ToCmdLine3` |
| TTL 清理 | `Persist` 先看 `ttlMap.Remove` 是否真的删掉，无 TTL 时不拼 taskKey |
| 版本号 | `addVersionOne` 避免构造 `[]string` |

效果：SET 1543→349 ns、GET 638→186 ns、ZADD 1128→384 ns；P32 SET 553k→2.30M QPS。

ZSET 额外优化：跳表每层用值切片而不是 `[]*Level`、insert/remove 的 `update/rank`
改栈数组（`maxLevel=16`）、dict 直接指向跳表节点内嵌的 `Element`。
ZADD 分配 96B/6 次 → 32B/3 次，P32 1.38M → 1.93M。

读路径额外优化：`LockKeyBytes` 直接对 `[]byte` 做 FNV，`GetWithLockBytes` 用
`map[string(key)]` 免分配查询；只有过期删除时才构造 string。GET 从 56B/3 allocs
降到 24B/1 alloc，P32 2.78M → 3.22M。
注意：`Server.flushDB` 替换 DB 时必须继承 `aofEnabled`、`addAof` 和
`addAofOwned`，否则 AOF 会静默失效或退化成非池化路径
（`aofEnabled` 漏继承的问题由 `TestAof` 捕获）。

另一个压测抓到的坑：`bindPersister` 的闭包原来捕获了 `singleDB` 指针，
`FLUSHDB` 替换 DB 后，新 DB 继承的回调仍引用旧 DB，导致旧 DB 整张数据表
无法被 GC（空库仍占 160MB+）。现在闭包只捕获 `dbIndex`。

### 2.6 代理转发：原始字节透传

`cluster-redirect no` 时，非本节点 key 通过 `Relay` 转发。旧实现走 `redis/client`：

```
命令 -> channel -> 写协程 -> socket -> 读协程 -> parser 解析成 Reply -> 外层再编码
```

代理模式多出「解析 + 构造 Reply 对象 + 再编码」，P32 只有约 346k QPS。

现在改为 raw 连接池（`cluster/core/raw_connection.go`）：

- 每个对端一个 `pool.Pool`，借出的 `rawClient` 独占连接；
- `SendRaw` 编码命令后读取**完整 RESP 字节**，只识别协议边界，不建对象；
- 返回 `protocol.RawReply`，外层直接写客户端；
- 连接出错立即关闭，归还时 `Discard`，下次重建；
- 控制类命令（Raft/迁移/复制）仍走类型化 client，TCC 只依赖 `IsErrorReply`，兼容。

实测：代理 SET P32 345k → **1.33M**，与直连 1.28–1.33M 持平；P1 141k → 255k。
回滚开关：`cluster-disable-raw-relay yes`。

### 2.7 AOF 自动重写与容量保护

- 配置：`auto-aof-rewrite-percentage`（默认 100，0 关闭）、
  `auto-aof-rewrite-min-size`（默认 64mb，支持 128mb 等单位）；
- 基线 `aofBaseSize` 在启动和每次重写完成后更新；
- `Rewrite()` 用 `rewriting` 原子标记防止自动/手动并发；
  `maintenance` 互斥锁串行化 AOF 重写、SAVE/BGSAVE、复制 RDB；
- 自动重写失败/成功/进行中通过 `godis_aof_rewrite_*` 指标暴露；
- 重写收尾修复：tmpFile 必须先 `Sync()` 再 `Close()`，之后才能 `rename`，
  否则 fsync 失败且 rename 前没有落盘保证；
- `maxmemory` 支持 `1280mb` 等大小单位；k3s 配置设为 1280mb
  （容器 limit 2Gi，留出 Go 运行时与 AOF 缓冲余量）；
- noeviction 只拒绝带 `denyoom` 标志的命令，`DEL/HDEL/SREM/EXPIRE/FLUSHDB`
  等清理命令仍允许；超限期间每秒 GC 复核，删除数据后可恢复写。

### 2.8 AOF 命令池

AOF 开启时每条写命令都要构造 `CmdLine`、入队、批量编码。优化后：

- `payload` 改为值类型放进 channel，避免每条命令一个对象；
- 命令名用只读 `[]byte` 缓存；
- `CmdLine` 的 `[][]byte` 头部数组池化（`aof.AcquireLineBuf/ReleaseLineBuf`），
  persister 在写盘和复制 listener 回调完成后归还；
- `aofEnabled=false` 时整条命令构造直接跳过。

结果：AOF 命令侧 224B/7 allocs → **80B/5 allocs**，与无 AOF 的字节数相同；
AOF P32 仍约 1.3M QPS，说明瓶颈已转到写盘协程/编码/syscall。

---

## 3. IO 与协议

### 3.1 输出缓冲（性能关键）

`redis/connection/conn.go`：

```go
writer *bufio.Writer // 16KB
writeMu sync.Mutex   // bufio 非并发安全（Handle 与 pubsub 都会写）
closed int32         // Close 幂等，避免重复归还对象池
```

`redis/server/std/server.go` 的批处理：

```go
// 若下一条已经就绪，继续攒着一起发；否则把这一批刷出去
select {
case p, ok := <-ch:  pending = p
default:             _ = client.Flush()
}
```

**为什么重要**：优化前 CPU 的 **49.7%** 花在 `write` 系统调用（每条回复一次），
优化后降到 **9.4%**，吞吐从 24 万 → 43 万（SET）/ 65 万（GET）。

### 3.2 输入解析

`redis/parser/parser.go` 的 `parse0`：

```go
reader := bufio.NewReader(rawReader)   // 4KB 缓冲
for {
    line, err := reader.ReadBytes('\n') // 按行读
    switch line[0] {                    // 按 RESP 首字节分派
    case '+': ... // 状态
    case '-': ... // 错误
    case ':': ... // 整数
    case '$': ... // 批量字符串
    case '*': ... // 数组（命令）
    }
}
```

特殊处理：收到 `+FULLRESYNC` 后紧跟着的是 **RDB 二进制块**，走 `parseRDBBulkString`。

std 服务器现在直接在当前连接协程里调用 `ParseNext` 同步解析：

```go
payload := parser.ParseNext(reader)
```

原实现用 `ParseStream`：一个 goroutine 解析、通过 channel 交给处理协程。
高 QPS 下 `chansend/chanrecv` 与调度占 CPU 约 25%，且 handler 常常拿不到下一条已解析命令，
导致每条回复都 flush 一次（GET 场景 syscall 占 CPU 49%）。
`ParseStream` 仍保留给 AOF 重放/主从复制等流式场景。

### 3.3 会话状态

`connection.Connection` 承载：`selectedDB`、`queue`（MULTI 队列）、`watching`（WATCH 版本）、
`subs`（订阅频道）、`password`、登录标志等。对象来自 `sync.Pool`，**取用时重置会话状态**
（而不是在 Close 时重置），避免与仍在读状态的协程竞争。

---

## 4. 命令执行

### 4.1 命令表

`database/router.go`：

```go
type command struct {
    name     string
    executor ExecFunc   // 真正执行
    prepare  PreFunc    // 提取 writeKeys / readKeys（用于加锁、集群路由）
    undo     UndoFunc   // 生成回滚命令（事务）
    arity    int        // 参数个数；负数表示「至少」
    flags    int        // readonly / special / write
}
```

约 **121 处** `registerCommand` 注册点，分布在 `string.go / list.go / hash.go / set.go /
sortedset.go / keys.go / geo.go / systemcmd.go` 等。

### 4.2 执行主路径

`database/server.go: Server.Exec`：

```
特殊命令（ping/auth/info/slowlog/subscribe/psync/slaveof…）
  → 未认证？NOAUTH
  → maxmemory 超限且是写命令？OOM
  → 从节点且非 master 连接且是写命令？READONLY
  → db.ExecWithLock
      → prepare 得到 writeKeys/readKeys
      → RWLocks(writeKeys, readKeys)
      → cmd.executor(db, args)   // 各命令自己修改数据、addAof、addVersion
      → RWUnLocks
```

### 4.3 只读判断与标志

```go
flagReadOnly = 1 << iota
func IsWriteCommand(name string) bool {  // 供集群写屏障、maxmemory 使用
    cmd := cmdTable[name]; return cmd != nil && cmd.flags&flagReadOnly == 0
}
```

---

## 5. 存储引擎

### 5.1 多库：原子替换

```go
dbSet []*atomic.Value // 下标=库号，每个装一个 *DB
```

`FLUSHDB` 不是逐 key 删除，而是**构造新 DB 再原子替换**，避免长时间阻塞读。

### 5.2 DB 结构

```go
type DB struct {
    data       *dict.ConcurrentDict  // key → *DataEntity
    ttlMap     *dict.ConcurrentDict  // key → 到期时间
    versionMap *dict.ConcurrentDict  // key → 版本号（WATCH 用）
    addAof     func(CmdLine)
    index      int
}
```

### 5.3 并发字典：分片

`datastruct/dict/concurrent.go`：

- 分片数是**向上取整到 2 的幂**（最小 16），用 `(len-1) & hash` 代替取模；
- 每个 shard 是 `map + sync.RWMutex`；
- key 用 FNV-1a 哈希；
- 架构差异：Redis 单线程执行命令，Godis 用「分片 + 多协程」获得多核扩展能力。
  这是**设计差异，不是性能结论**（实测见 `cluster-design.md` 第 14 节）；同 key 仍会竞争同一分片。

### 5.4 键级锁：排序防死锁

`datastruct/lock/lock_map.go`：

```go
func (locks *Locks) RWLocks(writeKeys, readKeys []string) {
    keys := append(writeKeys, readKeys...)
    indices := locks.toLockIndices(keys, false) // 去重 + 升序排序
    ...
}
```

**排序加锁、逆序解锁**，保证任意多命令以相同顺序获取锁，从根上避免死锁（不会出现
A 持 1 等 2、B 持 2 等 1）。

---

## 6. 数据结构实现

### 6.1 List：quicklist（页化链表）

`datastruct/list/quicklist.go`：

- 外层 `container/list` 双向链表，每个节点是一「页」`[]interface{}`；
- **pageSize = 1024**（必须为偶数，便于对半分裂）；
- 尾部追加：尾页未满则 append，满了就新建一页并挂到链表尾；
- `iterator` 记录「当前页 + 页内下标」，跨页遍历。

### 6.2 SortedSet：跳表 + 字典

`datastruct/sortedset/skiplist.go`：

- **maxLevel = 16**，层数由 `randomLevel` 按 p=0.25 逐层提升；
- 插入时维护 `update[]`（每层前驱）与 `rank[]`（每层跨越的节点数），
  从而支持 **O(logN) 按排名查询**（`span` 字段存“到下一个节点的跨度”）；
- 成员用 hash 表存 score，实现 O(1) 的 `ZSCORE`。

### 6.3 Set / Bitmap

- Set：底层复用 `dict.ConcurrentDict`（无序去重）；
- Bitmap：`[]byte` + 位运算，`SETBIT/GETBIT/BITCOUNT`。

---

## 7. 过期删除：时间轮

`lib/timewheel/delay.go`：

```go
var tw = New(time.Second, 3600) // 每槽 1 秒，共 3600 槽（覆盖 1 小时）
func init() { tw.Start() }
func At(at time.Time, key string, job func())  // 到点执行
func Cancel(key string)                          // 按 key 取消
```

`database/database.go` 里：

- `EXPIRE` → `timewheel.At(expireTime, taskKey, func(){ 删除 key })`
- `PERSIST`/删除 → `timewheel.Cancel(taskKey)`
- 读时还会用 `ttlMap` 做**惰性过期判断**（双重保险）。

---

## 8. 事务：WATCH + 锁 + undo log + 原子落盘

`database/transaction.go`、`cluster/core/tx.go`：

### 8.1 执行流程

1. `MULTI` 后的命令只入队（`connection.queue`），不执行；
2. `WATCH key` 记录当前 `versionMap[key]`；
3. `EXEC` 时：
   - 收集所有命令的写/读 key，一次性 `RWLocks`；
   - 校验 watched key 的版本是否变化，变了返回 null multi bulk（`*-1`，兼容 go-redis `TxFailedErr`）；
   - 使用 DB 浅拷贝 `txDB` 执行命令：共享同一份 data/ttl/version 表，但把
     `addAof/addAofOwned` 替换为内存缓冲（深拷贝命令，避免引用连接缓冲区）；
   - 中途失败 → **倒序重放 undo 命令**回滚，返回 `EXECABORT`，丢弃 AOF 缓冲；
   - 全部成功 → `addVersion`，把缓冲作为一次事务提交交给 Persister；
4. Persister 收到事务提交后编码为 `MULTI + cmds... + EXEC`，在同一批次写入 AOF、
   并一次性交给复制 listener 进入 backlog。即使崩溃截断在事务中间，AOF 重放时
   命令只会留在 MULTI 队列中，不会执行半个事务。

### 8.2 集群同 slot 事务

- 连接在 `MULTI` 状态下，`Cluster.Exec` 拦截普通命令并调用 `database.EnqueueCmd` 入队；
- `EXEC` 时收集 WATCH key 与队列命令的读写 key：
  - 出现多个 slot → `CROSSSLOT Keys in request don't hash to the same slot`；
  - 同 slot 且在本地 → `cluster.db.ExecMulti` 本地执行；
  - 代理模式且 slot 在远端 → 通过内部命令 `cluster.txexec` 把 `{dbIndex, watching, cmdLines}`
    整体发给 owner 原子执行；`WATCH` 通过 `cluster.txwatch` 从 owner 读取版本号；
  - 直连模式且 slot 在远端 → 返回 `MOVED`。
- 跨 slot 的多键命令（`MSET/DEL/RENAME` 等）仍走 TCC + Raft 决定，不是通用事务。

> 边界：回滚 undo 日志仍在内存；如果进程在事务执行过程中崩溃，未提交的缓冲不会写 AOF。
> `appendfsync everysec` 仍可能丢最后约 1 秒已提交事务（AOF 协议本身的持久性窗口）。

---

## 9. 持久化：AOF

`aof/aof.go`：

```go
aofChan   chan *payload  // 容量 1<<20，异步队列
pausingAof sync.Mutex    // 重写期间暂停正常写入
currentDB  int           // 当前库，切库时自动补写 SELECT
```

写入流程：

```
SaveCmdLine → aofChan → listenCmd（后台协程）→ writeAof
  ├─ 库号变化 → 先写 SELECT
  ├─ 写命令字节到文件
  └─ appendfsync=always 时立即 fsync；everysec 由定时器每秒 fsync；no 交给 OS
```

重写（`aof/rewrite.go`）：

```
StartRewrite（暂停写入 + 记录当前文件大小）
  → DoRewrite：把当前数据写成最小命令集到 tmp 文件
     （fork 式：重写期间的新写入同时追加到 tmp，避免丢命令）
  → FinishRewrite：tmpFile.Sync() → Rename → fsync(dir) → 重开文件
```

**崩溃安全**：`tmp → fsync → rename → fsync(dir)`，避免断电后出现「文件名已换、内容为空」的 AOF。

---

## 10. 主从复制

`database/replication_master.go` / `replication_slave.go`：

| 组件 | 作用 |
|---|---|
| `replId + offset` | 标识一次复制流及进度；offset 为**绝对字节偏移**，只增不减 |
| `replBacklog` | FIFO 缓冲，默认上限 **64MB**；超限 copy-on-trim 裁剪最旧字节并推进 `beginOffset` |
| `replAofListener` | 写命令只做内存追加 + 非阻塞唤醒发送协程，不在 AOF 写盘协程里做网络 IO |
| `replicationSender` | 独立协程负责把 backlog 增量写给副本；单副本写超时 30s，慢副本断开重连 |
| `PSYNC` | 增量（发 `+CONTINUE` + backlog）或全量（按需生成 RDB 快照 + 从快照 offset 起的 backlog） |
| `REPLCONF ACK` | 从节点周期上报已处理 offset |

语义：**异步复制**——主节点写入 backlog 后立即回客户端，不等 ACK。
因此主节点故障时可能丢「尚未传到从节点」的尾部数据。

### 10.1 压测中暴露并修复的复制/关闭并发问题

- **ABBA 死锁**：AOF 写盘协程持 `pausingAof` 后在复制回调里申请 `masterStatus.mu`；
  `rewriteRDB` 持 `masterStatus.mu` 后调 `RemoveListener` 申请 `pausingAof`。
  高写入下会死锁，AOF 队列写满后所有写命令卡在分片锁上，节点连读都挂。
  现在统一为 `pausingAof -> masterStatus.mu`，通过 `Persister.ReplaceListener`
  在同一临界区替换 listener/backlog；`stopMaster` 也先摘 listener 再锁 masterStatus。
- **backlog 重写后 offset 归零**：`beginOffset` 推进但 `currentOffset` 从 0 开始，
  且心跳 `ping` 绕过了 listener 直接写旧 backlog，导致新旧流 offset 错位，
  副本解析到 `$128` 后流损坏。现在 offset 绝对单调、心跳走
  `Persister.AppendRawToListeners`（与写命令同一临界区），并去掉周期性重建 RDB：
  backlog 超限只裁剪，只有副本请求全量同步时才生成新 RDB，按快照 offset 补发后续命令。
- **慢副本反压**：原实现 AOF 写盘协程同步写副本连接，慢副本会卡死 AOF 队列。
  现在复制发送独立成协程并带写超时；backlog 裁剪用新数组拷贝，避免覆盖正在发送的旧切片。
- **关闭竞态**：`Close` 与并发 `SaveCmdLine` 可能出现 `send on closed channel`。
  `Persister` 增加 `sendMu/closed`，关闭前排空在途投递，关闭后写入安全丢弃。
- **副本清理与重建**：连接关闭时从 `slaveMap/waitSlaves/onlineSlaves` 清理；
  全量同步创建的临时 persister 必须 Close 后再 rename，且重建后的 persister 要
  `StartAutoRewrite()`，否则副本 AOF 无限增长；连接失败保持 slave 身份并退避重试，
  不会再调用 `slaveOfNone` 静默降级成 master。
- **故障转移旧主降级**：`FSM.changed` 原本从未接到 watcher，导致旧主重启后停留在
  master 角色。现在 `FSM.changed -> watcher.watch -> onFailover -> slaveof` 真正生效，
  旧主会以副本身份回归并走全量同步。

---

## 11. 集群实现要点

| 机制 | 实现 |
|---|---|
| 分片 | **16384 slot**，`CRC16(hashtag) % 16384`（与 Redis 客户端一致）；支持 `{tag}` |
| 路由 | `Relay`：目标是自己则本地执行，否则从连接池借客户端转发 |
| 元数据 | Raft（hashicorp/raft + bbolt）复制 slot 归属、节点、主从、迁移/故障事件 |
| 迁移 | dirtyKeys 记录 + 收尾加锁补传，保证迁移期间不丢写 |
| 事务 | TCC（Try/Confirm/Cancel）处理跨 slot 的 mset/del/rename |
| 故障转移 | 心跳超时（10s）→ 新 leader **按 repl_offset 选最新副本** → 提升 → Raft 提议切路由 |
| 写屏障 | `cluster-fencing-timeout`：失联超时后拒绝写，防脑裂 |
| 连接工厂 | `dict.MakeConcurrent` 存连接池；finalizer 正确关闭被淘汰连接 |

详细时序见 `docs/cluster-design.md`。

---

## 12. 性能工程（实测）

| 优化前 | 优化后 |
|---|---|
| SET P=32：237,807 QPS | **468,188 QPS** |
| GET P=32：— | **651,205 QPS** |
| Syscall 占 CPU 49.7% | **9.4%** |

其余实测：

| 维度 | 数据 |
|---|---|
| 并发拐点 | c=1: 25k → c=50: 136k → c=400: 186k（p99 5.8ms） |
| value 大小 | 10B: 510k → 10KB: 138k → 100KB: 28k（≈2.8GB/s） |
| 每 key 内存 | 1M keys 增量 ≈ 559 B/key |
| maxclients=10 | 20 连接 → 10 成功 / 10 拒绝 |
| maxmemory=50MB | 超限写拒绝、读放行 |

---

## 13. 可靠性工程

| 能力 | 实现 |
|---|---|
| 连接上限 | accept 路径校验 `maxclients`（std/gnet 双实现） |
| 内存上限 | 200ms 采样 `HeapAlloc`，超限按 noeviction 拒绝写 |
| AOF 崩溃安全 | 重写 tmp→fsync→rename→fsync(dir) |
| 配置健壮性 | 缺 `appendfilename` 回退默认名而非 panic |
| 集群防脑裂 | 写屏障（fencing） |
| 竞态 | `-race` 覆盖 datastruct / tcp / std server / cluster（gnet 库自身除外） |

---

## 14. 关键代码路径速查

| 主题 | 文件:位置 |
|---|---|
| accept / maxclients | `tcp/server.go` `ListenAndServe` |
| 命令循环与批 flush | `redis/server/std/server.go` `Handle` |
| 输出缓冲 / 幂等关闭 | `redis/connection/conn.go` |
| RESP 解析 | `redis/parser/parser.go` `parse0` |
| 命令表 | `database/router.go` |
| 执行入口 | `database/server.go` `Exec` |
| 多库 / TTL / 版本 | `database/database.go` |
| 分片字典 | `datastruct/dict/concurrent.go` |
| 键级锁排序 | `datastruct/lock/lock_map.go` `toLockIndices` |
| quicklist | `datastruct/list/quicklist.go` |
| 跳表 | `datastruct/sortedset/skiplist.go` |
| 事务 | `database/transaction.go` |
| AOF | `aof/aof.go`、`aof/rewrite.go` |
| 复制 | `database/replication_master.go`、`replication_slave.go` |
| 集群路由 | `cluster/core/utils.go` `Relay` |
| 选主 / 写屏障 | `cluster/core/replica_manager.go`、`fencing.go` |
| 迁移 | `cluster/core/migration.go` |
| Raft FSM | `cluster/raft/fsm.go` |
