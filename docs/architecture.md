# Godis 整体架构

> 配套图：`docs/architecture.svg`（Graphviz 生成，源文件 `docs/architecture.dot`）
> 集群深入设计见：`docs/cluster-design.md`
> 具体实现细节（并发、IO、锁、AOF、复制）见：`docs/internals.md`
> 与 Redis 的差异（兼容边界）见：`docs/vs-redis.md`

![Godis 整体架构](./architecture.svg)

---

## 1. 一句话结构

Godis 是**分层 + 面向接口**的结构：

```
客户端 → 网络层(tcp/gnet) → 协议层(parser/protocol/connection)
      → 统一引擎接口 interface/database.DB
          ├─ 单机实现 database.Server
          └─ 集群实现 cluster.Cluster（内部复用 database.Server + Raft）
      → 数据结构(datastruct) / 持久化(aof) / 复制 / 发布订阅
```

**关键设计**：网络层与存储引擎之间只依赖 `interface/database.DB` 这一个接口，
所以**换网络层（std ↔ gnet）或换引擎（单机 ↔ 集群）都不需要改命令逻辑**。

---

## 2. 分层视图

```mermaid
flowchart TB
    subgraph C[客户端]
        CLI[redis-cli / Redis 客户端]
    end

    subgraph N[网络层 tcp/ + redis/server/]
        STD[std 服务端<br/>一连接一协程]
        GNET[gnet 服务端<br/>epoll 事件驱动]
    end

    subgraph P[协议层 redis/]
        PAR[parser<br/>RESP 解析]
        PRO[protocol<br/>回复编码]
        CON[connection<br/>会话状态 + 输出缓冲]
    end

    DBIF[[interface/database.DB<br/>Exec / AfterClientClose / Close]]

    subgraph S[单机引擎 database/]
        SRV[Server<br/>多库 · TTL · 慢日志]
        ROUTER[router / exec<br/>命令表与分派]
        DBOBJ[DB<br/>dict + 过期表]
        REPL[replication<br/>主从复制]
    end

    subgraph CL[集群引擎 cluster/]
        CLU[Cluster<br/>slot 路由 + Relay]
        RAFT[raft + FSM<br/>元数据共识]
        TCC[TCC 跨节点事务]
        RM[replicaManager<br/>心跳/故障转移]
        RB[rebalance<br/>slot 迁移]
    end

    subgraph DS[数据结构 datastruct/]
        DICT[dict 并发哈希]
        LIST[list quicklist]
        ZSET[sortedset 跳表]
        SET[set / bitmap]
        VEC[vectorset Flat + HNSW]
        LOCK[lock 键级锁]
    end

    subgraph PS[持久化 aof/]
        PER[Persister<br/>AOF + fsync]
        REW[rewrite<br/>tmp→fsync→rename]
        RDB[rdb 生成/加载]
    end

    SUPP[pubsub · config · lib]

    CLI --> STD & GNET
    STD --> PAR
    GNET --> PAR
    STD --> PRO
    STD & GNET --> CON
    STD & GNET --> DBIF
    DBIF -.实现.-> SRV
    DBIF -.实现.-> CLU
    SRV --> ROUTER --> DBOBJ
    DBOBJ --> DICT & LIST & ZSET & SET & VEC & LOCK
    SRV --> PER --> REW & RDB
    SRV --> REPL
    CLU --> RAFT & TCC & RM & RB
    CLU -.本地执行.-> SRV
    SRV --> SUPP
```

---

## 3. 各层职责

| 层 | 包 | 职责 | 关键类型/文件 |
|---|---|---|---|
| 入口 | `main.go` | 读配置、按 `use-gnet`/`cluster-enable` 选择网络层与引擎 | `defaultProperties` |
| 网络 | `tcp/` | 只负责 accept、信号、连接生命周期 | `ListenAndServe`、`Config` |
| 网络 | `redis/server/std/` | 每连接一个 goroutine，解析→执行→回复 | `Handler.Handle` |
| 网络 | `redis/server/gnet/` | 基于 gnet 的 epoll 回调模型 | `OnOpen/OnTraffic/OnClose` |
| 协议 | `redis/parser/` | RESP 协议解析（std 同步 / 流式 / gnet） | `ParseNext`、`ParseStream`、`ParseV2` |
| 协议 | `redis/protocol/` | 回复类型与编码 | `StatusReply`、`BulkReply`… |
| 协议 | `redis/connection/` | 会话状态 + 输出缓冲（批量 flush） | `Connection` |
| 接口 | `interface/database/` | 引擎统一接口 | `DB`、`DBEngine` |
| 接口 | `interface/redis/` | 连接与回复抽象 | `Connection`、`Reply` |
| 接口 | `interface/tcp/` | `Handler` 接口 | `Handle`、`Close` |
| 单机 | `database/` | 多库、命令分派、TTL、事务、慢日志、复制 | `Server`、`DB`、`router.go` |
| 集群 | `cluster/core/` | slot 路由、Relay 转发、迁移、TCC、故障转移 | `Cluster` |
| 集群 | `cluster/raft/` | Raft 元数据共识与 FSM | `Node`、`FSM` |
| 集群 | `cluster/commands/` | 集群专属命令（mset/del/rename 的 TCC 版本等） | — |
| 数据结构 | `datastruct/` | 并发哈希、quicklist、跳表、集合、位图、向量集合、锁 | `dict.ConcurrentDict`、`sortedset.SortedSet`、`vectorset.Set` |
| 持久化 | `aof/` | AOF 追加/重写/加载、RDB 生成 | `Persister`、`RewriteCtx` |
| 支撑 | `pubsub/` | 发布订阅 | `Hub` |
| 支撑 | `config/`、`lib/` | 配置解析、日志、连接池、时间轮、同步工具 | — |

---

## 4. 一次请求的生命周期（std 网络层）

```mermaid
sequenceDiagram
    participant C as 客户端
    participant T as tcp.ListenAndServe
    participant H as std.Handler
    participant P as parser
    participant DB as database.DB
    participant E as Server / Cluster

    C->>T: TCP 连接
    T->>T: accept，检查 maxclients
    T->>H: go Handle(conn)
    H->>H: connection.NewConn（分配 16KB 输出缓冲）
    H->>P: ParseNext(reader)（同步）
    P-->>H: Payload{CmdLine}
    H->>H: 认证/写屏障/内存检查
    H->>DB: Exec(cmdLine)
    DB->>E: 分派到命令实现
    E-->>DB: Reply
    DB-->>H: Reply
    H->>H: 写入 bufio（不立即 syscall）
    H->>C: 批处理结束 Flush → write
```

要点：

1. **解析与执行在同一个连接协程**（`ParseNext` 同步解析），避免每命令一次 channel 往返；
2. **回复先进 `bufio.Writer`**，一批处理完才真正 `write`（这是性能关键，见 `cluster-design.md` 第 14 节）；
3. 每个连接一个 `connection.Connection`，承载 MULTI/WATCH/SELECT/订阅等会话状态。

### 集群模式下的路由

```mermaid
flowchart LR
    A[客户端连任意节点] --> B[Cluster.Exec]
    B --> C{命令需要 key?}
    C -->|是| D[计算 slot = CRC16(hashtag)%16384]
    D --> E[PickNode: 查 raft FSM]
    E --> F{目标 == 自己?}
    F -->|是| G[LocalExec → database.Server]
    F -->|否| H[Relay: 连接池借出对端客户端并转发]
    C -->|跨 slot 多 key| I[TCC 分布式事务]
```

---

## 5. 存储与数据流

### 5.1 写入路径（单机）

```
命令 → DB.execWithLock
     → 修改 datastruct（dict/list/sortedset…）
     → db.addAof(cmdLine) → Persister.SaveCmdLine
        ├─ 追加到 AOF 文件（按 appendfsync 决定何时 fsync）
        └─ 分发给 replication listener → 主从复制 backlog → 从节点
```

### 5.2 启动加载

```
NewStandaloneServer
  ├─ appendonly? → LoadAof() 重放 AOF
  ├─ 否则有 RDB? → loadRdbFile() 加载快照
  └─ initMasterStatus / startReplCron / 慢日志 / maxmemory 采样
```

---

## 6. 关键接口（扩展点）

| 接口 | 位置 | 实现者 | 扩展方式 |
|---|---|---|---|
| `database.DB` | `interface/database/db.go` | `database.Server`、`cluster.Cluster` | 新引擎只需实现它 |
| `database.DBEngine` | 同上 | `database.Server` | 集群/事务/RDB 需要的能力 |
| `tcp.Handler` | `interface/tcp/handler.go` | `std.Handler` | 新网络层实现 Handle/Close |
| `redis.Connection` | `interface/redis/conn.go` | `connection.Connection`、`FakeConn` | — |
| `redis.Reply` | `interface/redis/reply.go` | `protocol.*Reply` | 新回复类型 |

### 常见开发入口

| 想做什么 | 去哪里 |
|---|---|
| 加一条命令 | `database/*.go` 里 `registerCommand`，并实现 `ExecFunc` |
| 加一种数据结构 | `datastruct/` 新包 + `database/` 里加命令文件 |
| 换/加网络层 | 实现 `tcp.Handler`，在 `main.go` 选择 |
| 加集群命令 | `cluster/commands/` 里 `RegisterCmd` |
| 调持久化策略 | `aof/`（fsync、重写）+ `config` |
| 调性能 | 输出缓冲、连接池、`datastruct` 锁粒度 |

---

## 7. 目录速查

```
main.go                 启动入口（配置 → 引擎 → 网络层）
config/                 配置解析（redis.conf 风格）
interface/              接口定义：DB / Connection / Reply / Handler
tcp/                    通用 TCP 服务器（accept、信号、优雅关闭）
redis/
  parser/               RESP 协议解析
  protocol/             RESP 回复类型与编码
  connection/           连接会话状态 + 输出缓冲
  client/               作为客户端连别的节点（集群转发/复制）
  server/std/           协程模型服务端
  server/gnet/          事件驱动模型服务端
database/               单机存储引擎（命令、TTL、事务、复制、持久化）
datastruct/             dict / list(quicklist) / set / sortedset(跳表) / vectorset(Flat + HNSW) / bitmap / lock
aof/                    AOF 持久化、重写、RDB 生成
cluster/                集群（core / raft / commands）
pubsub/                 发布订阅
lib/                    日志、连接池、时间轮、同步工具
docs/                   设计文档与架构图
third_party/rdb-study/  RDB 解析库的注释学习副本（通过 go.mod replace 引用）*
```

> \* `go.mod` 中的 `replace` 只影响本地构建；`third_party/rdb-study` 是加了详细中文注释的 rdb 库副本。

---

## 8. 重新生成架构图

```bash
cd docs
dot -Tsvg architecture.dot -o architecture.svg   # 需要 graphviz
dot -Tpng -Gdpi=110 architecture.dot -o architecture.png
```

修改 `architecture.dot` 后重新执行即可。
