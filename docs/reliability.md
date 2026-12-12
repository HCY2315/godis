# 数据可靠性（P0）：WAIT 与 min-replicas-to-write

> 目标：把「主节点写完就返回」的纯异步复制，改造成业务可以主动要求
> **“至少 N 个副本确认收到”** 的写路径，并能在副本不足时**拒绝写入**，
> 从而把主节点故障时的数据丢失窗口从“无上限”收窄到“可控”。

本文对应生产化清单里的 P0 第一项，包含设计、实现细节、配置方式、
实测结果与已知边界。

---

## 1. 为什么需要这一项

Godis 原有的复制模型是**纯异步**：

```
客户端 ── SET k v ──▶ 主节点
                        │  ① 写内存
                        │  ② 追加 AOF / backlog
                        └─ +OK ──▶ 客户端
                        │
                        └──（稍后）──▶ 副本
```

用 Redis 的话说，主节点在数据到达副本之前就回复了客户端。问题有两个：

1. **主节点宕机**：还没复制出去的命令会永久丢失；
2. **副本全部掉线**：主节点仍继续接受写入，等于在“裸奔”，
   一旦主节点故障，这段时间的数据没有第二份。

Redis 提供的两个配套机制正好对应这两个问题：

| 机制 | 作用 |
|---|---|
| `WAIT numreplicas timeout` | 客户端主动等待：至少 N 个副本确认到“当前 offset”才返回 |
| `min-replicas-to-write / min-replicas-max-lag` | 主节点被动约束：健康副本不足时直接拒绝写命令 |

Godis 现在两者都支持，语义对齐 Redis。

---

## 2. 配置

```ini
# 主节点至少要有 N 个「健康副本」才接受写入；不足时写命令返回 NOREPLICAS。
# 0 表示关闭（默认）。生产建议 1（一主一从）或 2（一主两从）。
min-replicas-to-write 1

# 副本最近一次 REPLCONF ACK 超过该秒数即视为「不健康」。
# 0 表示不检查延迟，只看是否在线。
min-replicas-max-lag 10
```

说明：

- 这两项只影响**主节点**的写命令；
- 只约束“真的会修改数据”的命令（见 3.3），不会误伤 `INFO`、`REPLCONF`
  这类元命令，否则副本无法 ACK、监控无法读取，会把自己锁死；
- 配置为 `0` 时行为与改造前完全一致，**默认关闭**，向后兼容。

使用示例：

```bash
# 1) 确认副本身份与健康状态
INFO replication
# role:master
# connected_slaves:1
# slave0:ip=127.0.0.1,port=7398,state=online,offset=51,lag=0
# master_repl_offset:51
# min_replicas_to_write:1
# min_replicas_max_lag:10

# 2) 写入并等待副本确认
SET k hello
WAIT 1 1000      # 返回实际确认的副本数：1

# 3) 副本全部掉线后
SET k2 v2
# -NOREPLICAS Not enough good replicas to write.
```

---

## 3. 实现细节

### 3.1 复制 offset 的准确记账

`WAIT` 的核心是“副本是否确认到了这个 offset”。为此主节点维护两份 offset：

| 字段 | 含义 | 谁更新 |
|---|---|---|
| `slave.sentOffset` | 主节点**已经发送**到哪个位置 | 发送复制流时 |
| `slave.offset` | 副本**已经 ACK 确认**到哪个位置 | 收到 `REPLCONF ACK` 时 |
| `backlog.currentOffset` | 主节点当前复制流末尾 | 每条写命令 / 心跳进 backlog |

改造前只有一个 `offset`，发送时直接把它设成当前偏移，于是“已发送”被当成
“已确认”——`WAIT` 会立刻误判成功。现在严格区分：

```
sentOffset  = 发到哪了
offset      = 对方确认到哪了
WAIT 判定   = offset >= 调用时刻的 currentOffset
```

### 3.2 ACK 频率与 WAIT 延迟

- 副本每 **1 秒**发送一次 `REPLCONF ACK <offset>`（对齐 Redis 的常规节奏）；
- 主节点执行 `WAIT` 时，还会主动向所有在线副本发送
  `REPLCONF GETACK *`，要求**立即**回 ACK。

如果没有 `GETACK`，`WAIT` 最坏要等 1 秒才看到新 ACK。
现在典型情况是几毫秒内返回。

> 实现注意：副本接收到 `GETACK` 时正处于复制主循环中（持有 `slaveStatus.mutex`），
> 因此 ACK 必须异步发送，否则会自锁。

### 3.3 “健康副本”的判定

副本必须同时满足：

1. 状态为 `online`（已完成全量/增量同步）；
2. 最近一次 ACK 距今不超过 `min-replicas-max-lag` 秒（该配置为 0 则跳过）。

刚上线的副本会获得一个 ACK 基线时间，否则会因 `lastAckTime` 为零被误判为不健康，
导致刚挂上副本时写入仍被拒绝。

### 3.4 哪些命令会被写约束拦截

新增 `database.IsDataWriteCommand`：

- 普通命令：未标记 `readonly` 的即视为写命令（`SET`、`DEL`、`HSET`…）；
- 特殊命令（`INFO`/`AUTH`/`REPLCONF`/`SUBSCRIBE`…）：默认**不算**写命令；
- 例外：`FLUSHALL` / `FLUSHDB` 明确修改数据，按写命令处理。

原因很直接：如果 `REPLCONF ACK` 被 `NOREPLICAS` 拦截，副本永远无法变得“健康”，
约束就再也无法满足。

### 3.5 事务路径

`MULTI/EXEC` 里的命令绕过单命令入口，因此 `ExecMulti` 也补了一次检查：
事务中只要包含写命令，就要求健康副本数达标，否则整个 `EXEC` 返回 `NOREPLICAS`。

### 3.6 修复的一个隐藏死锁

加入“每秒 ACK”后暴露出一个旧问题：**全量同步时没有 Flush 输出缓冲**。

副本在收到 `FULLRESYNC`/RDB 之前不会发送任何命令，而主节点把
`FULLRESYNC + RDB + backlog` 写进了带缓冲的 `bufio.Writer` 却没有 Flush，
原本依赖“副本下一次发命令时顺带 Flush”。这是一个互相等待的死锁：

```
主节点：数据在缓冲区，等副本发命令来触发 Flush
副本  ：等主节点把 FULLRESYNC/RDB 发过来
```

现在全量/增量同步在写完后都显式 Flush（`masterFullReSyncWithSlave`、
`masterTryPartialSyncWithSlave`），并且复制流每批发送后也立即 Flush，
复制延迟不再依赖 ACK 节奏。

### 3.7 并发安全

- `sentOffset` 的读写用 `slaveClient.sendMu` 串行化。AOF 回调和 `masterCron`
  都可能触发发送，不加锁会重复发送同一段 backlog，造成副本数据错乱；
- `offset` / `lastAckTime` 的更新持 `masterStatus.mu` 写锁（原实现用读锁写字段，
  与 `WAIT`/健康检查并发读构成数据竞争）；
- `Wait`、`HasEnoughReplicas`、`INFO replication` 均持读锁读取。

---

## 4. 集群模式

- 每个集群节点内部仍是 `database.Server`，因此 `min-replicas-to-write`
  在**每个节点**独立生效：某个分片的主节点没有健康副本时，该分片的写会返回
  `NOREPLICAS`；
- `WAIT` 已注册到集群命令表，但**只在本节点执行**：它等待当前节点自己的副本确认。
  跨分片的“全局同步”没有实现（Redis Cluster 也没有）；
- 若业务需要多分片共同确认，需要对每个 slot owner 分别调用 `WAIT`。

---

## 5. 实测（同机，一主一从）

配置：

```ini
# master
appendonly yes
min-replicas-to-write 1
min-replicas-max-lag 2      # 为了快速验证「超时后拒绝写」故意调小
```

| 步骤 | 结果 |
|---|---|
| 启动主节点、无副本 | `SET k v` → `-NOREPLICAS Not enough good replicas to write.` |
| 无副本 `WAIT 1 200` | `:0`（200ms 超时） |
| 挂载副本后 `INFO replication` | `connected_slaves:1`、`port=7398`、`lag=0` |
| `SET k hello` | `+OK` |
| `WAIT 1 1000` | `:1` |
| 副本 `GET k` | `hello` |
| 杀掉副本，等待 > max-lag | `SET k2 v2` → `NOREPLICAS`；`WAIT` → `:0` |
| 重启副本并重新 `SLAVEOF` | `SET k3 v3` → `+OK`；`WAIT` → `:1`；副本读到 `v3` |

此外提供了一个可重复执行的崩溃演练脚本：

```bash
# 写入 → 等 everysec 落盘 → kill -9 → 重启 → 校验 DBSIZE 与 WAIT
BIN=./godis PORT=7399 ROUNDS=1000 ./scripts/aof-crash-drill.sh
```

实测输出（300 条写入）：

```
DBSIZE(before) = :300
DBSIZE(after)  = :300
WAIT 1 200 -> :0
PASS: kill -9 后 AOF 重放恢复 :300 个 key，WAIT 语义正常
```

结论：

- 写约束、WAIT、ACK 上报、故障后恢复都按预期工作；
- 副本掉线后，主节点会在 `min-replicas-max-lag` 窗口内继续接受写入
  （与 Redis 一致），超过窗口后拒绝；
- 全程无 panic、无死锁。

---

## 6. 仍然存在的边界（未解决）

1. **本质仍是异步复制**：`WAIT` 只保证“调用时刻”的副本确认，
   不保证后续写入；要强一致仍需 Raft/同步复制。
2. **WAIT 不持久化**：它只是连接上的同步等待，不参与 AOF/Raft。
3. **coordinator 崩溃**：`WAIT` 没返回时客户端无法得知副本是否收到，
   需要业务按幂等重试处理。
4. **TCC 事务状态仍未持久化**（P0 的下一项），协调者崩溃仍可能部分提交。
5. **没有 `min-replicas-to-write` 的动态配置命令**，只能改配置文件重启。
6. **ACK 是单条连接上的控制命令**，不进入 backlog，因此不占复制 offset；
   这与 Redis 的 `GETACK` 语义一致。
7. **集群没有跨分片 WAIT**，也没有 `WAIT` 的 slot 路由。

---

## 7. 后续（P0 剩余项）

1. TCC 事务状态写入 Raft，协调者重启后能继续提交/回滚；
2. AOF 默认开启 + 崩溃恢复演练脚本；
3. 故障演练：杀主、网络分区、磁盘满、AOF 写失败、迁移中断；
4. 可观测性：Prometheus 指标（复制延迟、`NOREPLICAS` 次数、WAIT 超时次数）。

---

## 8. 相关代码

| 文件 | 作用 |
|---|---|
| `database/replication_master.go` | `Wait`/`execWait`、`HasEnoughReplicas`、ACK 处理、`GETACK`、全量/增量同步 Flush |
| `database/replication_slave.go` | 每秒 ACK、握手、`sendAck2Master` 的并发安全 |
| `database/server.go` | 写约束入口、`WAIT` 分发、`ExecMulti` 检查、复制定时任务 |
| `database/router.go` | `IsDataWriteCommand` |
| `database/commandinfo.go` | `WAIT` 命令注册 |
| `database/replication_wait_test.go` | WAIT / 健康副本 / 写约束的单元测试 |
| `cluster/commands/cluster_cmd.go` | 集群模式下的 `WAIT` |
| `example.conf` | 配置示例 |
| `scripts/aof-crash-drill.sh` | kill -9 + AOF 重放的可重复演练脚本 |
