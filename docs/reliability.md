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

## 4.5 TCC 事务状态持久化（Raft）

### 4.5.1 旧模型的问题：部分提交

跨节点多键命令（MSET/MGET/RENAME…）使用 TCC（Try-Confirm-Cancel）：
prepare 在各节点锁住 key 并记录 undo log，全部成功后由协调者逐个发送 commit。

旧实现里「提交决定」只存在于协调者内存中，一旦协调者在提交过程中崩溃：

```
节点 A：已 commit（数据已写入）
节点 B：只 prepare（数据未写、锁最终被看门狗释放）
```

结果是**部分提交**，数据永久不一致。

### 4.5.2 新协议：先持久化决定，再提交

```
1. 协调者向所有参与者发送 prepare（锁 key、记录 undo log）
2. 全部成功 → 把 commit 决定写入 Raft（xN 副本持久化）   ← 提交点
3. 向所有参与者发送 commit（幂等；失败也继续尝试其它节点）
4. 全部确认后，批量删除决定（异步，不阻塞客户端）
```

关键点：

- **决定写入 Raft 之前**：没有任何节点提交数据，失败可以安全回滚；
- **决定写入 Raft 之后**：事务只能提交，绝不允许回滚，由 leader 恢复协程保证最终完成；
- `commit`/`rollback` 都是幂等的：重复执行安全，恢复协程可以无限重试。

### 4.5.3 崩溃恢复

| 崩溃时机 | 恢复行为 |
|---|---|
| prepare 阶段崩溃 | 没有决定，各节点看门狗释放锁，事务安全中止 |
| 决定已写入、commit 发到一半 | leader 每秒扫描未完成决定，向所有参与者重发 commit |
| 参与者重启，内存事务丢失 | 从本地 Raft FSM 取出决定中的真实命令，重新加锁并补做 |
| 协调者节点永久下线 | 新 leader 接管恢复（决定在所有节点都有副本） |
| 超过 10 分钟仍无法完成 | 记录错误并放弃，避免决定无限增长（需人工介入） |

实现细节：

- Raft FSM 新增 `TccDecisions` 状态（含参与者列表、每方真实命令、创建时间），
  并纳入快照，节点重启后仍能看到未完成事务；
- 恢复协程**只在 raft leader** 上运行，避免多个节点重复驱动同一事务；
- 恢复重放使用「1s 限时加锁 + ExecWithLock」，
  避免被僵尸事务的 key 锁无限阻塞；
- commit 失败时**继续提交其它参与者**，防止剩余节点锁住 key 长达 30s，
  引发锁风暴（这是实测中把吞吐拖垮的元凶，已修复）。

### 4.5.4 运维命令

```bash
cluster.tcc.stats
# pending:0
# pending:1
# finaltx001:commit:3     # txId:commit|abort:已存在秒数
```

`pending:0` 表示没有悬挂事务。生产建议纳入监控：持续非零或年龄持续增长需要告警。

### 4.5.5 代价

恢复与提交路径做过两轮优化：

- **决定批量提交**：并发事务的 commit 决定合并成一条 Raft 日志（最多 64 条/批）；
- **commit 并行**：决定持久化后，各参与者的 commit 并行发送，把 N 个串行 RTT 降为约 1 个；
- **删除决定异步批量**，不占客户端路径。

即便如此，每次跨节点事务仍需 **1 次 Raft 共识**；实测关闭 Raft 决策可提升约 30%~40%，
说明一致性持久化是剩余的主要成本。
同机 3 节点实测（c=50, P=32）：

| 操作 | 改造前 | 改造后 |
|---|---|---|
| MSET（跨 slot） | ~26,500 QPS | **~10,000–13,500 QPS** |
| MGET（跨 slot） | ~26,800 QPS | **~13,000–15,500 QPS** |

p99 仍在 6–8ms，err=0；单 key 命令（SET/GET 等）完全不受影响（~96k QPS）。

结论：这是为「不出现部分提交」付出的合理代价。
**跨 slot 多键本来就是慢路径**，生产应优先用 `{hashtag}` 把 key 放到同一 slot，
走单节点快路径（单机 40 万+ QPS）。

### 4.5.6 顺带修复：连接池死连接

故障演练中发现：节点重启后，集群连接池仍缓存着旧 TCP 连接，
导致对恢复节点持续报 `client closed`，恢复永远无法完成。

修复：

- `client.Client` 增加 `IsClosed()`；
- `BorrowPeerClient` 借出后发现已关闭 → `pool.Discard` 销毁并重建（最多重试一次）。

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

### 5.1 自动化混沌演练

`scripts/chaos-drills.sh` 固化了三类故障场景（无需 root、无需 redis-cli）：

```bash
BIN=./godis ./scripts/chaos-drills.sh            # 全部
BIN=./godis ./scripts/chaos-drills.sh pause-replica
```

| 场景 | 做法 | 期望 |
|---|---|---|
| `pause-replica` | `SIGSTOP` 副本进程，超过 `min-replicas-max-lag` | 写返回 `NOREPLICAS`；`SIGCONT` 后写恢复、副本自动追上 |
| `truncate-aof` | `kill -9` 后把 AOF 截断 5 字节（半条命令） | 重启不 panic，保留有效前缀（实测 99/100） |
| `kill-during-rewrite` | `BGREWRITEAOF` 进行中 `kill -9` | 重启不 panic，数据完整（实测 3000/3000） |

实测输出：

```
PASS: 副本假死 → 写拒绝（NOREPLICAS）→ 恢复 → 自动追上
PASS: AOF 截断后正常重启，保留 99/100 个 key，无 panic
PASS: AOF 重写中 kill -9 后重启，恢复 3000/3000 个 key，无 panic
```

### 5.2 需要 root / 独立机器的演练（手动）

以下场景需要真实的内核/磁盘故障，脚本不做自动化，建议在预发环境执行：

1. **真实网络分区**：用 `iptables` 阻断节点间端口，验证
   - 写屏障触发（`godis_cluster_fencing_rejected_total` 增长）；
   - 恢复网络后 `cluster.tcc.stats` 归零、复制延迟回落。

   ```bash
   iptables -A INPUT -p tcp --dport 7501 -j DROP   # 阻断 raft
   iptables -A INPUT -p tcp --dport 7401 -j DROP   # 阻断 redis
   # 演练结束后删除规则
   ```

2. **磁盘满**：用 loop 设备/小容量 tmpfs 作为 `dir`，写到写满为止，
   验证服务不 panic、AOF 报错可见、恢复空间后写入恢复。

   ```bash
   dd if=/dev/zero of=/tmp/godis-disk.img bs=1M count=32
   mkfs.ext4 /tmp/godis-disk.img
   mount -o loop /tmp/godis-disk.img /mnt/godis
   # 配置 dir /mnt/godis 后启动
   ```

3. **迁移中断**：3 节点集群启动后，在 `godis_cluster_migrating_tasks > 0` 时
   `kill -9` 目标节点，重启后确认 slot 归属收敛、`DBSIZE` 总量正确、
   无悬挂 TCC 决定。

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
4. **TCC 决定有 10 分钟恢复上限**：参与者长期不可用时决定会被放弃并告警；
   极端情况下（看门狗已释放锁、期间又有其它事务写入同一 key）恢复重放可能覆盖新值。
5. **TCC 恢复依赖 Raft**：单机模式没有跨节点事务，不受影响；
   集群模式下 Raft 不可用会直接拒绝跨节点事务（安全优先）。
6. **没有 `min-replicas-to-write` 的动态配置命令**，只能改配置文件重启。
7. **ACK 是单条连接上的控制命令**，不进入 backlog，因此不占复制 offset；
   这与 Redis 的 `GETACK` 语义一致。
8. **集群没有跨分片 WAIT**，也没有 `WAIT` 的 slot 路由。

---

## 7. 后续（P0 剩余项）

1. AOF 默认开启策略 + 崩溃恢复演练纳入 CI（脚本已提供）；
2. 故障演练：已提供 `pause-replica` / `truncate-aof` / `kill-during-rewrite`
   自动化脚本；网络分区、磁盘满、迁移中断仍需按 5.2 在预发环境手动执行；
3. ~~可观测性：Prometheus 指标~~ —— 已完成，见 [monitoring.md](./monitoring.md)
   （复制延迟、`NOREPLICAS`、WAIT 超时、TCC pending 等均已暴露）；
4. TCC 决定恢复上限、重试次数做成可配置，并补充告警文档。

---

## 8. AOF 默认策略（生产建议）

### 决定

- **默认仍保持 `appendonly no`**：与 Redis 一致，避免开发/测试环境凭空产生文件；
- **集群模式自动启用 persister**（复制强依赖 AOF），无需用户配置；
- 单机/主从在生产环境**必须显式开启**，否则重启会丢全部数据。

为了不让这个“默认关闭”变成静默故障，新增了启动警告：

```
[WARN] appendonly is disabled: data will be lost on restart.
       Set 'appendonly yes' for production (see example-production.conf)
```

完整生产模板见 [`example-production.conf`](../example-production.conf)。

### fsync 策略选择

| 策略 | 最多丢失 | 吞吐 | 适用 |
|---|---|---|---|
| `always` | 0（单条命令级） | 最低 | 金额/订单等不可丢数据 |
| `everysec` | ~1 秒 | 高 | **推荐默认** |
| `no` | 由 OS 决定（可能几十秒） | 最高 | 可重放的缓存/离线数据 |

### 容量与重写

- AOF 只追加，文件会持续增长；请监控 `godis_aof_size_bytes`；
- 定期（如低峰期）执行 `BGREWRITEAOF` 压缩文件；
- `dir` 使用独立磁盘，预留至少 2 倍数据量空间（重写期间新旧文件并存）；
- 重写期间发生崩溃已由 `scripts/aof-crash-drill.sh` / `chaos-drills.sh` 覆盖。

### 已存量数据开启 AOF 的步骤

1. 确认 `dbfilename` 指向当前数据快照（若之前用 RDB）；
2. 配置 `appendonly yes` + `appendfilename`；
3. 重启：由于 AOF 文件不存在，会先加载 RDB，再开始追加新命令；
4. 用 `DBSIZE` / 抽样 `GET` 校验数据；
5. 观察 `godis_aof_enabled=1`、`godis_aof_size_bytes` 开始增长；
6. 立即做一次 `BGREWRITEAOF`，生成紧凑的基线文件。

### 相关指标

| 指标 | 说明 |
|---|---|
| `godis_aof_enabled` | 1=已开启 AOF |
| `godis_aof_size_bytes` | 当前 AOF 文件大小（用于容量告警） |

---

## 9. 相关代码

| 文件 | 作用 |
|---|---|
| `database/replication_master.go` | `Wait`/`execWait`、`HasEnoughReplicas`、ACK 处理、`GETACK`、全量/增量同步 Flush |
| `database/replication_slave.go` | 每秒 ACK、握手、`sendAck2Master` 的并发安全 |
| `database/server.go` | 写约束入口、`WAIT` 分发、`ExecMulti` 检查、复制定时任务 |
| `database/router.go` | `IsDataWriteCommand` |
| `database/commandinfo.go` | `WAIT` 命令注册 |
| `database/replication_wait_test.go` | WAIT / 健康副本 / 写约束的单元测试 |
| `cluster/commands/cluster_cmd.go` | 集群模式下的 `WAIT` |
| `cluster/core/tcc.go` | TCC 决定持久化、幂等 commit/rollback、leader 恢复、批量清理 |
| `cluster/raft/fsm.go` | `TccDecisions` 状态、事件与快照 |
| `cluster/commands/tcc_utils.go` | doTcc：先写决定再提交、提交全部参与者 |
| `cluster/commands/rename.go` | RENAME/RENAMENX 同样走持久化决定 |
| `cluster/core/tcc_test.go` | commit/rollback 幂等性测试 |
| `cluster/raft/fsm_tcc_test.go` | TCC 决定的 Apply/查询/快照/删除测试 |
| `example.conf` | 配置示例 |
| `example-production.conf` | 生产推荐配置（AOF/写约束/指标/集群） |
| `scripts/aof-crash-drill.sh` | kill -9 + AOF 重放的可重复演练脚本 |
| `scripts/chaos-drills.sh` | 副本假死 / AOF 截断 / 重写中崩溃的混沌演练 |
| `lib/metrics/*` | Prometheus 指标与 `/metrics` 端点 |
| `docs/monitoring.md` | 指标清单、告警规则、排查手册 |
