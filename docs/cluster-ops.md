# 集群运维命令

> 目标：让扩缩容、下线节点、迁移进度查询不再只能依赖自动 rebalance，
> 而是有可观察、可干预的运维入口。

所有命令都通过任意节点执行；非 leader 会自动转发给 Raft leader。

---

## 1. 命令一览

| 命令 | 作用 |
|---|---|
| `CLUSTER INFO` | 集群健康、slot 覆盖、节点数、迁移任务数、TCC pending |
| `CLUSTER MIGRATIONS` | 当前迁移任务列表与进度 |
| `CLUSTER REBALANCE` | 立即触发一轮 rebalance |
| `CLUSTER DECOMMISSION <node-id>` | 把节点上的 slot 全部迁走，然后从集群元数据/Raft 移除 |
| `CLUSTER FORGET <node-id>` | 移除一个**没有 slot、没有副本**的节点（如宕机空节点） |

`node-id` 使用 `ip:port` 形式（raft 里就是 Redis 服务地址），例如
`10.0.0.12:7401`。

---

## 2. 示例

### 2.1 查看状态

```bash
$ CLUSTER INFO
# Cluster
cluster_enabled:1
cluster_state:ok
cluster_slots_assigned:16384
cluster_known_nodes:3
cluster_size:3
cluster_migrating_tasks:0
cluster_tcc_pending:0
```

- `cluster_state:fail` 表示 slot 没有全部覆盖（通常说明初始化/迁移异常）；
- `cluster_size` 是 master 数量；
- `cluster_migrating_tasks` 持续非零说明有迁移卡住。

### 2.2 查看迁移进度

```bash
$ CLUSTER MIGRATIONS
3f9c...  10.0.0.11:7401 -> 10.0.0.14:7401 slots=512 range=0-511
no migrating tasks        # 没有迁移时
```

单个迁移任务最多 512 个 slot（自动 rebalance 也会拆块），
便于观察进度并缩短 ASK 窗口。

### 2.3 手动 rebalance

```bash
$ CLUSTER REBALANCE
OK
```

适合：

- 刚加完节点、想立即触发迁移；
- 关闭了后台 cron 的场景；
- 运维窗口内主动整理负载。

### 2.4 下线节点（DECOMMISSION）

```bash
$ CLUSTER DECOMMISSION 10.0.0.14:7401
OK
```

执行流程（后台异步）：

1. 校验节点存在、没有副本、集群没有进行中的迁移；
2. 把该节点的 slot 按每批 512 个迁移到其它 master；
3. 每批完成后继续下一批；
4. 全部迁完后：
   - 通过 Raft 写入 `EventLeave`，清理节点/slot 元数据；
   - 从 Raft 配置中移除该 voter；
5. 期间 `godis_cluster_draining=1`，自动 rebalance 暂停。

进度观察：

```bash
CLUSTER MIGRATIONS
CLUSTER INFO      # cluster_known_nodes 逐渐减少
```

完成后**再停止该节点的进程**。节点被移除后，进程若仍在运行会不断尝试
联系集群，属于预期现象。

### 2.5 移除空节点（FORGET）

```bash
$ CLUSTER FORGET 10.0.0.14:7401
OK
```

限制（防止丢数据）：

- 节点必须没有 slot（否则请用 `DECOMMISSION`）；
- 节点不能还有副本；
- 不能移除当前节点；
- 不能移除最后一个 Raft voter；
- 有迁移进行中时拒绝执行。

适合清理：已经停掉的空 master、已解除复制的空 slave。

---

## 3. 扩缩容操作手册

### 3.1 扩容（加节点）

1. 启动新节点：

   ```ini
   cluster-enable yes
   raft-listen-address 0.0.0.0:16666
   raft-advertise-address 10.0.0.14:16666
   cluster-seed 10.0.0.11:7401
   ```

2. 节点自动 join，leader 的自动 rebalance 会把约 `16384/N` 个 slot 迁给它；
3. 用 `CLUSTER INFO` / `CLUSTER MIGRATIONS` 或 `godis_cluster_migrating_tasks`
   观察进度；
4. 验证：`DBSIZE` 总量、抽样读写、`CLUSTER SLOTS` 覆盖 16384。

### 3.2 缩容（下线节点）

1. 先处理副本：把该节点上的 replica 迁走/解除（`SLAVEOF NO ONE` 或故障转移），
   否则 `DECOMMISSION` 会拒绝；
2. `CLUSTER DECOMMISSION <node>`；
3. 观察 `CLUSTER MIGRATIONS` 直到 `no migrating tasks`、`cluster_known_nodes` 减少；
4. 确认客户端读写正常、数据量正确；
5. 停止并清理该节点。

### 3.3 替换故障节点

- 如果故障节点**没有 slot**（例如空 master/slave）：直接 `CLUSTER FORGET`；
- 如果故障节点**有 slot**：
  - 若有副本，先让副本故障转移接管 slot；
  - 然后 `CLUSTER FORGET` 旧节点（此时它已经无 slot）；
  - 原节点恢复后不要再以旧元数据加入，需清空其 raft 目录后重新加入。

> `CLUSTER FORGET` 不会“自动把 slot 分给别人”：有 slot 的节点必须先迁移，
> 这是为了避免静默丢数据。

---

## 4. 客户端注意

- 迁移窗口内仍可能出现短暂 `MOVED`/`ASK`；
- 建议客户端 `MaxRedirects` 设置为 5~10，并对可重试命令做有限重试；
- 运维命令本身不需要客户端支持 MOVED（任意节点会转发给 leader）。

---

## 5. 相关指标

| 指标 | 说明 |
|---|---|
| `godis_cluster_migrating_tasks` | 进行中的迁移任务数 |
| `godis_cluster_draining` | 1=正在 DECOMMISSION |
| `godis_cluster_ask_total` | 迁移窗口返回的 ASK 次数 |
| `godis_cluster_tryagain_total` | 目标未就绪返回的 TRYAGAIN 次数 |
| `godis_cluster_raft_is_leader` | 本节点是否 leader（运维命令最终落点） |

告警建议：

- `godis_cluster_migrating_tasks > 0` 持续 10 分钟；
- `godis_cluster_draining = 1` 持续 30 分钟（下线可能卡住）；
- `godis_cluster_tryagain_total` 持续快速增长（目标导入跟不上）。

---

## 6. 限制

1. 没有 `CLUSTER SETSLOT` 这类 slot 级手工操作；
2. 新节点仍由自己发起 join（配置 `cluster-seed`），暂不支持 `CLUSTER MEET`；
3. `DECOMMISSION` 要求节点没有副本，副本需要先单独处理；
4. 运维命令串行执行：同一时间只允许一个 `DECOMMISSION`/`REBALANCE`；
5. 迁移期间客户端需容忍短暂的 `MOVED`/`ASK` 抖动。
