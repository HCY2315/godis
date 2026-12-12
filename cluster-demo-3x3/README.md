# Godis 三主三从本地集群

这个目录用于在一台服务器上启动 **3 个 master + 3 个 slave** 的 Godis 集群。

> 当前 Godis 的集群是「服务端代理 + Raft 元数据 + 单机主从复制」。
> 客户端连接任意节点即可，不需要 Redis Cluster 的 MOVED/ASK。

## 拓扑

| 节点 | 端口 | 角色 | 主节点 | Raft 端口 |
|---|---:|---|---|---:|
| node-a | 7001 | master（seed） | - | 27001 |
| node-b | 7002 | master | - | 27002 |
| node-c | 7003 | master | - | 27003 |
| node-a-slave | 7004 | slave | 127.0.0.1:7001 | 27004 |
| node-b-slave | 7005 | slave | 127.0.0.1:7002 | 27005 |
| node-c-slave | 7006 | slave | 127.0.0.1:7003 | 27006 |

对应关系：

```
node-a (7001) ── node-a-slave (7004)
node-b (7002) ── node-b-slave (7005)
node-c (7003) ── node-c-slave (7006)
```

3 个 master 最终大约各负责 341 个 slot（实际常见为 342 / 342 / 340）。
slave 不拥有 slot，只复制对应 master 的全部数据。

## 配置规则

Godis 通过配置推断角色，没有单独的 `role=master` 字段：

| 配置 | 含义 |
|---|---|
| `cluster-as-seed yes` | 创建新集群的种子节点，初始拥有全部 1024 个 slot |
| 不写 `master-in-cluster` | 作为 master 加入，初始 0 个 slot，等待 rebalance |
| 写 `master-in-cluster <地址>` | 作为该 master 的 slave 加入，复制其数据 |

所以：

- `node-a.conf` 有 `cluster-as-seed yes`
- `node-b.conf`、`node-c.conf` 没有 `master-in-cluster`，所以是 master
- `node-a-slave.conf` 等有 `master-in-cluster`，所以是对应 master 的 slave

**master 不需要配置自己的 slave 列表**，slave 只需要配置自己的 master。

## 启动

```bash
cd cluster-demo-3x3
./start.sh
```

脚本会：

1. 编译当前仓库为 `bin/godis`
2. 先启动 seed `node-a`
3. 再启动 `node-b`、`node-c`
4. 等待 rebalance
5. 最后启动三个 slave

每个节点的数据和日志在：

```
data/<node>/
data/<node>/logs/
```

## 查看状态

```bash
./status.sh
```

如果本机有 `redis-cli`，会额外显示 `godis_mode` 和本地 `dbsize`。

手动连接：

```bash
redis-cli -p 7001
```

没有 `redis-cli` 也可以用任意 Redis 客户端，连接 `127.0.0.1:7001` 到 `7006` 任意端口。

## 停止

```bash
./stop.sh
```

先停 slave，再停 master。

## 验证

写入：

```bash
redis-cli -p 7001 set hello world
redis-cli -p 7002 get hello
redis-cli -p 7003 get hello
```

无论 key 最终属于哪个 master，通过任意节点都能访问。

查看各节点本地数据量：

```bash
for p in 7001 7002 7003 7004 7005 7006; do
  echo -n "$p: "
  redis-cli -p "$p" dbsize
done
```

注意：`DBSIZE` 是**本地视角**，不是全集群聚合。

## 故障转移测试

先确认对应 slave 已经完成复制，然后杀掉一个 master：

```bash
kill -9 "$(cat data/node-a/pid)"
```

大约 10 秒后，`node-a-slave` 会被提升为新 master：

- `node-a` 的 slot 会路由到 `node-a-slave`
- 其他 slave 会改为跟随新 master

观察日志：

```bash
tail -f data/node-a-slave/logs/godis-*.log
tail -f data/node-b/logs/godis-*.log
```

> 注意：复制是异步的，故障转移可能丢尾部写入。

## 已验证

本目录在当前仓库上实际跑过：

- 6 个节点都能启动并 `PING`
- 3 个 master 完成自动 rebalance
  - 日志中可以看到 `512 slots` 的初次迁移，以及后续两个 `170 slots` 的迁移
  - 最终接近 `342 / 342 / 340`
- 写入 `single:1` 后，可以通过任意节点读取
- `kill -9` 掉 `node-c`（master）后，约 10~13 秒：
  - `node-c-slave` 被提升为新 master
  - 仍然可以通过 `node-a`、`node-b`、`node-c-slave` 读到 `single:1`

## 已知问题

测试中发现在**高频连续写入**时，主从复制可能失步：

```text
replication_slave.go ... unexpected payload: $2
```

slave 随后会重连并尝试 partial sync。少量写入、正常读写场景可以工作，但大量连续写入时复制稳定性还需要继续修。

另外，为了能正常启动 3 个 master，本目录的测试过程中修复了
`cluster/core/migration.go` 里 `importingTask` 一直不释放、导致三主 rebalance 卡住的问题。

## 重置集群

```bash
./stop.sh
rm -rf data
./start.sh
```

## 注意事项

1. **6 个节点 = 6 个 Raft voter，quorum = 4。**
   挂 1~2 个节点通常还能工作；挂 3 个会失去 Raft quorum。

2. **Godis 不会自动给 master 分配 slave。**
   这里的“一主一从”是手动配置出来的。

3. **slave 不承担读流量。**
   正常路由仍然去 master；slave 主要用于故障转移。

4. **所有节点必须使用同一个 `requirepass`（如果启用）。**
   当前配置注释掉了密码。

5. **`announce-host` 必须是其他节点可达的地址。**
   本目录全部在一台机器上，所以用 `127.0.0.1`。
   如果节点分布在多台机器，请改成实际 IP，并同步修改 `cluster-seed` 和 `master-in-cluster`。

6. **这是本地演示配置，不是生产配置。**
   迁移失败恢复、TCC 状态持久化、AOF 错误处理等仍有不完善之处。
