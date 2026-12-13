# go-redis 端到端兼容性测试

用**官方 go-redis 客户端**验证 godis 的协议兼容性，而不是自研压测客户端。
这一步能提前发现「自研客户端看起来正常、标准客户端却连不上」的问题。

## 运行

```bash
# 仓库根目录
./scripts/e2e.sh

# 或指定已构建的二进制
GODIS_BIN=/path/to/godis ./scripts/e2e.sh

# 直接跑
cd tests/e2e
GODIS_BIN=/path/to/godis go test -v -count=1 ./...
```

测试会自动：

1. 在临时目录启动单机实例（随机端口）；
2. 启动 3 节点集群（Raft 引导 + 自动 rebalance）；
3. 跑完用例后清理进程与目录。

## 覆盖内容

| 用例 | 验证点 |
|---|---|
| `TestStandaloneClient` | 单机基础命令、pipeline、TTL、hash/list/set/zset、Vector Set（VADD/VSEARCH） |
| `TestClusterClient` | ClusterClient 路由、MOVED、pipeline、hashtag、CROSSSLOT、`CLUSTER SLOTS`、`CLUSTER KEYSLOT`、Vector Set 路由 |
| `TestClusterHashtagPipeline` | 同 slot 的集群 pipeline 与多键命令 |
| `TestClusterAskDuringMigration` | 3→4 节点扩容期间持续读写，验证 ASK/ASKING |
| `TestClusterOps` | `CLUSTER INFO/MIGRATIONS/REBALANCE/DECOMMISSION`，并验证下线后数据完整 |
| `TestClusterFailover` | 3 主 3 从杀主、副本提升、旧主重启降级（默认跳过，`GODIS_E2E_FAILOVER=1` 开启） |

关键点：go-redis 在本地按 **CRC16 % 16384** 计算 slot，
因此服务端必须使用相同的 slot 算法，否则会报 `Hash slot not served`。
本仓库已与 Redis Cluster 规范对齐（见 `lib/utils/slot.go`）。

## 迁移窗口说明

slot 迁移期间各节点的 Raft apply 存在毫秒级差异，标准客户端可能短暂收到
来回的 `MOVED`。测试会等待 `CLUSTER NODES` 连续两次一致后再跑基础用例；
生产客户端建议把 `MaxRedirects` 设为 5~10（go-redis 默认 3），
并对可重试命令做有限重试。

迁移收尾阶段会启用 ASK/ASKING（见 `cluster/core/asking.go`）：
`TestClusterAskDuringMigration` 在 3→4 节点扩容期间持续读写，
日志会输出实际发生的 `ASK/TRYAGAIN` 次数，并断言客户端零错误。

## 升级提示

旧版本 godis 使用 1024 个 slot（CRC32），与标准客户端不兼容。
升级到本版本后，**旧的集群元数据无法原地复用**：

1. 备份数据；
2. 停止所有节点；
3. 删除每个节点的 `raft` 数据目录（保留 AOF/RDB）；
4. 重新引导集群（数据会按新的 slot 分布重新迁移）。

服务启动时会检测到 1024-slot 元数据并直接报错，避免静默错乱。

## 依赖

- Go 1.21+
- `github.com/redis/go-redis/v9`（仅测试模块依赖，不影响主 module）
