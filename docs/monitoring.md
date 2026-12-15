# 可观测性：Prometheus 指标

> 目标：让「复制安全、写保护、TCC 事务、集群状态」这些可靠性能力在生产里
> 可监控、可告警，而不是只能靠 `INFO` 人工排查。

Godis 内置一个零依赖的 Prometheus 指标端点，输出标准 text exposition 格式，
可以直接被 Prometheus / VictoriaMetrics / OpenTelemetry Collector 抓取。

---

## 1. 开启方式

```ini
# 监听地址；为空表示关闭（默认关闭）
# 推荐只监听内网/回环地址，再由 Prometheus 抓取
metrics-address 127.0.0.1:9100
```

重启后访问：

```bash
curl -s http://127.0.0.1:9100/metrics | head
```

- 只有 `/metrics` 返回指标，其它路径返回 404；
- 默认不开启，避免无意中把内部状态暴露到公网；
- 没有认证/TLS，务必用防火墙或内网隔离。

Prometheus 抓取配置：

```yaml
scrape_configs:
  - job_name: godis
    scrape_interval: 5s
    static_configs:
      - targets:
          - 10.0.0.11:9100
          - 10.0.0.12:9100
          - 10.0.0.13:9100
```

---

## 2. 指标清单

### 2.1 命令

| 指标 | 类型 | 说明 |
|---|---|---|
| `godis_commands_total{cmd}` | counter | 命令执行总数（含内部转发到本节点的命令） |
| `godis_command_errors_total{cmd}` | counter | 返回错误回复的命令数 |
| `godis_command_duration_seconds{cmd}` | histogram | 命令执行耗时（进入 Exec 到生成回复） |

常用查询：

```promql
# 总 QPS（按命令）
sum by (cmd) (rate(godis_commands_total[1m]))

# 错误率
sum(rate(godis_command_errors_total[1m]))
  / sum(rate(godis_commands_total[1m]))

# p99 延迟（按命令）
histogram_quantile(0.99,
  sum by (le, cmd) (rate(godis_command_duration_seconds_bucket[1m])))
```

> 标签基数控制：只有命令表里注册过的命令才会成为独立标签，
> 未知/随机命令统一记为 `cmd="other"`，避免被恶意命令名打出高基数。

### 2.2 客户端 / 配置 / 键空间

| 指标 | 类型 | 说明 |
|---|---|---|
| `godis_connected_clients` | gauge | 当前连接数（std 与 gnet 共用计数） |
| `godis_max_clients` | gauge | 配置的 maxclients（0=不限） |
| `godis_maxmemory_bytes` | gauge | 配置的 maxmemory（0=不限） |
| `godis_keys` | gauge | 所有 DB 的 key 总数 |
| `godis_used_memory_bytes` | gauge | Go 堆使用量（与 maxmemory 判定同一口径） |

### 2.3 复制与写保护

| 指标 | 类型 | 说明 |
|---|---|---|
| `godis_replication_role_master` | gauge | 1=主节点，0=从节点 |
| `godis_replication_connected_slaves` | gauge | 在线副本数（主节点视角） |
| `godis_master_repl_offset` | gauge | 当前复制偏移量 |
| `godis_replication_max_lag_seconds` | gauge | 在线副本中最大的 ACK 延迟 |
| `godis_wait_total` | counter | `WAIT` 调用次数 |
| `godis_wait_timeout_total` | counter | 未达到要求副本数的 `WAIT` 次数 |
| `godis_write_rejected_total{reason}` | counter | 执行前被拒绝的写命令：`no_replicas` / `oom` / `readonly_slave` |
| `godis_memory_over_limit` | gauge | 1=已超 maxmemory（noeviction 下写被拒） |
| `godis_evicted_keys_total` | counter | 因 maxmemory 策略被淘汰的 key 数 |
| `godis_aof_enabled` / `godis_aof_size_bytes` | gauge | AOF 是否开启、文件大小 |
| `godis_aof_base_size_bytes` | gauge | 上次重写/启动时的 AOF 基线大小 |
| `godis_aof_rewrite_total` / `godis_aof_rewrite_failures_total` | counter | AOF 重写成功/失败次数 |
| `godis_aof_rewrite_in_progress` | gauge | 1=正在重写 |

### 2.4 集群

| 指标 | 类型 | 说明 |
|---|---|---|
| `godis_cluster_raft_is_leader` | gauge | 本节点是否为 Raft leader |
| `godis_cluster_tcc_pending` | gauge | 未完成的 TCC 决定数（关键健康指标） |
| `godis_cluster_tcc_decisions_total` | counter | 写入 Raft 的 commit 决定总数 |
| `godis_cluster_tcc_recovered_total` | counter | 由恢复协程完成的事务数 |
| `godis_cluster_tcc_recovery_failures_total` | counter | 恢复过程中 commit RPC 失败次数 |
| `godis_cluster_migrating_tasks` | gauge | 进行中的 slot 迁移任务数 |
| `godis_cluster_draining` | gauge | 1=正在执行 CLUSTER DECOMMISSION |
| `godis_cluster_moved_total` | counter | 返回给客户端的 `MOVED` 次数 |
| `godis_cluster_ask_total` | counter | 迁移窗口内返回给客户端的 `ASK` 次数 |
| `godis_cluster_tryagain_total` | counter | 目标节点尚未就绪时返回的 `TRYAGAIN` 次数 |
| `godis_cluster_crossslot_total` | counter | 返回给客户端的 `CROSSSLOT` 次数 |
| `godis_cluster_fencing_rejected_total` | counter | 被写屏障拒绝的写命令数 |

### 2.5 Go 运行时

`go_goroutines`、`go_memstats_alloc_bytes`、`go_memstats_sys_bytes`、
`go_memstats_heap_inuse_bytes`、`go_memstats_next_gc_bytes`、`go_gc_cycles_total`。

---

## 2.5 AOF 自动重写

```conf
# 当前 AOF >= max(min-size, base-size * (1 + percentage%)) 时自动重写
auto-aof-rewrite-percentage 100
auto-aof-rewrite-min-size 128mb
```

- `percentage 0` 关闭自动重写；
- `base-size` 在启动/上次重写完成时更新；
- 自动重写与手动 `BGREWRITEAOF`、`SAVE/BGSAVE`、复制全量快照串行执行；
- 指标见上一节 `godis_aof_rewrite_*`。

推荐告警：

```promql
increase(godis_aof_rewrite_failures_total[10m]) > 0
godis_aof_size_bytes > 800 * 1024 * 1024
```

## 2.6 Grafana 面板

仓库自带一个可直接导入的面板：

```
deploy/grafana/godis-dashboard.json   # 由 generate.py 生成
```

覆盖：

- QPS by command / 错误率 / p99 延迟；
- 连接数、内存（used vs maxmemory）、key 总数；
- 在线副本数、副本最大 ACK 延迟；
- 写拒绝原因（no_replicas / oom / readonly_slave）；
- raft leader 数、TCC pending / recovered / failures、迁移任务、MOVED/CROSSSLOT/fencing。

导入方式与 provisioning 示例见 [`deploy/grafana/README.md`](../deploy/grafana/README.md)。

---

## 3. 告警规则示例

```yaml
groups:
  - name: godis
    rules:
      - alert: GodisDown
        expr: up{job="godis"} == 0
        for: 1m
        labels: { severity: critical }
        annotations:
          summary: "Godis {{ $labels.instance }} is down"

      - alert: GodisNoReplicas
        expr: increase(godis_write_rejected_total{reason="no_replicas"}[5m]) > 0
        labels: { severity: critical }
        annotations:
          summary: "{{ $labels.instance }} is rejecting writes: no healthy replicas"

      - alert: GodisReplicaLag
        expr: godis_replication_max_lag_seconds > 10
        for: 2m
        labels: { severity: warning }
        annotations:
          summary: "{{ $labels.instance }} replica lag {{ $value }}s"

      - alert: GodisTccPending
        expr: godis_cluster_tcc_pending > 0
        for: 5m
        labels: { severity: critical }
        annotations:
          summary: "{{ $labels.instance }} has {{ $value }} unfinished TCC decisions"

      - alert: GodisTccRecoveryFailing
        expr: increase(godis_cluster_tcc_recovery_failures_total[5m]) > 10
        labels: { severity: critical }
        annotations:
          summary: "TCC recovery keeps failing on {{ $labels.instance }}"

      - alert: GodisHighErrorRate
        expr: |
          sum(rate(godis_command_errors_total[5m]))
            / sum(rate(godis_commands_total[5m])) > 0.01
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "command error rate > 1%"

      - alert: GodisFencing
        expr: increase(godis_cluster_fencing_rejected_total[1m]) > 0
        labels: { severity: critical }
        annotations:
          summary: "{{ $labels.instance }} lost contact with raft leader, writes rejected"

      - alert: GodisMemoryHigh
        expr: godis_used_memory_bytes > godis_maxmemory_bytes
        for: 2m
        labels: { severity: warning }
        annotations:
          summary: "used memory exceeds maxmemory (writes are rejected)"
```

> `godis_maxmemory_bytes` 为 0（未配置）时该告警不会触发。

---

## 4. 排查手册（Runbook）

### `godis_cluster_tcc_pending` 持续非零

1. `cluster.tcc.stats` 查看 txId 与年龄；
2. 检查 `godis_cluster_tcc_recovery_failures_total` 是否增长；
3. 确认所有参与者节点在线、`godis_connected_clients` 正常；
4. 若某节点长期不可用，决定会在 10 分钟后被放弃并记录
   `tcc decision ... exceeded max age`，需要人工核对数据并补偿。

### `godis_write_rejected_total{reason="no_replicas"}` 增长

1. `INFO replication` 看 `connected_slaves` / `lag`；
2. 检查副本进程、网络、`repl-timeout`；
3. 副本恢复后 ACK 会在 1s 内刷新，写自动恢复；
4. 紧急情况下可临时把 `min-replicas-to-write` 改为 0 并重启主节点
   （会重新引入丢数据风险，慎用）。

### `godis_cluster_fencing_rejected_total` 增长

本节点与 raft leader 失联，可能被网络分区隔离。先恢复网络，
确认 `godis_cluster_raft_is_leader` 与 `CLUSTER NODES` 状态，再观察写入是否恢复。

### `godis_replication_max_lag_seconds` 持续偏高

- 检查主节点写入量、网络带宽、副本磁盘；
- 确认 AOF `appendfsync` 策略是否拖慢副本；
- 若只是瞬间抖动（<10s），属正常。

---

## 5. 开销与边界

- 命令级指标只在配置了 `metrics-address`（启动 /metrics）时记录；
  未开启时命令热路径完全跳过计数器/直方图，单机 SET 约 **+8%**、GET 约 **+20%**；
- 慢日志阈值为负或容量为 0（关闭）时，不取命令时间戳；
- 开启指标后实测单机 SET（c=200, P=64）约 **-8%** 作为监控成本；
- Histogram 分桶固定为：100µs / 500µs / 1ms / 5ms / 10ms / 50ms / 100ms / 500ms / 1s / 5s；
- 不支持自定义标签、直方图动态分桶、Summary；
- `godis_keys` 是所有 DB 的总数，不区分 DB；
- 指标端点无认证/TLS，必须限制在内网；
- TCC/raft 指标是「本节点视角」，多节点部署时应对每个节点分别抓取。

---

## 6. 相关代码

| 文件 | 作用 |
|---|---|
| `lib/metrics/metrics.go` | 零依赖 Counter/Gauge/Histogram/Registry 与 `/metrics` handler |
| `lib/metrics/defs.go` | 全部指标定义 |
| `database/server.go` | 命令数、错误数、耗时、写拒绝原因埋点 |
| `database/metrics.go` | 复制/键空间 gauge 定期刷新 |
| `database/replication_master.go` | WAIT 计数、复制 gauge |
| `cluster/core/command.go` | 集群命令埋点 |
| `cluster/core/metrics.go` | raft / TCC / 迁移 gauge |
| `cluster/core/{redirect,fencing,tcc}.go` | MOVED / CROSSSLOT / 写屏障 / TCC 计数 |
| `main.go` | 启动 `/metrics` HTTP 服务与连接数 gauge |
