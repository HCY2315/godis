# Grafana 面板

`godis-dashboard.json` 是一个可直接导入的 Grafana 面板，覆盖：

- 命令 QPS / 错误率 / p99 延迟；
- 连接数、内存（used vs maxmemory）、key 总数；
- 复制：在线副本数、最大 ACK 延迟；
- 写保护：`no_replicas` / `oom` / `readonly_slave` 拒绝；
- 集群：raft leader 数、TCC pending / 恢复失败、迁移任务、MOVED/CROSSSLOT/fencing。

## 导入

1. 确保 Prometheus 已经在抓取 godis：

   ```yaml
   scrape_configs:
     - job_name: godis
       static_configs:
         - targets: ["10.0.0.11:9100", "10.0.0.12:9100", "10.0.0.13:9100"]
   ```

2. Grafana → Dashboards → New → Import → 上传 `godis-dashboard.json`；
3. 选择 Prometheus 数据源，变量 `Instance` 默认 `All`。

JSON 由 `generate.py` 生成，修改面板后重新执行：

```bash
python3 deploy/grafana/generate.py
```

## Provisioning（可选）

把面板作为代码部署：

```yaml
# /etc/grafana/provisioning/dashboards/godis.yaml
apiVersion: 1
providers:
  - name: godis
    orgId: 1
    folder: godis
    type: file
    disableDeletion: false
    options:
      path: /var/lib/grafana/dashboards
```

```bash
cp godis-dashboard.json /var/lib/grafana/dashboards/
systemctl restart grafana-server
```

## 面板说明

| 面板 | 关键 PromQL |
|---|---|
| QPS by command | `sum by (cmd)(rate(godis_commands_total[1m]))` |
| Error rate | `errors / total` |
| p99 latency | `histogram_quantile(0.99, ..._bucket)` |
| Memory | `godis_used_memory_bytes` vs `godis_maxmemory_bytes` |
| Replica max lag | `godis_replication_max_lag_seconds` |
| TCC pending | `sum(godis_cluster_tcc_pending)` |
| TCC recovered/failures | `rate(godis_cluster_tcc_recovered_total)` 等 |
| Redirects/fencing | `rate(godis_cluster_moved_total)` 等 |

告警规则示例见 [`docs/monitoring.md`](../../docs/monitoring.md) 第 3 节。
