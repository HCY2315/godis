#!/usr/bin/env python3
"""Generate a Grafana dashboard JSON for godis.

Run: python3 deploy/grafana/generate.py
"""
import json
import os

DS = {"type": "prometheus", "uid": "${datasource}"}
INSTANCE = 'instance=~"$instance"'


def target(expr, legend, ref="A"):
    return {"expr": expr, "legendFormat": legend, "refId": ref, "datasource": DS}


def timeseries(pid, title, x, y, w, h, targets, unit="short", desc=""):
    return {
        "id": pid,
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {
            "defaults": {
                "custom": {"lineWidth": 1, "fillOpacity": 8, "showPoints": "never"},
                "unit": unit,
            },
            "overrides": [],
        },
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
        "targets": targets,
    }


def stat(pid, title, x, y, w, h, targets, unit="short", thresholds=None, desc=""):
    return {
        "id": pid,
        "type": "stat",
        "title": title,
        "description": desc,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "thresholds": {
                    "mode": "absolute",
                    "steps": thresholds
                    or [
                        {"color": "green", "value": None},
                        {"color": "red", "value": 80},
                    ],
                },
            },
            "overrides": [],
        },
        "options": {
            "colorMode": "value",
            "graphMode": "area",
            "justifyMode": "auto",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        },
        "targets": targets,
    }


panels = [
    timeseries(
        1,
        "QPS by command",
        0, 0, 12, 8,
        [target(f"sum by (cmd) (rate(godis_commands_total{{{INSTANCE}}}[1m]))", "{{cmd}}")],
        desc="命令级 QPS。跨节点事务（mset/mget）会明显低于单 key 命令。",
    ),
    stat(
        2,
        "Error rate",
        12, 0, 4, 8,
        [
            target(
                f'sum(rate(godis_command_errors_total{{{INSTANCE}}}[5m])) / '
                f'sum(rate(godis_commands_total{{{INSTANCE}}}[5m]))',
                "error rate",
            )
        ],
        unit="percentunit",
        thresholds=[
            {"color": "green", "value": None},
            {"color": "yellow", "value": 0.001},
            {"color": "red", "value": 0.01},
        ],
        desc="错误回复占比；>1% 需要排查。",
    ),
    stat(
        3,
        "Connected clients",
        16, 0, 4, 8,
        [target(f"godis_connected_clients{{{INSTANCE}}}", "clients")],
        desc="当前连接数（std 与 gnet 共用计数）。",
    ),
    stat(
        4,
        "Raft leader",
        20, 0, 4, 8,
        [target(f"sum(godis_cluster_raft_is_leader{{{INSTANCE}}})", "leaders")],
        thresholds=[
            {"color": "red", "value": None},
            {"color": "green", "value": 1},
        ],
        desc="集群中 raft leader 的数量，正常应为 1。",
    ),
    timeseries(
        5,
        "p99 latency by command",
        0, 8, 12, 8,
        [
            target(
                f"histogram_quantile(0.99, sum by (le,cmd) "
                f"(rate(godis_command_duration_seconds_bucket{{{INSTANCE}}}[1m])))",
                "{{cmd}}",
            )
        ],
        unit="s",
        desc="命令执行 p99（进入 Exec 到生成回复，不含网络读写）。",
    ),
    timeseries(
        6,
        "Memory (used vs maxmemory)",
        12, 8, 12, 8,
        [
            target(f"godis_used_memory_bytes{{{INSTANCE}}}", "used"),
            target(f"godis_maxmemory_bytes{{{INSTANCE}}}", "maxmemory"),
        ],
        unit="bytes",
        desc="used 为 Go HeapAlloc；maxmemory=0 表示不限制。",
    ),
    timeseries(
        7,
        "Replication connected slaves",
        0, 16, 8, 8,
        [target(f"godis_replication_connected_slaves{{{INSTANCE}}}", "{{instance}}")],
        desc="主节点视角的在线副本数。",
    ),
    timeseries(
        8,
        "Replica max lag",
        8, 16, 8, 8,
        [target(f"godis_replication_max_lag_seconds{{{INSTANCE}}}", "{{instance}}")],
        unit="s",
        desc="在线副本中最大的 ACK 延迟；持续 >10s 需要排查。",
    ),
    timeseries(
        9,
        "Keys",
        16, 16, 8, 8,
        [target(f"godis_keys{{{INSTANCE}}}", "{{instance}}")],
        desc="所有 DB 的 key 总数。",
    ),
    timeseries(
        10,
        "Write rejected (by reason)",
        0, 24, 12, 8,
        [
            target(
                f"sum by (reason) (rate(godis_write_rejected_total{{{INSTANCE}}}[1m]))",
                "{{reason}}",
            )
        ],
        desc="no_replicas / oom / readonly_slave。",
    ),
    stat(
        11,
        "TCC pending",
        12, 24, 6, 8,
        [target(f"sum(godis_cluster_tcc_pending{{{INSTANCE}}})", "pending")],
        thresholds=[
            {"color": "green", "value": None},
            {"color": "yellow", "value": 1},
            {"color": "red", "value": 10},
        ],
        desc="未完成的 TCC 决定数；持续非零需要看 cluster.tcc.stats。",
    ),
    timeseries(
        12,
        "TCC decisions / recovered",
        18, 24, 6, 8,
        [
            target(f"sum(rate(godis_cluster_tcc_decisions_total{{{INSTANCE}}}[1m]))", "decisions/s"),
            target(f"sum(rate(godis_cluster_tcc_recovered_total{{{INSTANCE}}}[1m]))", "recovered/s"),
            target(
                f"sum(rate(godis_cluster_tcc_recovery_failures_total{{{INSTANCE}}}[1m]))",
                "failures/s",
            ),
        ],
        desc="decisions 是正常提交；recovered 是崩溃恢复补提交；failures 持续增长需要告警。",
    ),
    timeseries(
        13,
        "Redirects and fencing",
        0, 32, 12, 8,
        [
            target(f"sum(rate(godis_cluster_moved_total{{{INSTANCE}}}[1m]))", "MOVED/s"),
            target(f"sum(rate(godis_cluster_ask_total{{{INSTANCE}}}[1m]))", "ASK/s"),
            target(f"sum(rate(godis_cluster_tryagain_total{{{INSTANCE}}}[1m]))", "TRYAGAIN/s"),
            target(f"sum(rate(godis_cluster_crossslot_total{{{INSTANCE}}}[1m]))", "CROSSSLOT/s"),
            target(
                f"sum(rate(godis_cluster_fencing_rejected_total{{{INSTANCE}}}[1m]))",
                "fencing rejected/s",
            ),
        ],
        desc="直连模式下 MOVED 应接近 0；fencing>0 说明节点与 leader 失联。",
    ),
    timeseries(
        14,
        "Migrations & decommission",
        12, 32, 12, 8,
        [
            target(f"sum(godis_cluster_migrating_tasks{{{INSTANCE}}})", "tasks"),
            target(f"max(godis_cluster_draining{{{INSTANCE}}})", "decommissioning"),
        ],
        desc="进行中的 slot 迁移任务数。",
    ),
    timeseries(
        15,
        "Evictions & memory over limit",
        0, 40, 24, 8,
        [
            target(
                f"sum(rate(godis_evicted_keys_total{{{INSTANCE}}}[1m]))",
                "evicted keys/s",
            ),
            target(
                f"max(godis_memory_over_limit{{{INSTANCE}}})",
                "over limit",
            ),
        ],
        desc="淘汰速率与当前是否超 maxmemory（noeviction 下超限会拒绝写入）。",
    ),
    timeseries(
        16,
        "AOF size",
        0, 48, 12, 8,
        [
            target(f"max(godis_aof_size_bytes{{{INSTANCE}}})", "size"),
            target(f"max(godis_aof_base_size_bytes{{{INSTANCE}}})", "base size"),
        ],
        unit="bytes",
        desc="当前 AOF 大小与自动重写基线（base size）。",
    ),
    timeseries(
        17,
        "AOF rewrites",
        12, 48, 12, 8,
        [
            target(
                f"sum(rate(godis_aof_rewrite_total{{{INSTANCE}}}[5m]))",
                "rewrites/s",
            ),
            target(
                f"sum(rate(godis_aof_rewrite_failures_total{{{INSTANCE}}}[5m]))",
                "failures/s",
            ),
            target(
                f"max(godis_aof_rewrite_in_progress{{{INSTANCE}}})",
                "in progress",
            ),
        ],
        desc="AOF 自动/手动重写速率、失败率和是否进行中。",
    ),
]

dashboard = {
    "annotations": {"list": []},
    "editable": True,
    "fiscalYearStartMonth": 0,
    "graphTooltip": 1,
    "id": None,
    "links": [],
    "liveNow": False,
    "panels": panels,
    "refresh": "5s",
    "schemaVersion": 39,
    "tags": ["godis", "redis"],
    "templating": {
        "list": [
            {
                "current": {"selected": True, "text": "Prometheus", "value": "Prometheus"},
                "hide": 0,
                "includeAll": False,
                "label": "Prometheus",
                "multi": False,
                "name": "datasource",
                "options": [],
                "query": "prometheus",
                "refresh": 1,
                "regex": "",
                "skipUrlSync": False,
                "type": "datasource",
            },
            {
                "allValue": ".*",
                "current": {"selected": True, "text": "All", "value": "$__all"},
                "datasource": DS,
                "definition": 'label_values(up{job="godis"}, instance)',
                "hide": 0,
                "includeAll": True,
                "label": "Instance",
                "multi": True,
                "name": "instance",
                "options": [],
                "query": {
                    "query": 'label_values(up{job="godis"}, instance)',
                    "refId": "StandardVariableQuery",
                },
                "refresh": 2,
                "regex": "",
                "skipUrlSync": False,
                "sort": 1,
                "type": "query",
            },
        ]
    },
    "time": {"from": "now-15m", "to": "now"},
    "timepicker": {},
    "timezone": "browser",
    "title": "Godis Overview",
    "uid": "godis-overview",
    "version": 1,
    "weekStart": "",
}

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "godis-dashboard.json")
with open(out, "w") as f:
    json.dump(dashboard, f, indent=2, ensure_ascii=False)
    f.write("\n")
print("wrote", out)
