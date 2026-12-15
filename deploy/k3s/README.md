# Godis on k3s（单节点 + Prometheus/Grafana）

## 1. 镜像

运行镜像是最小 `scratch` 镜像，只包含静态编译的 `godis` 和配置。

快速构建（推荐，避免拉取 Go 基础镜像）：

```bash
cd /home/chaoyue/code/go/godis
mkdir -p /tmp/godis-image
CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags='-s -w' -o /tmp/godis-image/godis .
cp deploy/k3s/godis.conf /tmp/godis-image/godis.conf
cat >/tmp/godis-image/Dockerfile <<'DOCKER'
FROM scratch
COPY godis /godis
COPY godis.conf /etc/godis/godis.conf
ENV CONFIG=/etc/godis/godis.conf
EXPOSE 6379 9100
ENTRYPOINT ["/godis"]
DOCKER
docker build -t godis:local-v3 /tmp/godis-image
```

导入 k3s containerd（k3s 的 socket 属于 root，这里用 Docker 启一个临时
root 容器执行 k3s 自带静态 ctr）：

```bash
docker save godis:local-v3 -o /tmp/godis-image.tar
docker run --rm \
  -v /run/k3s:/run/k3s \
  -v /usr/local/bin/k3s:/k3s:ro \
  -v /tmp/godis-image.tar:/godis.tar:ro \
  debian:bookworm-slim /k3s ctr -n k8s.io images import /godis.tar
```

## 2. 部署

```bash
kubectl apply -f deploy/k3s/namespace.yaml \
  -f deploy/k3s/pvc.yaml \
  -f deploy/k3s/configmap.yaml \
  -f deploy/k3s/deployment.yaml \
  -f deploy/k3s/service.yaml
kubectl -n godis rollout status deploy/godis
```

访问：

| 用途 | 地址 |
|---|---|
| Redis（宿主机） | `127.0.0.1:30379` |
| Redis（集群内） | `godis.godis.svc.cluster.local:6379` |
| Metrics（宿主机） | `http://127.0.0.1:30177/metrics` |
| Metrics（集群内） | `godis.godis.svc.cluster.local:9100/metrics` |

当前配置：

- AOF `everysec`，显式 `appendfilename /data/appendonly.aof`（必须写绝对路径，
  否则 scratch 镜像的工作目录 `/` 会让 AOF 落在容器层，Pod 重建即丢数据）；
- `/data` PVC（local-path）、单副本；
- `strategy: Recreate`：避免新旧 Pod 同时挂同一个 RWO PVC；
- CPU limit 8 / memory 2Gi；
- 容量保护：`maxmemory 1280mb` + `maxmemory-policy noeviction`（留约 700MB 给 Go 运行时/AOF）；
- AOF 自动重写：`auto-aof-rewrite-percentage 100`、`min-size 128mb`。

### 自动重写验证

用低阈值（1% / 64mb）实测：

```text
auto AOF rewrite triggered: size=206906663 base=185608903 min=67108864 percent=1
206MB -> 97MB
godis_aof_rewrite_total 1
godis_aof_base_size_bytes 97138676
```

生产配置已恢复为 `100% / 128mb`。同时修复了重写收尾中
「tmpFile 在 fsync 前被 Close」的问题，并串行化重写/SAVE/复制 RDB 维护操作。

### 容量保护

```conf
maxmemory 1280mb
maxmemory-policy noeviction
```

超过 `maxmemory` 后读继续、写返回 OOM 错误，不会直接把容器打到 OOMKill；
`godis_maxmemory_bytes` / `godis_memory_over_limit` 可监控。

实测（128MB、noeviction、1KB value）：

```text
1,000,000 次 SET 尝试：
  accepted ≈ 194k
  OOM rejected = 805,663
  err_sample = OOM command not allowed when used memory > 'maxmemory'
读命令正常
DEL / FLUSHDB 正常（清理命令不被 OOM 拒绝）
FLUSHDB 后 GC 复核，memory_over_limit 归 0，SET 恢复成功
```

### AOF 自动重写压力测试

低阈值（1%/64MB）下持续写入：

- 单次 1KB value 300k 写入触发重写：372MB → 53MB；
- 多轮 1.5M 写入共触发 4 次重写，`rewrite_failures_total=0`；
- 客户端 P=1 p99 0.75ms，无明显抖动。

### 重要：CPU limit 会影响 Go 的 GOMAXPROCS

实测同一镜像、同一压测客户端：

| limit | SET P=32 | GET P=32 | SET P=1 p99 |
|---|---:|---:|---:|
| 2 CPU | 377k | 698k | ~20 ms |
| 8 CPU | **1.16M** | **2.15M** | **0.71 ms** |

Godis 是多核并发引擎；把容器限制在 2 核会同时限制 Go runtime 的并行度，
吞吐会被压到约 1/3，尾延迟明显变差。生产请按节点核数设置 limit，
不要把 Godis 当成单核 Redis 来限 2 核。

## 3. Prometheus

现有 `monitoring/prometheus-config` 增加 job：

```yaml
      - job_name: godis
        kubernetes_sd_configs:
          - role: pod
            namespaces:
              names: [godis]
        relabel_configs:
          - source_labels: [__meta_kubernetes_pod_label_app]
            action: keep
            regex: godis
          - source_labels: [__meta_kubernetes_pod_ip]
            target_label: __address__
            regex: (.+)
            replacement: $1:9100
          - source_labels: [__meta_kubernetes_pod_name]
            target_label: instance
          - target_label: service
            replacement: godis
```

告警组见 `deploy/k3s/alerts-godis.yml`。修改 ConfigMap 后：

```bash
kubectl -n monitoring rollout restart deploy/prometheus
```

验证：

```bash
curl -s 'http://127.0.0.1:30091/api/v1/targets' | grep -o '"job":"godis"[^}]*"health":"up"'
```

## 4. Grafana

面板：`deploy/grafana/godis-dashboard.json`，已导入为 **Godis Overview**：

```text
http://127.0.0.1:30030/d/godis-overview/godis-overview
```

面板 datasource 使用固定 uid `prometheus`。

## 5. Redis SDK 连接

单节点模式兼容 RESP2，官方 go-redis 可直接连：

```go
rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:30379"})
rdb.Ping(ctx)                 // PONG
rdb.Set(ctx, "k", "v", 0)    // OK
rdb.Get(ctx, "k")            // v
rdb.Do(ctx, "VADD", ...)     // 向量命令用 Do
```

> 数据模型是 Redis 子集：没有 Lua/Streams/ACL/TLS/RESP3；集群模式请使用
> Godis 的 `CLUSTER`/MOVED 路由，不能直接套用 Redis Cluster 的全部运维工具。


## 6. 单节点压测（k3s，limit=8，AOF 开启）

P=32、c=100、value 100B，直连 Pod IP：

| 操作 | QPS | p50 | p99 |
|---|---:|---:|---:|
| SET | 1,163,937 | 1.52 ms | 20.7 ms |
| GET | 2,149,212 | 0.53 ms | 18.9 ms |
| HSET | 893,924 | 1.79 ms | 26.2 ms |
| HGET | 2,077,136 | 0.58 ms | 21.4 ms |
| SADD | 1,188,468 | 1.64 ms | 15.7 ms |
| SISMEMBER | 1,999,781 | 0.61 ms | 20.7 ms |
| ZADD | 877,402 | 1.95 ms | 20.3 ms |
| ZSCORE | 1,932,121 | 0.55 ms | 15.9 ms |
| LRANGE | 911,877 | 1.26 ms | 27.7 ms |

P=1、c=50：SET 293k、GET 251k、HSET 231k、HGET 258k、ZADD 277k。

服务端 Prometheus 直方图 p50 ≈ 0.051 ms、p99 ≈ 0.385 ms；
客户端看到的 15–28 ms p99 主要是 NodePort/客户端排队，不是服务端执行时间。

注意：容器内存和磁盘来自本机，以上是单机 k3s 实测，不是跨机扩展结果。


## 7. 第二轮重压测（limit=8）

### 并发/流水线扫描

| 配置 | SET QPS | GET QPS |
|---|---:|---:|
| c=100, P=32 | 965k | 1.93M |
| c=200, P=32 | 982k | 1.90M |
| c=200, P=64 | **1.08M** | **2.18M** |
| c=400, P=64 | 907k | 1.99M |

400 连接时客户端/宿主调度开始成为瓶颈，QPS 反而下降。

### 大 value（4KB）

| 操作 | QPS | p99（客户端） |
|---|---:|---:|
| SET | 502k | 27.8 ms |
| GET | 434k | 38.3 ms |

### 200k key 容量

- SET 400k 次：**1.05M QPS**
- GET 300k 次：**1.86M QPS**

### 向量检索（20k × 128，HNSW）

- P=1，c=50：**88k QPS**，p50 0.30 ms
- P=32，c=100：**111k QPS**，p50 19 ms（批内排队）

### AOF 重写与持久化

- 重写前 AOF：**644 MB**（`BGREWRITEAOF` 后 **32 MB**）
- 压测后：285,002 keys，AOF 约 **154 MB**，内存约 **320 MB**
- 删除 Pod 重建后：
  - `DBSIZE` 285,002 → **285,002**
  - 抽样 key、值均一致
- 服务端命令直方图 p99 ≈ **0.5 ms**

> 命令行工具在 c=400/P=64 时的 p99 包含客户端排队；判断服务端延迟以
> Prometheus `godis_command_duration_seconds` 为准。
