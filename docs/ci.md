# CI 与本地一键验证

> 目标：任何人（以及 GitHub Actions）用一条命令就能完成
> 「格式检查 → 编译 → 静态检查 → 单测 → race → 崩溃 Drill → 混沌 Drill」。

```bash
make ci            # 等价于 ./scripts/ci.sh
```

CI 配置在 `.github/workflows/ci.yml`，push / PR 时自动执行 `./scripts/ci.sh`。

---

## 1. 流水线包含什么

| 阶段 | 命令 | 说明 |
|---|---|---|
| gofmt | `gofmt -l` | 排除 `third_party/`，任何未格式化文件都会失败 |
| build | `go build ./...` | 全仓库编译 |
| vet | `go vet ./...` | 静态检查 |
| unit tests | `go test ./...` | 全部单测；依赖本机 6379 的用例自动 skip |
| race tests | `go test -race ...` | 只跑自研核心包（gnet 第三方库自身有竞态） |
| go-redis e2e | `scripts/e2e.sh` | 官方客户端跑单机 + 3 节点集群（MOVED/pipeline/hashtag） |
| AOF drill | `scripts/aof-crash-drill.sh` | kill -9 + AOF 重放 |
| chaos drills | `scripts/chaos-drills.sh` | 副本假死 / AOF 截断 / 重写中崩溃 |

通过时最后输出：

```
ALL CI CHECKS PASSED
```

---

## 2. 本地常用命令

```bash
make test     # 只跑单测
make race     # 只跑核心包 -race
make build    # 编译检查
make bin      # 产出 bin/godis
make fmt      # 格式化自研代码
make e2e      # 用官方 go-redis 跑端到端兼容性测试
make drills   # 只跑混沌演练（会先 make bin）
make vet
```

也可以直接跑脚本：

```bash
# 调整演练强度（CI 里故意用小规模，本地可加大）
ROUNDS=2000 REWRITE_KEYS=20000 ./scripts/chaos-drills.sh

# 只跑某个场景
./scripts/chaos-drills.sh pause-replica
```

演练使用的端口：

| 脚本 | 端口 |
|---|---|
| `aof-crash-drill.sh` | 7380 |
| `chaos-drills.sh` | 7390 / 7389 / 7388 / 7387 |

端口冲突时用 `PORT=` / `BASE_PORT=` 覆盖。

---

## 3. 为什么有些测试会 skip

`database.TestReplicationSlaveSide`、`database.TestReplicationFailover`、
`redis/client.TestClient`、`redis/client.TestReconnect` 需要一个**真实的本机 Redis**（6379）作为 master。
CI 环境没有 Redis，因此这些用例通过 `requireLocalRedis(t)` 检测端口：

- 能连上：正常执行；
- 连不上：`t.Skip(...)`，不会把 CI 染红。

若要完整跑这些用例：

```bash
docker run -d -p 6379:6379 redis:7
go test ./database/ ./redis/client/
```

---

## 4. 为什么 gnet 不做 `-race`

`redis/server/gnet` 的测试在 `-race` 下会报第三方库 gnet 自身的竞态
（不是 godis 代码的问题）。因此 race 阶段只覆盖：

```
lib/... datastruct/... cluster/...
redis/client/... redis/protocol/... redis/parser/... redis/connection/...
```

gnet 包仍然参与普通 `go test ./...`。

---

## 5. 新增 Drill 的约定

1. 新脚本放在 `scripts/`，使用 `set -euo pipefail`；
2. 使用独立端口 + `mktemp` 目录，退出时清理进程与临时文件；
3. 成功输出 `PASS: ...`，失败输出 `FAIL: ...` 并以非 0 退出；
4. 不依赖 root / redis-cli；需要 root 的场景写进 `docs/reliability.md` 的手动演练；
5. 在 `scripts/ci.sh` 里加一行调用即可进入 CI。

---

## 6. 故障排查

| 现象 | 处理 |
|---|---|
| `gofmt` 阶段失败 | `make fmt` 后重跑 |
| 演练卡住 | 检查端口是否被已有进程占用：`ss -lptnH 'sport = :7380'` |
| `bash: /dev/tcp: No such file` | 需要 bash（非 sh/dash） |
| CI 在 `database` 包超时 | 单测里有 1s 级 sleep，属正常；可把 job timeout 调大 |
| 想临时跳过演练 | 直接运行 `go test ./...` 或 `make test` |

---

## 7. 相关文件

| 文件 | 作用 |
|---|---|
| `scripts/ci.sh` | 一键验证入口 |
| `scripts/aof-crash-drill.sh` | AOF kill -9 / 重放演练 |
| `scripts/chaos-drills.sh` | 副本假死 / AOF 截断 / 重写中崩溃 |
| `.github/workflows/ci.yml` | GitHub Actions 配置 |
| `Makefile` | 常用命令封装 |
| `docs/reliability.md` | 手动/需 root 的演练说明 |
