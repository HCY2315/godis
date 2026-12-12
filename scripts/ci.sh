#!/usr/bin/env bash
#
# 本地/CI 一键验证：
#   gofmt -> build -> vet -> unit tests -> race tests
#   -> 构建二进制 -> AOF 崩溃演练 -> 混沌演练
#
# 用法：
#   ./scripts/ci.sh
#
# 说明：
#   - 不依赖本机 redis-cli / redis-server；
#   - 依赖本机 6379 的旧测试会自动 skip（见 requireLocalRedis）；
#   - 演练使用独立端口，避免与开发中的实例冲突。
#
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

TMP_DIR=$(mktemp -d)
cleanup() { rm -rf "$TMP_DIR"; }
trap cleanup EXIT

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }

log "gofmt"
UNFORMATTED=$(gofmt -l $(find . -name '*.go' -not -path './third_party/*' -not -path './.git/*') || true)
if [[ -n "$UNFORMATTED" ]]; then
  printf '以下文件未通过 gofmt：\n%s\n' "$UNFORMATTED" >&2
  exit 1
fi

log "go build"
go build ./...

log "go vet"
go vet ./...

log "unit tests"
go test ./...

# gnet 在 -race 下存在第三方库自身的竞态，这里只对自研核心包做 race 检查。
log "race tests"
go test -race ./lib/... ./datastruct/... ./cluster/... \
  ./redis/client/... ./redis/protocol/... ./redis/parser/... ./redis/connection/...

log "build binary"
BIN="$TMP_DIR/godis"
go build -o "$BIN" .

# go-redis 官方客户端端到端验证（可用 E2E=0 跳过）
if [[ "${E2E:-1}" == "1" ]]; then
  log "go-redis e2e"
  GODIS_BIN="$BIN" "$ROOT/scripts/e2e.sh"
fi

log "AOF crash drill"
BIN="$BIN" PORT=7380 ROUNDS=200 "$ROOT/scripts/aof-crash-drill.sh"

log "chaos drills"
BIN="$BIN" BASE_PORT=7390 ROUNDS=50 REWRITE_KEYS=800 "$ROOT/scripts/chaos-drills.sh"

printf '\n\033[1;32mALL CI CHECKS PASSED\033[0m\n'
