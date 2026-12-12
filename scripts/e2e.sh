#!/usr/bin/env bash
#
# 用官方 go-redis 客户端跑端到端兼容性测试。
#
#   ./scripts/e2e.sh
#   GODIS_BIN=/path/to/godis ./scripts/e2e.sh
#
# 测试会自动拉起单机与 3 节点集群（临时目录/端口），结束后清理。
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BIN=${GODIS_BIN:-}

if [[ -z "$BIN" ]]; then
  TMP=$(mktemp -d)
  trap 'rm -rf "$TMP"' EXIT
  BIN="$TMP/godis"
  (cd "$ROOT" && go build -o "$BIN" .)
fi

cd "$ROOT/tests/e2e"
GODIS_BIN="$BIN" go test -count=1 ./...
