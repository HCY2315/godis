#!/usr/bin/env bash
#
# 集群压测包装脚本。
#
#   SEED=10.0.0.11:7401 MODE=cluster C=200 P=64 N=1000000 ./scripts/bench-cluster.sh
#
# 环境变量：
#   SEED       集群任意节点地址（默认 127.0.0.1:7401）
#   MODE       cluster（按 slot 直连）| proxy（单入口代理）
#   C          并发连接数（默认 100）
#   P          pipeline 深度（默认 32）
#   N          总命令数（默认 200000）
#   SIZE       value 字节数（默认 100）
#   OPS        空格分隔的操作列表（默认 "set get"）
#   MSET_KEYS  mset/mget 每条命令的 key 数（默认 5）
#   BIN        压测二进制路径（默认 bin/godis-bench，不存在会自动构建）
#
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"

SEED=${SEED:-127.0.0.1:7401}
MODE=${MODE:-cluster}
C=${C:-100}
P=${P:-32}
N=${N:-200000}
SIZE=${SIZE:-100}
OPS=${OPS:-"set get"}
MSET_KEYS=${MSET_KEYS:-5}
BIN=${BIN:-"$ROOT/bin/godis-bench"}

if [[ ! -x "$BIN" ]]; then
  echo "building $BIN ..."
  mkdir -p "$(dirname "$BIN")"
  go build -o "$BIN" ./cmd/godis-bench
fi

echo "seed=$SEED mode=$MODE c=$C P=$P n=$N size=$SIZE mset_keys=$MSET_KEYS"
for op in $OPS; do
  "$BIN" -addr "$SEED" -mode "$MODE" -op "$op" \
    -c "$C" -P "$P" -n "$N" -size "$SIZE" -mset-keys "$MSET_KEYS"
done
