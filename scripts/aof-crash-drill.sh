#!/usr/bin/env bash
#
# AOF 崩溃恢复演练（P0）。
#
# 目的：验证「appendfsync everysec」下，进程被 kill -9（模拟宕机）后，
# 已经落盘的写入能在重启后通过 AOF 重放恢复，且 DBSIZE 与退出前一致。
#
# 依赖：bash（/dev/tcp）、timeout、seq。无需 redis-cli。
#
# 用法：
#   BIN=./godis PORT=7399 ROUNDS=1000 ./scripts/aof-crash-drill.sh
#
set -euo pipefail

BIN=${BIN:-./godis}
PORT=${PORT:-7399}
ROUNDS=${ROUNDS:-500}
WORK=$(mktemp -d)

PID=""
cleanup() {
  if [[ -n "$PID" ]]; then
    kill -9 "$PID" 2>/dev/null || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

cat >"$WORK/redis.conf" <<EOF
bind 127.0.0.1
port $PORT
dir $WORK
appendonly yes
appendfilename appendonly.aof
appendfsync everysec
EOF

# cmd：发一条 RESP 命令并返回第一行回复。
# 只用于状态/整数回复；本演练不需要读取 bulk 内容。
cmd() {
  local req="*$#\r\n" a line
  for a in "$@"; do
    req+="\$${#a}\r\n$a\r\n"
  done
  exec 3<>"/dev/tcp/127.0.0.1/$PORT"
  printf "%b" "$req" >&3
  IFS= read -r line <&3 || true
  exec 3<&- 3>&-
  # RESP 用 CRLF 结尾，read 会保留 \r，这里去掉再做比较
  line=${line%$'\r'}
  printf '%s' "$line"
}

start() {
  (cd "$WORK" && exec env CONFIG="$WORK/redis.conf" "$BIN" >"$WORK/server.log" 2>&1) &
  PID=$!
  local i
  for i in $(seq 1 100); do
    if [[ "$(cmd PING 2>/dev/null || true)" == "+PONG" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "FAIL: 服务未能在 10s 内启动"
  cat "$WORK/server.log"
  exit 1
}

echo "==> 启动 $(basename "$BIN")（dir=$WORK, port=$PORT）"
start

echo "==> 写入 $ROUNDS 条 SET"
for i in $(seq 1 "$ROUNDS"); do
  cmd SET "crash:k:$i" "v$i" >/dev/null
done

BEFORE=$(cmd DBSIZE)
echo "    DBSIZE(before) = $BEFORE"

# everysec 策略最多丢 1s 数据；等待 2s 确保 fsync 已经发生。
echo "==> 等待 2s 让 everysec fsync 落盘，然后 kill -9 模拟宕机"
sleep 2
kill -9 "$PID"
wait "$PID" 2>/dev/null || true
PID=""

echo "==> 使用同一个 AOF 重启"
start

AFTER=$(cmd DBSIZE)
echo "    DBSIZE(after)  = $AFTER"

echo "==> 检查 WAIT 在无副本时的行为（应返回 :0）"
WAIT_REPLY=$(cmd WAIT 1 200)
echo "    WAIT 1 200 -> $WAIT_REPLY"

if [[ "$BEFORE" != "$AFTER" ]]; then
  echo "FAIL: 重启后数据不一致（before=$BEFORE, after=$AFTER）"
  echo "--- server.log ---"
  tail -50 "$WORK/server.log"
  exit 1
fi

if [[ "$WAIT_REPLY" != ":0" ]]; then
  echo "FAIL: 无副本时 WAIT 应返回 :0，实际 $WAIT_REPLY"
  exit 1
fi

echo "PASS: kill -9 后 AOF 重放恢复 $AFTER 个 key，WAIT 语义正常"
