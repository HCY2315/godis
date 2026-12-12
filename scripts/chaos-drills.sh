#!/usr/bin/env bash
#
# Godis 混沌演练（无需 root、无需 redis-cli）。
#
# 覆盖：
#   1) pause-replica       副本进程被暂停（模拟网络分区/假死）
#                          → 主节点超过 max-lag 后拒绝写；恢复后自动继续复制
#   2) truncate-aof        kill -9 后人为截断 AOF（模拟半条命令落盘）
#                          → 重启不 panic，保留有效前缀
#   3) kill-during-rewrite AOF 重写进行中 kill -9
#                          → 重启不 panic，数据可恢复
#
# 用法：
#   BIN=./godis ./scripts/chaos-drills.sh            # 全部
#   BIN=./godis ./scripts/chaos-drills.sh pause-replica
#
set -euo pipefail

BIN=${BIN:-./godis}
BASE_PORT=${BASE_PORT:-7399}
ROUNDS=${ROUNDS:-100}
REWRITE_KEYS=${REWRITE_KEYS:-5000}
WORK_ROOT=$(mktemp -d)
PIDS=()

log() { printf '\n==> %s\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

cleanup() {
  local pid
  for pid in "${PIDS[@]:-}"; do
    kill -9 "$pid" 2>/dev/null || true
    kill -CONT "$pid" 2>/dev/null || true
  done
  rm -rf "$WORK_ROOT"
}
trap cleanup EXIT

# send_cmd <port> <cmd> [args...]
# 返回第一行 RESP 回复（去掉 \r）；只适合状态/整数回复。
send_cmd() {
  local port=$1
  shift
  local req="*$#\r\n" a line
  for a in "$@"; do
    req+="\$${#a}\r\n$a\r\n"
  done
  exec 3<>"/dev/tcp/127.0.0.1/$port"
  printf "%b" "$req" >&3
  IFS= read -r line <&3 || true
  exec 3<&- 3>&-
  line=${line%$'\r'}
  printf '%s' "$line"
}

wait_ping() {
  local port=$1 i
  for i in $(seq 1 100); do
    if [[ "$(send_cmd "$port" PING 2>/dev/null || true)" == "+PONG" ]]; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

new_dir() {
  local d="$WORK_ROOT/$1"
  mkdir -p "$d"
  printf '%s' "$d"
}

# start_node <dir> <conf>
# 结果放在全局 STARTED_PID（不要用 $(...) 调用：子 shell 里 PIDS 的追加会丢失）。
STARTED_PID=""
start_node() {
  local dir=$1 conf=$2
  (cd "$dir" && exec env CONFIG="$conf" "$BIN" >"$dir/server.log" 2>&1) &
  STARTED_PID=$!
  PIDS+=("$STARTED_PID")
  # 去掉 job 表，避免 kill -9 时 bash 打印 "Killed" 干扰演练输出。
  disown "$STARTED_PID" 2>/dev/null || true
}

stop_all() {
  local pid
  for pid in "${PIDS[@]:-}"; do
    kill -9 "$pid" 2>/dev/null || true
  done
  PIDS=()
  sleep 0.5
}

wait_key() { # <port> <key> <seconds>
  local port=$1 key=$2 secs=$3
  local n=$((secs * 10)) i
  for i in $(seq 1 "$n"); do
    if [[ "$(send_cmd "$port" EXISTS "$key" 2>/dev/null || true)" == ":1" ]]; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

# ---------------------------------------------------------------------------
# 1) 副本假死：主节点应在 max-lag 后拒绝写入，恢复后自动继续
# ---------------------------------------------------------------------------
drill_pause_replica() {
  log "pause-replica：启动主从（max-lag=2s, min-replicas=1）"
  stop_all
  local mdir sdir
  mdir=$(new_dir pause-master)
  sdir=$(new_dir pause-replica)

  cat >"$mdir/redis.conf" <<EOF
bind 127.0.0.1
port $BASE_PORT
dir $mdir
appendonly yes
appendfilename master.aof
appendfsync everysec
min-replicas-to-write 1
min-replicas-max-lag 2
EOF
  cat >"$sdir/redis.conf" <<EOF
bind 127.0.0.1
port $((BASE_PORT - 1))
dir $sdir
appendonly yes
appendfilename slave.aof
appendfsync everysec
EOF

  start_node "$mdir" "$mdir/redis.conf"
  wait_ping "$BASE_PORT" || die "master 未启动"
  start_node "$sdir" "$sdir/redis.conf"
  local spid=$STARTED_PID
  wait_ping "$((BASE_PORT - 1))" || die "replica 未启动"

  [[ "$(send_cmd "$((BASE_PORT - 1))" SLAVEOF 127.0.0.1 "$BASE_PORT")" == "+OK" ]] \
    || die "SLAVEOF 失败"
  sleep 3
  [[ "$(send_cmd "$BASE_PORT" SET before_ok 1)" == "+OK" ]] \
    || die "有副本时写应成功"

  log "暂停副本进程（SIGSTOP），等待超过 max-lag"
  kill -STOP "$spid"
  sleep 4

  local r
  r=$(send_cmd "$BASE_PORT" SET during_pause 1)
  [[ "$r" == "-NOREPLICAS"* ]] || die "副本假死时写应被拒绝，实际: $r"

  log "恢复副本进程（SIGCONT）"
  kill -CONT "$spid"
  sleep 3
  [[ "$(send_cmd "$BASE_PORT" SET after_resume 1)" == "+OK" ]] \
    || die "副本恢复后写应成功"
  r=$(send_cmd "$BASE_PORT" WAIT 1 1000)
  [[ "$r" == ":1" ]] || die "副本恢复后 WAIT 应返回 1，实际: $r"
  wait_key "$((BASE_PORT - 1))" after_resume 5 \
    || die "恢复后副本未同步到 after_resume"

  printf 'PASS: 副本假死 → 写拒绝（NOREPLICAS）→ 恢复 → 自动追上\n'
}

# ---------------------------------------------------------------------------
# 2) AOF 截断：模拟 kill -9 时最后一条命令只写了一半
# ---------------------------------------------------------------------------
drill_truncate_aof() {
  log "truncate-aof：写入 $ROUNDS 个 key，kill -9 后截断 AOF"
  stop_all
  local dir port=$((BASE_PORT - 2))
  dir=$(new_dir truncate-aof)
  cat >"$dir/redis.conf" <<EOF
bind 127.0.0.1
port $port
dir $dir
appendonly yes
appendfilename appendonly.aof
appendfsync everysec
EOF
  start_node "$dir" "$dir/redis.conf"
  local pid=$STARTED_PID
  wait_ping "$port" || die "server 未启动"

  local i
  for i in $(seq 1 "$ROUNDS"); do
    [[ "$(send_cmd "$port" SET "trunc:k:$i" "v$i")" == "+OK" ]] || die "SET 失败"
  done
  sleep 2 # 等 everysec fsync

  kill -9 "$pid"
  sleep 0.3
  PIDS=()

  local aof="$dir/appendonly.aof"
  [[ -f "$aof" ]] || die "AOF 文件不存在"
  local size
  size=$(stat -c%s "$aof")
  (( size > 8 )) || die "AOF 太小: $size"
  truncate -s $((size - 5)) "$aof"
  log "AOF 从 $size 字节截断到 $((size - 5)) 字节"

  start_node "$dir" "$dir/redis.conf"
  wait_ping "$port" || die "截断 AOF 后 server 未能启动"
  if grep -q '^panic:' "$dir/server.log"; then die "重启出现 panic"; fi

  local n
  n=$(send_cmd "$port" DBSIZE)
  n=${n#:}
  (( n >= ROUNDS - 2 )) || die "有效前缀丢失过多，DBSIZE=$n（期望 >= $((ROUNDS - 2))）"
  printf 'PASS: AOF 截断后正常重启，保留 %d/%d 个 key，无 panic\n' "$n" "$ROUNDS"
}

# ---------------------------------------------------------------------------
# 3) AOF 重写中 kill -9：模拟重写写到一半进程崩溃
# ---------------------------------------------------------------------------
drill_kill_during_rewrite() {
  log "kill-during-rewrite：写入 $REWRITE_KEYS 个 key，重写中 kill -9"
  stop_all
  local dir port=$((BASE_PORT - 3))
  dir=$(new_dir rewrite-kill)
  cat >"$dir/redis.conf" <<EOF
bind 127.0.0.1
port $port
dir $dir
appendonly yes
appendfilename appendonly.aof
appendfsync everysec
EOF
  start_node "$dir" "$dir/redis.conf"
  local pid=$STARTED_PID
  wait_ping "$port" || die "server 未启动"

  local val i
  val=$(printf 'x%.0s' $(seq 1 1024))
  for i in $(seq 1 "$REWRITE_KEYS"); do
    [[ "$(send_cmd "$port" SET "rw:k:$i" "$val")" == "+OK" ]] || die "SET 失败"
  done
  sleep 2

  local r
  r=$(send_cmd "$port" BGREWRITEAOF)
  [[ "$r" == "+"* ]] || die "BGREWRITEAOF 失败: $r"
  # 给重写一点时间，然后强杀（可能在写临时文件、fsync 或 rename 任一阶段）
  sleep 0.05
  kill -9 "$pid"
  sleep 0.3
  PIDS=()

  start_node "$dir" "$dir/redis.conf"
  wait_ping "$port" || die "重写中崩溃后 server 未能启动"
  if grep -q '^panic:' "$dir/server.log"; then die "重启出现 panic"; fi

  local n
  n=$(send_cmd "$port" DBSIZE)
  n=${n#:}
  (( n >= REWRITE_KEYS - 100 )) || die "数据恢复不足，DBSIZE=$n（期望 >= $((REWRITE_KEYS - 100))）"
  printf 'PASS: AOF 重写中 kill -9 后重启，恢复 %d/%d 个 key，无 panic\n' "$n" "$REWRITE_KEYS"
}

main() {
  local scenarios=("$@")
  if (( ${#scenarios[@]} == 0 )); then
    scenarios=(pause-replica truncate-aof kill-during-rewrite)
  fi
  for s in "${scenarios[@]}"; do
    case "$s" in
      pause-replica) drill_pause_replica ;;
      truncate-aof) drill_truncate_aof ;;
      kill-during-rewrite) drill_kill_during_rewrite ;;
      all)
        drill_pause_replica
        drill_truncate_aof
        drill_kill_during_rewrite
        ;;
      *)
        printf 'unknown scenario: %s\n' "$s" >&2
        exit 2
        ;;
    esac
  done
  stop_all
  printf '\nALL DONE\n'
}

main "$@"
