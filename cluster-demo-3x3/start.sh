#!/usr/bin/env bash
set -euo pipefail

BASE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$BASE/.." && pwd)"
BIN="$BASE/bin/godis"
DATA="$BASE/data"

mkdir -p "$BASE/bin" "$DATA"

if [[ ! -x "$BIN" || "$ROOT/main.go" -nt "$BIN" ]]; then
  echo "building godis -> $BIN"
  (cd "$ROOT" && go build -o "$BIN" .)
fi

wait_port() {
  local port="$1" name="$2" i
  for i in $(seq 1 100); do
    if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      echo "  $name is listening on $port"
      return 0
    fi
    sleep 0.2
  done
  echo "  ERROR: $name did not listen on $port" >&2
  return 1
}

start_node() {
  local name="$1" conf="$2" port="$3"
  local dir="$DATA/$name"
  mkdir -p "$dir"

  if [[ -f "$dir/pid" ]]; then
    local old
    old="$(cat "$dir/pid" 2>/dev/null || true)"
    if [[ -n "$old" ]] && kill -0 "$old" 2>/dev/null; then
      echo "$name already running (pid $old)"
      return 0
    fi
    rm -f "$dir/pid"
  fi

  echo "starting $name (port $port)"
  (
    cd "$dir"
    CONFIG="$BASE/$conf" nohup "$BIN" >stdout.log 2>&1 &
    echo $! >pid
  )
  wait_port "$port" "$name"
}

echo "== phase 1: seed master A =="
start_node node-a node-a.conf 7001

echo "== phase 2: masters B and C =="
start_node node-b node-b.conf 7002
start_node node-c node-c.conf 7003

echo "== waiting for rebalance (masters own slots) =="
sleep 3

echo "== phase 3: slaves A', B', C' =="
start_node node-a-slave node-a-slave.conf 7004
start_node node-b-slave node-b-slave.conf 7005
start_node node-c-slave node-c-slave.conf 7006

echo
echo "cluster started. data dirs: $DATA"
echo "logs: $DATA/<node>/logs/"
echo "run ./status.sh to check, ./stop.sh to stop"
