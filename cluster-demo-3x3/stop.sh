#!/usr/bin/env bash
set -uo pipefail

BASE="$(cd "$(dirname "$0")" && pwd)"
DATA="$BASE/data"

stop_node() {
  local name="$1" dir="$DATA/$1" pid
  if [[ ! -f "$dir/pid" ]]; then
    echo "$name: no pid file"
    return
  fi
  pid="$(cat "$dir/pid" 2>/dev/null || true)"
  if [[ -z "$pid" ]] || ! kill -0 "$pid" 2>/dev/null; then
    echo "$name: not running"
    rm -f "$dir/pid"
    return
  fi
  echo "stopping $name (pid $pid)"
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 50); do
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$dir/pid"
      echo "$name stopped"
      return
    fi
    sleep 0.2
  done
  echo "$name did not exit, sending KILL"
  kill -KILL "$pid" 2>/dev/null || true
  rm -f "$dir/pid"
}

# stop slaves first, then masters
for n in node-a-slave node-b-slave node-c-slave node-c node-b node-a; do
  stop_node "$n"
done
