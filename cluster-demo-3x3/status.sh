#!/usr/bin/env bash
set -uo pipefail

BASE="$(cd "$(dirname "$0")" && pwd)"
DATA="$BASE/data"

port_of() {
  case "$1" in
    node-a) echo 7001 ;;
    node-b) echo 7002 ;;
    node-c) echo 7003 ;;
    node-a-slave) echo 7004 ;;
    node-b-slave) echo 7005 ;;
    node-c-slave) echo 7006 ;;
  esac
}

has_redis_cli=0
command -v redis-cli >/dev/null 2>&1 && has_redis_cli=1

printf '%-14s %-6s %-10s %s\n' NODE PORT PID INFO
for n in node-a node-b node-c node-a-slave node-b-slave node-c-slave; do
  p="$(port_of "$n")"
  pid="$(cat "$DATA/$n/pid" 2>/dev/null || echo -)"
  if (echo > "/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    state="up"
  else
    state="down"
  fi
  extra=""
  if [[ "$has_redis_cli" == 1 && "$state" == "up" ]]; then
    mode="$(redis-cli -p "$p" info server 2>/dev/null | tr -d '\r' | awk -F: '/godis_mode/{print $2}')"
    dbsize="$(redis-cli -p "$p" dbsize 2>/dev/null | tr -d '\r')"
    extra="mode=$mode dbsize=$dbsize"
  fi
  printf '%-14s %-6s %-10s %s %s\n' "$n" "$p" "$pid" "$state" "$extra"
done

echo
echo "logs:"
for n in node-a node-b node-c node-a-slave node-b-slave node-c-slave; do
  echo "  $DATA/$n/logs/"
done
