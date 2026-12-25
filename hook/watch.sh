#!/usr/bin/env bash
# muse-wechat 极简 Hook 轮询脚本（每 ~5 秒跑一轮）
set -euo pipefail
umask 077

if [ -z "${HATCH_HOOK_RUNTIME:-}" ] || [ ! -r "$HATCH_HOOK_RUNTIME" ]; then
  echo "watch.sh: HATCH_HOOK_RUNTIME 未设置或不可读" >&2
  exit 1
fi
source "$HATCH_HOOK_RUNTIME"

DATA_DIR=${ILINK_DATA_DIR:-$HOME/wechat-ilink-data}
STATE_DIR=${ILINK_HOOK_STATE_DIR:-$HOME/hooks/state}
CLIENT=${ILINK_CLIENT:-$(cd "$(dirname "$0")/.." && pwd)/muse_wechat.py}

mkdir -p "$STATE_DIR" "$DATA_DIR"
exec 9>"$STATE_DIR/muse-wechat.lock"
flock -n 9 || exit 0

PENDING="$STATE_DIR/ilink-pending.json"
PROC="$STATE_DIR/ilink-processing.json"
EXP_FLAG="$STATE_DIR/token-expired-notified"
POLLLOG="$DATA_DIR/poll.log"
NOW=$(date +%s)

# 超过 10 分钟未处理完的批次退回 pending
if [ -f "$PROC" ] && [ ! -s "$PENDING" ] && [ -n "$(find "$PROC" -cmin +10 2>/dev/null || true)" ]; then
  mv "$PROC" "$PENDING"
fi

# 已有待处理批次：直接唤醒，不再拉新
if [ -s "$PENDING" ]; then
  cnt=$(jq '[.msgs[]?] | length' "$PENDING" 2>/dev/null || echo 0)
  if [ "${cnt:-0}" -gt 0 ]; then
    sender=$(jq -r '.msgs[0].from_user_id // empty' "$PENDING" 2>/dev/null || true)
    [ -n "$sender" ] && python3 "$CLIENT" typing "$sender" start >/dev/null 2>&1 || true
    wake "pending_wechat_messages" "{\"count\":$cnt,\"pending_file\":\"$PENDING\"}"
  fi
  silent "pending empty"
fi

out=$(timeout 120 python3 "$CLIENT" poll 2>/dev/null || true)

if [[ "$out" == TOKEN_STALE* ]]; then
  silent "token stale"
elif [[ "$out" == NO_TOKEN* ]] || [[ "$out" == TOKEN_EXPIRED* ]]; then
  last=$(cat "$EXP_FLAG" 2>/dev/null || echo 0)
  if [ $((NOW - last)) -ge 3600 ]; then
    echo "$NOW" > "$EXP_FLAG"
    wake "token_expired" "{}"
  fi
  silent "token expired (throttled)"
elif [[ "$out" == POLL_ERROR* ]] || ! printf '%s' "$out" | jq -e 'type == "object" and has("msgs")' >/dev/null 2>&1; then
  echo "[$(date '+%F %T')] ${out:-POLL_CRASH}" >> "$POLLLOG"
  silent "poll error"
else
  rm -f "$EXP_FLAG"
  cnt=$(printf '%s' "$out" | jq '[.msgs[]?] | length' 2>/dev/null || echo 0)
  commit_json=$(printf '%s' "$out" | jq -c '.commit // empty' 2>/dev/null || true)

  if [ "${cnt:-0}" -gt 0 ]; then
    tmp="$PENDING.tmp.$$"
    printf '%s' "$out" | jq -c '{msgs}' > "$tmp"
    mv "$tmp" "$PENDING"
    sender=$(printf '%s' "$out" | jq -r '.msgs[0].from_user_id // empty' 2>/dev/null || true)
    [ -n "$sender" ] && python3 "$CLIENT" typing "$sender" start >/dev/null 2>&1 || true
    [ -n "$commit_json" ] && printf '%s' "$commit_json" | python3 "$CLIENT" commit >/dev/null 2>&1 || true
    wake "new_wechat_messages" "{\"count\":$cnt,\"pending_file\":\"$PENDING\"}"
  else
    [ -n "$commit_json" ] && printf '%s' "$commit_json" | python3 "$CLIENT" commit >/dev/null 2>&1 || true
    silent "no new messages"
  fi
fi
