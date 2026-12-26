#!/usr/bin/env bash
# wechat-muse Hook 脚本：阻塞在 hook-wait 等常驻 daemon 的唤醒决定
# （近乎即时），daemon 心跳过期时由 hook-wait 拉起，拉不起来则回退
# 直接轮询一轮。状态机逻辑都在 bridge.py；这里只翻译 wake / silent。
set -euo pipefail
umask 077

export WECHAT_MUSE_DATA_DIR=${WECHAT_MUSE_DATA_DIR:-$HOME/wechat-muse-data}
export WECHAT_MUSE_STATE_DIR=${WECHAT_MUSE_STATE_DIR:-$HOME/hooks/state/wechat-muse}
BRIDGE_HOME=${WECHAT_MUSE_HOME:-$HOME/workspace/wechat-muse}
PYTHON=${WECHAT_MUSE_PYTHON:-$BRIDGE_HOME/.venv/bin/python}
CLIENT="$BRIDGE_HOME/bridge.py"

if [ -z "${HATCH_HOOK_RUNTIME:-}" ] || [ ! -r "$HATCH_HOOK_RUNTIME" ]; then
  echo "watch.sh: HATCH_HOOK_RUNTIME 未设置或不可读" >&2
  exit 1
fi
source "$HATCH_HOOK_RUNTIME"

mkdir -p "$WECHAT_MUSE_STATE_DIR" "$WECHAT_MUSE_DATA_DIR"

# flock 保证同时只有一个 hook-wait 在等/消费唤醒决定。
exec 9>"$WECHAT_MUSE_STATE_DIR/hook.lock"
flock -n 9 || silent "another hook cycle is running"

decision=$(timeout 175 "$PYTHON" "$CLIENT" hook-wait 165 2>>"$WECHAT_MUSE_DATA_DIR/hook.err" || true)
# 只取最后一行 JSON，防御任何杂散 stdout 污染 decision 解析
decision=$(printf '%s\n' "$decision" | tail -n 1)

if ! printf '%s' "$decision" | jq -e 'type == "object" and has("action")' >/dev/null 2>&1; then
  echo "[$(date '+%F %T')] hook-wait bad output: ${decision:-<empty>}" \
    >>"$WECHAT_MUSE_DATA_DIR/hook.err"
  silent "hook-wait error"
fi

action=$(printf '%s' "$decision" | jq -r '.action')
reason=$(printf '%s' "$decision" | jq -r '.reason // "unknown"')

if [ "$action" = "wake" ]; then
  # 到这里批次已经被原子认领进 processing.json，
  # 后续轮次只会 silent 或把新消息排队，不会重复唤醒。
  # payload 直接带脱敏后的 msgs（无 context_token、总长有上限，
  # truncated=true 时 worker 用 show-processing 兜底），worker 不用
  # 再调 show-processing 读批次，省一次模型往返。
  payload=$(printf '%s' "$decision" | jq -c \
    '{count: (.count // 0),
      processing_file: (.processing_file // ""),
      msgs: (.msgs // []),
      truncated: (.truncated // false)}')
  wake "$reason" "$payload"
else
  silent "$reason"
fi
