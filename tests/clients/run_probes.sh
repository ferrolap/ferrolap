#!/usr/bin/env bash
set -euo pipefail
[[ $# == 1 ]] || { echo "用法: $0 <outdir>" >&2; exit 2; }
umask 077
export PYTHONDONTWRITEBYTECODE=1

runner_pid=
cleanup() {
  if [[ -n "$runner_pid" ]]; then
    # 调度进程收到 TERM 后关闭服务 stdin 并等待同步 close。
    kill -TERM "$runner_pid" 2>/dev/null || true
    wait "$runner_pid" || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
python3 "$(dirname -- "${BASH_SOURCE[0]}")/run_probes.py" "$1" &
runner_pid=$!
status=0
wait "$runner_pid" || status=$?
runner_pid=
exit "$status"
