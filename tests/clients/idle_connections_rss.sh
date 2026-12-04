#!/usr/bin/env bash
set -euo pipefail
[[ $# == 1 || $# == 2 ]] || { echo "用法: $0 <outdir> [N=1000]" >&2; exit 64; }
umask 077
export PYTHONDONTWRITEBYTECODE=1
soft=$(ulimit -Sn)
hard=$(ulimit -Hn)
target=4096
if [[ "$hard" != unlimited ]] && (( hard < target )); then
  target=$hard
fi
if [[ "$soft" != unlimited ]] && (( soft < target )); then
  ulimit -Sn "$target"
fi
exec python3 "$(dirname -- "${BASH_SOURCE[0]}")/idle_rss.py" "$@"
