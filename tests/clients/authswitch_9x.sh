#!/usr/bin/env bash
set -euo pipefail
[[ $# == 1 ]] || { echo "用法: $0 <outdir>" >&2; exit 2; }
umask 077
export PYTHONDONTWRITEBYTECODE=1
exec python3 "$(dirname -- "${BASH_SOURCE[0]}")/authswitch_9x.py" "$1"
