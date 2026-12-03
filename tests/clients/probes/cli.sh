#!/usr/bin/env bash
set -euo pipefail
# 屏蔽本机选项文件与登录路径，口令由父进程单独传给本进程。
exec "${PROBE_MYSQL:?缺少 MySQL CLI 路径}" --no-defaults --no-login-paths \
  --protocol=TCP --host=127.0.0.1 --port="${PROBE_PORT:?}" \
  --user="${PROBE_USER:?}" --ssl-mode=DISABLED --connect-timeout=5 \
  --skip-reconnect --comments --default-character-set=utf8mb4 "$@"
