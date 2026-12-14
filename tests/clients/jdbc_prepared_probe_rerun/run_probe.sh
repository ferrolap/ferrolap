#!/usr/bin/env bash
# 本地重跑辅助：单文件启动 PreparedProbe.java。
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_DRIVER_VERSION:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." PreparedProbe.java
