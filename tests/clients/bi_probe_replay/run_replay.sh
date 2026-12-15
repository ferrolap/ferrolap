#!/usr/bin/env bash
# M7 PQ-M7-01：经 Connector/J 回放 BI 探测语句。
# 用法：JAVA_HOME=... PROBE_PORT=... PROBE_DRIVER_JAR=... PROBE_DRIVER_VERSION=... PROBE_OUT=... PROBE_LOG=... ./run_replay.sh
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_DRIVER_VERSION:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." BiProbeReplay.java
