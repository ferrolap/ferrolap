#!/usr/bin/env bash
# M7：Connector/J DatabaseMetaData 探测（不是 DBeaver）。
# 用法：JAVA_HOME=... PROBE_PORT=... PROBE_DRIVER_JAR=... PROBE_DRIVER_VERSION=... PROBE_OUT=... PROBE_LOG=... ./run_probe.sh
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_DRIVER_VERSION:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." DatabaseMetaDataProbe.java
