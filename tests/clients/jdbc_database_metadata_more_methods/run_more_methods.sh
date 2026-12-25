#!/usr/bin/env bash
# M7：Connector/J DatabaseMetaData 更多方法探测（不是 DBeaver）。
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_DRIVER_VERSION:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." DatabaseMetaDataMoreMethodsProbe.java
