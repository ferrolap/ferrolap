#!/usr/bin/env bash
# M7：覆盖实现后 Connector/J DatabaseMetaData 重测（不是 DBeaver）。
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_DRIVER_VERSION:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." DatabaseMetaDataCoverageImplRetestProbe.java
