#!/usr/bin/env bash
# M7：直连对照 information_schema / SHOW FULL COLUMNS / DESC（不是 DBeaver）。
set -euo pipefail
: "${JAVA_HOME:?}"
: "${PROBE_PORT:?}"
: "${PROBE_DRIVER_JAR:?}"
: "${PROBE_OUT:?}"
: "${PROBE_LOG:?}"
cd "$(dirname "$0")"
exec "$JAVA_HOME/bin/java" -cp "$PROBE_DRIVER_JAR:." DirectColumnCompare.java
