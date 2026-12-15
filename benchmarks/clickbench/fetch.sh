#!/usr/bin/env bash
# 按 benchmarks/versions.toml 的固定 commit 获取 ClickBench 仓库，并在缓存中转换建表语句。
# 数据集另用 benchmarks/fetch.sh dataset 下载。
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
exec bash "$root/benchmarks/fetch.sh" clickbench
