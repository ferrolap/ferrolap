#!/usr/bin/env bash
# 运行时把缓存中的外部建表文件转换成 Ferrolap 方言。
# 输出只写缓存目录，不入库。转换只做通用类型名和属性映射，不保存上游文本。
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
cache="${FERROLAP_BENCH_CACHE:-$HOME/.cache/ferrolap-bench}"

python3 - "$root/benchmarks/versions.toml" "$cache" << 'PY'
import re
import sys
import tomllib
from pathlib import Path

spec = tomllib.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
cache = Path(sys.argv[2]).expanduser()
item = spec["clickbench"]
commit = item["commit"]
source = cache / "clickbench" / commit / item["ddl_path"]
if not source.is_file():
    raise SystemExit(f"missing cached table definition: {source}")

text = source.read_text(encoding="utf-8")
text = re.sub(r"\bDateTimeV2\b", "DATETIME", text)
text = re.sub(r"\bDateV2\b", "DATE", text)
text = re.sub(r'\s*,?\s*"replication_num"\s*=\s*"[^"]*"', "", text)
text = re.sub(r"PROPERTIES\s*\(\s*\)", 'PROPERTIES ("orientation" = "column")', text)
if "PROPERTIES" not in text:
    text = text.rstrip()
    if text.endswith(";"):
        text = text[:-1].rstrip() + '\nPROPERTIES ("orientation" = "column");\n'
    else:
        text = text + '\nPROPERTIES ("orientation" = "column");\n'
elif "orientation" not in text:
    text = re.sub(
        r"PROPERTIES\s*\(",
        'PROPERTIES ("orientation" = "column", ',
        text,
        count=1,
    )

out_dir = cache / "clickbench" / commit / "ferrolap"
out_dir.mkdir(parents=True, exist_ok=True)
out = out_dir / "hits.sql"
out.write_text(text, encoding="utf-8")
print(f"converted table definition written to {out}")
PY
