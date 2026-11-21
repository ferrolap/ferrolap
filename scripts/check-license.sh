#!/usr/bin/env bash
# Benchmark license guard for local and project-manager checks.
# Keep it out of CI until CI is approved.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - <<'PY'
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys

# P9: add verified upstream SHA-256 digests at benchmark version freeze.
# Keys are lowercase hex digests, values identify the upstream artifacts.
UPSTREAM_SHA256 = {}

TABLE_NAMES = r"lineitem|orders|customer|supplier|part|partsupp|nation|region|lineorder|date|dates"
DATA_FILE = re.compile(
    rf"(?:{TABLE_NAMES})\.tbl(?:\.\d+)?(?:\.(?:gz|zst))?"
    r"|hits(?:_\d+)?\.(?:parquet|tsv|csv)(?:\.(?:gz|zst))?"
)
TABLE_EXPORT = re.compile(rf"(?:{TABLE_NAMES})(?:_\d+)?\.(?:parquet|csv|tsv)(?:\.(?:gz|zst))?")
ANSWER_FILE = re.compile(
    r"(?:q?\d+(?:\.\d+)?|answers|results)\.(?:ans|out|result|answer|csv|tsv|txt|json)"
)
TPCH_QUERY = re.compile(r"q(?:[1-9]|1[0-9]|2[0-2])\.(?:sql|slt)")
SSB_QUERY = re.compile(r"q[1-4]\.[1-3]\.sql")
TPC_LICENSE = re.compile(rb"(?im)^[ \t]*(?:[-#*]+[ \t]*)?TPC END USER LICENSE AGREEMENT\b")
SQL_START = re.compile(rb"(?im)^[ \t]*(?:select|with)\b")
DATA_HEADER = re.compile(
    rb'[\w"]+(?P<separator>[,\t|])[\w"]+(?:(?P=separator)[\w"]+)*(?P=separator)?\r?\n'
)
# Short schema identifiers identify SQL snippets even after a file is renamed.
QUERY_COLUMNS = (
    ("TPC-H", re.compile(rb"\b(?:l_shipdate|l_extendedprice|l_orderkey|l_shipmode|"
                         rb"o_orderdate|o_orderpriority|ps_supplycost|p_partkey|"
                         rb"c_mktsegment|s_suppkey|n_nationkey|r_regionkey)\b", re.I)),
    ("SSB", re.compile(rb"\b(?:lo_revenue|lo_extendedprice|lo_orderdate|lo_discount|"
                       rb"lo_supplycost|d_yearmonthnum|p_brand1|lo_quantity)\b", re.I)),
    ("ClickBench", re.compile(rb"\b(?:advengineid|searchphrase|counterid|resolutionwidth|"
                              rb"clientip|urlresolution|watchid|isrefresh)\b", re.I)),
)


def path_match(path):
    name = path.name.lower()
    parents = {part.lower() for part in path.parts[:-1]}
    if DATA_FILE.fullmatch(name):
        return "benchmark dataset filename"
    if name == "queries.sql" or SSB_QUERY.fullmatch(name):
        return "upstream query filename"
    if name.startswith("clickbench") and path.suffix.lower() == ".slt":
        return "ClickBench test filename"
    if ("benchmarks" in parents or parents & {"tpch", "tpc-h"}) and TPCH_QUERY.fullmatch(name):
        return "TPC-H query path"
    benchmark_dirs = {"tpch", "tpc-h", "ssb", "clickbench"}
    in_answer_dir = "benchmarks" in parents and parents & {"answers", "results"}
    if (parents & benchmark_dirs or in_answer_dir) and ANSWER_FILE.fullmatch(name):
        return "benchmark reference output path"
    if parents & {"tpch", "tpc-h", "ssb"} and TABLE_EXPORT.fullmatch(name):
        return "benchmark dataset path"
    return None


def matching_schema(data):
    for benchmark, columns in QUERY_COLUMNS:
        if len({word.lower() for word in columns.findall(data)}) >= 2:
            return benchmark
    return None


def text_match(data):
    if TPC_LICENSE.search(data):
        return "TPC license header"
    for start in SQL_START.finditer(data):
        snippet = data[start.end():start.end() + 2048]
        if benchmark := matching_schema(snippet):
            return f"{benchmark} query column signature"
    return None


def content_match(stream):
    digest = hashlib.sha256() if UPSTREAM_SHA256 else None
    tail = b""
    while chunk := stream.read(1024 * 1024):
        if not tail and (header := DATA_HEADER.match(chunk)):
            if benchmark := matching_schema(header[0]):
                return f"{benchmark} dataset header"
        if digest is not None:
            digest.update(chunk)
        data = tail + chunk
        if hit := text_match(data):
            return hit
        # Keep enough context to match a query signature across chunk boundaries.
        tail = data[-4096:]
    if digest is not None and (artifact := UPSTREAM_SHA256.get(digest.hexdigest())):
        return f"upstream SHA-256 ({artifact})"
    return None


def index_match(oid):
    with subprocess.Popen(["git", "cat-file", "blob", oid], stdout=subprocess.PIPE) as blob:
        hit = content_match(blob.stdout)
        if hit:
            return hit
        if blob.wait():
            raise subprocess.CalledProcessError(blob.returncode, blob.args)
    return None


def git(*args):
    return subprocess.check_output(["git", *args])


cache = Path(os.environ.get("FERROLAP_BENCH_CACHE") or "~/.cache/ferrolap-bench").expanduser()
root = Path.cwd()
cache_paths = {
    path for path in {Path(os.path.abspath(cache)), cache.resolve()}
    if path != root and path.is_relative_to(root)
}
ignored = set(git("ls-files", "-z", "--cached", "--ignored", "--exclude-standard").split(b"\0"))
entries = git("ls-files", "-z", "--stage").split(b"\0")
errors = []
for entry in filter(None, entries):
    fields, raw_path = entry.split(b"\t", 1)
    mode, oid, stage = fields.decode("ascii").split()
    path = PurePosixPath(os.fsdecode(raw_path))
    if raw_path in ignored or path.parts[0] == "target" or path.parts[:2] == ("tests", "generated"):
        continue
    worktree_path = root / path
    if any(worktree_path.is_relative_to(cache) for cache in cache_paths):
        continue
    if mode == "160000":  # A submodule entry records a commit rather than file bytes.
        continue
    hit = path_match(path)
    if not hit:
        hit = index_match(oid)
    if not hit and stage == "0" and mode.startswith("100"):
        # Also check local edits to tracked regular files without following symlinks.
        try:
            if stat.S_ISREG(worktree_path.lstat().st_mode) and worktree_path == worktree_path.resolve():
                with worktree_path.open("rb") as stream:
                    hit = content_match(stream)
        except FileNotFoundError:
            pass
    if hit:
        errors.append(f"{str(path)!r}: {hit}")

if errors:
    print("benchmark license check failed:", file=sys.stderr)
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("benchmark license check passed")
PY
