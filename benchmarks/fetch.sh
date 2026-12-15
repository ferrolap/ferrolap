#!/usr/bin/env bash
# 运行时获取外部查询文本、ClickBench 仓库材料和数据集，写入缓存目录。
# 不把下载内容写入仓库。
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cache="${FERROLAP_BENCH_CACHE:-$HOME/.cache/ferrolap-bench}"
versions="$root/benchmarks/versions.toml"

usage() {
  echo "usage: benchmarks/fetch.sh [queries|clickbench|dataset|all]" >&2
  exit 2
}

mode="${1:-queries}"
case "$mode" in
  queries|clickbench|dataset|all) ;;
  *) usage ;;
esac

python3 - "$versions" "$cache" "$mode" "$root" << 'PY'
import hashlib
import os
import shutil
import subprocess
import sys
import tomllib
import urllib.request
from pathlib import Path

versions_path = Path(sys.argv[1])
cache = Path(sys.argv[2]).expanduser()
mode = sys.argv[3]
root = Path(sys.argv[4])
spec = tomllib.loads(versions_path.read_text(encoding="utf-8"))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "ferrolap-bench"})
    with urllib.request.urlopen(request, timeout=300) as response, tmp.open("wb") as out:
        shutil.copyfileobj(response, out)
    tmp.replace(dest)


def raw_url(repo: str, commit: str, path: str) -> str:
    base = repo[:-4] if repo.endswith(".git") else repo
    base = base.replace("https://github.com/", "https://raw.githubusercontent.com/")
    return f"{base}/{commit}/{path}"


def fetch_query_set(section: str, dest_name: str) -> None:
    item = spec[section]
    commit = item["commit"]
    dest_dir = cache / "queries" / dest_name / commit
    dest_dir.mkdir(parents=True, exist_ok=True)
    for name in item["files"]:
        dest = dest_dir / name
        expected = item["sha256"][name]
        if dest.is_file() and sha256_file(dest) == expected:
            continue
        url = raw_url(item["repo"], commit, f"{item['path'].rstrip('/')}/{name}")
        download(url, dest)
        actual = sha256_file(dest)
        if actual != expected:
            dest.unlink(missing_ok=True)
            raise SystemExit(f"{name}: sha256 mismatch: expected {expected}, got {actual}")
    print(f"{dest_name}: {len(item['files'])} files verified at {dest_dir}")


def fetch_clickbench_repo() -> Path:
    item = spec["clickbench"]
    commit = item["commit"]
    dest = cache / "clickbench" / commit
    if dest.exists() and not (dest / ".git").is_dir():
        shutil.rmtree(dest)
    if not (dest / ".git").is_dir():
        dest.parent.mkdir(parents=True, exist_ok=True)
        subprocess.check_call(["git", "init", "--quiet", str(dest)])
        subprocess.check_call(["git", "-C", str(dest), "remote", "add", "origin", item["repo"]])
    # 只取固定 commit 的浅克隆，并按需检出文件，避免拉取上游历史中的大文件。
    subprocess.check_call([
        "git", "-C", str(dest), "fetch", "--quiet", "--depth", "1",
        "--filter=blob:none", "origin", commit,
    ])
    subprocess.check_call(["git", "-C", str(dest), "sparse-checkout", "init", "--cone"])
    subprocess.check_call(["git", "-C", str(dest), "sparse-checkout", "set", "doris"])
    subprocess.check_call(["git", "-C", str(dest), "checkout", "--quiet", "--detach", commit])
    head = subprocess.check_output(["git", "-C", str(dest), "rev-parse", "HEAD"], text=True).strip()
    if head != commit:
        raise SystemExit(f"clickbench checkout mismatch: expected {commit}, got {head}")
    for rel, key in ((item["queries_path"], "queries_sha256"), (item["ddl_path"], "ddl_sha256")):
        path = dest / rel
        actual = sha256_file(path)
        expected = item[key]
        if actual != expected:
            raise SystemExit(f"{rel}: sha256 mismatch: expected {expected}, got {actual}")
    print(f"clickbench repo verified at {dest}")
    return dest


def fetch_dataset() -> None:
    item = spec["clickbench"]
    expected = item.get("dataset_sha256") or []
    count = item["dataset_last"] - item["dataset_first"] + 1
    if len(expected) != count:
        raise SystemExit(
            "clickbench dataset sha256 list is incomplete; refusing to treat downloaded files as pinned"
        )
    dest_dir = cache / "clickbench" / item["commit"] / "data"
    dest_dir.mkdir(parents=True, exist_ok=True)
    for offset, index in enumerate(range(item["dataset_first"], item["dataset_last"] + 1)):
        name = item["dataset_pattern"].format(index=index)
        dest = dest_dir / name
        want = expected[offset]
        if dest.is_file() and sha256_file(dest) == want:
            continue
        url = f"{item['dataset_base_url'].rstrip('/')}/{name}"
        download(url, dest)
        actual = sha256_file(dest)
        if actual != want:
            dest.unlink(missing_ok=True)
            raise SystemExit(f"{name}: sha256 mismatch: expected {want}, got {actual}")
    print(f"clickbench dataset verified at {dest_dir}")


cache.mkdir(parents=True, exist_ok=True)
if mode in ("queries", "all"):
    fetch_query_set("tpch_queries", "tpch")
    fetch_query_set("ssb_queries", "ssb")
if mode in ("clickbench", "all"):
    fetch_clickbench_repo()
    convert = root / "benchmarks" / "clickbench" / "convert-ddl.sh"
    subprocess.check_call(["bash", str(convert)])
if mode in ("dataset", "all"):
    fetch_dataset()
PY
