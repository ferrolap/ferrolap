#!/usr/bin/env bash
# Dependency-direction check from docs/design/phase1-standalone-mvp.md §3.3.
# Local only. Do not wire this script into GitHub Actions.
# Runs once for the default features and once with --all-features.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - << 'PY'
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

def load_metadata(all_features):
    cmd = ["cargo", "metadata", "--format-version", "1", "--locked"]
    if all_features:
        cmd.append("--all-features")
    return json.loads(subprocess.check_output(cmd, text=True))

def is_datafusion(name):
    return name == "datafusion" or name.startswith("datafusion-")

def is_forbidden_impl(name):
    return name.startswith("ferrolap-protocol-") or name in {
        "ferrolap-storage-columnar",
        "ferrolap-storage-row",
        "ferrolap-meta-local",
        "ferrolap-meta-raft",
        "opensrv-mysql",
        "redb",
    }

def family(name):
    if name == "arrow" or name.startswith("arrow-"):
        return "arrow"
    if name == "parquet" or name.startswith("parquet-"):
        return "parquet"
    if name == "object_store" or name.startswith("object_store-"):
        return "object_store"
    return None

def check_metadata(meta, label):
    print(f"feature set: {label}")
    packages = {pkg["id"]: pkg for pkg in meta["packages"]}
    by_name = {}
    for pkg in meta["packages"]:
        by_name.setdefault(pkg["name"], []).append(pkg)
    nodes = {node["id"]: node for node in meta["resolve"]["nodes"]}

    def kinds_of(dep):
        found = [item.get("kind") or "normal" for item in dep.get("dep_kinds", [])]
        return found or ["normal"]

    edges = defaultdict(list)
    for node in meta["resolve"]["nodes"]:
        for dep in node.get("deps", []):
            edges[node["id"]].append((dep["pkg"], set(kinds_of(dep))))

    def workspace_ids(name):
        return [pkg["id"] for pkg in by_name.get(name, []) if pkg.get("source") is None]

    def closure(start_ids):
        seen = set()
        stack = list(start_ids)
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            for dep, dep_kinds in edges.get(current, []):
                if dep_kinds & {"normal", "dev", "build"}:
                    stack.append(dep)
        return seen

    def names(ids):
        return {packages[pkg_id]["name"] for pkg_id in ids if pkg_id in packages}

    errors = []
    no_datafusion = [
        "ferrolap-types",
        "ferrolap-catalog",
        "ferrolap-storage-api",
        "ferrolap-protocol",
        "ferrolap-stats",
        "ferrolap-sql",
    ]
    for name in no_datafusion:
        hit = sorted(n for n in names(closure(workspace_ids(name))) if is_datafusion(n))
        if hit:
            errors.append(f"{label}: {name} depends on DataFusion: {', '.join(hit)}")

    for name in ("ferrolap-storage-api", "ferrolap-types", "ferrolap-catalog", "ferrolap-protocol"):
        hit = sorted(
            n for n in names(closure(workspace_ids(name)))
            if family(n) == "parquet" or is_forbidden_impl(n)
        )
        if hit:
            errors.append(f"{label}: {name} reaches a concrete implementation: {', '.join(hit)}")

    allowed_direct = {
        "ferrolap-query",
        "ferrolap-storage-columnar",
        "ferrolap-load",
        "ferrolap-optimizer",
    }
    for pkg in meta["packages"]:
        if pkg.get("source") is not None or not pkg["name"].startswith("ferrolap-"):
            continue
        if pkg["name"] in allowed_direct:
            continue
        for dep in pkg.get("dependencies", []):
            dep_name = dep.get("name", "")
            if is_datafusion(dep_name) and dep.get("kind") in (None, "normal", "dev", "build"):
                errors.append(
                    f"{label}: {pkg['name']} has a direct DataFusion dependency ({dep_name})"
                )

    # M4 Q6b：核心 crate 不能（直接或传递）依赖 DataFusion 的 Parquet 读取。
    for name in ("ferrolap-storage-api", "ferrolap-types", "ferrolap-catalog", "ferrolap-protocol"):
        if "datafusion-datasource-parquet" in names(closure(workspace_ids(name))):
            errors.append(f"{label}: {name} reaches datafusion-datasource-parquet")

    core = [
        "ferrolap-session",
        "ferrolap-query",
        "ferrolap-sql",
        "ferrolap-catalog",
        "ferrolap-storage-api",
    ]
    for name in core:
        hit = sorted(n for n in names(closure(workspace_ids(name))) if is_forbidden_impl(n))
        if hit:
            errors.append(f"{label}: {name} reaches a forbidden crate: {', '.join(hit)}")

    hit = sorted(
        n
        for n in names(closure(workspace_ids("ferrolap-load")))
        if is_forbidden_impl(n) or n == "ferrolap-query"
    )
    if hit:
        errors.append(f"{label}: ferrolap-load reaches a forbidden crate: {', '.join(hit)}")

    if "datasketches" in names(closure(workspace_ids("ferrolap-storage-api"))):
        errors.append(f"{label}: ferrolap-storage-api must not decode NDV sketches (datasketches)")

    for name in (
        "ferrolap-types",
        "ferrolap-catalog",
        "ferrolap-storage-api",
        "ferrolap-protocol",
    ):
        direct = []
        for pkg in by_name.get(name, []):
            if pkg.get("source") is not None:
                continue
            for dep in pkg.get("dependencies", []):
                if dep.get("name") == "arrow" and dep.get("kind") in (None, "normal"):
                    direct.append(dep.get("req", ""))
        if not direct:
            errors.append(f"{label}: {name} does not depend directly on workspace arrow")
        elif not any("59.3" in req for req in direct):
            errors.append(f"{label}: {name} arrow requirement is {direct}, expected 59.3")

    resolved_versions = defaultdict(set)
    for node_id in nodes:
        pkg = packages.get(node_id)
        if not pkg:
            continue
        group = family(pkg["name"])
        if group:
            resolved_versions[group].add(pkg["version"])
        elif pkg["name"] == "datasketches":
            resolved_versions["datasketches"].add(pkg["version"])

    for crate in ("arrow", "parquet", "object_store"):
        versions = sorted(resolved_versions[crate])
        if len(versions) != 1:
            errors.append(
                f"{label}: {crate} family resolved to {versions or ['<missing>']}, expected exactly one full version"
            )
        else:
            print(f"{label}: {crate} {versions[0]}")

    if resolved_versions["datasketches"] != {"0.6.0"}:
        errors.append(
            f"{label}: datasketches resolved to {sorted(resolved_versions['datasketches'])}, expected 0.6.0"
        )
    else:
        print(f"{label}: datasketches 0.6.0")

    stats = next(pkg for pkg in by_name["ferrolap-stats"] if pkg.get("source") is None)
    if not any(
        dep.get("name") == "datasketches" and "hll" in dep.get("features", [])
        for dep in stats.get("dependencies", [])
    ):
        errors.append(f"{label}: ferrolap-stats must enable datasketches feature hll")

    load = next(pkg for pkg in by_name["ferrolap-load"] if pkg.get("source") is None)
    kafka = load.get("features", {}).get("kafka", [])
    if "dep:rdkafka" not in kafka:
        errors.append(f"{label}: ferrolap-load feature kafka must enable dep:rdkafka")
    rdkafka_dep = next(
        (dep for dep in load.get("dependencies", []) if dep.get("name") == "rdkafka"),
        None,
    )
    if rdkafka_dep is None:
        errors.append(f"{label}: ferrolap-load Cargo.toml is missing optional rdkafka dependency")
    else:
        if not rdkafka_dep.get("optional", False):
            errors.append(f"{label}: ferrolap-load rdkafka dependency must be optional")
        if rdkafka_dep.get("uses_default_features", True):
            errors.append(f"{label}: ferrolap-load rdkafka must set default-features = false")

    if label == "default":
        if any(packages[pkg_id]["name"] == "rdkafka" for pkg_id in nodes):
            errors.append(f"{label}: rdkafka must not appear in default feature resolve")
        else:
            print(f"{label}: rdkafka absent from default resolve")
    else:
        rdkafka_users = []
        rdkafka_in_load = False
        for node in meta["resolve"]["nodes"]:
            user = packages[node["id"]]
            if user.get("source") is not None:
                continue
            for dep in node.get("deps", []):
                dep_pkg = packages[dep["pkg"]]
                if dep_pkg["name"] != "rdkafka":
                    continue
                if user["name"] != "ferrolap-load":
                    rdkafka_users.append(user["name"])
                elif "normal" in kinds_of(dep):
                    rdkafka_in_load = True
        if rdkafka_users:
            errors.append(
                f"{label}: rdkafka is only allowed in ferrolap-load, found via {', '.join(sorted(set(rdkafka_users)))}"
            )
        if not rdkafka_in_load:
            errors.append(f"{label}: ferrolap-load must enable rdkafka under --all-features")
        else:
            print(f"{label}: rdkafka allowed only in ferrolap-load")

    banned = {
        "roaring",
        "iceberg",
        "iceberg-datafusion",
        "opendal",
        "object_store_opendal",
        "pgwire",
        "databend-meta",
        "apache-datasketches",
        "apache-datasketches-sys",
        "hyperloglog",
    }
    present = sorted(banned & {packages[pkg_id]["name"] for pkg_id in nodes})
    if present:
        errors.append(f"{label}: reserved or banned crates are in the resolve: {', '.join(present)}")

    # aes-gcm may appear only as a normal dependency of ferrolap-catalog (S1-L6).
    aes_users = []
    aes_normal = False
    for node in meta["resolve"]["nodes"]:
        user = packages[node["id"]]
        if user.get("source") is not None:
            continue
        for dep in node.get("deps", []):
            dep_pkg = packages[dep["pkg"]]
            if dep_pkg["name"] != "aes-gcm":
                continue
            if user["name"] != "ferrolap-catalog":
                aes_users.append(user["name"])
            elif "normal" in kinds_of(dep):
                aes_normal = True
    if aes_users:
        errors.append(
            f"{label}: aes-gcm is only allowed in ferrolap-catalog, found via {', '.join(sorted(set(aes_users)))}"
        )
    if not aes_normal:
        errors.append(f"{label}: ferrolap-catalog must depend on aes-gcm normally")
    else:
        print(f"{label}: aes-gcm allowed only in ferrolap-catalog")

    # openraft / openraft-rt-tokio may appear only as normal deps of ferrolap-meta-raft
    # (docs/design/phase1-batch1-slices.md:150).
    for raft_crate in ("openraft", "openraft-rt-tokio"):
        raft_users = []
        raft_normal = False
        for node in meta["resolve"]["nodes"]:
            user = packages[node["id"]]
            # Only constrain workspace crates; crates.io edges (e.g. openraft ->
            # openraft-rt-tokio) are outside this allow-list.
            if user.get("source") is not None:
                continue
            for dep in node.get("deps", []):
                dep_pkg = packages[dep["pkg"]]
                if dep_pkg["name"] != raft_crate:
                    continue
                if user["name"] != "ferrolap-meta-raft":
                    raft_users.append(user["name"])
                elif "normal" in kinds_of(dep):
                    raft_normal = True
        if raft_users:
            errors.append(
                f"{label}: {raft_crate} is only allowed in ferrolap-meta-raft, found via {', '.join(sorted(set(raft_users)))}"
            )
        if not raft_normal:
            errors.append(f"{label}: ferrolap-meta-raft must depend on {raft_crate} normally")
        else:
            print(f"{label}: {raft_crate} allowed only in ferrolap-meta-raft")

    # opensrv-mysql may appear only as a normal dependency of ferrolap-protocol-mysql.
    # is_forbidden_impl still treats it as a concrete implementation, so core crates
    # stay forbidden even though the whole-graph ban is lifted.
    opensrv_users = []
    protocol_mysql_normal = False
    opensrv_sources = set()
    for node in meta["resolve"]["nodes"]:
        user = packages[node["id"]]
        for dep in node.get("deps", []):
            dep_pkg = packages[dep["pkg"]]
            if dep_pkg["name"] != "opensrv-mysql":
                continue
            opensrv_sources.add(dep_pkg.get("source") or "")
            if user["name"] != "ferrolap-protocol-mysql" or user.get("source") is not None:
                opensrv_users.append(user["name"])
            elif "normal" in kinds_of(dep):
                protocol_mysql_normal = True
    if opensrv_users:
        errors.append(
            f"{label}: opensrv-mysql is only allowed in ferrolap-protocol-mysql, found via {', '.join(sorted(set(opensrv_users)))}"
        )
    if not protocol_mysql_normal:
        errors.append(f"{label}: ferrolap-protocol-mysql must depend on opensrv-mysql normally")
    # M5 Q5: project fork ferrolap/opensrv, based on upstream de6178b2.
    expected_rev = "bcff92008b098d06714ae6331ced64fc9ce16fa5"
    expected_source = f"git+https://github.com/ferrolap/opensrv.git?rev={expected_rev}#{expected_rev}"
    if opensrv_sources != {expected_source}:
        errors.append(
            f"{label}: opensrv-mysql source {sorted(opensrv_sources) or ['<missing>']} must be exactly {expected_source}"
        )
    else:
        print(f"{label}: opensrv-mysql pinned {expected_rev} in ferrolap-protocol-mysql")

    mysql_frontend = next(
        pkg for pkg in by_name["ferrolap-protocol-mysql"] if pkg.get("source") is None
    )
    opensrv_dep = next(
        (dep for dep in mysql_frontend.get("dependencies", []) if dep.get("name") == "opensrv-mysql"),
        None,
    )
    if opensrv_dep is None:
        errors.append(f"{label}: ferrolap-protocol-mysql Cargo.toml is missing opensrv-mysql")
    else:
        if opensrv_dep.get("uses_default_features", True):
            errors.append(f"{label}: opensrv-mysql must set default-features = false")
        if "tls" in opensrv_dep.get("features", []):
            errors.append(f"{label}: opensrv-mysql must not enable the tls feature")
    return errors

def check_tree(all_features, label):
    cmd = ["cargo", "tree", "--workspace", "--locked", "--prefix", "none"]
    if all_features:
        cmd.append("--all-features")

    # -d only lists duplicates of the same crate name. Include the full tree
    # to catch version mismatches between differently named family members.
    versions = defaultdict(set)
    for args in (cmd + ["-d"], cmd):
        tree = subprocess.check_output(args, text=True)
        for line in tree.splitlines():
            match = re.match(r"^(\S+) v(\S+)", line)
            if match and (group := family(match.group(1))):
                versions[group].add(match.group(2))

    errors = []
    for group in ("arrow", "parquet", "object_store"):
        found = sorted(versions[group])
        if len(found) != 1:
            errors.append(
                f"{label}: cargo tree -d / full tree: {group} family resolved to "
                f"{found or ['<missing>']}, expected exactly one full version"
            )
        else:
            print(f"{label}: cargo tree: {group} {found[0]}")
    return errors

# M4 Q6b：DataFusion 的 Parquet 读取（datafusion-datasource-parquet）只允许列存实现
# 启用（存储设计 §9.1：由 storage-columnar 构造 ParquetSource）。datafusion 依赖它的
# 唯一途径是可选依赖 feature `datafusion-datasource-parquet`，parquet / default /
# parquet_encryption 以及各 crate 的 feature 转发都会汇到这个 feature 节点。按 feature
# 图反查这个节点（以及对它的直接依赖，即它自身的 feature 节点），子树里直接挂在
# 非 ferrolap 节点下的 ferrolap 包或 ferrolap feature 就是启用方。`--target all`：只在
# 其他平台的依赖声明里启用也算。
PARQUET_READER_ALLOWED = {"ferrolap-storage-columnar"}
PARQUET_READER_GATES = (
    'datafusion feature "datafusion-datasource-parquet"',
    "datafusion-datasource-parquet feature ",
)

def check_parquet_reader(all_features, label):
    cmd = [
        "cargo", "tree", "--workspace", "--locked", "--no-dedupe", "--target", "all",
        "-e", "features,normal,build,dev",
        "--invert", "datafusion-datasource-parquet", "--prefix", "depth",
    ]
    if all_features:
        cmd.append("--all-features")
    result = subprocess.run(cmd, text=True, capture_output=True)
    if result.returncode != 0:
        if "did not match any packages" in result.stderr:
            print(f"{label}: DataFusion parquet reader not in the graph")
            return []
        return [f"{label}: cargo tree --invert datafusion-datasource-parquet failed: {result.stderr.strip()}"]
    enablers = set()
    stack = []  # (depth, node, inside a gate subtree)
    for line in result.stdout.splitlines():
        match = re.match(r"^(\d+)(.*)$", line)
        if not match:
            continue
        depth, node = int(match.group(1)), match.group(2)
        while stack and stack[-1][0] >= depth:
            stack.pop()
        parent, parent_inside = (stack[-1][1], stack[-1][2]) if stack else (None, False)
        inside = parent_inside or node.startswith(PARQUET_READER_GATES)
        crate = re.match(r"^(ferrolap-[\w-]+)", node)
        # depth 1：直接依赖 datafusion-datasource-parquet。
        direct = depth == 1
        if crate and (direct or (parent_inside and not parent.startswith("ferrolap-"))):
            enablers.add(crate.group(1))
        stack.append((depth, node, inside))
    errors = []
    for crate in sorted(enablers - PARQUET_READER_ALLOWED):
        errors.append(f"{label}: {crate} enables the DataFusion parquet reader")
    print(f"{label}: DataFusion parquet reader enabled by {sorted(enablers) or ['<none>']}")
    return errors

errors = []
for label, all_features in (("default", False), ("all-features", True)):
    errors.extend(check_metadata(load_metadata(all_features), label))
    errors.extend(check_tree(all_features, label))
    errors.extend(check_parquet_reader(all_features, label))

for path in Path("crates").rglob("*.rs"):
    text = path.read_text()
    if "FormatKind" in text or "unique_index_root" in text:
        errors.append(f"{path} contains a removed storage identifier")
for path in Path("crates/ferrolap-protocol-mysql").rglob("*.rs"):
    if "point_lookup" in path.read_text():
        errors.append(f"{path} mentions storage point lookup")

if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("dependency direction check passed")
PY
