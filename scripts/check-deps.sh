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
    if any("rdkafka" in item for item in kafka):
        errors.append(f"{label}: ferrolap-load feature kafka must not enable rdkafka")

    banned = {
        "rdkafka",
        "roaring",
        "aes-gcm",
        "iceberg",
        "iceberg-datafusion",
        "opendal",
        "object_store_opendal",
        "pgwire",
        "openraft",
        "databend-meta",
        "apache-datasketches",
        "apache-datasketches-sys",
        "hyperloglog",
        "opensrv-mysql",
    }
    present = sorted(banned & {packages[pkg_id]["name"] for pkg_id in nodes})
    if present:
        errors.append(f"{label}: reserved or banned crates are in the resolve: {', '.join(present)}")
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

errors = []
for label, all_features in (("default", False), ("all-features", True)):
    errors.extend(check_metadata(load_metadata(all_features), label))
    errors.extend(check_tree(all_features, label))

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
