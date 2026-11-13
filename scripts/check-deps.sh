#!/usr/bin/env bash
# Dependency-direction check from docs/design/phase1-standalone-mvp.md §3.3.
# Local only. Do not wire this script into GitHub Actions.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - << 'PY'
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

meta = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--format-version", "1", "--locked"],
    text=True,
))

packages = {pkg["id"]: pkg for pkg in meta["packages"]}
by_name = {}
for pkg in meta["packages"]:
    by_name.setdefault(pkg["name"], []).append(pkg)

nodes = {node["id"]: node for node in meta["resolve"]["nodes"]}

def kinds_of(dep):
    found = []
    for item in dep.get("dep_kinds", []):
        found.append(item.get("kind") or "normal")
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

def is_datafusion(name):
    return name == "datafusion" or name.startswith("datafusion-")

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
        errors.append(f"{name} depends on DataFusion: {', '.join(hit)}")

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
            errors.append(f"{pkg['name']} has a direct DataFusion dependency ({dep_name})")

core = [
    "ferrolap-session",
    "ferrolap-query",
    "ferrolap-sql",
    "ferrolap-catalog",
    "ferrolap-storage-api",
]
forbidden_core = {
    "ferrolap-protocol-mysql",
    "ferrolap-protocol-pg",
    "ferrolap-storage-columnar",
    "ferrolap-meta-local",
    "opensrv-mysql",
}
for name in core:
    hit = sorted(names(closure(workspace_ids(name))) & forbidden_core)
    if hit:
        errors.append(f"{name} reaches a forbidden crate: {', '.join(hit)}")

load_forbidden = forbidden_core | {"ferrolap-query"}
hit = sorted(names(closure(workspace_ids("ferrolap-load"))) & load_forbidden)
if hit:
    errors.append(f"ferrolap-load reaches a forbidden crate: {', '.join(hit)}")

if "datasketches" in names(closure(workspace_ids("ferrolap-storage-api"))):
    errors.append("ferrolap-storage-api must not decode NDV sketches (datasketches)")

arrow_crates = [
    "ferrolap-types",
    "ferrolap-catalog",
    "ferrolap-storage-api",
    "ferrolap-protocol",
]
for name in arrow_crates:
    direct = []
    for pkg in by_name.get(name, []):
        if pkg.get("source") is not None:
            continue
        for dep in pkg.get("dependencies", []):
            if dep.get("name") == "arrow" and dep.get("kind") in (None, "normal"):
                direct.append(dep.get("req", ""))
    if not direct:
        errors.append(f"{name} does not depend directly on workspace arrow")
    elif not any("59.3" in req for req in direct):
        errors.append(f"{name} arrow requirement is {direct}, expected 59.3")

resolved_versions = defaultdict(set)
for node_id in nodes:
    pkg = packages.get(node_id)
    if pkg and pkg["name"] in {"arrow", "parquet", "object_store", "datasketches"}:
        resolved_versions[pkg["name"]].add(pkg["version"])

for crate in ("arrow", "parquet", "object_store"):
    versions = sorted(resolved_versions[crate])
    if len(versions) != 1:
        errors.append(f"{crate} resolved to {versions or ['<missing>']}, expected one version")
    else:
        major = versions[0].split(".", 1)[0]
        print(f"{crate} {versions[0]} (major {major})")

if resolved_versions["datasketches"] != {"0.6.0"}:
    errors.append(f"datasketches resolved to {sorted(resolved_versions['datasketches'])}, expected 0.6.0")
else:
    print("datasketches 0.6.0")

stats = next(pkg for pkg in by_name["ferrolap-stats"] if pkg.get("source") is None)
hll = False
for dep in stats.get("dependencies", []):
    if dep.get("name") == "datasketches" and "hll" in dep.get("features", []):
        hll = True
if not hll:
    errors.append("ferrolap-stats must enable datasketches feature hll")

load = next(pkg for pkg in by_name["ferrolap-load"] if pkg.get("source") is None)
kafka = load.get("features", {}).get("kafka", [])
if any("rdkafka" in item for item in kafka):
    errors.append("ferrolap-load feature kafka must not enable rdkafka in this scaffold")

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
present = sorted(banned & set(packages[pkg_id]["name"] for pkg_id in nodes))
if present:
    errors.append(f"reserved or banned crates are in the resolve: {', '.join(present)}")

for path in Path("crates").rglob("*.rs"):
    text = path.read_text()
    if "FormatKind" in text or "unique_index_root" in text:
        errors.append(f"{path} contains a removed storage identifier")
for path in Path("crates/ferrolap-protocol-mysql").rglob("*.rs"):
    if "point_lookup" in path.read_text():
        errors.append(f"{path} mentions storage point lookup")

tree = subprocess.check_output(
    ["cargo", "tree", "--workspace", "--locked", "-d", "--prefix", "none"],
    text=True,
)
tree_versions = defaultdict(set)
for line in tree.splitlines():
    match = re.match(r"^(arrow|parquet|object_store) v(\S+)", line)
    if match:
        tree_versions[match.group(1)].add(match.group(2))
bad_tree = {
    name: sorted(vers)
    for name, vers in tree_versions.items()
    if len(vers) > 1
}
if bad_tree:
    errors.append(f"cargo tree -d shows multiple versions: {bad_tree}")
else:
    shown = ", ".join(f"{name} {next(iter(vers))}" for name, vers in sorted(tree_versions.items()))
    print(f"cargo tree -d: single version ({shown or 'none listed'})")

if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("dependency direction check passed")
PY
