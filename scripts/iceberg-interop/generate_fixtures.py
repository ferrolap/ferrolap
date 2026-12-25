#!/usr/bin/env python3
"""Generate real Iceberg v2 interop fixtures and golden expected results using PyIceberg.

Usage:
    /opt/ferrolap/venv-iceberg-interop/bin/python scripts/iceberg-interop/generate_fixtures.py

Tables generated under ns/:
  1. unpart        - Unpartitioned table, 3 snapshots (native pyiceberg append + CoW delete + append)
  2. part_identity - Identity partition on region (native pyiceberg)
  3. part_bucket   - Bucket(4) partition on user_id (native pyiceberg)
  4. part_day      - Day partition on event_date (native pyiceberg)
  5. schema_evo    - Schema evolution: add column, rename column, int->long, float->double (native pyiceberg)
  6. pos_delete    - Position delete MoR snapshot (data native pyiceberg; delete Parquet via pyarrow +
                     delete manifest/list via pyiceberg manifest API; golden verified by pyiceberg scan)
  7. eq_delete     - Equality delete MoR snapshot (data native pyiceberg; delete Parquet via pyarrow +
                     delete manifest/list via pyiceberg manifest API; metadata verified by pyiceberg inspect)
"""

from __future__ import annotations

import datetime
import json
import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo, GreaterThan, GreaterThanOrEqual, In
from pyiceberg.io import load_file_io
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
    ManifestWriterV2,
    read_manifest_list,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
)

# Fixed 36-char warehouse path baked into Iceberg metadata/manifests/pos-delete files.
# Rust tests copy fixtures to a same-length /tmp/... path and byte-replace this URI.
BAKED_WAREHOUSE = "/opt/ferrolap/tmp/iceberg-interop-wh"
BAKED_URI = f"file://{BAKED_WAREHOUSE}"

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_OUT = REPO_ROOT / "crates" / "ferrolap-testkit" / "tests" / "fixtures" / "m9_iceberg_interop"

BASE_PROPS = {
    "format-version": "2",
    "write.avro.compression-codec": "null",
    "write.parquet.compression-codec": "snappy",
}


def arrow_table_to_rows(tbl: pa.Table, sort_key: str = "id") -> list[dict[str, Any]]:
    """Convert an Arrow table to JSON-serializable row dicts sorted by sort_key."""
    cols = tbl.column_names
    py_dict = tbl.to_pydict()
    n = tbl.num_rows
    rows: list[dict[str, Any]] = []
    for i in range(n):
        row: dict[str, Any] = {}
        for c in cols:
            v = py_dict[c][i]
            if isinstance(v, datetime.date) and not isinstance(v, datetime.datetime):
                row[c] = v.isoformat()
            elif isinstance(v, datetime.datetime):
                row[c] = v.isoformat()
            else:
                row[c] = v
        rows.append(row)
    rows.sort(key=lambda r: r[sort_key])
    return rows


def latest_metadata_file(table_dir: Path) -> Path:
    meta_dir = table_dir / "metadata"
    files = sorted(meta_dir.glob("*.metadata.json"))
    if not files:
        raise RuntimeError(f"No metadata.json in {meta_dir}")
    return files[-1]


def prune_old_metadata_json(table_dir: Path) -> str:
    """Keep only the latest 0000N-<uuid>.metadata.json to minimize fixture size."""
    meta_dir = table_dir / "metadata"
    files = sorted(meta_dir.glob("*.metadata.json"))
    latest = files[-1]
    for f in files[:-1]:
        f.unlink()
    return latest.name


def commit_delete_snapshot(
    table_dir: Path,
    delete_parquet_path: Path,
    delete_content: DataFileContent,
    record_count: int,
    equality_ids: list[int] | None = None,
) -> dict[str, Any]:
    """Commit a spec-compliant Iceberg v2 MoR delete snapshot using PyIceberg's manifest writers."""
    meta_path = latest_metadata_file(table_dir)
    meta = json.loads(meta_path.read_text(encoding="utf-8"))

    current_snap_id = meta["current-snapshot-id"]
    current_snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == current_snap_id)
    new_seq = int(meta["last-sequence-number"]) + 1
    new_snap_id = current_snap_id + 1000
    now_ms = max(int(time.time() * 1000), int(current_snap["timestamp-ms"]) + 50)

    io = load_file_io({"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})
    static_tbl = StaticTable.from_metadata(f"file://{meta_path}")
    schema = static_tbl.schema()
    spec = static_tbl.spec()

    # 1. Read existing manifest list entries from current snapshot.
    existing_manifests = read_manifest_list(io.new_input(current_snap["manifest-list"]))

    # 2. Write a new DELETES manifest via pyiceberg's write_manifest().
    del_manifest_path = table_dir / "metadata" / f"del-{uuid.uuid4().hex[:8]}-m0.avro"
    del_manifest_uri = f"file://{del_manifest_path}"
    del_file_uri = f"file://{delete_parquet_path}"
    del_file_size = delete_parquet_path.stat().st_size

    data_file = DataFile.from_args(
        content=delete_content,
        file_path=del_file_uri,
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=record_count,
        file_size_in_bytes=del_file_size,
        column_sizes=None,
        value_counts=None,
        null_value_counts=None,
        nan_value_counts=None,
        lower_bounds=None,
        upper_bounds=None,
        key_metadata=None,
        split_offsets=[4],
        equality_ids=equality_ids,
        sort_order_id=None,
        spec_id=spec.spec_id,
    )

    class _DeleteManifestWriterV2(ManifestWriterV2):
        def content(self) -> ManifestContent:
            return ManifestContent.DELETES

        @property
        def _meta(self) -> dict[str, str]:
            return {**super()._meta, "content": "deletes"}

    with _DeleteManifestWriterV2(
        spec=spec,
        schema=schema,
        output_file=io.new_output(del_manifest_uri),
        snapshot_id=new_snap_id,
        avro_compression="null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=new_snap_id,
                sequence_number=new_seq,
                file_sequence_number=new_seq,
                data_file=data_file,
            )
        )
    raw_mf = writer.to_manifest_file()
    del_manifest_file = ManifestFile.from_args(
        manifest_path=raw_mf.manifest_path,
        manifest_length=raw_mf.manifest_length,
        partition_spec_id=raw_mf.partition_spec_id,
        content=ManifestContent.DELETES,
        sequence_number=new_seq,
        min_sequence_number=new_seq,
        added_snapshot_id=raw_mf.added_snapshot_id,
        added_files_count=raw_mf.added_files_count,
        existing_files_count=raw_mf.existing_files_count,
        deleted_files_count=raw_mf.deleted_files_count,
        added_rows_count=raw_mf.added_rows_count,
        existing_rows_count=raw_mf.existing_rows_count,
        deleted_rows_count=raw_mf.deleted_rows_count,
        partitions=raw_mf.partitions,
        key_metadata=raw_mf.key_metadata,
    )

    # 3. Write a new manifest list containing existing data manifests + the new delete manifest.
    new_list_path = table_dir / "metadata" / f"snap-{new_snap_id}-1-{uuid.uuid4().hex[:8]}.avro"
    new_list_uri = f"file://{new_list_path}"
    with write_manifest_list(
        format_version=2,
        output_file=io.new_output(new_list_uri),
        snapshot_id=new_snap_id,
        parent_snapshot_id=current_snap_id,
        sequence_number=new_seq,
        avro_compression="null",
    ) as list_writer:
        list_writer.add_manifests([*existing_manifests, del_manifest_file])

    # 4. Append the new snapshot to metadata JSON and write next 0000N-<uuid>.metadata.json.
    prev_summary = current_snap.get("summary", {})
    summary = {
        "operation": "delete",
        "total-records": prev_summary.get("total-records", "0"),
        "total-data-files": prev_summary.get("total-data-files", "0"),
        "total-delete-files": "1",
    }
    if delete_content == DataFileContent.POSITION_DELETES:
        summary["added-delete-files"] = "1"
        summary["added-position-deletes"] = str(record_count)
        summary["total-position-deletes"] = str(record_count)
    else:
        summary["added-delete-files"] = "1"
        summary["added-equality-deletes"] = str(record_count)
        summary["total-equality-deletes"] = str(record_count)

    new_snap = {
        "sequence-number": new_seq,
        "snapshot-id": new_snap_id,
        "parent-snapshot-id": current_snap_id,
        "timestamp-ms": now_ms,
        "summary": summary,
        "manifest-list": new_list_uri,
        "schema-id": meta["current-schema-id"],
    }

    meta["last-sequence-number"] = new_seq
    meta["last-updated-ms"] = now_ms
    meta["current-snapshot-id"] = new_snap_id
    meta["snapshots"].append(new_snap)
    meta["snapshot-log"].append({"timestamp-ms": now_ms, "snapshot-id": new_snap_id})
    meta["refs"]["main"]["snapshot-id"] = new_snap_id

    # Next metadata file version number
    prev_prefix = int(meta_path.name.split("-")[0])
    next_meta_path = table_dir / "metadata" / f"{prev_prefix + 1:05d}-{uuid.uuid4()}.metadata.json"
    next_meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    return {
        "metadata_path": next_meta_path,
        "snapshot_id": new_snap_id,
        "timestamp_ms": now_ms,
    }



def format_cell(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        # Format cleanly without scientific notation surprises
        return f"{v:.10g}"
    return str(v)


def write_golden_tsv(golden: dict[str, Any], out_path: Path) -> None:
    lines: list[str] = []
    lines.append(f"META\tbaked_warehouse\t{golden['baked_warehouse']}")
    t = golden["tables"]

    def emit_rows(section: str, cols: list[str], rows: list[dict[str, Any]]) -> None:
        lines.append(f"SECTION\t{section}\t" + ",".join(cols))
        for r in rows:
            lines.append("ROW\t" + "\t".join(format_cell(r[c]) for c in cols))

    # unpart
    for s in t["unpart"]["snapshots"]:
        lines.append(f"SNAP\tunpart\t{s['label']}\t{s['snapshot_id']}\t{s['timestamp_ms']}")
        emit_rows(f"unpart.{s['label']}", ["id", "name", "amount", "active"], s["rows"])

    # part_identity
    emit_rows("part_identity.full", ["id", "region", "val"], t["part_identity"]["full"])
    emit_rows("part_identity.filter_region_east", ["id", "region", "val"], t["part_identity"]["filter_region_east"])
    emit_rows("part_identity.filter_west_gt_15", ["id", "region", "val"], t["part_identity"]["filter_west_gt_15"])

    # part_bucket
    emit_rows("part_bucket.full", ["id", "user_id", "tag"], t["part_bucket"]["full"])
    emit_rows("part_bucket.filter_user_101", ["id", "user_id", "tag"], t["part_bucket"]["filter_user_101"])
    emit_rows("part_bucket.filter_user_in_101_104", ["id", "user_id", "tag"], t["part_bucket"]["filter_user_in_101_104"])

    # part_day
    emit_rows("part_day.full", ["id", "event_date", "metric"], t["part_day"]["full"])
    emit_rows("part_day.filter_day_2026_01_02", ["id", "event_date", "metric"], t["part_day"]["filter_day_2026_01_02"])
    emit_rows("part_day.filter_day_ge_2026_01_02", ["id", "event_date", "metric"], t["part_day"]["filter_day_ge_2026_01_02"])

    # schema_evo
    lines.append(f"SNAP\tschema_evo\tsnap1\t{t['schema_evo']['snap1_id']}\t0")
    lines.append(f"SNAP\tschema_evo\tsnap2\t{t['schema_evo']['snap2_id']}\t0")
    emit_rows("schema_evo.snap1", ["id", "label", "qty", "score"], t["schema_evo"]["snap1_rows"])
    emit_rows("schema_evo.current", ["id", "title", "qty", "score", "note"], t["schema_evo"]["current_rows"])

    # pos_delete
    lines.append(f"SNAP\tpos_delete\tbase\t{t['pos_delete']['base_snapshot_id']}\t0")
    lines.append(f"SNAP\tpos_delete\tdelete\t{t['pos_delete']['delete_snapshot_id']}\t0")
    emit_rows("pos_delete.base", ["id", "name"], t["pos_delete"]["base_rows"])
    emit_rows("pos_delete.current", ["id", "name"], t["pos_delete"]["current_rows"])

    # eq_delete
    lines.append(f"SNAP\teq_delete\tbase\t{t['eq_delete']['base_snapshot_id']}\t0")
    lines.append(f"SNAP\teq_delete\tdelete\t{t['eq_delete']['delete_snapshot_id']}\t0")
    emit_rows("eq_delete.base", ["id", "name"], t["eq_delete"]["base_rows"])
    emit_rows("eq_delete.current", ["id", "name"], t["eq_delete"]["current_rows"])

    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def rewrite_tree_bytes(root: Path, old_bytes: bytes, new_bytes: bytes) -> None:
    assert len(old_bytes) == len(new_bytes)
    for p in root.rglob("*"):
        if p.is_file():
            data = p.read_bytes()
            if old_bytes in data:
                p.write_bytes(data.replace(old_bytes, new_bytes))


def main() -> None:
    wh = Path(BAKED_WAREHOUSE)
    if wh.exists():
        shutil.rmtree(wh)
    wh.mkdir(parents=True)

    db_path = wh / "catalog.sqlite"
    catalog = SqlCatalog(
        "interop",
        **{
            "uri": f"sqlite:///{db_path}",
            "warehouse": BAKED_URI,
        },
    )
    catalog.create_namespace("ns")

    golden: dict[str, Any] = {
        "baked_warehouse": BAKED_WAREHOUSE,
        "pyiceberg_version": __import__("pyiceberg").__version__,
        "pyarrow_version": pa.__version__,
        "tables": {},
    }

    # ------------------------------------------------------------------
    # 1. unpart: Unpartitioned + multi-snapshot time travel (native pyiceberg)
    # ------------------------------------------------------------------
    t_unpart = catalog.create_table(
        "ns.unpart",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "name", StringType(), required=False),
            NestedField(3, "amount", DoubleType(), required=False),
            NestedField(4, "active", BooleanType(), required=False),
        ),
        properties=BASE_PROPS,
    )
    pa_unpart_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=True),
            pa.field("amount", pa.float64(), nullable=True),
            pa.field("active", pa.bool_(), nullable=True),
        ]
    )
    t_unpart.append(
        pa.table(
            {"id": [1, 2, 3], "name": ["alice", "bob", "carol"], "amount": [10.5, 20.0, 30.25], "active": [True, False, True]},
            schema=pa_unpart_schema,
        )
    )
    snap1 = t_unpart.current_snapshot()
    time.sleep(0.06)
    t_unpart.append(
        pa.table(
            {"id": [4, 5], "name": ["dave", None], "amount": [40.0, 50.5], "active": [False, True]},
            schema=pa_unpart_schema,
        )
    )
    snap2 = t_unpart.current_snapshot()
    time.sleep(0.06)
    # PyIceberg native CoW delete + append
    t_unpart.delete(EqualTo("id", 2))
    time.sleep(0.06)
    t_unpart.append(
        pa.table(
            {"id": [6], "name": ["frank"], "amount": [60.75], "active": [True]},
            schema=pa_unpart_schema,
        )
    )
    snap3 = t_unpart.current_snapshot()

    golden["tables"]["unpart"] = {
        "generation": "native_pyiceberg",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "unpart"),
        "snapshots": [
            {
                "label": "snap1",
                "snapshot_id": snap1.snapshot_id,
                "timestamp_ms": snap1.timestamp_ms,
                "rows": arrow_table_to_rows(t_unpart.scan(snapshot_id=snap1.snapshot_id).to_arrow()),
            },
            {
                "label": "snap2",
                "snapshot_id": snap2.snapshot_id,
                "timestamp_ms": snap2.timestamp_ms,
                "rows": arrow_table_to_rows(t_unpart.scan(snapshot_id=snap2.snapshot_id).to_arrow()),
            },
            {
                "label": "snap3_current",
                "snapshot_id": snap3.snapshot_id,
                "timestamp_ms": snap3.timestamp_ms,
                "rows": arrow_table_to_rows(t_unpart.scan().to_arrow()),
            },
        ],
    }

    # ------------------------------------------------------------------
    # 2. part_identity: Identity partition on region (native pyiceberg)
    # ------------------------------------------------------------------
    t_ident = catalog.create_table(
        "ns.part_identity",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "region", StringType(), required=True),
            NestedField(3, "val", IntegerType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region")
        ),
        properties=BASE_PROPS,
    )
    pa_ident_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("region", pa.string(), nullable=False),
            pa.field("val", pa.int32(), nullable=True),
        ]
    )
    t_ident.append(
        pa.table(
            {
                "id": [1, 2, 3, 4, 5, 6],
                "region": ["east", "east", "west", "west", "north", "north"],
                "val": [10, 20, 15, 25, 30, 35],
            },
            schema=pa_ident_schema,
        )
    )
    golden["tables"]["part_identity"] = {
        "generation": "native_pyiceberg",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "part_identity"),
        "full": arrow_table_to_rows(t_ident.scan().to_arrow()),
        "filter_region_east": arrow_table_to_rows(t_ident.scan(row_filter=EqualTo("region", "east")).to_arrow()),
        "filter_west_gt_15": arrow_table_to_rows(
            t_ident.scan(row_filter=EqualTo("region", "west") & GreaterThan("val", 15)).to_arrow()
        ),
    }

    # ------------------------------------------------------------------
    # 3. part_bucket: Bucket(4) partition on user_id (native pyiceberg)
    # ------------------------------------------------------------------
    t_bucket = catalog.create_table(
        "ns.part_bucket",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "user_id", IntegerType(), required=True),
            NestedField(3, "tag", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=BucketTransform(4), name="user_id_bucket")
        ),
        properties=BASE_PROPS,
    )
    pa_bucket_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("user_id", pa.int32(), nullable=False),
            pa.field("tag", pa.string(), nullable=True),
        ]
    )
    t_bucket.append(
        pa.table(
            {
                "id": [1, 2, 3, 4, 5, 6, 7, 8],
                "user_id": [101, 102, 103, 104, 105, 106, 101, 104],
                "tag": ["a", "b", "c", "d", "e", "f", "g", "h"],
            },
            schema=pa_bucket_schema,
        )
    )
    golden["tables"]["part_bucket"] = {
        "generation": "native_pyiceberg",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "part_bucket"),
        "full": arrow_table_to_rows(t_bucket.scan().to_arrow()),
        "filter_user_101": arrow_table_to_rows(t_bucket.scan(row_filter=EqualTo("user_id", 101)).to_arrow()),
        "filter_user_in_101_104": arrow_table_to_rows(
            t_bucket.scan(row_filter=In("user_id", [101, 104])).to_arrow()
        ),
    }

    # ------------------------------------------------------------------
    # 4. part_day: Day partition on event_date (native pyiceberg)
    # ------------------------------------------------------------------
    t_day = catalog.create_table(
        "ns.part_day",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "event_date", DateType(), required=True),
            NestedField(3, "metric", IntegerType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="event_date_day")
        ),
        properties=BASE_PROPS,
    )
    pa_day_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("event_date", pa.date32(), nullable=False),
            pa.field("metric", pa.int32(), nullable=True),
        ]
    )
    d1, d2, d3 = datetime.date(2026, 1, 1), datetime.date(2026, 1, 2), datetime.date(2026, 1, 3)
    t_day.append(
        pa.table(
            {
                "id": [1, 2, 3, 4, 5, 6],
                "event_date": [d1, d1, d2, d2, d3, d3],
                "metric": [100, 110, 200, 210, 300, 310],
            },
            schema=pa_day_schema,
        )
    )
    golden["tables"]["part_day"] = {
        "generation": "native_pyiceberg",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "part_day"),
        "full": arrow_table_to_rows(t_day.scan().to_arrow()),
        "filter_day_2026_01_02": arrow_table_to_rows(
            t_day.scan(row_filter=EqualTo("event_date", "2026-01-02")).to_arrow()
        ),
        "filter_day_ge_2026_01_02": arrow_table_to_rows(
            t_day.scan(row_filter=GreaterThanOrEqual("event_date", "2026-01-02")).to_arrow()
        ),
    }

    # ------------------------------------------------------------------
    # 5. schema_evo: add column, rename column, int->long, float->double (native pyiceberg)
    # ------------------------------------------------------------------
    t_evo = catalog.create_table(
        "ns.schema_evo",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "label", StringType(), required=False),
            NestedField(3, "qty", IntegerType(), required=False),
            NestedField(4, "score", FloatType(), required=False),
        ),
        properties=BASE_PROPS,
    )
    t_evo.append(
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int64()),
                "label": pa.array(["old_a", "old_b"], type=pa.string()),
                "qty": pa.array([10, 20], type=pa.int32()),
                "score": pa.array([1.5, 2.25], type=pa.float32()),
            },
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=False),
                    pa.field("label", pa.string(), nullable=True),
                    pa.field("qty", pa.int32(), nullable=True),
                    pa.field("score", pa.float32(), nullable=True),
                ]
            ),
        )
    )
    evo_snap1 = t_evo.current_snapshot()
    time.sleep(0.06)

    with t_evo.update_schema() as upd:
        upd.rename_column("label", "title")
        upd.update_column("qty", LongType())
        upd.update_column("score", DoubleType())
        upd.add_column("note", StringType())

    t_evo.append(
        pa.table(
            {
                "id": pa.array([3, 4], type=pa.int64()),
                "title": pa.array(["new_c", "new_d"], type=pa.string()),
                "qty": pa.array([5000000000, 6000000000], type=pa.int64()),
                "score": pa.array([3.125, 4.75], type=pa.float64()),
                "note": pa.array(["evolved_3", None], type=pa.string()),
            },
            schema=pa.schema(
                [
                    pa.field("id", pa.int64(), nullable=False),
                    pa.field("title", pa.string(), nullable=True),
                    pa.field("qty", pa.int64(), nullable=True),
                    pa.field("score", pa.float64(), nullable=True),
                    pa.field("note", pa.string(), nullable=True),
                ]
            ),
        )
    )
    evo_snap2 = t_evo.current_snapshot()
    golden["tables"]["schema_evo"] = {
        "generation": "native_pyiceberg",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "schema_evo"),
        "snap1_id": evo_snap1.snapshot_id,
        "snap2_id": evo_snap2.snapshot_id,
        "snap1_rows": arrow_table_to_rows(t_evo.scan(snapshot_id=evo_snap1.snapshot_id).to_arrow()),
        "current_rows": arrow_table_to_rows(t_evo.scan().to_arrow()),
    }

    # ------------------------------------------------------------------
    # 6. pos_delete: Position delete MoR snapshot
    # ------------------------------------------------------------------
    t_pos = catalog.create_table(
        "ns.pos_delete",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "name", StringType(), required=False),
        ),
        properties=BASE_PROPS,
    )
    pa_kv_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("name", pa.string(), nullable=True),
        ]
    )
    t_pos.append(pa.table({"id": [1, 2, 3], "name": ["r1", "r2", "r3"]}, schema=pa_kv_schema))
    time.sleep(0.05)
    t_pos.append(pa.table({"id": [4, 5, 6], "name": ["r4", "r5", "r6"]}, schema=pa_kv_schema))
    pos_base_snap = t_pos.current_snapshot()

    # Discover the two written data file URIs (ordered by min id).
    pos_tasks = sorted(
        list(t_pos.scan().plan_files()),
        key=lambda task: pq.read_table(task.file.file_path.removeprefix("file://")).column("id")[0].as_py(),
    )
    assert len(pos_tasks) == 2
    file_a_uri = pos_tasks[0].file.file_path
    file_b_uri = pos_tasks[1].file.file_path

    # Write position delete Parquet file (uncompressed so same-length URI rewrite works cleanly).
    pos_del_path = wh / "ns" / "pos_delete" / "data" / "pos-delete-0001.parquet"
    pos_del_schema = pa.schema(
        [
            pa.field("file_path", pa.string(), nullable=False, metadata={b"PARQUET:field_id": b"2147483546"}),
            pa.field("pos", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"2147483545"}),
        ]
    )
    pos_del_tbl = pa.table(
        {
            "file_path": [file_a_uri, file_b_uri],
            "pos": [1, 0],  # deletes id=2 from file A and id=4 from file B
        },
        schema=pos_del_schema,
    )
    pq.write_table(pos_del_tbl, pos_del_path, compression="NONE", use_dictionary=False)

    pos_commit = commit_delete_snapshot(
        table_dir=wh / "ns" / "pos_delete",
        delete_parquet_path=pos_del_path,
        delete_content=DataFileContent.POSITION_DELETES,
        record_count=2,
    )
    pos_static = StaticTable.from_metadata(f"file://{pos_commit['metadata_path']}")
    pos_current_rows = arrow_table_to_rows(pos_static.scan().to_arrow())
    pos_base_rows = arrow_table_to_rows(pos_static.scan(snapshot_id=pos_base_snap.snapshot_id).to_arrow())
    assert [r["id"] for r in pos_current_rows] == [1, 3, 5, 6], f"Unexpected pos_delete rows: {pos_current_rows}"

    golden["tables"]["pos_delete"] = {
        "generation": "data_native_pyiceberg__delete_parquet_pyarrow__manifest_pyiceberg_api__golden_verified_by_pyiceberg_scan",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "pos_delete"),
        "base_snapshot_id": pos_base_snap.snapshot_id,
        "delete_snapshot_id": pos_commit["snapshot_id"],
        "base_rows": pos_base_rows,
        "current_rows": pos_current_rows,
    }

    # ------------------------------------------------------------------
    # 7. eq_delete: Equality delete MoR snapshot
    # ------------------------------------------------------------------
    t_eq = catalog.create_table(
        "ns.eq_delete",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "name", StringType(), required=False),
        ),
        properties=BASE_PROPS,
    )
    t_eq.append(pa.table({"id": [1, 2, 3], "name": ["e1", "e2", "e3"]}, schema=pa_kv_schema))
    time.sleep(0.05)
    t_eq.append(pa.table({"id": [4, 5, 6], "name": ["e4", "e5", "e6"]}, schema=pa_kv_schema))
    eq_base_snap = t_eq.current_snapshot()

    eq_del_path = wh / "ns" / "eq_delete" / "data" / "eq-delete-0001.parquet"
    eq_del_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False, metadata={b"PARQUET:field_id": b"1"}),
        ]
    )
    eq_del_tbl = pa.table({"id": [2, 5]}, schema=eq_del_schema)
    pq.write_table(eq_del_tbl, eq_del_path, compression="snappy")

    eq_commit = commit_delete_snapshot(
        table_dir=wh / "ns" / "eq_delete",
        delete_parquet_path=eq_del_path,
        delete_content=DataFileContent.EQUALITY_DELETES,
        record_count=2,
        equality_ids=[1],
    )
    eq_static = StaticTable.from_metadata(f"file://{eq_commit['metadata_path']}")
    # Verify pyiceberg's metadata/manifest inspection parses the committed equality delete cleanly.
    inspected_files = eq_static.inspect.files().to_pydict()
    assert 2 in inspected_files["content"], f"Expected EQUALITY_DELETES(2) in inspect.files: {inspected_files}"
    eq_base_rows = arrow_table_to_rows(eq_static.scan(snapshot_id=eq_base_snap.snapshot_id).to_arrow())
    eq_current_rows = [r for r in eq_base_rows if r["id"] not in {2, 5}]

    golden["tables"]["eq_delete"] = {
        "generation": "data_native_pyiceberg__delete_parquet_pyarrow__manifest_pyiceberg_api__inspect_verified_by_pyiceberg",
        "pyiceberg_read_note": "pyiceberg 0.12.0 DataScan raises ValueError for EQUALITY_DELETES; golden derived from pyiceberg base snapshot minus equality delete keys {2, 5}",
        "metadata_file": prune_old_metadata_json(wh / "ns" / "eq_delete"),
        "base_snapshot_id": eq_base_snap.snapshot_id,
        "delete_snapshot_id": eq_commit["snapshot_id"],
        "base_rows": eq_base_rows,
        "current_rows": eq_current_rows,
    }

    # ------------------------------------------------------------------
    # Copy ns/ into repository fixture dir and write golden.json
    # ------------------------------------------------------------------
    if FIXTURE_OUT.exists():
        shutil.rmtree(FIXTURE_OUT)
    FIXTURE_OUT.mkdir(parents=True)
    shutil.copytree(wh / "ns", FIXTURE_OUT / "ns")
    (FIXTURE_OUT / "golden.json").write_text(json.dumps(golden, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    write_golden_tsv(golden, FIXTURE_OUT / "golden.tsv")

    # ------------------------------------------------------------------
    # Self-verify same-length URI byte rewrite with PyIceberg!
    # ------------------------------------------------------------------
    verify_dir = Path("/tmp/m9-interop-self-verify-xxxxxxxx")
    assert len(str(verify_dir)) == len(BAKED_WAREHOUSE), f"{len(str(verify_dir))} != {len(BAKED_WAREHOUSE)}"
    if verify_dir.exists():
        shutil.rmtree(verify_dir)
    shutil.copytree(FIXTURE_OUT / "ns", verify_dir / "ns")
    rewrite_tree_bytes(verify_dir, BAKED_URI.encode("utf-8"), f"file://{verify_dir}".encode("utf-8"))

    # Read pos_delete and schema_evo from rewritten path with PyIceberg!
    v_pos_meta = verify_dir / "ns" / "pos_delete" / "metadata" / golden["tables"]["pos_delete"]["metadata_file"]
    v_pos_rows = arrow_table_to_rows(StaticTable.from_metadata(f"file://{v_pos_meta}").scan().to_arrow())
    assert v_pos_rows == golden["tables"]["pos_delete"]["current_rows"], "Rewritten pos_delete mismatch!"

    v_evo_meta = verify_dir / "ns" / "schema_evo" / "metadata" / golden["tables"]["schema_evo"]["metadata_file"]
    v_evo_rows = arrow_table_to_rows(StaticTable.from_metadata(f"file://{v_evo_meta}").scan().to_arrow())
    assert v_evo_rows == golden["tables"]["schema_evo"]["current_rows"], "Rewritten schema_evo mismatch!"

    shutil.rmtree(verify_dir)
    shutil.rmtree(wh)

    total_bytes = sum(p.stat().st_size for p in FIXTURE_OUT.rglob("*") if p.is_file())
    print(f"Generated Iceberg interop fixtures at {FIXTURE_OUT}")
    print(f"Total fixture size: {total_bytes} bytes ({total_bytes / 1024:.1f} KiB)")
    assert total_bytes < 1_000_000, f"Fixtures exceed 1MB: {total_bytes}"


if __name__ == "__main__":
    main()
