#!/usr/bin/env python3
"""Generate the Iceberg decimal identity partition fixture for regression tests of #284.

Usage:
    /opt/ferrolap/venv-iceberg-interop/bin/python scripts/iceberg-interop/generate_decimal_partition_fixture.py

Adds two tables to the checked-in interop fixture directory
(crates/ferrolap-testkit/tests/fixtures/m9_iceberg_interop/ns/) without touching
the other tables:

  dec_part   - decimal(10,2) column amount, identity partition on amount
  dec_unpart - same rows, unpartitioned (reference for pruning results)

Rows (one data file per append): (1, 12.34), (2, -12.34), (3, 50.00), (4, 0.00).
The warehouse path baked into metadata and manifests is the same fixed path used
by generate_fixtures.py, so the Rust tests reuse the same same-length rewrite.
"""

from __future__ import annotations

import decimal
import json
import shutil
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DecimalType, LongType, NestedField

BAKED_WAREHOUSE = "/opt/ferrolap/tmp/iceberg-interop-wh"
BAKED_URI = f"file://{BAKED_WAREHOUSE}"

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_OUT = REPO_ROOT / "crates" / "ferrolap-testkit" / "tests" / "fixtures" / "m9_iceberg_interop"

BASE_PROPS = {
    "format-version": "2",
    "write.avro.compression-codec": "null",
    "write.parquet.compression-codec": "snappy",
}

ROWS = [(1, "12.34"), (2, "-12.34"), (3, "50.00"), (4, "0.00")]


def prune_old_metadata_json(table_dir: Path) -> None:
    meta_dir = table_dir / "metadata"
    files = sorted(meta_dir.glob("*.metadata.json"))
    for f in files[:-1]:
        f.unlink()


def append_rows(table) -> None:
    for row_id, amount in ROWS:
        table.append(
            pa.table(
                {
                    "id": pa.array([row_id], pa.int64()),
                    "amount": pa.array([decimal.Decimal(amount)], pa.decimal128(10, 2)),
                }
            )
        )


def main() -> None:
    wh = Path(BAKED_WAREHOUSE)
    if wh.exists():
        shutil.rmtree(wh)
    (wh / "ns").mkdir(parents=True)

    catalog = SqlCatalog(
        "interop",
        **{
            "uri": f"sqlite:///{wh / 'catalog.sqlite'}",
            "warehouse": BAKED_URI,
        },
    )
    catalog.create_namespace("ns")
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "amount", DecimalType(10, 2), required=False),
    )

    part = catalog.create_table(
        "ns.dec_part",
        schema=schema,
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="amount")
        ),
        properties=BASE_PROPS,
    )
    append_rows(part)

    unpart = catalog.create_table("ns.dec_unpart", schema=schema, properties=BASE_PROPS)
    append_rows(unpart)

    golden = {}
    for name, table in (("dec_part", part), ("dec_unpart", unpart)):
        prune_old_metadata_json(wh / "ns" / name)
        rows = sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["id"])
        golden[name] = [{"id": r["id"], "amount": str(r["amount"])} for r in rows]
        dst = FIXTURE_OUT / "ns" / name
        if dst.exists():
            shutil.rmtree(dst)
        shutil.copytree(wh / "ns" / name, dst)

    shutil.rmtree(wh)
    print(json.dumps(golden, indent=2, sort_keys=True))
    print(f"Generated decimal partition fixtures under {FIXTURE_OUT / 'ns'}")


if __name__ == "__main__":
    main()
