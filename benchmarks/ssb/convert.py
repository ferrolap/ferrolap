#!/usr/bin/env python3
"""把 tpchgen 输出的 TPC-H 派生 tbl 转换成 SSB 表。

转换输出写到调用方指定的目录，默认应放在缓存目录，不入库。
输入是 '|' 分隔的 tbl，允许行尾分隔符，也允许按分片命名的 table.tbl.N。
"""

from __future__ import annotations

import argparse
import math
import os
import shutil
import tempfile
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


TABLES = (
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
)


def cache_root() -> Path:
    return Path(os.environ.get("FERROLAP_BENCH_CACHE") or "~/.cache/ferrolap-bench").expanduser()


def table_files(directory: Path, name: str) -> list[Path]:
    exact = directory / f"{name}.tbl"
    files = []
    if exact.is_file():
        files.append(exact)
    files.extend(sorted(directory.glob(f"{name}.tbl.*")))
    if not files:
        raise SystemExit(f"missing input table {name} under {directory}")
    return files


def read_rows(directory: Path, name: str) -> list[list[str]]:
    rows = []
    for path in table_files(directory, name):
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                line = line.rstrip("\n").rstrip("\r")
                if not line:
                    continue
                fields = line.split("|")
                if fields and fields[-1] == "":
                    fields = fields[:-1]
                rows.append(fields)
    return rows


def write_rows(path: Path, rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as stream:
        for row in rows:
            stream.write("|".join(row))
            stream.write("|\n")


def require_scale(scale: float) -> float:
    if not math.isfinite(scale) or scale <= 0:
        raise SystemExit("scale factor must be greater than 0")
    return scale


def infer_scale(customer_rows: int) -> float:
    return require_scale(customer_rows / 150000)


def target_counts(scale: float, available: dict[str, int]) -> dict[str, int]:
    customer = min(max(1, int(round(30000 * scale))), available["customer"])
    supplier = min(max(1, int(round(2000 * scale))), available["supplier"])
    if scale >= 1:
        part = 200000 * math.floor(1 + math.log2(scale))
        part = max(1, min(part, available["part"]))
    else:
        # scale < 1：part 目标等于输入 part 的实际行数，保留全部 part 行。
        part = available["part"]
    if customer < 1 or supplier < 1 or part < 1:
        raise SystemExit("dimension target cardinality must be at least 1")
    return {
        "customer": customer,
        "supplier": supplier,
        "part": part,
    }


def dimension_keys(rows: list[list[str]], name: str) -> list[int]:
    keys = []
    for row in rows:
        try:
            keys.append(int(row[0]))
        except (IndexError, ValueError) as exc:
            raise SystemExit(f"{name} primary key is not an integer") from exc
    expected = list(range(1, len(keys) + 1))
    if sorted(keys) != expected:
        raise SystemExit(f"{name} primary keys must be consecutive integers starting at 1")
    return keys


def prefix_rows(rows: list[list[str]], target: int) -> list[list[str]]:
    kept = []
    for row in rows:
        key = int(row[0])
        if 1 <= key <= target:
            kept.append(row)
    if len(kept) != target:
        raise SystemExit("prefix extract did not keep the expected number of dimension rows")
    return kept


def remap(key: int, target: int) -> int:
    return ((key - 1) % target) + 1


def city_name(nation: str, key: int) -> str:
    prefix = nation[:9].ljust(9)
    return f"{prefix}{key % 10}"


def date_key(value: str) -> str:
    return value.replace("-", "")


def money(value: str) -> Decimal:
    return Decimal(value)


def percent_points(value: str) -> int:
    # 生成器把折扣和税率打印成 0.00~0.10 的小数，SSB 使用 0~10 的百分数。
    scaled = (Decimal(value) * Decimal(100)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(scaled)


def revenue(extended: str, discount: str) -> str:
    amount = money(extended) * (Decimal(1) - Decimal(discount))
    return str(amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def part_attrs(partkey: int, name: str) -> tuple[str, str, str, str]:
    mfgr_no = (partkey % 5) + 1
    category_no = ((partkey // 5) % 5) + 1
    brand_no = ((partkey // 25) % 40) + 1
    mfgr = f"MFGR#{mfgr_no}"
    category = f"MFGR#{mfgr_no}{category_no}"
    brand = f"{category}{brand_no:02d}"
    color = name.split()[-1][:11] if name.split() else ""
    return mfgr, category, brand, color


def selling_season(month: int) -> str:
    if month in (12, 1, 2):
        return "Winter"
    if month in (3, 4, 5):
        return "Spring"
    if month in (6, 7, 8):
        return "Summer"
    return "Fall"


def date_rows() -> list[list[str]]:
    start = date(1992, 1, 1)
    end = date(1998, 12, 31)
    rows = []
    day = start
    while day <= end:
        # Monday=0 ... Sunday=6 in datetime; SSB day number in week is 1-7.
        daynuminweek = day.isoweekday()
        last_day = (day.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)
        rows.append([
            day.strftime("%Y%m%d"),
            day.strftime("%B %-d, %Y"),
            day.strftime("%A"),
            day.strftime("%B"),
            str(day.year),
            day.strftime("%Y%m"),
            day.strftime("%b%Y"),
            str(daynuminweek),
            str(day.day),
            str(day.timetuple().tm_yday),
            str(day.month),
            str(int(day.strftime("%U")) + 1),
            selling_season(day.month),
            "1" if daynuminweek == 7 else "0",
            "1" if day == last_day else "0",
            "0",
            "0" if daynuminweek >= 6 else "1",
        ])
        day += timedelta(days=1)
    return rows


def convert(source: Path, dest: Path, scale: float | None) -> None:
    tables = {name: read_rows(source, name) for name in TABLES}
    if scale is None:
        scale = infer_scale(len(tables["customer"]))
    else:
        scale = require_scale(scale)
    targets = target_counts(scale, {name: len(rows) for name, rows in tables.items()})
    for name in ("customer", "supplier", "part"):
        dimension_keys(tables[name], name)

    nations = {int(row[0]): row[1] for row in tables["nation"]}
    regions = {int(row[0]): row[1] for row in tables["region"]}

    customer_out = []
    for row in prefix_rows(tables["customer"], targets["customer"]):
        key = int(row[0])
        nation = nations[int(row[3])]
        # customer columns: key, name, address, nationkey, phone, acctbal, mktsegment, comment
        nation_region = None
        for nation_row in tables["nation"]:
            if int(nation_row[0]) == int(row[3]):
                nation_region = regions[int(nation_row[2])]
                break
        customer_out.append([
            row[0],
            row[1],
            row[2][:25],
            city_name(nation, key),
            nation,
            nation_region or "",
            row[4],
            row[6],
        ])

    supplier_out = []
    for row in prefix_rows(tables["supplier"], targets["supplier"]):
        key = int(row[0])
        nation = nations[int(row[3])]
        nation_region = ""
        for nation_row in tables["nation"]:
            if int(nation_row[0]) == int(row[3]):
                nation_region = regions[int(nation_row[2])]
                break
        supplier_out.append([
            row[0],
            row[1],
            row[2][:25],
            city_name(nation, key),
            nation,
            nation_region,
            row[4],
        ])

    part_out = []
    for row in prefix_rows(tables["part"], targets["part"]):
        key = int(row[0])
        mfgr, category, brand, color = part_attrs(key, row[1])
        part_out.append([
            row[0],
            row[1][:22],
            mfgr,
            category,
            brand,
            color,
            row[4],
            row[5],
            row[6],
        ])

    orders = {int(row[0]): row for row in tables["orders"]}
    supply = {(int(row[0]), int(row[1])): row[3] for row in tables["partsupp"]}

    kept_customer = {int(row[0]) for row in customer_out}
    kept_supplier = {int(row[0]) for row in supplier_out}
    kept_part = {int(row[0]) for row in part_out}

    lineorder = []
    for row in tables["lineitem"]:
        orderkey = int(row[0])
        partkey = int(row[1])
        suppkey = int(row[2])
        order = orders.get(orderkey)
        if order is None:
            raise SystemExit(f"missing orders row for lineitem order {orderkey}")
        # 供应成本必须用映射前的原始 l_partkey 和 l_suppkey 查询 partsupp。
        cost = supply.get((partkey, suppkey))
        if cost is None:
            raise SystemExit(f"missing supply cost for part {partkey} supplier {suppkey}")
        custkey = remap(int(order[1]), targets["customer"])
        mapped_part = remap(partkey, targets["part"])
        mapped_supp = remap(suppkey, targets["supplier"])
        if custkey not in kept_customer or mapped_part not in kept_part or mapped_supp not in kept_supplier:
            raise SystemExit("mapped foreign key is not in the retained dimension prefix")
        lineorder.append([
            row[0],
            row[3],
            str(custkey),
            str(mapped_part),
            str(mapped_supp),
            date_key(order[4]),
            order[5],
            order[7],
            row[4],
            row[5],
            order[3],
            str(percent_points(row[6])),
            revenue(row[5], row[6]),
            cost,
            str(percent_points(row[7])),
            date_key(row[11]),
            row[14],
        ])

    if len(lineorder) != len(tables["lineitem"]):
        raise SystemExit("lineorder row count must equal input lineitem row count")

    manifest_text = "\n".join([
        f"scale_factor={scale}",
        f"customer_target={targets['customer']}",
        f"supplier_target={targets['supplier']}",
        f"part_target={targets['part']}",
        f"lineorder_rows={len(lineorder)}",
        f"customer_rows={len(customer_out)}",
        f"supplier_rows={len(supplier_out)}",
        f"part_rows={len(part_out)}",
        "fk_policy=prefix-extract-and-modulo-remap",
        "fk_attribute_note=取模映射会改变事实行与维度属性的对应关系，映射后的外键不能当成与原始外键属性一致",
    ]) + "\n"

    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".ssb-convert-", dir=dest.parent))
    try:
        write_rows(staging / "lineorder.tbl", lineorder)
        write_rows(staging / "customer.tbl", customer_out)
        write_rows(staging / "supplier.tbl", supplier_out)
        write_rows(staging / "part.tbl", part_out)
        write_rows(staging / "dates.tbl", date_rows())
        (staging / "manifest.txt").write_text(manifest_text, encoding="utf-8")
        dest.mkdir(parents=True, exist_ok=True)
        for name in ("lineorder.tbl", "customer.tbl", "supplier.tbl", "part.tbl", "dates.tbl", "manifest.txt"):
            os.replace(staging / name, dest / name)
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    shutil.rmtree(staging, ignore_errors=True)
    print(f"wrote SSB tables to {dest}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Convert tpchgen tbl output into SSB tables")
    parser.add_argument("--input", required=True, type=Path, help="directory of TPC-H tbl files")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="output directory; default $FERROLAP_BENCH_CACHE/ssb/generated",
    )
    parser.add_argument("--scale", type=float, default=None, help="scale factor; inferred from customer rows if omitted")
    args = parser.parse_args()
    output = args.output or (cache_root() / "ssb" / "generated")
    convert(args.input, output, args.scale)


if __name__ == "__main__":
    main()
