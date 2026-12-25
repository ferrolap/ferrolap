# M8 TPC-H SF1 查询正确性验证

本记录只记录正确性验证，不表示 M8 通过，也不产出性能基线。

## 结论

按 `docs/test/benchmarks.md` v4.3 §2.2，在 TPC-H 派生 scale 1（SF1）上重新执行全部 22 条查询，与本机独立精确参考比对后，22 条全部一致。22 条在 SF1 上都有非空结果（不是“返回一行且值为 NULL”）。没有放宽任何容差，没有改写查询。

此前在 scale 0.01 试跑时 Q17 只返回一行 NULL；本次 SF1 上 Q17 返回 1 行非空 DOUBLE 结果，与参考一致。

## 范围

- 分支 `m8-tpch-sf1-query-validation`，起点是 `git fetch origin main` 之后的 `origin/main`，即 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。该起点已包含 #169、#170 对 `benchmarks.md` v4.3 §2.2 的回写。未基于本地未推送的 `m8-tpch-decimal-division-revalidation` 或 `m8-release-notes-csv-quote`。
- 数据规模为 scale 1。用钉住的 tpchgen-cli 4.0.0（与 `benchmarks/versions.toml` 一致；对应 crates.io 包 sha256 `cf0b5bb15ddb4da3948f451c8c8b259b3ca00acfd805770f615f5fa31280e9a1`）生成 8 张表。行数见下表。
- 建表语句用仓库内 `benchmarks/tpch/ddl/`，未改动。
- 22 条查询在运行时按 `benchmarks/versions.toml` 固定的 commit `3f837ad0db6f0a9e80bdff0864db5b6ad980ce1a` 使用已缓存文本，并重新核对 sha256，全部与 versions.toml 一致。Ferrolap 一侧按原文执行，未改写；Q15 按三条语句执行：建视图、查询、删视图。Q11 两侧用同一字面量口径：查询侧按原文中的 `0.0001`，参考侧用等价的整数形式 `* 10000`（与 scale 0.5 验证相同）。查询文本和数据没有入库。
- 期望结果由本机已有的独立参考实现计算：金额按分存储为整数，`l_discount`、`l_tax` 按百分之一存储为整数，日期按 ISO 文本存储。参考侧不使用浮点：平均值和除法都改写为整数分子、分母，再用精确有理数得出结果。
- Ferrolap 使用从本起点提交重新构建的 release 版 `ferrolapd`，用 `--config` 启动，使用新的空数据目录，只监听本地回环的未占用端口。本次重新导入 SF1 数据并重新执行全部 22 条，没有复用 scale 0.5 的 Ferrolap 结果。验证结束后已停止服务。

加载行数与输入一致，过滤行均为 0：

| 表 | 输入行数 | 加载行数 | 过滤行数 |
| --- | ---: | ---: | ---: |
| region | 5 | 5 | 0 |
| nation | 25 | 25 | 0 |
| supplier | 10000 | 10000 | 0 |
| customer | 150000 | 150000 | 0 |
| part | 200000 | 200000 | 0 |
| partsupp | 800000 | 800000 | 0 |
| orders | 1500000 | 1500000 | 0 |
| lineitem | 6001215 | 6001215 | 0 |

## 比较口径

按起点上 `docs/test/benchmarks.md` v4.3 §2.2：

- 字符串、日期、整数精确相等；NULL 只与 NULL 相等。
- 非 `avg` 的 DECIMAL 除法，包括 Q8 的 `mkt_share`：先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等。不放宽容差，也不对 Ferrolap 一侧再量化。
- 结果为 DECIMAL 的 `avg`：同样先向零截断到实际 scale，再精确相等。本次涉及 Q1 的 `avg_price`、`avg_disc`（scale 6）。
- 不是 DECIMAL 除法、也不是 DECIMAL `avg` 的 DECIMAL 列：先把参考按实际 scale 四舍五入（round half-up），再精确相等。
- 结果为 DOUBLE 的 `avg` 及其他 DOUBLE 列：相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6（取宽者）。本次涉及 Q1 `avg_qty`、Q14 `promo_revenue`、Q17 `avg_yearly`。
- 逐行比较顺序。22 条都逐行一致，没有用到并列行顺序的放宽。

## Q8

`mkt_share` 为 DECIMAL，scale 8。SF1 上两行的第 9 位小数都 < 5，因此向零截断与四舍五入到 8 位的结果相同，并与 Ferrolap 返回值精确相等：

| o_year | 参考精确值（前若干位） | 向零截断到 8 位 | 四舍五入到 8 位 | Ferrolap |
| --- | --- | --- | --- | --- |
| 1995 | 0.034435890406… | 0.03443589 | 0.03443589 | 0.03443589 |
| 1996 | 0.041485521293… | 0.04148552 | 0.04148552 | 0.04148552 |

精确有理数分别为 `1090412877/31665011827` 与 `6431265091/155024328741`。分子、分母、行集合和 `o_year` 顺序与参考一致。

## 逐条结果

| 查询 | 参考行数 | Ferrolap 行数 | 非空结果 | 结果 |
| --- | ---: | ---: | --- | --- |
| Q1 | 4 | 4 | 是 | 一致。`avg_qty` 为 DOUBLE，按 DOUBLE 容差比较；`avg_price`、`avg_disc` 为 DECIMAL，有单元格第 7 位小数 ≥ 5，按向零截断后与参考精确相等 |
| Q2 | 100 | 100 | 是 | 一致 |
| Q3 | 10 | 10 | 是 | 一致 |
| Q4 | 5 | 5 | 是 | 一致 |
| Q5 | 5 | 5 | 是 | 一致 |
| Q6 | 1 | 1 | 是 | 一致 |
| Q7 | 4 | 4 | 是 | 一致 |
| Q8 | 2 | 2 | 是 | 一致。`mkt_share` 为非 `avg` 的 DECIMAL 除法，按向零截断到 scale 8 后精确相等 |
| Q9 | 175 | 175 | 是 | 一致 |
| Q10 | 20 | 20 | 是 | 一致 |
| Q11 | 1048 | 1048 | 是 | 一致 |
| Q12 | 2 | 2 | 是 | 一致 |
| Q13 | 42 | 42 | 是 | 一致 |
| Q14 | 1 | 1 | 是 | 一致（DOUBLE） |
| Q15 | 1 | 1 | 是 | 一致 |
| Q16 | 18314 | 18314 | 是 | 一致 |
| Q17 | 1 | 1 | 是 | 一致（DOUBLE，非空；不同于 scale 0.01 试跑时的一行 NULL） |
| Q18 | 57 | 57 | 是 | 一致 |
| Q19 | 1 | 1 | 是 | 一致 |
| Q20 | 186 | 186 | 是 | 一致 |
| Q21 | 100 | 100 | 是 | 一致 |
| Q22 | 7 | 7 | 是 | 一致 |

22 条在 SF1 上都有非空结果，全部一致。没有“返回了行但值为 NULL”的情况。

## 许可证检查

`scripts/check-license.sh` 通过。

## 未做

没有跑 SF10 及以上规模、SSB 或 ClickBench。没有产出性能基线，没有记录任何耗时作为性能结论。没有改 CI，没有启用每日回归。没有改动已有的 TPC-H、SSB、ClickBench 验证记录（含 `docs/test/m8-tpch-query-validation.md`）。没有放宽任何容差。没有推送，没有开 PR。
