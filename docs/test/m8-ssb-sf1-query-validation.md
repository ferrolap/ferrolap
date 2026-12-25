# M8 SSB SF1 查询正确性验证

本记录只记录正确性，不表示 M8 通过，也不产出性能基线。

## 范围

- 分支 `m8-ssb-sf1-query-validation`，起点为 `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。
- 数据规模为 scale 1（SF1）。输入由 tpchgen-cli 4.0.0 生成的 TPC-H SF1 tbl，再用仓库内 `benchmarks/ssb/convert.py` 显式传入 `--scale 1` 转成 SSB。
- 转换口径：维表按前缀抽取；事实表外键按 `((key - 1) % target) + 1` 重映射；`lo_supplycost` 用原始 `l_partkey` 和 `l_suppkey` 查找。SF1 的 scale 不小于 1，因此 part 目标行数按 `200000 * floor(1 + log2(scale))` 计算，不套用 scale 小于 1 时 part 目标等于输入 part 行数的规则。
- 转换清单：`scale_factor=1.0`，`customer_target=30000`，`supplier_target=2000`，`part_target=200000`，`lineorder_rows=6001215`，`customer_rows=30000`，`supplier_rows=2000`，`part_rows=200000`，`fk_policy=prefix-extract-and-modulo-remap`。
- 输入 TPC-H SF1 行数：region 5，nation 25，supplier 10000，customer 150000，part 200000，partsupp 800000，orders 1500000，lineitem 6001215。
- 13 条 SSB 查询在运行时从固定 commit `ee73acc6131e6c6c752eb59e252404590be6ad77` 获取，并核对 sha256。查询文本和数据没有入库。
- 期望结果由本机已有的独立参考实现计算。金额按分存储为整数，避免浮点误差。Ferrolap 使用本分支从起点提交重新构建的 release 版 `ferrolapd`，经本地回环加载同一份转换结果后执行同样的 13 条查询。

加载行数与转换清单一致：lineorder 6001215，customer 30000，supplier 2000，part 200000，dates 2557。过滤行均为 0。

## 比对

比较口径按 `docs/test/benchmarks.md` v4.3 §2.2。逐行比较结果值和查询声明的排序。金额按十进制值精确比较，不放宽容差，不改写查询。

| 查询 | 参考行数 | Ferrolap 行数 | 非空 | 结果 |
| --- | --- | --- | --- | --- |
| Q1.1 | 1 | 1 | 是 | 一致 |
| Q1.2 | 1 | 1 | 是 | 一致 |
| Q1.3 | 1 | 1 | 是 | 一致 |
| Q2.1 | 280 | 280 | 是 | 一致。行集合相同，且都按 `p_brand` 升序。同一 `p_brand` 内的 `d_year` 顺序不同，查询只写了 `ORDER BY p_brand`，没有规定同一品牌内的次序。 |
| Q2.2 | 56 | 56 | 是 | 一致 |
| Q2.3 | 7 | 7 | 是 | 一致 |
| Q3.1 | 150 | 150 | 是 | 一致 |
| Q3.2 | 600 | 600 | 是 | 一致 |
| Q3.3 | 24 | 24 | 是 | 一致 |
| Q3.4 | 3 | 3 | 是 | 一致 |
| Q4.1 | 35 | 35 | 是 | 一致 |
| Q4.2 | 100 | 100 | 是 | 一致 |
| Q4.3 | 231 | 231 | 是 | 一致 |

13 条查询在 SF1 上都有非空结果，并与独立参考实现一致。一行全 NULL 的情况没有出现。

Q1.1、Q1.2、Q1.3 的收入分别为 `4460312038.50`、`987140046.03`、`249550651.50`。

## 未做

没有跑 SF10、SSB SF10 或 ClickBench 全量。没有产出正式性能基线。没有改 CI，没有启用每日回归。没有推送，没有开 PR。本记录不表示 M8 通过。
