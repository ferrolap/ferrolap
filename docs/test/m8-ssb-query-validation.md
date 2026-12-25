# M8 SSB 查询小规模独立验证

本记录只记录正确性，不表示 M8 通过，也不产出性能基线。

## 范围

- 分支 `m8-ssb-query-validation`，起点为 `main` 的 `c9c5cd0f01d46e59669e593bae377c64096b5e1d`。
- 数据规模为 scale 0.5。输入由 tpchgen 4.0.0 生成，再用 `benchmarks/ssb/convert.py` 转成 SSB。
- 转换口径：维表按前缀抽取；事实表外键按 `((key - 1) % target) + 1` 重映射；scale 小于 1 时，part 目标行数等于输入的 part 行数；`lo_supplycost` 用原始 `l_partkey` 和 `l_suppkey` 查找。
- 转换清单：`scale_factor=0.5`，`customer_target=15000`，`supplier_target=1000`，`part_target=100000`，`lineorder_rows=2999671`，`customer_rows=15000`，`supplier_rows=1000`，`part_rows=100000`，`fk_policy=prefix-extract-and-modulo-remap`。
- 13 条 SSB 查询在运行时从固定 commit `ee73acc6131e6c6c752eb59e252404590be6ad77` 获取，并核对 sha256。查询文本和数据没有入库。
- 期望结果由本机已有的独立参考实现计算。金额按分存储为整数，避免浮点误差。Ferrolap 使用本分支构建的 `ferrolapd`，经本地回环加载同一份转换结果后执行同样的 13 条查询。

加载行数与转换清单一致：lineorder 2999671，customer 15000，supplier 1000，part 100000，dates 2557。过滤行均为 0。

## 比对

逐行比较结果值和查询声明的排序。金额按十进制值比较。

| 查询 | 参考行数 | Ferrolap 行数 | 结果 |
| --- | --- | --- | --- |
| Q1.1 | 1 | 1 | 一致 |
| Q1.2 | 1 | 1 | 一致 |
| Q1.3 | 1 | 1 | 一致 |
| Q2.1 | 280 | 280 | 一致。行集合相同，且都按 `p_brand` 升序。同一 `p_brand` 内的 `d_year` 顺序不同，查询只写了 `ORDER BY p_brand`，没有规定同一品牌内的次序。 |
| Q2.2 | 56 | 56 | 一致 |
| Q2.3 | 7 | 7 | 一致 |
| Q3.1 | 150 | 150 | 一致 |
| Q3.2 | 594 | 594 | 一致 |
| Q3.3 | 19 | 19 | 一致 |
| Q3.4 | 1 | 1 | 一致 |
| Q4.1 | 35 | 35 | 一致 |
| Q4.2 | 100 | 100 | 一致 |
| Q4.3 | 161 | 161 | 一致 |

13 条查询在 scale 0.5 上都有非空结果，并与独立参考实现一致。

Q1.1、Q1.2、Q1.3 的收入分别为 `2149240942.59`、`469914308.58`、`116295400.57`。

## 未做

没有跑 SF10、SSB SF10 或 ClickBench 全量。没有产出正式性能基线。没有改 CI，没有启用每日回归。没有推送，没有开 PR。
