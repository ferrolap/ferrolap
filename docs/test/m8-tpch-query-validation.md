# M8 TPC-H 查询小规模独立验证

本记录只记录正确性，不表示 M8 通过，也不产出性能基线。

## 范围

- 分支 `m8-tpch-query-validation`，起点为 `main` 的 `cf5295e1cdbfbc353b998a61d5285311b8c3013f`。
- 数据规模为 scale 0.5，由钉住的 tpchgen 4.0.0（crate sha256 与 `benchmarks/versions.toml` 一致）生成。复用的输入已用同一生成器重新生成并逐文件比对，8 张表完全相同。
- 建表语句用仓库内 `benchmarks/tpch/ddl/`，未改动。
- 22 条查询在运行时从固定 commit `3f837ad0db6f0a9e80bdff0864db5b6ad980ce1a` 获取，经 `benchmarks/fetch.sh` 核对 sha256。Ferrolap 一侧按原文执行，未改写；Q15 按原文依次执行建视图、查询、删视图三条语句。Q11 的比例按原文 `0.0001` 执行，未按规模调整，两侧一致。查询文本和数据没有入库。
- 期望结果由本机已有的独立参考实现计算，不依赖 Ferrolap 的任何代码，也没有使用官方答案。金额按分存储为整数，`l_discount`、`l_tax` 按百分之一存储为整数，日期按 ISO 文本存储。参考侧不使用浮点：平均值和除法都改写为整数分子、分母，再用精确有理数得出结果。
- Ferrolap 使用本分支从 `cf5295e` 构建的 `ferrolapd`，用 `--config` 启动，只监听本地回环。建表经 MySQL 协议执行，数据经 HTTP Stream Load 导入（去掉 tbl 行尾的 `|`，列分隔符用默认制表符）。验证结束后已停止服务。

加载行数与输入一致，过滤行均为 0：

| 表 | 行数 |
| --- | --- |
| region | 5 |
| nation | 25 |
| supplier | 5000 |
| customer | 75000 |
| part | 100000 |
| partsupp | 400000 |
| orders | 750000 |
| lineitem | 2999671 |

先在 scale 0.01 上试跑过，22 条结果与参考一致，但 Q17 在该规模上只返回一行 NULL（没有满足条件的行），不算非空。因此正式比对改用 scale 0.5，22 条都有非空结果。

## 参考侧改写

改写只针对方言和精确计算，不改变语义：

- 日期字面量 `date 'YYYY-MM-DD'` 改为同值的 ISO 文本；`date + interval` 预先算成结束日期：Q4 `1993-10-01`，Q5、Q6、Q20 `1995-01-01`，Q10 `1994-01-01`，Q12 `1995-01-01`，Q14 `1995-10-01`，Q15 `1996-04-01`。
- `extract(year from ...)` 改为取日期文本前 4 位再转整数（Q7、Q8、Q9）。
- `substring(c_phone from 1 for 2)` 改为等价的取前两个字符函数（Q22）。
- `LIKE` 打开大小写敏感，与标准 SQL 一致（Q2、Q9、Q13、Q14、Q16、Q20）。
- 金额表达式按整数缩放：`l_extendedprice * (1 - l_discount)` 改为 `分 × (100 - 折扣百分数)`，结果按 4 位小数还原；Q1 的 `* (1 + l_tax)` 按 6 位小数还原；Q6 `l_discount between 0.05 and 0.07` 改为百分数 5 到 7；Q9 的 `ps_supplycost * l_quantity` 同样放到 4 位小数后相减。
- Q11：`sum(...) > sum(...) * 0.0001` 改为 `sum(...) × 10000 > sum(...)`。
- Q13：派生表列名列表 `c_orders (c_custkey, c_count)` 改为在子查询内给 `count(o_orderkey)` 起别名 `c_count`。
- Q15：视图改为同定义的 CTE。
- Q17：`l_quantity < 0.2 * avg(l_quantity)` 改为 `5 × l_quantity × count < sum`（同一 `p_partkey` 的相关子查询，count 至少为 1）；`sum(l_extendedprice) / 7.0` 用精确有理数计算。
- Q20：`ps_availqty > 0.5 * sum(l_quantity)` 改为 `2 × ps_availqty > sum`，仍为相关子查询，没有匹配行时 sum 为 NULL，条件不成立，与原文一致。
- Q22：`c_acctbal > avg(c_acctbal)` 改为 `c_acctbal × count > sum`；`c_acctbal > 0.00` 改为分大于 0。
- Q1 的三个平均值、Q8 和 Q14 的比值都由 SQL 返回整数分子和分母，再算出精确有理数。

## 比较口径

按 `docs/test/benchmarks.md` §2.2：

- 字符串、日期、整数精确相等；NULL 只与 NULL 相等。
- 非 `avg` 的 DECIMAL 列：把参考的精确值按 Ferrolap 返回列的实际 scale 四舍五入，再与 Ferrolap 字面量精确相等。
- DOUBLE 列：相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6（取宽者）。本次涉及 Q1 `avg_qty`、Q14 `promo_revenue`、Q17 `avg_yearly`。
- `avg` 类 DECIMAL 列（Q1 `avg_price`、`avg_disc`，scale 6）不套用四舍五入量化。本次按 Ferrolap 向零截断到返回 scale 后精确相等来判断。
- 逐行比较顺序。22 条都逐行一致，没有用到并列行顺序的放宽。

## 比对

| 查询 | 参考行数 | Ferrolap 行数 | 结果 |
| --- | --- | --- | --- |
| Q1 | 4 | 4 | 一致。`avg_price`、`avg_disc` 有 5 个值的第 7 位小数 ≥ 5，Ferrolap 向零截断，与截断后的参考精确相等；按 §2.2，`avg` 列不套用四舍五入量化 |
| Q2 | 100 | 100 | 一致 |
| Q3 | 10 | 10 | 一致 |
| Q4 | 5 | 5 | 一致 |
| Q5 | 5 | 5 | 一致 |
| Q6 | 1 | 1 | 一致 |
| Q7 | 4 | 4 | 一致 |
| Q8 | 2 | 2 | **不一致**，见下文 |
| Q9 | 175 | 175 | 一致 |
| Q10 | 20 | 20 | 一致 |
| Q11 | 3756 | 3756 | 一致 |
| Q12 | 2 | 2 | 一致 |
| Q13 | 41 | 41 | 一致 |
| Q14 | 1 | 1 | 一致（DOUBLE） |
| Q15 | 1 | 1 | 一致 |
| Q16 | 11527 | 11527 | 一致 |
| Q17 | 1 | 1 | 一致（DOUBLE） |
| Q18 | 29 | 29 | 一致 |
| Q19 | 1 | 1 | 一致 |
| Q20 | 86 | 86 | 一致 |
| Q21 | 100 | 100 | 一致 |
| Q22 | 7 | 7 | 一致 |

22 条在 scale 0.5 上都有非空结果。按现行口径，21 条一致，Q8 不一致。

### Q8 差异

`o_year` 两行一致。`mkt_share` 为 DECIMAL，scale 8。两行都是第 9 位小数 ≥ 5，Ferrolap 的除法向零截断，结果比四舍五入少 1 个末位单位：

| o_year | 参考精确值（前若干位） | 四舍五入到 8 位 | Ferrolap |
| --- | --- | --- | --- |
| 1995 | 0.029409847826… | 0.02940985 | 0.02940984 |
| 1996 | 0.046707336422… | 0.04670734 | 0.04670733 |

两行都与参考向零截断到 8 位后的值精确相等，分子、分母和行集合一致，差异只在除法的舍入方式。scale 0.01 上 Q8 的下一位小于 5，所以当时没有暴露。按 `docs/test/benchmarks.md` §2.2，这属于“下一位 ≥ 5、向零截断与四舍五入不同”的情况，需要另就引擎的舍入语义裁定，本记录不放宽容差，也不记为一致。

## 许可证检查

`scripts/check-license.sh` 通过。

## 未做

没有跑 SF1 及以上规模、SSB 或 ClickBench 全量。没有产出性能基线。没有改 CI，没有启用每日回归。没有推送，没有开 PR。
