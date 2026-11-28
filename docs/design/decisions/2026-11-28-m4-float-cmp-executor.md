# 决策：FLOAT/DOUBLE 谓词比较采用 IEEE-754 数值序（门禁 A）

> **状态**：已决
> **日期**：2026-11-28（约 15:36 北京时间）
> **决策人**：架构师
> **来源**：架构师对 M4 文件级浮点裁剪的定案「问 1」。本文件按定案原文回写查询引擎侧条文。
> **写入位置**：查询引擎草案 v1.4.6 §3.6、§11.1 D18。
> **仍开放**：Q-T13 与 issue #18 剩余项。本片不加 `nan_count` / `has_nan`，不打开文件级浮点裁剪，不打开 S10，不定 MIN/MAX 聚合语义。

## 决定

FLOAT/DOUBLE 比较（WHERE / 谓词求值，含残余 `FilterExec`）采用与存储 r3.20 §8.6 相同的 IEEE-754 数值序，不是 Arrow totalOrder，也不是位型序。实现须在比较进入 Arrow totalOrder 之前拦截或包装，并保证残余 Filter、常量折叠、`IN` 走同一条路。

条文见查询引擎详细设计 §3.6。合入门禁：默认 DataFusion 的 `+NaN > +Inf`、`-NaN < -Inf`、同载荷 `NaN = NaN` 不得再出现在 WHERE 真值里。

## 本片不做

不去掉或绕过 `strip_floats`；不打开文件级浮点裁剪；不打开 S10；不加 `nan_count` / `has_nan`、新配置、升 `format_version`；不引入 `IS NAN` 语法或新的 `ScanPredicate` 变体，也不把 `isnan()` 写成产品承诺；不重开 Q10 写入/合并；不定 MIN/MAX 聚合语义。
