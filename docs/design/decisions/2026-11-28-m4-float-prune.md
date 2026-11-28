# 决策：打开文件级浮点 min/max 裁剪（门禁 B+C）

> **状态**：已决
> **日期**：2026-11-28
> **决策人**：架构师
> **来源**：架构师对 M4 文件级浮点裁剪的定案（门禁 B 接线、门禁 C 结果等价矩阵）。本文件按定案回写存储与查询引擎条文。
> **写入位置**：存储 r3.21 §8.6、§11.1 Q10；查询引擎草案 v1.4.7 §3.6、§11.1 D18。
> **仍开放**：Q-T13 与 issue #18 剩余项。本片不加 `nan_count` / `has_nan`，不打开 S10，不重开 Q10 写入/合并，不定 MIN/MAX 聚合语义。

## 决定

在门禁 A 已将执行器 FLOAT/DOUBLE 谓词比较对齐到与存储 §8.6 相同的 IEEE-754 数值序之后，打开文件级浮点 min/max 裁剪。

- `compare_values` 增加 `F64` 臂，使用与写入/合并相同的 `partial_cmp` 数值序；任一侧出现 NaN 则不可比。
- 查询侧 `constant_for` 对 FLOAT/DOUBLE 列按执行器路径把常量提升为 `StatValue::F64`（FLOAT 先 `f64::from(f32)`）；不能转换的（含 NaN 常量、DECIMAL、字符串）返回 `None`，不裁。
- 无 `has_nan`：`col = c`（`c` 为有限或 ±Inf）和范围在数值序下与区间不相交时可裁；`col = NaN`、`<>` / `NOT (=)` / 否定 `IN`、`isnan` / `NOT isnan` 必须保守不裁（整列全 NULL 已由 null_count 裁掉的除外）。`IN` 非否定按各个 `=` 的析取。有有限或 ±Inf 边界的文件仍可能含 NaN 行；`min=max=None` 且 `null_count < num_rows` 不得推断为全 NaN。异型 `StatValue` 不可比则不裁。
- 同一批查询在关闭与打开文件级浮点裁剪下结果必须完全一致（行内容，不只行数）。通过之后去掉生产路径上的 `strip_floats` 硬条件。下推种类仍为 `Inexact`；有残余过滤时不把 `LIMIT` 传给扫描。

条文见存储详细设计 r3.21 §8.6。

## 本片不做

不做 S10；不加 `nan_count` / `has_nan`、新配置、升 `format_version`；不引入 `IS NAN` 语法或新的 `ScanPredicate` 变体，也不把 `isnan()` 写成产品承诺；不重开 Q10 写入/合并；不把浮点做成键列。
