# 决策：PR #65 C1–C5（`BUCKET_SCHEME_V1` 与写入期统计）

> **状态**：已决
> **日期**：2026-11-27（裁定 15:39 北京时间 / 02:39 EST；C1 colocate 更正 15:40 北京时间 / 02:40 EST）
> **决策人**：架构师
> **来源**：架构师对 [PR #65](https://github.com/ferrolap/ferrolap/pull/65) 写入路径的 C1–C5 定案。C1 须在该实现 PR 合入前改完；C2–C5 维持当时实现即可合入。本文件只回写裁定，不改代码，不扩大范围。
> **写入位置**：存储 r3.16 §8.6（C2–C5）、§9.6 S8（C1）；元数据 r2.12 S13；查询 v1.4.5 QE-2。
> **仍开放**：Q-T13。架构师要求在 issue #18 第 2 项注明：统计精度与非法 UTF-8 上界已由本条（C4/C5）关闭；issue 本身保持开放。

## 背景

PR #65 实现 M4 写入路径，涉及分桶哈希编码与文件级统计的磁盘格式。这两类规则一旦合入并写出数据，事后更改会让已写入的 bucket 与统计无法对齐。架构师于 2026-11-27 就 C1–C5 作出冻结。C1 的 colocate 句随后于同日 15:40（北京时间）更正，本文以更正为准。

## 决策

### C1：选 1。采纳当前编码，冻结为 `BUCKET_SCHEME_V1`。

合入前（实现项，属于 PR #65，不在本文件完成）：(a) 把类型编码（`bucket.rs` 的 `value_bytes`）移入 `ferrolap-types`，与 `bucket_hash` 放一起，作为写入、查询裁剪、shuffle 唯一公共入口，`storage-columnar` 只调用它；(b) 加黄金向量测试，每种类型至少一组固定输入 → 固定 `bucket_id`，向量变化即视为破坏 V1。

冻结规则：

- TINYINT/SMALLINT/INT/BIGINT、DATE（Date32 天数）、DATETIME（`Timestamp(µs, None)` 微秒）：符号扩展为 i64 小端 8 字节；不带类型标签，同值不同宽度整数哈希相同。
- FLOAT/DOUBLE：转 f64 后按位小端 8 字节；`-0.0` 归 `+0.0`；所有 NaN 归规范位型 `0x7FF8000000000000`。（FLOAT/DOUBLE 不能做键列；此规则只保证 shuffle 等内部路径一致，分布列类型限制沿用 Q-T14 键列类型清单。）
- DECIMAL(p,s)：按列声明 scale 的未缩放整数，i128 小端 16 字节；不按值归一化 scale。
- BOOLEAN：1 字节，false=0x00、true=0x01。
- CHAR/VARCHAR/STRING：Arrow 存储值的 UTF-8 原始字节，不做 collation、不去尾空格。Q-T13 若改变 CHAR 尾空格规范，必须走新 scheme 版本，不得改 V1。
- VARBINARY：原始字节。
- NULL：`HashInput::Null` 哨兵。多列分布键按定义顺序送入，沿用主线 V1 的版本前缀和长度标签。`bucket_id = hash % bucket_num`（无符号），沿用主线。
- 跨类型语义：哈希定义在列的声明类型上。查询侧等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。
- colocate（以 15:40 更正为准）：colocate 要求双方分布列的类型族与编码一致：整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。

### C2：选 3。

浮点列只写 NDV、不写 min/max，作为 Q10 已知缺口记录。以后要加则新增 `StatValue` 变体，不在现有变体塞浮点位型；届时再定 NaN / `-0.0` / 比较规则。

（Q10 已于 2026-11-28 定案，并取代「只写 NDV、不写 min/max」以及「NaN / `-0.0` / 比较规则届时再定」。见 `docs/design/decisions/2026-11-28-q10-float-minmax.md` 与存储设计 r3.20 §8.6。C2「必须新增 `StatValue` 变体、不在现有变体里塞浮点位型」仍有效。）

### C3：选 1。

冻结为「Arrow 物理值 + `StatValue::Int64`」：DATE 为纪元天数（Date32），DATETIME 为 `Timestamp(Microsecond, None)` 微秒，无时区。读者按 `TableMeta` 逻辑类型解释，谓词常量先换同单位再比较。单位不得再改；Q-T13 若改变 DATETIME 语义须走新格式版本或新变体，不得重新解释已写入的 Int64。

### C4：选 1。

超长二进制（min 或 max > 64 字节）两端都不写。`StatValue::Bytes` 边界一律精确；`format_version = 1` 不加精度标记。冻结字符串精度推断：`StatValue::Utf8` 边界字节长度 ≥ 61 视为可能截断（不精确），< 61 视为精确（与 64 字节截断到码点边界一致，截断结果 61–64 字节，进位不改长度）。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推。以后若加显式精度标记，放在 `ColumnStats` 上作为新增字段。

### C5：选 1。

进位后不是合法 UTF-8 时 max 为 `None`（无上界），与 §8.6 全 0xFF 同向。不改成 Bytes，M4 不改进位规则（按码点进位会改变长度，可能破坏 C4 的 ≥61 规则）。代价是这类列不能做上界裁剪，接受。

## 范围说明

- 本文件只回写上述裁定，供设计文档引用。
- 不在本文件中改实现代码，也不关闭 Q-T13 或 issue #18 本身。
- C1 的 (a)(b) 是 PR #65 合入前的实现义务，由该 PR 完成。
