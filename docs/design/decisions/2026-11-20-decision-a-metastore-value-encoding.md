# 决策 A：MetaStore 值的线格式（紧凑 JSON + `format_version`）

> **状态**：已决（阶段 0 冻结）
> **日期**：2026-11-20（架构师在 PR #6 评审中于 2026-11-14 提出方向、2026-11-20 定稿）
> **决策人**：架构师
> **评审**：元数据工程师、存储工程师、代码评审工程师、协议与工程基础工程师（均在 PR #6 评审中核对过）
> **落地**：代码骨架 PR #6（`ferrolap-catalog` 的 `record.rs`、`ferrolap-storage-api` 的 `codec.rs`）；文档 PR #7（元数据 r2.6、存储 r3.13、MVP v5）
> **来源**：架构师对 PR #6 的评审记录（含对 `68c19fb` 的复核），以及元数据 r2.5 与存储 r3.12 在值编码上的分歧（元数据 MD5 / S19）

## 背景

元数据 r2.5 的 MD5 把 MetaStore 值定为「1 字节格式版本 + protobuf（prost）」，存储 r3.12 §3.6.2 写的是 `serde_json::to_vec` 紧凑格式，两份文档矛盾（S19 一直开放）。`Expect` 按字节比较，值的编码必须确定；同时，TableHead 的 `Expect` 使用 `get` 读到的原始字节，不重新编码。

## 决策

`TableHead`（存储定义）、`TxnRecord`（`x/txn/`）、`LabelRecord`（`x/lbl/`）以及元数据定义的其他值，一律使用 serde_json 紧凑编码（`serde_json::to_vec`），规则如下：

1. `format_version: u32` 是首字段，阶段 0 取 1。
2. 字段顺序固定（按结构体声明顺序），不用 `HashMap` 等无序容器，不用浮点数。
3. 没有可选字段：不用 `Option` / `null`，不用 `serde(default)` 和 `skip_serializing_if`。无值用零值：数字为 `0`，字符串为 `""`，列表为 `[]`。
4. 解码遇到未知的 `format_version`、缺少 `format_version`、未知键或重复键，一律明确报错，不猜测、不按旧格式解析。
5. `TxnRecord.ext` 在 JSON 中是 RFC 4648 §4 标准字母表、带填充的 base64 字符串（空为 `""`），解码只接受规范形式。
6. 测试要求：阶段 0 用黄金字节单测加往返单测；M1 前补 proptest 属性测试。
7. v1 格式在合入 main 时冻结。之后任何线格式变更（包括重命名键、改状态名或字符串值）必须升 `format_version` 并写明迁移。

范围之外：对象存储上的 Snapshot / Manifest 文件不受本决策的「无可选字段」约束，仍保留向前兼容的 `serde(default)`，但 `format_version` 必填，M1 的 `decode_snapshot` / `decode_manifest` 只接受 1，并各有一条 v2 被拒绝的测试（Manifest 单独定义 `MANIFEST_FORMAT_VERSION`）。数据接入层自有的 `l/*`、`c/stage/` 值沿用同一约定。

## 结果

- 废弃元数据 MD5 的 protobuf 方案，S19 关闭。
- `TableHead` 为四个字段 `{format_version, version, snapshot_path, data_epoch}`：三个状态字段加编码版本；`format_version` 只表示编码格式，不承载表状态。
- `TxnRecord` 的 v1 形状：状态 PREPARE / PREPARED / VISIBLE / ABORTED，带 `owner {node_id, incarnation}`，`committed` 为 `[{table, version}]`，时间键为 `start_ms` / `deadline_ms`（详见元数据 §3.6.2「v1 线格式」）。
- 阶段 0 没有存量数据，所以现在定稿不需要迁移；之后改动一律走 `format_version`。

## 相关文档

- 元数据 r2.6：`docs/design/metadata.md` §1.9、§3.6.2、§7.6（S19）
- 存储 r3.13：`docs/design/storage-layer.md` §3.6.2
- 数据接入：`docs/design/data-ingestion.md` §4.6
