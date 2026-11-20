# 决策 A：MetaStore 值的线格式（紧凑 JSON + `format_version`）

> **状态**：已决；v1 线格式随 PR #6 合入 main 时冻结
> **日期**：2026-11-20
> **决策人**：架构师
> **审批**：由架构师于 2026-11-20 在总体设计职责范围内定案；未提交 Wei 审批。
> **评审**：见 PR #6、PR #7 评审。代码评审核对了实现与规则的一致性，未对决策本身表态。
> **落地**：代码骨架 PR #6（`ferrolap-catalog` 的 `record.rs`、`ferrolap-storage-api` 的 `codec.rs`）；文档 PR #7（元数据 r2.6、存储 r3.13、MVP v5）
> **来源**：PR #6 评审中，元数据 r2.5 与存储 r3.12 在值编码上的分歧（元数据 MD5 / S19），由架构师定案

> **修订（2026-11-20）**：按架构师决定同步配套设计的现行版本。

## 背景

元数据 r2.5 的 MD5 把 MetaStore 值定为「1 字节格式版本 + protobuf（prost）」，存储 r3.12 §3.6.2 写的是 `serde_json::to_vec` 紧凑格式，两份文档矛盾（S19 一直开放）。`Expect` 按字节比较，所以值的编码必须确定。

## 决策

`TableHead`（存储定义）、`TxnRecord`（`x/txn/`）、`LabelRecord`（`x/lbl/`）以及元数据定义的其他值，一律使用 serde_json 紧凑编码（`serde_json::to_vec`），规则如下：

1. `format_version: u32` 是首字段，阶段 0 取 1。它只表示编码版本，不改变表状态：`TableHead` 的三个状态字段仍是 `{version, snapshot_path, data_epoch}`。
2. 字段顺序固定（按结构体声明顺序），不用 `HashMap` 等无序容器，不用浮点数。
3. 没有可选字段：不用 `Option` / `null`，不用 `serde(default)` 和 `skip_serializing_if`。无值用零值：数字为 `0`，字符串为 `""`，列表为 `[]`。
4. 解码遇到未知的 `format_version`、缺少 `format_version`、重复键，一律明确报错，不猜测、不按旧格式解析。实现同时用 `deny_unknown_fields`，未知键同样报错（属于本决策）。
5. `TxnRecord.ext` 在 JSON 中是 RFC 4648 §4 标准字母表、带填充的 base64 字符串（空为 `""`），解码只接受规范形式。
6. `Expect` 比较 `MetaStore::get` 读到的原始字节，表头也一样（Committer 第 3 步的 `get`），不重新编码；确定性编码只是兜底。
7. 测试要求：阶段 0 用黄金字节单测加往返单测。
8. v1 格式在合入 main 时冻结。之后任何线格式变更（包括重命名键、改状态名或字符串值）必须升 `format_version` 并写明迁移。

范围之外：对象存储上的 Snapshot / Manifest 文件不受本决策的「无可选字段」约束，仍保留向前兼容的 `serde(default)`，但 `format_version` 必填，M1 的 `decode_snapshot` / `decode_manifest` 只接受 1，并各有一条 v2 被拒绝的测试（Manifest 单独定义 `MANIFEST_FORMAT_VERSION`）。数据接入层自有的 `l/*`、`c/stage/` 值建议沿用同一约定（由接入层决定）。

## 理由

本决策比较了两个方案：**方案 A** 是紧凑 JSON，`format_version` 作为 JSON 对象的首字段（存储 §3.6.2 的原方向，本决策采用）；**方案 B** 是元数据 r2.5 MD5 原有的「1 字节格式版本 + protobuf（prost）」。

- redb 中的值没有对象头，不能像对象存储文件那样按扩展名分派，所以版本必须写在值里面。
- 如果采用方案 B（protobuf），同样需要一层带版本的信封（那 1 字节前缀）；既然信封省不掉，就直接用 JSON 首字段 `format_version`，与存储 §3.6.2 原有方向一致。
- 选 JSON 而不是 protobuf 的原因：可读、便于排查和测试比对；与对象存储上 Snapshot / Manifest 的 JSON 是同一种编码，不引入第二套；`Expect` 按 `get` 读到的原始字节比较，所以需要规范、字段顺序固定的编码，serde 结构体按声明顺序输出即可满足；不需要 protobuf 的代码生成依赖。
- Snapshot / Manifest 文件本身已经带 `format_version`，不需要另加外层。
- `format_version` 只是编码版本，加上它不改变表头的三个状态字段，也不改变冲突检测语义。

## 结果

- 废弃元数据 MD5 的 protobuf 方案，S19 关闭。
- `TableHead` 为四个字段 `{format_version, version, snapshot_path, data_epoch}`：三个状态字段加编码版本；`format_version` 只表示编码格式，不承载表状态。
- `TxnRecord` 的 v1 形状：状态 PREPARE / PREPARED / VISIBLE / ABORTED，带 `owner {node_id, incarnation}`，`committed` 为 `[{table, version}]`，时间键为 `start_ms` / `deadline_ms`，`ext` 为 base64（详见元数据 §3.6.2「v1 线格式」）。
- `TxnKind` 在 v1 中保留 `Upsert` / `Delete` / `RowCompaction`（阶段 1 启用，阶段 0 不生成）。v1 解码拒绝未知的枚举值，所以现在保留，避免阶段 1 为了加枚举值而升到 v2。
- `CommittedVersion { table, version, snapshot_path }` 定义在 `ferrolap-catalog`（`txn.rs`），`impl From<&CommitResult> for CommittedVersion` 在 `ferrolap-storage-api`（`commit.rs`），`Version` 在 `ferrolap-common`，避免 catalog 与 storage-api 之间出现依赖环。
- 阶段 0 没有存量数据，所以现在定稿不需要迁移；之后改动一律走 `format_version`。

## 评审建议（不属于本决策）

- 代码评审建议在 M1 前补 proptest 属性测试，覆盖 encode → decode → encode 字节不变。

## 相关文档

- 元数据（r2.6 起，现行 r2.8）：`docs/design/metadata.md` §1.9、§3.6.2、§7.6（S19）
- 存储（r3.13 起，现行 r3.15）：`docs/design/storage-layer.md` §3.6.2
- 数据接入：`docs/design/data-ingestion.md` §4.6
