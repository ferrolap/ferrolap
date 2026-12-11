# 决策：Stream Load `format=json` 的七项用户可见行为

> **状态**：已决
> **日期**：2026-12-07
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：议题 [#144](https://github.com/ferrolap/ferrolap/issues/144)。依据 `main` `769ddac` 上的 `docs/design/data-ingestion.md` r6.5；`decisions/` 与 `reviews/` 里没有 JSON 的补充裁定。
> **写入位置**：数据导入设计 r6.6 §2 架构图、对照表（依赖表）、§5.2、§5.7、§7.1、§7.2、§7.4、§8.1、§8.2、§15、§16.1。
> **已定、不重开**：三种输入（单对象、`strip_outer_array` 数组、`read_json_by_line` NDJSON）；键名等于列名且大小写不敏感；与查询共用 cast；过滤率公式；`jsonpaths` / `json_root` 延后。
> **已定补充**：对象 / 数组写入 JSON 列的深度上限 N = 127；对象 / 数组写入任一列失败一律过滤。文末条目均为【已定·架构师，#144】。

## 决定

### 1. JSON 值写入各列

采用 a：标量先变成与 CSV 相同的文本，再走现有 cast。

- 数字保留请求体里的原始字面量，不经过 `f64` 往返，DECIMAL / BIGINT 不丢精度。做法是用 `serde_json::value::RawValue` 取原文。这要求在 `ferrolap-load` 的 `serde_json` 上打开 **`raw_value`**；**不开 `arbitrary_precision`**（它会改变整个工作区里 `Number` 的表示）；不开 `preserve_order`。
- 字符串取反转义后的内容；内容恰为 `\N` 的字符串不是 NULL（与 CSV 被引号包住的字段一致）。
- `true` / `false` 变成文本 `true` / `false`；JSON `null` 是 SQL NULL。
- 对象和数组压缩成 JSON 文本：去掉字符串之外的空白，键序、重复键、转义、数字字面量不变，不经过 `serde_json::Value`。写入 JSON 列时先做深度检查再走共用解析器（深度超过 N，或对象 / 数组经共用解析器的其他失败，则过滤该行）；写入其他类型的列时走 cast。
- **对象或数组写入任一列，只要失败就过滤该行，不受 `strict_mode` 影响，也不写 NULL。** 写入非 JSON 列：转换失败即过滤（VARCHAR / VARBINARY 能成功，超长仍过滤）。写入 JSON 列：对象 / 数组深度超过 N，或对象 / 数组经共用解析器的其他失败，一律过滤。标量的转换失败仍按 §8.2 原有规则。
- JSON 解码用 serde_json，**不使用 arrow-json，也不新增 arrow-json 的直接依赖**。§7.2 原先的“arrow-json”表述改掉。
- **对象 / 数组写入 JSON 列的深度上限 N = 127【已定·架构师，#144】**。N 是固定常量，不新增配置项。深度定义：该值最外层的对象或数组为 1，每向内一层加 1。在走共用 cast / JSON 解析器之前，导入层只对实际将写入 JSON 类型列的对象 / 数组值做深度检查；检查必须迭代，不得按输入深度递归。深度大于 N 时过滤该行，计入过滤率，与 `strict_mode` 无关，绝不写成 NULL。非 JSON 列上的对象 / 数组仍按转换失败规则处理，不做这项深度检查；被忽略的多余键、以及 `columns` 未列出因而不读的列，其值不做深度检查，不影响该行。取 N = 127 是为了与现行共用解析器对齐：`ferrolap-load` 写入 JSON 列时用 `serde_json::from_str::<serde_json::Value>`（`convert.rs`）。钉版 serde_json 1.0.154 的 `remaining_depth` 初值为 128，每进入一层对象或数组（含最外层）减 1，减到 0 即失败，因此按上述定义最多接受 127 层。对象 / 数组经共用解析器的任何其他失败同样过滤该行。扫描元素边界、读取 `RawValue`、压缩 JSON 文本、以及上述深度检查，均不得按输入深度递归，须用迭代或显式栈。

### 2. 畸形数据

- NDJSON：坏行、非对象行、超过 1 MiB 的行是过滤行。空行和只含空白的行（含正文末尾的换行，以及超过 1 MiB 的纯空白行）跳过，不计入总行数；超长纯空白行必须流式跳过，不得整行缓冲。
- 数组模式：元素合法但不是对象，是过滤行。
- 单对象请求体或外层数组的语法错误使事务失败（一律，不论能否定位到某一元素）。包括：元素不是合法 JSON、外层不是数组、数组未闭合、`]` 或单对象之后还有非空白内容。空体见第 6 条与 §7.2.5。
- 在 §8.1 增加“JSON 记录级”和“JSON 整体语法”两类。过滤行与 `strict_mode` 无关。

### 3. 键

采用 a：缺键为 NULL（NOT NULL 列因此过滤该行）；多余键忽略；大小写折叠后撞车的两个键过滤该行（完全相同的重复键同样算）。当前列元数据没有列默认值，CSV 没有列出的列也取 NULL，二者一致；日后加入列默认值时，缺键与 CSV 未列出的列同时改用，不另立规则。

### 4. `columns`

采用 a：只接受列名，作为要装入的列的子集，与 CSV 共用同一套名字解析。

- 没有列出的列取 NULL，即使 JSON 里有对应的键也不读；与 CSV 没有列出的列同样处理。
- 名字不存在（`ColumnNotFound`）或重复（`InvalidArgument`）在解析 header 时拒绝，不占 label。
- 含 `=` 的表达式对 JSON 同样返回 `Unsupported`，阶段 1 才做。

### 5. `strip_outer_array` 与 `read_json_by_line` 同时为 true

在解析 header 时拒绝（`InvalidArgument`，与其他非法 header 同类），先于占 label。不规定哪个优先。

### 6. 空请求体

采用 a：空请求体或只含空白的请求体，三种模式下都是 0 行成功。行为与 CSV 空请求体完全一致：照常开启事务并提交，提交产生一个没有数据文件的新表版本；`NumberTotalRows = 0`，`Status = Success`。`[]` 同样是 0 行成功。

### 7. 单条记录字节上限

采用 a：沿用 CSV 的 1 MiB（1,048,576 字节，恰为该值可通过），不新增配置项。

- 计法按输入形态分开：单对象请求体和数组元素从第一个非空白字节算到该记录结束，不含前后空白和记录之间的逗号；NDJSON 按物理行的原始字节计，不含行结束符 `\n` 以及紧挨在它前面的那个 `\r`（与第 7.2.1 条把行尾 `\r` 当作空白一致，无条件排除），不裁掉行内其余空白。这与 CSV 不同：CSV 默认行分隔符是 `\n`，行尾的 `\r` 会计入物理行。
- NDJSON 超长行是过滤行，并跳到下一个 `\n`，不缓存其余部分；但只含空白的超长行仍按空行跳过、不计数，必须流式跳过、不得整行缓冲。
- 单对象请求体超限，或数组元素超限，使事务失败，超限的当下就失败。
- **外层数组必须流式拆分元素，不得把整个请求体读进内存**：请求体上限是 10GB，导入层自己做跨 chunk 的元素边界扫描（字符串与转义状态、括号深度、最外层逗号），内存只缓存一个未完成的元素（≤ 1 MiB）和当前批。serde_json 的流式反序列化只处理连续的多个顶层值，不能直接用于外层数组。
- 批的切分沿用 §7.1：8192 行或按字节切分，取先到者。

## 实现要点（给数据接入实现）

- `ferrolap-load/Cargo.toml`：`serde_json = { workspace = true, features = ["raw_value"] }`。不得依赖其他 crate 恰好把该 feature 带进依赖图。
- `options.rs`：`known_header` 增加 `strip_outer_array`、`read_json_by_line`；`format=json` 不再返回 `Unsupported`；两个开关同为 true，以及 CSV/JSON 专用 header 互斥（见下），都在 `parse_load_headers` 里以 `InvalidArgument` 拒绝，该函数在 `TxnManager::begin` 之前调用，因此不会占 label。`ColumnBinding` 目前按 CSV 字段下标建模，JSON 需要“被选中的列”集合；`bind_columns` 的名字解析与 `=` 检查可以复用。
- 单条记录上限：复用常量 `MAX_CSV_ROW_BYTES`（现为 `pub`，值 `1024 * 1024`）。建议改成中性名称（例如 `MAX_RECORD_BYTES`），旧名保留为别名，避免破坏现有引用；值不变。
- 解码器接在 `execute.rs` 的 `decode_and_write` 这条循环上，沿用同一处 10GB 累计字节检查和 `max_filter_ratio` 提前失败。
- 深度检查与遍历不得递归，见第 1 条。写入 JSON 列前用迭代方式检查深度，上限为常量 N = 127（不必也不应做成配置项）。实现 PR 须同时改用户指南 `docs/user-guide/stream-load.md`（专用 header 互斥改变了现行“按未知 header 忽略并写入 Warnings”的行为）。

## 本片不做

不做 `jsonpaths`、`json_root`；不做 `columns` 中的表达式；不新增配置项；不引入 arrow-json 直接依赖；不做 JSON 原生类型解码；不做 `FILES()` 的 JSON 实现（它落地时共用 §7.2 的规则）。

## 专用 header 互斥【已定·架构师，#144】

`format=json` 时，只要出现任一 CSV 专用 header（`column_separator`、`row_delimiter` / `line_delimiter`、`enclose`、`escape`、`skip_header` / `skip_lines`），解析 header 时即以 `InvalidArgument` 拒绝，不占 label。`format=csv`（省略 `format` 视同 `csv`）时，`strip_outer_array` 或 `read_json_by_line` 为 true 同样拒绝；为 false 则保持现行行为：按未知 header 忽略，并写入 `Warnings`（U2）。

对现行行为的唯一改变是：当前这两个 JSON 开关尚未识别，`format=csv`（含省略 `format`）时出现即按未知 header 忽略并写入 `Warnings`（`docs/user-guide/stream-load.md`）；为 true 时改为在解析 header 时拒绝。实现本条的 PR 须同时改用户指南。

## 对象 / 数组失败与 JSON 列深度【已定·架构师，#144】

§8.2 的“一律过滤、不写 NULL、不受 `strict_mode` 影响”覆盖对象 / 数组写入**任一列**的失败：写入非 JSON 列时的转换失败，以及写入 JSON 列时深度超过 N（N = 127），或对象 / 数组经共用解析器的任何其他失败。标量的转换失败仍按 §8.2 原有规则（默认 `strict_mode=false` 且列可空时写 NULL）。

JSON 字符串写入 JSON 列：按第 1 条，字符串取反转义后的内容，因此 `"abc"`（内容 `abc`）写入 JSON 列属转换失败，要装入 JSON 字符串需要写成 `"\"abc\""`；JSON `null` 只会得到 SQL NULL。这是“与 CSV 同一文本”的直接结果，已写入 §7.2.2。字符串的转换失败仍按标量规则，不在上一段的“一律过滤”范围内。
