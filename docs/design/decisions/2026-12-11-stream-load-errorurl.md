# 决策：Stream Load ErrorURL（错误行明细下载）

> **状态**：已决（架构师裁定）；2026-12-11 按 PR #154 评审与第二轮评审修改
> **日期**：2026-12-11
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：议题 [#143](https://github.com/ferrolap/ferrolap/issues/143)，起因是 #137 评审记录的 M6 缺口。依据 `main` `f36fb6b` 上的 `docs/design/data-ingestion.md` r6.6 §4.6.3、§5.3、§8.4、§8.5，总体方案 §7.2 / §7.3，存储设计 §5.1 / §5.7，以及现行实现。
> **写入位置**：数据导入设计 r6.9 §4.6.3、§5.3、§5.4、§7.1、§7.2.6、§8.1、§8.4、§8.5、§15、§16.1；存储设计 §0、§5.1、§5.7；用户指南 `docs/user-guide/http-interfaces.md`。
> **已定、不重开**：最小版 ErrorURL，每个导入只保存前 N 条错误行，超出部分只计数不保存（项目经理 2026-11-13 决定）。
> 下文各条均为【已定·架构师，#143】。

## 决定

### 1. 存放位置、写入节点与文件格式

- 明细写入表存储所用的同一个对象存储，路径 `<存储根>/load_error_log/<txn_id>.log`，由执行这次导入的节点写一次，create-only。写入时机见第 5 节。存储设计 §5.1 的布局登记这一顶层目录。
- 不用 `<data_dir>/load_error_log/`：阶段 1 计算节点无持久状态，其他节点也读不到本地目录。`local` 后端下文件实际位于 `<data_dir>/storage/load_error_log/`。
- 不放表前缀下：按表 GC 会把表前缀下不在 `snapshot/`、`manifest/` 的对象当作数据文件；DROP TABLE 后前缀被删除，明细会早于保留 3 天的事务记录消失。存储根下的 `load_error_log/` 不会被无主前缀 GC 访问，因为它只进入 `db_<数字>` 前缀。
- 格式：UTF-8 文本。首行 `# ferrolap-load-error-log v1` 加制表符分隔的 `txn_id`、`db_id`、`table_id`、`label`、`format`、`filtered`、`saved`。之后每条过滤行一行：`<行号>\t<原因>\t<原文>`。
- 行号与 `Message` 样本相同，取自 `CsvRow.line`。CSV 是从 1 开始的记录序号，`skip_header` / `skip_lines` 跳过的行也计数；引号内的行分隔符不结束记录。NDJSON 是从 1 开始的物理行号，空行也占行号；JSON 数组是从 1 开始的元素序号。
- 原因与样本相同，但去掉末尾的原文预览。原文是该行或记录的原始字节，不含行分隔符；未超过 1 MiB 的记录按原样保存。
- 超过 1 MiB 的 CSV 行与 NDJSON 行（过滤行）：原因写 `malformed row (row exceeds byte limit); retained <n> of > 1 MiB bytes`，`<n>` 是原文列实际写入的前缀字节数；总长度写“> 1 MiB”，因为解析器不统计超限行的总长度。原文列只写解析器实际保留的前缀，最多前 1 KiB，不追加标记。是否截断以原因列为准，原文恰好以同样文字结尾也不会混淆。CSV 保留前 1 MiB（`csv.rs` 的 `raw` 达到上限后不再追加），NDJSON 只保留前 200 字节（`json.rs`）；没有保留字节时原文列为空，原因列写 `retained 0`。不为明细增加缓冲。单对象或数组元素超过 1 MiB 是事务失败，不产生过滤行。
- 原因列、原文列与首行 label 的转义：`\` → `\\`，制表符、`\n`、`\r` → `\t`、`\n`、`\r`；其他小于 0x20 的字节与 0x7F、非法 UTF-8 字节 → `\xHH`。原因列同样转义，因为原因中的列名可以含制表符或换行。原文只转义，不脱敏。

### 2. 保留与清理

- 保留 3 天（常量），从明细文件写入时刻算起，与 label 保留期一致。
- 到期后下载返回 404，即使文件尚未被删除；按对象 `last_modified` 判断。
- 清理并入现有存储 GC：放在按表 GC 的后台循环中，启动恢复返回后先跑首轮，此后每 24 小时一轮，列举 `load_error_log/` 删除到期的 `.log`。到期在下载时判定，所以每天一轮足够。
- 不放进 `staging_gc.rs`：该模块只挂接 `local` 后端，按本地目录遍历，只清理 `#<n>` 文件；`s3` 与 `memory` 后端上的明细要经 `ObjectStore` 列举和删除，按表 GC 循环已经持有这份 `ObjectStore`，并且各后端都运行。
- `load_error_log/` 下遗留的 `#<n>` 沿用存储 GC 已有的 `#<n>` 清理（遍历整个存储根），不另设规则。
- 多节点重复删除是幂等的。DROP TABLE / DROP DATABASE 不提前删除明细。

### 3. URL 与鉴权

- `GET /api/_load_error_log?file=<txn_id>`，沿用现有路径。`file` 为 txn_id：全局唯一、永不复用。不用 label（只在库内唯一，ABORTED 后立即可复用）；不用随机令牌（需保存映射，且会进入日志）。
- `ErrorURL` 用相对路径 `/api/_load_error_log?file=<txn_id>`。服务端不知道客户端应使用的对外地址（`listen_host` 默认 `127.0.0.1`），按 `Host` 头拼接会把客户端可控的值写进响应。
- 认证与 Stream Load 相同，HTTP Basic；URL 中不放令牌。
- 状态码：认证失败 401；`file` 缺失或非法 400；事务不存在或不是 Stream Load、文件不存在或已到期一律 404；对象存储读取失败 500；成功 200，`Content-Type: text/plain; charset=utf-8`，附 `Content-Disposition: attachment` 与 `X-Content-Type-Options: nosniff`。
- 服务端按 `TxnManager::get(txn_id)` 核对事务存在且 `kind = StreamLoad`，再按 txn_id 拼路径。是否返回内容只看文件是否存在且未到期，不读 `error_log_ref`，也不看事务最终状态。
- 下载流式返回：采用。object_store 0.13.2 的 `GetResult::into_stream` 把读取结果转成字节流，并有 `get_range`；HTTP 层用 axum 0.8 的流式响应体逐块发送。
- 当前没有权限模型，任意已认证用户可以下载。§8.5 原建议的“只允许该库有权限的用户读取”等权限模型落地后再做。
- `Label Already Exists` 的重复请求不返回 `ErrorURL`，属于已知取舍。

### 4. 单次导入的明细上限与内存

- 前 1000 条过滤行，且文件编码后不超过 64 MiB，先到者为准，均为常量。
- 达到上限后不再保存，仍照常计数；不保存半条。
- 截断警告文字 `error log truncated: saved <n> of <m> filtered rows` 放在响应 `Warnings`，并按 U9 追加到 `Message`；明细文件末尾追加 `# truncated: saved=<n> filtered=<m> limits=rows:1000,bytes:67108864; ` 加同一段文字。不改变 `Status`。
- 明细缓冲包括从某行被过滤起、到明细写入完成为止保留的过滤行原文（超 1 MiB 的行只保留前缀，最多 1 KiB）及编码副本，最多 64 MiB，另受 1000 条与每个超限前缀 1 KiB 限制。现行代码只保留 200 字节预览，实现需把过滤行原文保留到明细写入。
- 明细缓冲计入本次导入的内存用量，与写缓冲一起对照本次导入的单次有效上限（§4.5），并计入用户导入合计 30%，用于记账与准入余量。
- 明细缓冲本身不会触发 `ResourceExhausted`。§4.5 / §5.5 “只有这次同步导入自身就会使合计超过 30% 才返回 `ResourceExhausted`”的判定只针对写缓冲，明细缓冲不参与。它使导入超过单次有效上限或合计上限时，不因此让导入失败，也不丢弃已收集的明细。写完或导入结束后释放。

### 5. 与过滤率、strict_mode 的关系

- 只记录计入 `NumberFilteredRows` 的行。`strict_mode=false` 下写成 NULL 的转换失败不记录。
- **先写明细，再写终态批次。** 行处理结束（请求体读完，或中途失败，例如 `max_filter_ratio` 超限、超时、客户端断开、存储写入失败、JSON 整体语法错误）后，在使事务进入 VISIBLE 或 ABORTED 的终态批次之前，若已判定至少一条过滤行，就写明细文件。提交前 `commit_extras_with_ext` 与 abort 时 `abort_with_ext` 都在进入终态之前编码 `ext`（`execute.rs`），所以 ref 能随终态批次一次写定。
- 明细写入成功：终态批次的 `ext` 记 `error_log_ref` = txn_id 的十进制字符串，响应带 `ErrorURL`。写入失败：ref 为空串，响应省略 `ErrorURL`，`Warnings` 追加 `error log not saved: <原因>`，并按 U9 追加到 `Message`；导入结果不变。终态之后不再写明细，也不再改 `ext`。
- **写入时限（N1）**：明细写入受本次导入的事务 deadline 约束。deadline 为 begin 时刻加本次有效 `timeout`（默认 10 分钟，上限 30 分钟）。写入时限为 min(deadline 剩余时间，30 秒)。30 秒是固定常量：足以写出最多 64 MiB，又把对象存储变慢或挂起时拖住响应、占用导入名额的时间限制在 30 秒内。终态批次不受这 30 秒限制，按既有规则执行；写明细最多用到 deadline，不会因写明细使事务越过 deadline。
- 写入超时按明细写入失败处理：ref 为空串，省略 `ErrorURL`，`Warnings` 追加 `error log not saved: timeout`，并按 U9 追加到 `Message`；导入结果不变。超时后仍完成的写入留下的文件按下一条处理。
- 行处理结束时 deadline 已过：不写明细，导入按既有超时规则失败，该规则优先；ref 为空串，省略 `ErrorURL`，不加 `error log not saved` 警告。
- 终态批次失败或结果不明（提交冲突后 abort、abort 批次失败、提交结果不明，以及写明细之后、终态批次之前进程崩溃）时，文件可能存在而没有 ref。崩溃时事务停在 PREPARE，客户端收不到响应；重启后由 `recover_on_startup()` 把 PREPARE 置为 ABORTED（数据导入设计 §3.6），未重启而超过 deadline 的由 `reap_expired` 置为 ABORTED（§3.5）。这类文件由保留期清理按自身写入时刻删除；保留期内下载仍返回它。提交冲突后 abort 的导入同样保留明细。
- 明细写入成功且已判定至少一条过滤行时返回 `ErrorURL`，不论 `Success` 或 `Fail`。事务失败或中止不删除明细。
- 没有过滤行、事务尚未开始的失败、`Label Already Exists`、明细写入失败都不返回。

### 6. 单机与存算分离

- 两种形态同一套实现。阶段 1 任何对外提供 HTTP 的节点都从共享对象存储读取并直接返回，不需要找到执行导入的节点，不转发、不重定向。
- `memory` 后端的明细随进程退出丢失。

## 配置项

不新增配置项。错误明细的上限、保留期与清理周期都是常量；§8.5 原建议的 `http.load_error_log_max_rows` 不引入。

## 需要 Wei 决定的问题

无。供知悉：若要求 `ErrorURL` 保持绝对 URL，需要新增对外地址配置项，须另行裁定。

## 实现时补定

- 提交冲突后 `classify_conflict` 判定 `AlreadyVisible`：响应沿用这次提交前已经写出的明细。写入成功就带 `ErrorURL`，并且不再 abort。
- 下载过程中客户端断开或响应被取消：停止读取，不删除文件。之后的 GET 仍返回全文。不另设下载超时。
- 明细字节计数已实现，按合计内存的准入待数据接入设计 §4.5 落地。计数不参与 `ResourceExhausted`。
