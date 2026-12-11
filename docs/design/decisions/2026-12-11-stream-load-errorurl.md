# 决策：Stream Load ErrorURL（错误行明细下载）

> **状态**：已决（架构师裁定）
> **日期**：2026-12-11
> **决策人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **来源**：议题 [#143](https://github.com/ferrolap/ferrolap/issues/143)，起因是 #137 评审记录的 M6 缺口。依据 `main` `517815f` 上的 `docs/design/data-ingestion.md` r6.6 §4.6.3、§5.3、§8.4、§8.5，总体方案 §7.2 / §7.3，存储设计 §5.1，以及现行实现。
> **写入位置**：数据导入设计 r6.7 §4.6.3、§5.3、§5.4、§8.4、§8.5、§15、§16.1。
> **已定、不重开**：最小版 ErrorURL，每个导入只保存前 N 条错误行，超出部分只计数不保存（项目经理 2026-11-13 决定）。
> 下文各条均为【已定·架构师，#143】。

## 决定

### 1. 存放位置、写入节点与文件格式

- 明细写入表存储所用的同一个对象存储，路径 `<存储根>/load_error_log/<txn_id>.log`，由执行这次导入的节点在导入进入终态后写一次，create-only。
- 不用 `<data_dir>/load_error_log/`：阶段 1 计算节点无持久状态，其他节点也读不到本地目录。`local` 后端下文件实际位于 `<data_dir>/storage/load_error_log/`。
- 不放表前缀下：按表 GC 会把表前缀下不在 `snapshot/`、`manifest/` 的对象当作数据文件；DROP TABLE 后前缀被删除，明细会早于保留 3 天的事务记录消失。存储根下的 `load_error_log/` 不会被无主前缀 GC 访问，因为它只进入 `db_<数字>` 前缀。
- 格式：UTF-8 文本。首行 `# ferrolap-load-error-log v1` 加制表符分隔的 `txn_id`、`db_id`、`table_id`、`label`、`format`、`filtered`、`saved`。之后每条过滤行一行：`<行号>\t<原因>\t<原文>`。行号与 `Message` 样本相同；原因与样本相同但去掉末尾的原文预览；原文是该行或记录的原始字节，不含行分隔符，不截断（单条最多 1 MiB）。
- 原文列与首行 label 的转义：`\` → `\\`，制表符、`\n`、`\r` → `\t`、`\n`、`\r`；其他小于 0x20 的字节与 0x7F、非法 UTF-8 字节 → `\xHH`。

### 2. 保留与清理

- 保留 3 天（常量），从明细文件写入时刻算起，与 label 保留期一致。
- 到期后下载返回 404，即使文件尚未被删除；按对象 `last_modified` 判断。
- 独立的后台任务：启动后先跑一轮，之后每 1 小时一轮，列举 `load_error_log/` 删除到期文件，并删除遗留的 `#<n>` 暂存文件中年龄超过 `storage.orphan_grace_period` 的部分。不并入存储 GC（三类存储 GC 每天一轮）。多节点重复删除是幂等的。
- DROP TABLE / DROP DATABASE 不提前删除明细。

### 3. URL 与鉴权

- `GET /api/_load_error_log?file=<txn_id>`，沿用现有路径。`file` 为 txn_id：全局唯一、永不复用。不用 label（只在库内唯一，ABORTED 后立即可复用）；不用随机令牌（需保存映射，且会进入日志）。
- `ErrorURL` 用相对路径 `/api/_load_error_log?file=<txn_id>`。服务端不知道客户端应使用的对外地址（`listen_host` 默认 `127.0.0.1`），按 `Host` 头拼接会把客户端可控的值写进响应。
- 认证与 Stream Load 相同，HTTP Basic；URL 中不放令牌。
- 状态码：认证失败 401；`file` 缺失或非法 400；txn_id 不存在、不是 Stream Load、没有明细、文件不存在或已到期一律 404；对象存储读取失败 500；成功 200，`Content-Type: text/plain; charset=utf-8`，附 `Content-Disposition: attachment`。
- 服务端按 `TxnManager::get(txn_id)` 核对 `kind = StreamLoad` 后按 txn_id 拼路径。
- 当前没有权限模型，任意已认证用户可以下载。§8.5 原建议的“只允许该库有权限的用户读取”等权限模型落地后再做。

### 4. 单次导入的明细上限

- 前 1000 条过滤行，且文件编码后不超过 64 MiB，先到者为准，均为常量。
- 达到上限后不再保存，仍照常计数；不保存半条。
- 截断时文件末尾追加 `# truncated: saved=<n> filtered=<m> limits=rows:1000,bytes:67108864`；响应 `Warnings` 追加 `error log truncated: saved <n> of <m> filtered rows`，并按 U9 追加到 `Message`。不改变 `Status`。

### 5. 与过滤率、strict_mode 的关系

- 只记录计入 `NumberFilteredRows` 的行。`strict_mode=false` 下写成 NULL 的转换失败不记录。
- 已开始事务且判定了至少一条过滤行时返回 `ErrorURL`，不论 `Success` 或 `Fail`，包括 `max_filter_ratio` 超限失败和已有过滤行之后的其他失败。事务失败或中止不删除明细。
- 没有过滤行、事务尚未开始的失败、`Label Already Exists` 都不返回。
- 明细写入失败不影响导入结果：省略 `ErrorURL`，`Warnings` 追加 `error log not saved: <原因>`。
- `error_log_ref` 保存了明细时写 txn_id 的十进制字符串，否则为空串。

### 6. 单机与存算分离

- 两种形态同一套实现。阶段 1 任何对外提供 HTTP 的节点都从共享对象存储读取并直接返回，不需要找到执行导入的节点，不转发、不重定向。
- `memory` 后端的明细随进程退出丢失。

## 配置项

不新增配置项。`conf/ferrolap.toml` 中未被解析的 `http.load_error_log_max_size`、`http.load_error_log_retention` 本设计不读取；§8.5 原建议的 `http.load_error_log_max_rows` 不引入。

## 需要 Wei 决定的问题

无。供知悉：若要求 `ErrorURL` 保持绝对 URL，需要新增对外地址配置项，须另行裁定。
