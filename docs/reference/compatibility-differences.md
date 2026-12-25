# 兼容性差异清单

## SQL 语义

| 语义 | Ferrolap M2 | 说明 | 决策 |
| --- | --- | --- | --- |
| `STRING` 作为键列 | 禁止作为排序键或键列。类型非法时返回 1210 / HY000，消息含列名和类型。 | — | Q-T14.1 |
| 非空库的 `DROP DATABASE` 未指定 `FORCE` | 拒绝，返回 1105 / HY000。MVP 无 `RECOVER`，有意避免不可恢复的误删。带 `FORCE` 时逐表删除后再删库。 | — | Q-T14.2 |
| `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` | 接受，但每条语句独立提交；`ROLLBACK` 不撤销已执行的语句。语义相同的写法（`AND NO CHAIN`、`BEGIN`/`COMMIT`/`ROLLBACK` 后的 `WORK`、`TRANSACTION`）同样接受；带事务模式（如 `READ ONLY`）、`AND CHAIN`、`SAVEPOINT` 的形式返回 1235 / 42000。与多语句组合时仍是每条独立提交（#53 / MVP §6.7）。 | MySQL 中 `ROLLBACK` 撤销本事务内已执行的语句。 | MVP §6.7；测试计划 §2.10.2 |

除事务语句一行外，以上差异由架构师于 2026-11-21 定稿。详见 [MVP §7.1](../design/phase1-standalone-mvp.md#71-sql-子集)。

## MySQL 协议与显示（2026-11-27 裁定登记）

详见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md)。P4 可按上游行为上线并登记差额，不把这些差额当作 M5 最终交付（`CLIENT_DEPRECATE_EOF` 总是开启是已接受的产品选择，不是待补差额）。M5 逐项证据见[验收记录](../test/m5-acceptance.md)，签收待 Wei 与测试经理确认。

| 项 | Ferrolap 行为 | 对照 / 说明 | 决策 |
| --- | --- | --- | --- |
| P4 登记的差额 | 问候 collation 45、列 charset 45 / 63 与 decimals、认证失败 1045、未支持命令 1047、后三位 capability 均已实现 | `COM_STMT_SEND_LONG_DATA` 及未知语句 ID 的 `COM_STMT_EXECUTE` 返回 1047 / 08S01，连接可继续使用 | 2026-11-27 Q5 |
| FLOAT / DOUBLE 文本 | Rust 最短十进制（`2.0` → `2`） | 不对齐 MySQL / DataFusion 显示；与 mysql CLI 的显示差异 | 2026-11-27 Q9（维持 #50） |
| 协议进程列表与终止权限 | M5 无权限模型，所有已认证用户可查看和终止全部连接 | 权限落地时重新裁定 | Q13 |
| 协议进程列表状态 | `State` 恒为空字符串，`Command` 只取 `Query` 和 `Sleep` | 准入等待也计为 `Query` | Q13 |
| `KILL QUERY` 与写背压 | 已开始写出的逻辑消息先写完（含同一消息的续包），再在消息边界返回 1317 / 70100，连接可继续使用 | 两步共用 1 秒写入期限。对端持续不读且超时时关闭连接，以保护包边界。成功结束包提交前原子检查取消并注销语句，此后 `KILL QUERY` 按空闲连接处理 | Q13 |
| `KILL MUTATION` | 返回 1235 / 42000 | M5 不支持 | Q13 |
| `COM_PROCESS_INFO` / `COM_PROCESS_KILL` | 分别等同普通 `SHOW PROCESSLIST` 和 `KILL CONNECTION` | 未知连接返回 1094 / HY000，终止自身先回 OK 再关闭 | Q13，M5 S5 |
| `SELECT @@max_allowed_packet` | opensrv 对精确匹配拦截并写死 67108864，不走 `on_query` | 避免与系统变量表冲突；登记为已知差异或 compat 项 | 2026-11-27 Q5 |

## MySQL 协议已知差异（M5 P4 / P5 / P6）

P4 按已 pin 的 opensrv-mysql（`de6178b2`，`default-features = false`）原样握手，不 fork。P5 起改用项目 fork [`ferrolap/opensrv`](https://github.com/ferrolap/opensrv)（提交 `beb6c0045b3eed0874cf0d5b5850da72f042b616`，基于 `ferrolap/m5-disconnect` / `a09f66c0` 与上游 `de6178b2`，仍 `default-features = false`；改动见该仓库 `FERROLAP_FORK.md`）。下表记录协议实现状态及当前行为。

| 项 | 实际行为 | 目标 | 说明 |
| --- | --- | --- | --- |
| 问候 collation | **已改为 45**（`utf8mb4_general_ci`） | 45（`utf8mb4_general_ci`） | fork `a09f66c0`；P4 时为 33（`utf8_general_ci`），上游写死、无 shim 旋钮。其余握手字段不变 |
| capability | **P6 已补上**：问候声明 `CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_MULTI_STATEMENTS`；仍总是 `CLIENT_DEPRECATE_EOF` | 后三位已在 P6 声明。`CLIENT_DEPRECATE_EOF` 保持开启 | 不声明 `CLIENT_SSL` |
| 列字符集 / decimals | **已按 P1 写出**：字符列 charset 45、VARBINARY 等 63；FLOAT/DOUBLE decimals 31，DECIMAL 为 scale，DATETIME 为 6，其余 0 | P1 已算好的 charset 45 / 63 与 decimals 出现在 ColumnDefinition41 | fork `66c6cd05` 为 `Column` 增加字段；`opensrv_columns` 传入 P1 的值。P4 时字符列 33、decimals 恒 0 |
| `COM_FIELD_LIST` | **已实现** | 按表返回列定义 | ferrolap 只在当前库查基础表，不支持限定名，视图返回 1146。通配符按字符匹配，列名比较沿用标识符大小写规则。按客户端能力写出结束包 |
| 未选择数据库 | `COM_FIELD_LIST` 返回 1046 / 3D000 | — | 需要当前库的 `SHOW` 路径仍返回 1049 / 42000 |
| 认证失败 | **P5 已修正**：未知用户与错误密码一律 1045 / 28000，文案 `Access denied for user '<user>' (using password: YES/NO)`，不区分用户是否存在 | 1045 / 28000 | fork 改动 1；P4 时为 1698 |
| 选库 | **已实现**。握手初始库、`COM_INIT_DB` 与 SQL `USE` 更新会话当前库 | 库不存在时返回 1049 / 42000。握手失败后断开，普通命令失败后保留原库和连接 | PQ-CM-01、PQ-HS-10、PQ-CLI-02 |
| 未支持命令 | **已实现 1047 / 08S01**，含 `COM_CHANGE_USER`、`COM_RESET_CONNECTION`、`COM_STMT_RESET` 与 `COM_STMT_SEND_LONG_DATA`。M7 已接线（相关实现已随 #161 合入 `main`），`COM_STMT_PREPARE`、`COM_STMT_EXECUTE` 与 `COM_STMT_CLOSE`：PREPARE 返回语句 ID、参数个数和结果列描述，EXECUTE 以二进制结果行返回，CLOSE 按协议无响应并移除该语句。`COM_STMT_CLOSE` 在 M5 即为无响应 | 未知语句 ID 的 `COM_STMT_EXECUTE`（含 CLOSE 之后的同一 ID）与 `COM_STMT_SEND_LONG_DATA` 返回 1047 后可继续使用连接。预处理目前只接受 `SELECT`；部分参数类型不支持，见[连接 Ferrolap](../user-guide/connect.md#服务端预处理语句) | MVP §6.3、Q5.6、PQ-CM-06 |
| `SELECT @@max_allowed_packet` | 精确匹配被上游拦截，固定返回 67108864，不进入 `on_query` | 与系统变量表一致，或继续作为 compat 项 | 避免和变量表冲突时误判为查询结果 |
| `[mysql] max_connections` | 默认 1024，超限时在握手前拒绝新连接，返回 1040 / 08004（`Too many connections`） | MVP §7.3 | 握手中的连接也计入上限 |

`server_version` 可配置，默认 `8.0.33-ferrolap`，不拼接产品版本号。问候插件固定 `mysql_native_password`，AuthSwitch 规则见 MVP §6.2（2026-11-27 P5 定案）：客户端首包插件名不是 `mysql_native_password` 就切换，与首个应答是否为空无关。P5 起口令由 `Engine::authenticate` 按 `[[auth.users]]` 校验。P6 起 `COM_QUERY` 在协议层按顶层分号拆开，对 `QueryBackend` 逐条 `execute` 并按序写出多个结果集；中途失败时已成功结果仍发出，随后跟 ERR，停止后续语句。每条语句的结果（含 OK / EOF 结束包）在执行下一条之前写出；写结果失败（对端已断开）时停止后续语句，连接退出路径照常调用 `close_session`。执行中断连取消（2026-11-27 Q12 定案）：语句执行期间，fork 的命令循环对读半边预读，字节追加进 opensrv 自己的包读缓冲（不 peek；预读追加后缓冲不超过 4 KiB）；读到 EOF（FIN）、连接重置 / 中止 / 断管，或缓冲头部凑成完整的 `COM_QUIT` 包时，经通用断连回调取消该连接的 `CancellationToken`：协议层丢弃整个查询处理（正在执行的语句、结果流与因背压挂起的写一并取消），多语句剩余部分不再执行，命令循环不再 flush 或读后续命令，连接随后退出并调用 `close_session`，进程行消失。管线式提前发来的其他数据（含不完整的包）不算断连：照常缓存给下一条命令，本条语句内停止继续预读，之后只能靠写失败发现断连。写结果失败时查询处理返回错误，同样丢弃当前语句、不执行剩余语句并结束连接。客户端未声明 `CLIENT_MULTI_STATEMENTS` 却发来多语句：整段拒绝（1235 / 42000），一条也不执行。单条语句末尾的分号仍是一条语句。会话层对未经拆分的整段多语句仍返回 Unsupported。与事务语句组合时仍是每条独立提交，`ROLLBACK` 不撤销已执行语句（#53 / §6.7）。QUIT 与认证失败、shutdown、对端断开共用同一条连接退出路径。9.7.4.1 的 CLI 与链接同版本客户端库的 mysqlclient 在默认组均收到 AuthSwitch，随后客户端报 2059，服务端无认证终包。配置插件目录后，两种客户端的首个登录包即使用 `mysql_native_password` 并能连接。`authswitch` 组在提供插件目录或内置插件并强制客户端首个登录包为 `caching_sha2_password` 后，4 个客户端仅靠 AuthSwitch 连通。分组证据见 [M5 验收记录 §3](../test/m5-acceptance.md#3-s8-p5-认证分组)。

## 列存扫描已知限制

下面各项只影响诊断信息或裁剪力度，不影响查询结果。这里区分两件事：

- **查询层对 DataFusion 的下推契约**：能转换成存储谓词的过滤条件一律报 `Inexact`，不能转换的报 `Unsupported`；两种情况下扫描之上都保留精确过滤（存储设计 §9.6 S2）。存储层从不报 `Exact`。
- **`EXPLAIN` 中 `StorageScanExec` 的 `pushdown` 列**：由存储层对已转换的谓词逐条判定，有分桶或文件级统计可用时显示 `Inexact`，没有可用统计时显示 `Unsupported`。所以 `EXPLAIN` 里看到 `Unsupported` 是正常的，不表示该谓词没有被精确过滤。

| 项 | Ferrolap 行为 | 说明 | 决策 |
| --- | --- | --- | --- |
| `EXPLAIN` 的 `pushdown` 归因 | 按列判定「有统计」：只要某个文件在该列上有 min 或 max（含只有一侧的情况），该列上的比较谓词就显示 `Inexact`，即使本次查询实际没有裁掉任何文件；分桶裁剪也按列归因，同一列上没参与选桶的其他等值谓词同样显示 `Inexact` | 只影响 `EXPLAIN` 诊断，不改变结果；残余过滤仍保留 | M4 Q6 保守处理 |
| C5 缺一侧边界时的单侧裁剪 | **M4 Q7 起已支持**：文件某列 max 为 `None`（C5：进位后不是合法 UTF-8）时只用 min 裁剪，缺 min 时同理只用 max，缺的一侧按无界处理；截断后的字符串 min 仍作为下界使用。FLOAT / DOUBLE 在执行器已按数值序对齐后，按存储 r3.21 §8.6 的保守规则打开文件级 min/max 裁剪（同样适用单侧规则） | 单侧边界只能排除文件，不能证明整文件满足；结果不变 | 架构师 M4 Q6b 定案第 2 条与文件级浮点裁剪定案；规则见[存储设计](../design/storage-layer.md) §8.6 |

## 执行计划（EXPLAIN）

下面两项只影响 `EXPLAIN` 的诊断输出，不影响查询结果、结果列名和列顺序。

| 项 | Ferrolap 行为 | 说明 | 决策 |
| --- | --- | --- | --- |
| 计划中的 `NljBuildExhaustionGuard` 算子 | 嵌套循环连接（`NestedLoopJoinExec`，非等值条件的连接、相关 `EXISTS` / `NOT EXISTS` 等会用到）的左子节点外面，物理计划里会多一层 `NljBuildExhaustionGuard`，它只传递数据，不改变分区、排序和统计 | 内存受限时，DataFusion 55.3.0 的嵌套循环连接会尝试溢写，这条路径可能多出行、少出行或 panic。这一层把左子树里的内存耗尽统一成 Ferrolap 的资源耗尽错误（MySQL 错误码 1105 / HY000，消息 `resource exhausted: query memory limit exceeded`），让查询直接失败而不是返回错误结果。内连接在内存不足时同样报错，不再溢写。`CROSS JOIN` 走交叉连接算子，不会出现这一层 | #152；上游 [apache/datafusion#27583](https://github.com/apache/datafusion/pull/27583) |
| 计划中的 `__ferrolap_order_out` 派生表 | `ORDER BY` 只引用输出列名或序号，且输出列别名与未限定的输入列同名时（如 `SELECT price AS old_price, 12 - price AS price FROM (…) ORDER BY price`），`EXPLAIN` 里会看到查询被包进名为 `__ferrolap_order_out` 的派生表，排序发生在这层之外 | 按输出列排序，这是 SQL 的预期语义；DataFusion 55.3.0 会错按同名输入列排序。这一层派生表只在需要时才加，限定列、函数表达式、`UNION` 等情形不会出现，结果列名和顺序与原查询一致 | #152；上游 [apache/datafusion#27795](https://github.com/apache/datafusion/issues/27795) |

内存超限只有一条用户可见的消息：无论超限发生在嵌套循环连接、哈希连接还是结果集缓冲，都返回 `resource exhausted: query memory limit exceeded`（1105 / HY000）。上游原文里的内部预约名和字节数不再回显。

## 标识符

| 项 | Ferrolap 行为 | MySQL 兼容性 | 决策 |
| --- | --- | --- | --- |
| 列名的重音比较 | 保留重音差异，é 与 e 不等价 | MySQL 列名比较还对重音不敏感，é 与 e 等价 | MVP §6.8 |

## 存储后端

| 项 | Ferrolap 行为 | 对照 / 说明 | 决策 |
| --- | --- | --- | --- |
| `backend = "s3"` 启动 | 须有 `[storage.s3]` 配置段（未知键报错），凭据只从 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 环境变量读取，缺失时返回 `InvalidArgument`。endpoint 接受 `http://` 和 `https://`（`https` 自 M9-8A 起接受，状态为「main 上已合入，尚未发布」）；明文 `http://` 的非回环地址须 `allow_http = true`，`https://` 不受 `allow_http` 限制。启动时在 `<prefix>/_ferrolap/probe/<uuidv7>` 探测只创建写：首次带 `If-None-Match: *` 的 PUT 须返回 HTTP 200、再次须返回 412，随后删除探测对象；不符或请求失败即返回 `Unsupported`、不提供退化模式。配置解析错误只报错误说明与行列位置，不回显出错的原文行。以上任一失败，`ferrolapd` 以非零码退出（退出码 1） | M4-04 之前以 `s3 backend unsupported in current phase` 拒绝启动；**更早会静默回退到 memory**，进程仍启动成功，对象实际只存在于内存 | 架构师 M4 Q7 定案第 3 条；存储设计 r3.24 §4.2 / §4.4 |
| 未知 `backend` 值 | 解析配置失败，返回 `InvalidArgument`，进程以非零码退出，不回退到 memory | — | 同上 |
| 省略 `storage.backend` | 省略值、`Config::default()` 与 `Engine::open()` 均使用 memory。`ferrolapd` 仅在带配置文件启动且省略 `storage.backend` 时发出 WARN，提示数据随进程退出而丢失。不带配置文件时只打印版本，不发出这条 WARN | 生产配置显式选择 local 或 s3 | 已裁定。将来若将省略值改为 local，须另开同时修改文档和代码的 PR |
