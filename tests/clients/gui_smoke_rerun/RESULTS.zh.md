# M7-01 GUI 手工冒烟重跑 — 本地记录

> **本地 GUI 冒烟重跑，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、上一轮 `tests/clients/gui_smoke/`、`docs/test/m7-acceptance.md`、依赖固定版本、`deny.toml` 或 opensrv 固定版本。
>
> **这是 DBeaver 图形界面的手工冒烟重跑记录，不是验收结论。不把 M7-01 或 M7 写成通过。**

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `e8a17ed4a9e64670fc40cfb58c2e30fa0cc1b6f0`（`m7-gui-compat-fix`），父提交 `0c833fe1417c7a325f9c0004dcb0a9ca93dd9d0e` |
| 冒烟分支 | `m7-gui-smoke-rerun` |
| 服务端二进制 sha256 | `1b5e740408aa4786248b0818fb5e2b947ad36831f69b3d81a60e77ee76ef6c8e` |
| 服务端构建来源 | 官方检查构建日志开头为 `HEAD=e8a17ed4a9e64670fc40cfb58c2e30fa0cc1b6f0`，`BUILD_OK`，`BUILD_END=2026-12-14 20:13:56`（北京时间）。二进制修改时间 2026-12-14 20:13:50（北京时间）。依赖文件中的源码路径指向该提交的工作树，工作树干净且停在 `e8a17ed`。运行中进程的可执行文件 sha256 与上述相同。未复用上一轮 `4277922` 的二进制 |
| 监听 | `127.0.0.1:19082`，HTTP 关闭，用户 `root`，空密码 |
| DBeaver | Community Edition 26.3.0，窗口标题为 `DBeaver 26.3.0` |
| 下载包 | `dbeaver-ce-26.3.0-linux-x86_64.tar.gz`，sha256 `3d0653a4afbf0ffc7e7927ea793f1a59afb245c48702b5db757b83fd963a02d5` |
| 驱动 | MySQL Connector/J 8.2.0，jar sha256 `06f14fbd664d0e382347489e66495ca27ab7e6c2e1d9969a496931736197465f`。日志中的驱动版本为 `mysql-connector-j-8.2.0 (Revision: 06a1f724497fd81c6a659131fda822c9e5085b6c)` |
| 工作区 | 本次使用独立的 DBeaver 工作区，不与上一轮日志混用 |
| 连接 | 名称 `ferrolap-m7`，`jdbc:mysql://127.0.0.1:19082/m7_gui_smoke` |
| 测试数据 | 库 `m7_gui_smoke`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2))`，两行 `(1, 'a', 1.50)`、`(2, 'b', 2.25)`。建库建表在图形界面操作之前完成，查询核对返回这两行 |
| 时间（北京时间） | 2026-12-14 约 20:29 至 20:31 |

## 四项结果

| 步骤 | 结果 | 看到的内容 |
| --- | --- | --- |
| 连接 | 成功 | Test Connection 对话框显示 `Connected (1830 ms)`，`Server: MySQL 8.0.33-ferrolap`，`Driver: MySQL Connector/J mysql-connector-j-8.2.0`。截图 `screenshots/01-connect.png` |
| 浏览库表 | 成功 | 导航树展开到 `ferrolap-m7` → `Databases` → `m7_gui_smoke` → `Tables`，其下列出 `orders`。表列表显示 `orders`，状态为 `1 items`。没有错误对话框。截图 `screenshots/02-browse.png` |
| 查看列 | 列已显示，同时有错误 | 从导航树打开 `orders` 的 Properties → Columns。关闭错误对话框后，列网格显示 3 项：`id` INT，Not Null 勾选，Key 为 `MUL`；`label` VARCHAR(20)；`amount` DECIMAL(10,2)。打开该页时弹出 `statement is not implemented in the M2 session`，Description 字段仍显示 `SQL Error [1235] [42000]: statement is not implemented in the M2 session`。Engine、Charset、Collation 为空。截图 `screenshots/03-columns.png`（对话框仍打开）和 `screenshots/03-columns-after-dialog.png`（对话框已关闭） |
| 执行查询 | 成功 | SQL 编辑器执行 `SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id`，返回 2 行：`1`、`a`、`1.5`，以及 `2`、`b`、`2.25`。状态为 `2 row(s) fetched`。编辑器和结果中没有追加的 `LIMIT 0, 200`。截图 `screenshots/04-query.png` |

## 查看列时的错误

DBeaver 日志在 2026-12-14 20:29:47（北京时间）记录了读取 `m7_gui_smoke.orders` 属性失败，包括 `dataLength`、`partitioned`、`description`、`engine`、`autoIncrement`、`charset`、`collation`。错误文本都是 `SQL Error [1235] [42000]: statement is not implemented in the M2 session`。调用栈经过 `MySQLTable.loadAdditionalInfo`。日志没有记录读取列定义失败。因此列网格里的三列与这个 1235 同时出现：1235 出现在表属性上，不是列列表为空。

连接初始化时，日志还记录了 `Error reading SQL keywords: table 'information_schema.KEYWORDS' not found`，以及 `Error reading plugins information` 和同一句 `statement is not implemented in the M2 session`。打开库时记录了 `Error reading statistics of 'm7_gui_smoke'`，错误同样是 1235。这些没有阻止连接，也没有阻止表 `orders` 出现在列表中。

## 汇总

连接、浏览库表、执行查询成功。查看列时，导航树打开的列视图显示了 `id`、`label`、`amount` 及其类型，但同一页的表属性返回 1235 / 42000 `statement is not implemented in the M2 session`。

本记录不把 M7-01 或 M7 写成通过。
