# M7-01 GUI 手工冒烟再次重跑 — 本地记录

> **本地 GUI 冒烟再次重跑，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、`tests/clients/gui_smoke/`、`tests/clients/gui_smoke_rerun/`、`docs/test/m7-acceptance.md`、依赖固定版本、`deny.toml` 或 opensrv 固定版本。
>
> **这是 DBeaver 图形界面的手工冒烟再次重跑记录，不是验收结论。不把 M7-01 或 M7 写成通过。**

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `c5bd2da5dd3b176f3148b23ea5fe7e43bcb4c238`（`m7-show-table-status`），父提交 `3210d7035afd596a2923161411551b17cd9947be`，再上一个提交是 `d81491848d70b96d3a255b25ae2c060341493752` |
| 冒烟分支 | `m7-gui-smoke-status-rerun` |
| 服务端二进制 sha256 | `3190e356779d38633872a940af4e77c22b739571b1a8ee6fe8446a02e67e4614` |
| 运行中进程的可执行文件 sha256 | `3190e356779d38633872a940af4e77c22b739571b1a8ee6fe8446a02e67e4614` |
| 服务端构建来源 | 官方检查第二轮日志开头为 `HEAD=c5bd2da5dd3b176f3148b23ea5fe7e43bcb4c238`，`BUILD_OK`，`BUILD_END=2026-12-14 21:01:49`（北京时间）。二进制修改时间 2026-12-14 21:01:42（北京时间），晚于提交时间 21:00:51。依赖文件中的源码路径指向该提交的工作树，该工作树干净且停在 `c5bd2da`。二进制含 `SHOW TABLE STATUS LIKE:`。未复用上一轮 `e8a17ed` 的二进制，也未重新构建 |
| 监听 | `127.0.0.1:19083`，使用新的数据目录。HTTP 关闭，用户 `root`，空密码。未连接 `19081` 或 `19082`，也未停止这两个端口上的进程 |
| DBeaver | Community Edition 26.3.0，窗口标题为 `DBeaver 26.3.0` |
| 下载包 | `dbeaver-ce-26.3.0-linux-x86_64.tar.gz`，sha256 `3d0653a4afbf0ffc7e7927ea793f1a59afb245c48702b5db757b83fd963a02d5` |
| 驱动 | MySQL Connector/J 8.2.0，jar sha256 `06f14fbd664d0e382347489e66495ca27ab7e6c2e1d9969a496931736197465f`。日志中的驱动版本为 `mysql-connector-j-8.2.0 (Revision: 06a1f724497fd81c6a659131fda822c9e5085b6c)` |
| 工作区 | 本次使用独立的 DBeaver 工作区，不与上一轮日志混用 |
| 连接 | 名称 `ferrolap-m7`，保存的连接为 `127.0.0.1`、端口 `19083`、库 `m7_gui_smoke`，URL `jdbc:mysql://127.0.0.1:19083/m7_gui_smoke`。导航树显示 `ferrolap-m7 - 127.0.0.1:19083` |
| 测试数据 | 库 `m7_gui_smoke`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2))`，两行 `(1, 'a', 1.50)`、`(2, 'b', 2.25)`。建库建表在图形界面操作之前完成，直接查询核对返回这两行 |
| 时间（北京时间） | 2026-12-14 约 21:16 至 21:18 |

## 四项结果

| 步骤 | 结果 | 看到的内容 |
| --- | --- | --- |
| 连接 | 成功 | Test Connection 对话框显示 `Connected (2108 ms)`，`Server: MySQL 8.0.33-ferrolap`，`Driver: MySQL Connector/J mysql-connector-j-8.2.0`。截图 `screenshots/01-connect.png` |
| 浏览库表 | 成功 | 导航树展开到 `ferrolap-m7` → `Databases` → `m7_gui_smoke` → `Tables`，其下列出 `orders`。没有错误对话框。截图 `screenshots/02-browse.png` |
| 查看列 | 成功 | 从导航树打开 `orders` 的 Properties → Columns。列网格显示 3 项：`id` INT，Not Null 勾选，Key 为 `MUL`，Comment 为 `pk`；`label` VARCHAR(20)；`amount` DECIMAL(10,2)。页脚为 `3 items`。没有错误对话框，因此没有对话框关闭后的第二张截图。同一页的 Description 为空，没有 `SQL Error [1235] [42000]`，也没有 `statement is not implemented in the M2 session`。Engine、Charset、Collation 为空，Auto Increment 为 `0`，Partitioned 未勾选。截图 `screenshots/03-columns.png` |
| 执行查询 | 成功 | SQL 编辑器执行 `SELECT id, label, amount FROM m7_gui_smoke.orders ORDER BY id`，返回 2 行：`1`、`a`、`1.5`，以及 `2`、`b`、`2.25`。状态为 `2 row(s) fetched`。编辑器和结果中没有追加的 `LIMIT 0, 200`。截图 `screenshots/04-query.png` |

## 日志中的其他错误

连接初始化时，DBeaver 日志在 2026-12-14 21:16:53 和 21:17:15（北京时间）记录了 `Error reading SQL keywords: table 'information_schema.KEYWORDS' not found`，以及 `Error reading plugins information`，后者的错误文本是 `statement is not implemented in the M2 session`。这些没有阻止连接成功，也没有阻止表 `orders` 出现在列表中。

本次日志没有记录读取 `orders` 表属性失败，也没有记录 1235。上一轮重跑中，打开列页时的表属性 1235 这次没有再出现在界面或日志里。

## 汇总

连接、浏览库表、查看列、执行查询这四项在本次图形界面操作中都看到了成功结果。查看列时，三列从导航树打开的列视图中显示出来，同一页的表属性没有再报 1235。

本记录不把 M7-01 或 M7 写成通过。
