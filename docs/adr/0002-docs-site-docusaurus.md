# Ferrolap 用户文档站点方案

> **日期**：2026-11-13，Asia/Shanghai（UTC+8）
> **状态**：**已采纳 Docusaurus 3**。公开可见性与上线日期由 Wei 待定（可能涉及将仓库公开，或使用付费的 GitHub Pages 特性）。**现阶段只维护 `website/` 脚手架，加上 CI 构建检查，不部署。** 不使用付费服务。
> **位置**：`docs/adr/0002-docs-site-docusaurus.md`（adr owner：架构师；本稿由技术文档工程师撰写）。

---

## 1. 已拍板的范围

| 项 | 结论 |
| --- | --- |
| 工具 | **Docusaurus 3**（MIT）。默认 locale **`zh-Hans`**，第二 locale **`en`** |
| 搜索 | `@easyops-cn/docusaurus-search-local`（MIT，含中文），不用 Algolia 等付费服务 |
| 版本化 | 设计阶段只维护 `current`；v0.1.0 再打开官方 docs versioning |
| 双语 | 仅对外用户文档出英文；设计 / 架构保持中文 |
| 部署 | **现在不部署**，不做 GitHub Pages、不申请付费特性。`docs-build` 只在手动 `workflow_dispatch` 时跑 `npm run build`，不在 PR 或 `main` 上自动触发 |
| 源文件 | 仍以仓库 `docs/` 为唯一真相；`website/` 放站点工程与脚手架页面 |

仓库里的脚手架（PR #2 已合入）：

- `website/` — `package.json`、`docusaurus.config.ts`、`sidebars.ts`、最简中英介绍页、search-local 配置
- `.github/workflows/docs-build.yml` — 仅构建，无 deploy 步骤。PR #3 起只在手动 `workflow_dispatch` 时运行，不在 PR 或 `main` 上自动触发。

---

## 2. 为何选 Docusaurus 3（简表，决策依据）

| 维度 | mdBook | Docusaurus 3 | VitePress | MkDocs Material |
| --- | --- | --- | --- | --- |
| 许可证 | MPL-2.0 | **MIT** | MIT | MIT / BSD-2-Clause；可靠中文搜索在 Insiders |
| i18n | 外挂 Gettext | **官方一等** | 官方 locales | 单配置一种语言，或多项目 / 插件 |
| 版本化 | 无内置 | **官方 versioning**（Doris 官网同方案） | 无内置 | mike 成熟 |
| 中文搜索 | 主干对 CJK 仍弱 | easyops 本地插件，MIT | MiniSearch + Intl.Segmenter | jieba 能力偏向 Insiders |
| 维护前景 | 活跃 | 活跃 | 活跃 | **2027-05-05 EOL**，不适合新项目 |

备选曾是 VitePress（更轻，但无一年等版本化）。mdBook 可留给日后的 Rust API / 贡献者手册，不是对外主站。

---

## 3. 配置要点（与脚手架一致）

- `i18n.defaultLocale: 'zh-Hans'`，`locales: ['zh-Hans', 'en']`
- `docs` 预设读取 `website/docs/`（脚手架内的中文介绍页）；后续用同步脚本从仓库 `docs/user-guide`、`docs/reference`、`docs/migration`、`docs/glossary.md` 挂入，设计稿按 PM 决定是否进「设计」分组
- `@easyops-cn/docusaurus-search-local`：`language: ['en', 'zh']`，`hashed: true`
- `blog: false`；尚未设置 `editUrl`（源文件最终在 `docs/` 而非 `website/docs`）
- 侧栏先放「介绍」；用户文档陆续进来后再分入门 / 指南 / 参考 / 迁移 / 运维 / 术语表

本地预览（在 `website/` 下）：

```bash
npm ci
npm run start          # 默认 zh-Hans
npm run start -- --locale en
npm run build          # CI 同样只跑这一步
```

---

## 4. CI（只构建）

`.github/workflows/docs-build.yml` 在 PR #3 之后只接受手动 `workflow_dispatch`，不在 PR 或 `main` 上自动运行。步骤仍是 `npm ci` + `npm run build`。无 `pages` 权限、无 `deploy-pages`、无 artifact 上传到 Pages。Wei 决定公开可见性与上线日期之前，不要加部署 job，也不要改回自动触发。

---

## 5. 仍开放（站点相关）

1. 文档站公开可见性与上线日期（Wei）。
2. 设计选型长文、MVP 详细设计是否出现在站点「设计」分组。
3. 自定义域或 `github.io` 路径，等决定公开后再定。
