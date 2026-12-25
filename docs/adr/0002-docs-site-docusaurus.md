# Ferrolap 用户文档站点方案

> **日期**：2026-11-13，Asia/Shanghai（UTC+8）；2026-12-04 修订发布方式
> **状态**：**已采纳 Docusaurus 3**。2026-12-04 Wei 决定从主仓库用 GitHub Pages 发布，目标地址为 `https://ferrolap.github.io/ferrolap/`（`url` 为 `https://ferrolap.github.io`，`baseUrl` 为 `/ferrolap/`）。构建产物由人工推送到 `gh-pages` 分支；目前不加 CI 部署 job。该决定确定的是发布路径与方式，并不表示站点当时已经上线。不使用付费服务。
> **位置**：`docs/adr/0002-docs-site-docusaurus.md`（adr owner：架构师；本稿由技术文档工程师撰写）。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**：`website/docusaurus.config.ts` 的 `url` 为 `https://ferrolap.github.io`、`baseUrl` 为 `/ferrolap/`，默认 locale 为 `zh-Hans`，`blog: false`；`.github/workflows/docs-build.yml` 只在 `workflow_dispatch` 时运行，只构建、不部署；远端存在 `gh-pages` 分支。§3 提到的同步来源 `docs/migration` 目前在仓库中不存在。

## 修订记录

| 日期（UTC+8） | 说明 |
| --- | --- |
| 2026-11-13 | 初稿。采纳 Docusaurus 3；当时公开可见性与上线日期未定，脚手架只构建、不部署。 |
| 2026-12-04 | 2026-12-04 Wei 决定从主仓库用 GitHub Pages 发布，目标地址为 `https://ferrolap.github.io/ferrolap/`；构建产物人工推送到 `gh-pages`；目前不加 CI 部署 job。 |

---

## 1. 已拍板的范围

| 项 | 结论 |
| --- | --- |
| 工具 | **Docusaurus 3**（MIT）。默认 locale **`zh-Hans`**，第二 locale **`en`** |
| 搜索 | `@easyops-cn/docusaurus-search-local`（MIT，含中文），不用 Algolia 等付费服务 |
| 版本化 | 设计阶段只维护 `current`；v0.1.0 再打开官方 docs versioning |
| 双语 | 仅对外用户文档出英文；设计 / 架构保持中文 |
| 部署 | 从主仓库用 GitHub Pages 发布到 `https://ferrolap.github.io/ferrolap/`。构建产物由人工推送到 `gh-pages` 分支。目前不加 CI 部署 job。现有 `docs-build` 工作流目前只有 `workflow_dispatch` 触发，步骤为 `npm ci` + `npm run build`，只构建、不部署，也不改回在 PR 或 `main` 上自动触发。不申请付费特性 |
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
| 版本化 | 无内置 | **官方 versioning** | 无内置 | mike 成熟 |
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

## 4. CI（只构建，不部署）

`.github/workflows/docs-build.yml` 在 PR #3 之后只接受手动 `workflow_dispatch`，不在 PR 或 `main` 上自动运行。步骤仍是 `npm ci` + `npm run build`。无 `pages` 权限、无 `deploy-pages`、无 artifact 上传到 Pages。2026-12-04 Wei 决定从主仓库用 GitHub Pages 发布：目前仍不加 CI 部署 job，也不把该 workflow 改回自动触发。发布方式是把构建产物人工推送到 `gh-pages` 分支。

---

## 5. 仍开放（站点相关）

1. 上线日期是否需要另行宣布（2026-12-04 Wei 决定从主仓库用 GitHub Pages 发布，本次只定了发布路径与手工推送方式）。
2. 设计选型长文、MVP 详细设计是否出现在站点「设计」分组。
3. **已定（2026-12-04 Wei 决定从主仓库用 GitHub Pages 发布）**：目标路径为 `https://ferrolap.github.io/ferrolap/`。自定义域不在本次决定范围内。
