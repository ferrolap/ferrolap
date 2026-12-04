# Ferrolap 文档站点脚手架

Docusaurus 3，默认语言 `zh-Hans`，第二语言 `en`。本地搜索使用 `@easyops-cn/docusaurus-search-local`（MIT）。

站点按 GitHub Pages 配置：`url` 为 `https://ferrolap.github.io`，`baseUrl` 为 `/ferrolap/`（即 `https://ferrolap.github.io/ferrolap/`）。本目录的 `npm run build` 只做本地构建检查，不部署；不要在这里执行 `docusaurus deploy`。

```bash
cd website
npm ci
npm run start          # 默认简体中文
npm run start -- --locale en
npm run build
```

仓库文档的唯一真相仍是根目录 `docs/`。这里的 `docs/intro.md` 只是站点占位页，用户手册落地后再从 `docs/user-guide` 等同步进来。
