# Ferrolap 文档站点脚手架

Docusaurus 3，默认语言 `zh-Hans`，第二语言 `en`。本地搜索使用 `@easyops-cn/docusaurus-search-local`（MIT）。

站点按 GitHub Pages 配置：`url` 为 `https://ferrolap.github.io`，`baseUrl` 为 `/ferrolap/`（即 `https://ferrolap.github.io/ferrolap/`）。本目录的 `npm run build` 只做本地构建检查，不部署；不要在这里执行 `docusaurus deploy`。人工发布方式见下文，并与 [ADR 0002](../docs/adr/0002-docs-site-docusaurus.md) 一致。

`static/NOTICE` 随站点一起发布，内容须与仓库根目录 `NOTICE` 保持一致；若根目录 `NOTICE` 有更新，请同步这份副本。`static/.nojekyll` 用于 GitHub Pages 按原样提供静态文件。

```bash
cd website
npm ci
npm run start          # 默认简体中文
npm run start -- --locale en
npm run build
```

仓库文档的唯一真相仍是根目录 `docs/`。这里的 `docs/intro.md` 只是站点占位页，用户手册落地后再从 `docs/user-guide` 等同步进来。

## 手工发布到 GitHub Pages

在本地构建后，把 `website/build/` 的全部内容作为**一次提交**推送到 `gh-pages` 分支。不要把令牌或其他密钥写进命令、脚本或提交。不要使用 `docusaurus deploy`。

示意步骤（将远程 URL 换成实际仓库地址，按当时是否已有 `gh-pages` 分支调整；以下命令不含任何凭证）：

```bash
cd website
npm ci
npm run build

# 用构建产物建立一次提交并推送到 gh-pages
work=$(mktemp -d)
cp -a build/. "$work/"
cd "$work"
git init
git checkout -b gh-pages
git add -A
git commit -m "Publish docs site"
git remote add origin <仓库远程 URL>
git push -u origin gh-pages
```

若远程已有 `gh-pages` 分支，可将其检出到单独工作树，用本次 `build/` 覆盖后同样只做一次提交再推送。
