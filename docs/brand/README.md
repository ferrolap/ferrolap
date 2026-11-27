# Ferrolap Logo（定稿：v4 B「负形 F」）

本目录存放 Ferrolap 官方 Logo 与品牌规范。配色与字体说明见 [BRAND.md](BRAND.md)。定稿预览：

![Ferrolap Logo 定稿预览](preview/ferrolap-logo-final-preview.png)

## 寓意

- 一整块圆角的**铁锈色数据块**，F 用留白挖出来：ferro = 铁，铁锈橙也呼应 Rust 语言。
- 右侧两道竖向**列缝**把这块切出两根细列，表示列式存储的列分段，也暗示 MPP 的并行切分。
- 图形只用一种颜色，不按笔画分色，也不是粗横块拼成的 F。字标里的 “lap”（取自 OLAP）用钢灰。

## 色值

| 用途 | 白底版 | 深色底版 |
| --- | --- | --- |
| 铁锈橙（图形，主色） | `#C2410C` | `#C2410C` |
| 背景 / F 留白处的颜色 | `#FFFFFF` | `#0B1120` |
| 字标 “ferro” | `#0F172A` | `#F8FAFC` |
| 字标 “lap”（钢灰） | `#475569` | `#94A3B8` |

对比度（WCAG）：白底上的 `#C2410C` 为 5.18:1，深底上为 3.64:1（图形要求 ≥ 3:1，达标）；字标对比度都在 7:1 以上。

字标使用 Inter Bold，许可证为 SIL OFL 1.1。字形已转为路径，本仓库不收录字体文件，所有 SVG 也不依赖外部字体或图片。

## 推荐的 GitHub 组织头像

推荐上传 **[docs/brand/logo/light/ferrolap-avatar-light-1024.png](logo/light/ferrolap-avatar-light-1024.png)**：白底，方块放大到画布的 72%。GitHub 会把头像裁成圆形，方块的圆角仍在圆内，离圆边至少 14px（按 512 计），浅色、深色界面下都清楚，40px 小头像也认得出。

深色社区（例如 Discord 服务器图标）可以使用 [docs/brand/logo/dark/ferrolap-avatar-dark-1024.png](logo/dark/ferrolap-avatar-dark-1024.png)。

未采用「铁锈色满版底 + 白色 F + 列缝」的方案：列缝被圆形切断后像条纹球。

## 几何与小尺寸稿

- F 的比例与光学居中：竖笔宽 0.175，上横 0.375 × 0.17，中横 0.295 × 0.155，中横略微下移（y 0.455）。F 左边留白 0.17，F 右端到第一道列缝 0.16，两侧大致相等。F 内外圆角统一为 0.2 × 笔宽。
- 方块：圆角 12%，主体占 70%，列缝宽 3.5%，两根细列等宽。
- 按像素对齐的小尺寸稿：
  - 48px：方块 32px、圆角 4px，两道 1px 列缝，F 的笔画 5–6px。
  - 32px：简化为一道列缝。
  - 16px：不留列缝，只保留方块和 F。
- 横版另提供透明底 SVG；PNG 已合成到对应背景色上，避免边缘出现半透明白线。

## 文件清单

`docs/brand/logo/light/` 与 `docs/brand/logo/dark/` 结构相同，下面以浅色版为例：

```
ferrolap-mark-light.svg              图形（512 画布，带背景）
ferrolap-mark-light-transparent.svg  图形（透明背景）
ferrolap-mark-light-1024.png / -512.png / -256.png
ferrolap-mark-light-48.svg / -48.png 48px 像素对齐专用稿
favicon-light-32.svg / .png          32px，一道列缝
favicon-light-16.svg / .png          16px，无列缝
ferrolap-lockup-light.svg / -transparent.svg / -1024w.png   横版：图形 + 字标
ferrolap-avatar-light.svg / -1024.png / -512.png            GitHub 头像版
```

## 使用规则

- 最小尺寸：图形 16px（使用 `favicon-*-16`），横版高 24px。48px 及以下使用像素对齐的专用稿。
- 四周留白至少为方块边长的 1/6。
- 图形只用 `#C2410C` 一种颜色，不要改成按笔画分色，不要拉伸，不要加描边、阴影或渐变，不要去掉列缝（16px 除外）。

## 站点落地建议（后续步骤，本仓库网站尚未改动）

Docusaurus 的 `themeConfig.navbar.logo` 可以使用 `src: img/ferrolap-mark-light.svg`、`srcDark: img/ferrolap-mark-dark.svg`。favicon 可以使用 `favicon-light-32.png`，或者把 32 和 16 两个尺寸合成一个 `.ico`。具体色值建议见 [BRAND.md](BRAND.md)。这些只是后续落地建议，本文档不修改 `website/` 主题、导航或 favicon。

## 简要沿革

早期方案中，v3 因形似 FILA 被否。随后在 v4 的多个方向中选定 **B「负形 F」** 作为定稿。过程稿与第三方对照图不收入本仓库。
