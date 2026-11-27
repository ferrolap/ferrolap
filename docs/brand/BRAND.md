# Ferrolap 品牌规范（简版，配合 Logo 定稿 v4 B）

**Logo 定稿 = v4 B「负形 F」**，文件在 [docs/brand/logo/](logo/)。图形只用铁锈橙 `#C2410C` 一种颜色；F 留白处和背景使用白色 `#FFFFFF`（浅色）或 `#0B1120`（深色）；字标 “ferro” 用 `#0F172A` / `#F8FAFC`，“lap” 用钢灰 `#475569` / `#94A3B8`。早期方案曾把 Logo 竖笔设为钢灰（`#64748B` / `#7C8BA1` / `#334155`），定稿已不再用于图形；钢灰只保留在字标 “lap” 和界面中性色里。深色主题背景推荐 `#0B1120`。

## 1. 色彩

### 品牌色

| 名称 | HEX | 用途 |
| --- | --- | --- |
| 铁锈橙 Rust 600（主色） | `#C2410C` | Logo 图形、浅色主题的主按钮与链接 |
| 铁锈橙 Rust 800 | `#9A3412` | 浅色主题的 hover、按下状态 |
| 铁锈橙 Rust 400 | `#FB923C` | 深色主题的链接与强调文字 |
| 铁锈橙 Rust 50 | `#FFF7ED` | 浅色主题的强调背景 |
| 钢灰 Steel 500 | `#64748B` | 界面次要文字（不用于 Logo 图形） |
| 钢灰 Steel 450 | `#7C8BA1` | 深色界面的辅助中性色（不用于 Logo 图形） |
| 钢灰 Steel 400 | `#94A3B8` | 深色主题的次要文字、深色版字标 “lap” |

字标 “lap” 在浅色版使用 `#475569`，在深色版使用 `#94A3B8`。

### 中性色（slate）

`#F8FAFC` `#F1F5F9` `#E2E8F0` `#CBD5E1` `#475569` `#334155` `#1E293B` `#0F172A`

### 语义色与 WCAG 对比度（按正文 AA 标准 4.5:1 检查）

| Token | 浅色主题 | 对比度 | 深色主题 | 对比度 |
| --- | --- | --- | --- | --- |
| bg | `#FFFFFF` | — | `#0F172A` | — |
| surface | `#F8FAFC` | — | `#1E293B` | — |
| text | `#0F172A` | 17.85 ✅ | `#F1F5F9` | 16.3 ✅ |
| text-muted | `#475569` | 7.58 ✅ | `#94A3B8` | 6.96 ✅ |
| primary（链接/按钮） | `#C2410C` | 5.18 ✅ | `#FB923C` | 7.89 ✅ |
| primary 在 surface 上 | `#C2410C` / `#F8FAFC` | 4.95 ✅ | `#FB923C` / `#1E293B` | 6.46 ✅ |
| 按钮文字（白字在 #C2410C 上） | `#FFFFFF` | 5.18 ✅ | — | — |

注意：深色背景上**不要**用 `#C2410C` 排正文或链接（对 `#0F172A` 只有 3.45:1，未达到正文 AA），改用 Rust 400 `#FB923C`。Logo 图形不受这条限制，因为非文本图形只要求 3:1。

### Docusaurus 色值建议（尚未应用到网站）

下列 token 可供后续修改 `website/src/css/custom.css` 时参考。当前站点仍使用占位蓝色 `#1b4f8a`，本变更不修改网站主题。

```css
:root { --ifm-color-primary:#C2410C; --ifm-color-primary-dark:#AF3B0B; --ifm-color-primary-darker:#A5370A;
  --ifm-color-primary-darkest:#882D08; --ifm-color-primary-light:#D5480D; --ifm-color-primary-lighter:#DF4B0E; --ifm-color-primary-lightest:#F1591B; }
[data-theme='dark'] { --ifm-color-primary:#FB923C; --ifm-color-primary-dark:#FA811E; --ifm-color-primary-darker:#FA780E;
  --ifm-color-primary-darkest:#D56204; --ifm-color-primary-light:#FCA35A; --ifm-color-primary-lighter:#FCAC6A; --ifm-color-primary-lightest:#FDC597;
  --ifm-background-color:#0F172A; }
```

深色页面背景若希望与 Logo 深色底对齐，也可考虑使用 `#0B1120`。

## 2. 字体（均为开源、可免费商用）

| 用途 | 字体 | 许可证 |
| --- | --- | --- |
| 字标、英文标题与正文 | Inter（字标为 Bold，已转为路径） | SIL OFL 1.1 |
| 中文 | 思源黑体 Source Han Sans / Noto Sans SC | SIL OFL 1.1 |
| 代码、SQL | JetBrains Mono | SIL OFL 1.1 |

字标中的 Inter 字形已转换为路径，本仓库不收录字体文件。建议的 CSS 字体栈：`Inter, "Noto Sans SC", "Source Han Sans SC", system-ui, sans-serif`；等宽用 `"JetBrains Mono", ui-monospace, monospace`。

## 3. Logo 使用（定稿）

- 文件在 [docs/brand/logo/](logo/)；推荐的 GitHub 组织头像是 [docs/brand/logo/light/ferrolap-avatar-light-1024.png](logo/light/ferrolap-avatar-light-1024.png)。
- 最小尺寸：图形 16px（使用 `favicon-*-16`），横版高 24px。48px 及以下使用像素对齐的专用稿。
- 四周留白至少为方块边长的 1/6。
- 图形只用 `#C2410C` 一种颜色，不要改成按笔画分色，不要拉伸，不要加描边、阴影或渐变，不要去掉列缝（16px 除外）。
