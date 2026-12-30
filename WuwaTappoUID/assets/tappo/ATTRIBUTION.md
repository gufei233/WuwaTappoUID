# 开箱图参考与素材

开箱布局参考 Loping151/XWUIDCollection 的 `wwtappo/templates/draw.html` 与 `common.css`。

此目录的背景、Logo、卡框、装饰、字体和 `catalog.json` 来自该仓库，下载于 2026-10-30：
https://github.com/Loping151/XWUIDCollection/tree/main/wwtappo

字体内部名称为 975Maru SC Bold。素材及字体权利归其各自权利人；上游当时未提供仓库级 LICENSE。
Pillow 排版实现位于 `utils/chest_card.py`；实际物品原图仍使用插件已有的官方资源下载清单。

0.1.15 的图鉴/背包布局参考同仓库 `templates/atlas.html`，新增 tile_common/uncommon/rare/epic.webp 与 tile_mask.png；Pillow 实现在 utils/atlas_card.py。

`wt信息` 角色名片使用的底纹、圆拱底座、光环、彩带、皇冠、迷你宝箱、休眠 Z 图标、表情珠光效与星光点缀（`card_*.webp`、`pet_*.webp`、`emote_dot_*.webp`、`title_sparkle.webp`）提取自 WuwaTappo 1.0.7 客户端界面素材，仅用于插件卡片排版展示。
