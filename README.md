# Rousi Pro 辅种

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![MoviePilot](https://img.shields.io/badge/MoviePilot-v2%20%7C%20v3-blue.svg)](https://github.com/jxxghp/MoviePilot)

为 [Rousi Pro](https://rousi.pro) 打造的 MoviePilot 辅种插件。把下载器里**已经完成**的种子，按文件内容哈希（`info_hash`）与站方资源比对，命中就自动补进 Rousi Pro 的种子一起做种——文件不重下，只多一份上传。

## 亮点

- **认内容，不认编号**：靠 `info_hash` 反查站方当前种子，不依赖会失效的旧数字 ID
- **配置极简**：一把站方 API Key + 勾选下载器，其余交给插件
- **零重复下载**：命中后直接校验做种，磁盘文件原地复用
- **Key 不落盘明文**：只走 `Authorization: Bearer` 请求头，不拼进下载链接或日志
- **界面自有风格**：深色信号台设计，运行页与配置页分开，状态一眼可读

## 版本兼容

同时支持 **MoviePilot v2 与 v3**：插件清单遵循 v2 规范（`package.v2.json` + `plugins.v2/`），v2/v3 均可从插件市场直接安装；多下载器枚举优先调用 v3 的 `DownloaderHelper`，老版本自动降级到默认 qB/TR 实例。已在 MoviePilot v3.3.10 + qB 5.3.2 + Transmission 4.1.5 环境实测跑通。

## 工作流程

```
扫描已完成种子  →  提取 info_hash  →  站方 API 反查
      ↑                                      │
      └──── 回填下载器并打标签 ← 命中当前种子 ─┘
```

1. 读取 MoviePilot 已配置的 qBittorrent / Transmission 里**已完成**的种子；
2. 批量把 `info_hash` 交给站方开放 API 反查当前种子；
3. 命中后取回 `.torrent`，加回原下载器并打上 `Rousi Pro辅种` 标签，跳过重复下载直接做种；
4. 每轮按 cron 调度，可设每小时上限、跳过校验、失败下轮重试。

## 快速开始

### 方式一：插件市场（推荐）

MoviePilot → 设置 → 插件市场 → **添加仓库**，填入本仓库地址，同步一下：

```
https://github.com/fandongfox/moviepilot-plugin-rousi
```

![在插件市场添加本仓库地址](screenshots/plugin-repo.png)

刷新后找到「Rousi Pro 辅种」，安装并启用：

![插件市场里的 Rousi Pro 辅种卡片](screenshots/plugin-card.png)

## 界面预览

深色信号台风格，运行页与配置页分开：本轮补种、跳过/已有、失败/待重试一眼可读，另有辅种链路、连通性巡检与本轮明细时间线。

![Rousi Pro 辅种运行页](screenshots/plugin-dashboard.png)

### 方式二：一键脚本

在跑 MoviePilot 的宿主机上执行：

```bash
curl -fsSL https://raw.githubusercontent.com/fandongfox/moviepilot-plugin-rousi/main/install.sh | bash
# 卸载
curl -fsSL https://raw.githubusercontent.com/fandongfox/moviepilot-plugin-rousi/main/install.sh | bash -s uninstall
```

容器重建后需重跑一次；想跟随版本更新请用方式一。

## 配置

首次打开设置页只需两处：

| 配置项 | 说明 |
|---|---|
| **API Key** | 优先自动读取 MoviePilot「站点管理」里 Rousi Pro 站的 `apikey`，也可手填兜底。在 rousi.pro「账户设置 → API Key」创建，scope 勾选 `profile:read`、`torrent:read`、`torrent:download` |
| **辅种目标下载器** | 从 MoviePilot「设置 → 下载器」已配置的实例里多选，种子只补进选中的下载器 |

其余项按需调整：运行间隔（cron）、每小时上限、辅种标签、校验与降级重试策略。Key 失效时插件会发一条站内提醒，更新 Key 后保存配置即自动恢复。

## 接口说明

插件只调用 Rousi Pro 站方开放 API：`GET /api/v1/profile`（连通检测）、`GET /api/v1/torrents/hashes`（哈希反查）、`GET /api/v1/torrents/{id}`（取短时 `download_url`）。反查参数契约以站方仓库 `docs/integrations/API_V1.md` 为准，适配点集中在 `_lookup()` 与 `_normalise_match_rows()` 两处。

## 隐私与安全

仓库不含任何凭据。API Key、下载器账号密码仅保存在你自己的 MoviePilot 实例中；Key 只在请求头里使用，不写入下载 URL、不回显站点账号名、不进入日志。

## 许可与致谢

[MIT](./LICENSE)。本项目由上游 MIT 许可的辅种插件 v0.14.0 改造而来，保留原作者版权署名，详见 LICENSE。
