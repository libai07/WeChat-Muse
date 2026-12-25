# muse-wechat

极简 Muse 微信桥接自用版：基于腾讯官方 iLink 协议，纯 Hook 驱动，支持文本、图片、文件、视频收发，无废话、无拆气泡、无多余推送。

## 目录结构

- `muse_wechat.py`：核心客户端（~400 行，扫码/绑定/长轮询/文本与媒体加解密收发/防重发）
- `hook/watch.sh`：Muse Hook 轮询脚本（~60 行）
- `AGENTS.md`：给 Muse 读取的部署与回复规范
- `requirements.txt`：唯一依赖 `cryptography>=41`

## 使用方式

推到你自己的 GitHub 仓库后，在 Muse 主聊天发一句：

> 用这个仓库接入微信，按里面的 AGENTS.md 执行：https://github.com/libai07/muse-wechat
