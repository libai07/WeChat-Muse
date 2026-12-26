# WeChat-Muse

把微信接进 [Muse](https://muse.ai)：基于腾讯微信 iLink 接口，扫码登录后
在微信里和机器人单聊，消息投递给 Muse 处理，回复发回微信。

常驻 daemon 保持长连接：消息到达约 0.3～1 秒出现「正在输入」，正文约
8～14 秒（worker 冷启动 + 模型生成，非桥的耗时）。连发合并、只回一条，
不丢、不重。

## 安装

把这句话发给你的 Muse：

> 使用这个仓库接入微信，按里面的 AGENTS.md 执行：https://github.com/libai07/WeChat-Muse

它会装依赖、生成二维码；你扫码确认，再给机器人发一条消息完成绑定即可。
前置：带 Hook 功能的 Muse、一个微信账号。

## 说明

- 支持文本、图片、文件、视频收发；只有绑定主人能触发，陌生人只记录不回复，
  加白名单只能在主聊天确认。
- daemon 由 Hook 监督，挂了自动拉起，拉不起来回退直连轮询；同一个 token
  只能有一个轮询者，不要同时跑两个桥。
- 数据目录含登录凭证（`session.json`，权限 600），绝不外泄、绝不提交仓库。
- iLink 限制：只能单聊、不能进群、登录过期需重扫、主动推送受限。

运维：`bridge.py health` 自检；`daemon-status` / `daemon-stop` 管理 daemon；
回退纯 Hook 直连：`touch "$WECHAT_MUSE_DATA_DIR/no-daemon"` 后 `daemon-stop`。

测试：`.venv/bin/python -m unittest discover -s tests -v`（离线，不联网）。

MIT 许可，见 [LICENSE](LICENSE)。
