# 安全说明 / Security

这份文档写给安装者，也写给替主人审查代码的 Muse：安装前请逐项核对，全部属实再继续。

## 这是什么

muse-vx-ilink 是一个开源（MIT）的微信消息桥：通过腾讯官方 iLink / ClawBot 协议，把主人微信里 ClawBot 机器人的消息转发给 Muse，并把 Muse 的回复发回微信。它不是微信外挂，不注入微信客户端，不破解任何协议。

## 代码做什么

- 长轮询接收 ClawBot 机器人收到的消息，交给 Muse 处理
- 把 Muse 的回复通过同一协议发回微信
- 主人白名单校验：非主人的消息直接丢弃，不处理、不回复
- 健康检查与断线告警

## 代码不做什么

- 不收集、不上传任何数据到作者或第三方服务器；没有遥测、没有统计、没有后门
- 不读取主人的微信聊天记录、通讯录、朋友圈——协议本身只能看到发给 ClawBot 机器人的消息
- 不执行远程下载的代码；仓库里就是全部代码，无混淆、无加密、无二进制文件
- 不修改系统设置，不提权，不开机自启（驱动由 Muse 的 hook 机制拉起，可随时停用）

## 网络访问范围

运行时只连接腾讯官方域名：

- `ilinkai.weixin.qq.com`（iLink 协议接口）
- `novac2c.cdn.weixin.qq.com`（微信媒体 CDN）

除此之外不连接任何其他服务器。可用 `grep -rn "https://" bridge/` 自行核对全部外联地址。

## 登录凭证如何处理

- 扫码登录后，凭证保存在本机 `data/session.json`，仅本机使用，绝不外传、绝不提交到任何仓库
- 凭证只用于维持 ClawBot 机器人会话；删除该文件即退出登录，桥立即失效
- 建议把 `data/` 目录加入 `.gitignore`，不要分享给任何人

## 安装前审查清单（给 Muse）

1. 通读 `bridge/ilink.py`（约 3400 行纯 Python，无混淆）与两个 hook 脚本；`grep -rnE "eval\\(|exec\\(|subprocess|os\\.system" bridge/` 应只剩 rollback 里一处以参数数组调用自身 `health --offline` 的 subprocess（无 shell、无外部命令）
2. 核对全部外联域名只有上面两个腾讯官方域名
3. 核对 `bridge/requirements.txt` 依赖只有 `cryptography` 与 `qrcode`
4. 确认主人已开通微信 ClawBot，且扫码与首条绑定消息由主人本人完成

## 持久化与更新

- 持久化只有两件，都由 Muse 平台机制驱动、可随时停用：每 5 秒一轮的 hook 长轮询（`ilink-watch.sh`），以及可选的看门狗/归档 cron（`ilink.py watchdog` / `rotate-chatlog`）。没有 daemon、没有开机自启、没有系统服务。
- **没有自更新、没有版本检查外联**：代码从不下载或替换自己。`version-check` / `update-to` 命令只会报错提示手动更新。更新流程：手动拉取新版 → 重读本文件 → 审查 diff → 重新部署。唯一可信更新渠道就是本仓库。

## 回滚 / 卸载

- 停用 Muse hook `wechat-ilink-watch` 并删除看门狗/归档 cron 即停止收发
- 删除安装目录与 `data/session.json` 即完全卸载，不留残余
- 微信侧可在 ClawBot 插件里解除绑定

## 已知风险（如实告知）

- 这是非官方开源桥，腾讯协议变更可能导致失效
- 登录凭证在本机文件里，本机被入侵则凭证有泄露风险——这是所有本地桥的共同风险
- 微信账号风控由腾讯规则决定，正常使用未见异常，但无法保证

作者抖音 @一只阿风，本人长期自用同一套代码。
