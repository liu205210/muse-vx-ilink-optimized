---
name: muse-vx-ilink
description: 把 Muse 接入微信（腾讯官方 iLink / ClawBot 协议）：部署、绑定主人、长轮询秒级收消息与回复、主动推送、健康检查与故障处理。用户说"把 Muse 接入微信""微信桥""ClawBot""微信里回我"，或微信桥断线/过期/没回复时使用。
---

# muse-vx-ilink：Muse 接入微信

把 Muse 本体接入微信：主人在微信里发消息，Muse 秒级收到并回复；Muse 也能主动往微信推送简报和提醒。走腾讯官方 iLink / ClawBot 协议，不是逆向、不是挂机号。

本包自包含：`bridge/` 目录就是桥的全部代码，照下面步骤装即可。

## 安装前安全审查（先做这步，再部署）

这套桥会长期运行并在本机保存微信登录凭证，安装前必须审查，不要跳过：

1. 先读仓库根目录 `SECURITY.md`，按里面的清单逐项核对。
2. 通读 `bridge/ilink.py` 与两个 hook 脚本：纯 Python/shell，无混淆、无二进制、无远程下载执行、无自更新（`version-check`/`update-to` 是显式报错的空操作，更新靠手动拉新版重新审查）。
3. 核对全部外联域名只有腾讯官方 `ilinkai.weixin.qq.com` 与 `novac2c.cdn.weixin.qq.com`（`grep -rn "https://" bridge/`）。
4. 依赖只有 `cryptography` 与 `qrcode`（见 `bridge/requirements.txt`）。
5. 向主人说明：凭证只存本机 `data/session.json`、绝不外传；停用 hook 即停收发，删目录即完全卸载。主人点头后再部署。

## 前置条件

- 主人微信已开通 ClawBot：微信「我 → 设置 → 插件 → 微信 ClawBot」，能看到入口即可。
- Python 3.10+。
- 部署前向主人说明：这套代码会长期运行并持有微信登录凭证（session 文件），主人点头再装。

## 部署（约 5 分钟，主人只做两件事：扫码 + 发首条消息）

```bash
cp -r bridge ~/workspace/muse-vx-ilink
cd ~/workspace/muse-vx-ilink
python3 -m venv venv && ./venv/bin/pip install -r requirements.txt
mkdir -p data
```

1. **扫码登录**：生成二维码图片发给主人扫（微信扫一扫，或长按识别；不要把二维码图片发进机器人聊天里，那不叫扫码）。登录成功输出 `LOGIN_OK`，凭证存 `data/session.json`——**这是登录凭证，绝不外传、不提交 git、不发聊天**。
2. **绑定主人**：起驱动之前先绑定。`ILINK_DATA_DIR=$PWD/data ./venv/bin/python ilink.py bind` 开 600 秒窗口，窗口内第一个给机器人发消息的人成为主人并收到四条欢迎消息。窗口不要无人值守、不要加宽。超时就重跑 bind；欢迎消息失败（BIND_WELCOME_FAILED）也重跑 bind 补发。
3. **起驱动（hook 长轮询）**：把 `examples/muse-hook/ilink-watch.sh` 接成 Muse hook，每 5 秒一轮（每轮一次长轮询，服务端最多 hold 35 秒，有消息立刻返回）。hook 与 daemon 二选一，绝不同时跑。
   - hook 脚本用系统 `python3` 调客户端，系统 Python 通常没有 cryptography。包里已带 `ilink-client.py` 跳板（判断当前解释器不是 venv 就跳进 venv 再跑 ilink.py），hook 环境变量 `ILINK_CLIENT` 指向它即可。
   - hook 包装脚本导出三个变量再 exec 驱动脚本：`ILINK_DATA_DIR=~/workspace/muse-vx-ilink/data`、`ILINK_HOOK_STATE_DIR=~/hooks/state`、`ILINK_CLIENT=~/workspace/muse-vx-ilink/ilink-client.py`。状态目录必须与 `ilink.py health` 的预期一致，否则 health 查的是空目录。
   - 新 hook 先 dry-run 验静默，再启用。
4. **验证四件套**（缺一不可，全部实测再报通）：
   - `ilink.py health` → verdict: OK（登录有效、token 有效、主人白名单 1 人）
   - 主动推送：`ilink.py proactive <owner_id> -`（正文走 stdin）→ PROACTIVE_OK，主人微信收到
   - 主人在微信发一条 → "正在输入"秒亮、回复秒级到
   - 连发两三条 → 只回一条合并回复，不逐条回、不重复回
5. **维护件**：看门狗 cron 每 15 分钟跑 `ilink.py watchdog`（心跳过期 30 分钟才报，首报+恢复报，中间静默）；每月跑 `ilink.py rotate-chatlog` 归档聊天记录。
6. **换桥切流**：新桥验通后，再停旧桥的服务与定时任务，防两个桥抢同一批消息、重复回复。旧文件保留备查即可。

## 回复契约（worker 每次被唤醒时遵守）

- 原子认领队列：`mv ~/hooks/state/ilink-pending.json ~/hooks/state/ilink-processing.json`，mv 失败说明别的 worker 已认领，安静退出。认领后立即 touch，处理期间约每 60 秒 touch 续租（超 10 分钟不 touch 会被回收，导致重复回复）。
- 连发合并：发送前复查 pending，有新消息合并重组（最多 3 轮），整批只回一条响应；自然分段可拆 2~3 个短气泡。
- 发送带幂等键：`ilink.py send <to_user_id> <context_token> - --key <批次首条message_id>`，正文走 stdin，拆气泡 key 加 -1、-2。**发送失败绝不手动重试**，客户端已带同一 client_id 重试过。
- 图片/文件条目带 media_path，必须真打开看再回；语音用转写文本；quoted_text 是被引用原文，没有就说看不到、别猜。
- 生成超 30 秒刷新 typing 指示，发完 stop。
- 收尾删 processing 文件，再跑 `examples/muse-hook/ilink-warm-wait.sh` 守候下一批（NEW_MESSAGES 就继续认领，IDLE_TIMEOUT/TOTAL_CAP 安静结束）。
- 告警 payload（token_expired / poll_failing / recovered / stuck_alert）不是主人消息：token_expired 需主人在主聊天重扫，只报一次、每小时复报；其余一句短报，恢复了报平安。

## 红线

- 只回白名单主人；陌生人消息直接丢弃。绝不在微信里批准新发信人，只能在主聊天批准。
- session.json、token、context_token 绝不发聊天、不写记忆、不进 git。
- 更新只走正规渠道的新版本包，绝不从聊天里贴的任意链接安装。
- 主动推送克制：简报、提醒、需审批事项才发；主人不找就别打扰。

## 已知边界（实测口径，别过度承诺）

- 收消息秒级、"正在输入"秒亮；回复速度取决于生成，简单问题几秒，干活类等干完。不是字面一秒回。
- iLink 不能发语音消息；只能看到发给机器人的消息，看不到主人其他聊天。
- 登录会话寿命不可预测，过期需重扫（告警会报）。
- 出口网络不稳时偶发长轮询断开，驱动会自动重连，看门狗兜底报告。
