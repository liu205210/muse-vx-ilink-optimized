# muse-vx-ilink-optimized

> 优化 fork，上游：https://github.com/Afeng-ovo/muse-vx-ilink（MIT，作者抖音 @一只阿风）。改动只在 `bridge/ilink.py` 的联系人读写修复与媒体下载超时、`bridge/examples/muse-hook/ilink-warm-wait.sh` 的守候默认值，另加回归测试与 CI，详见 [OPTIMIZATIONS.md](OPTIMIZATIONS.md)。其余内容与上游一致。

# muse-vx-ilink

把 Muse 接入微信：微信里发消息，Muse 秒级收到并回复；Muse 也能主动往微信推送简报和提醒。走腾讯官方 iLink / ClawBot 协议。

## 怎么用

把这句话发给你的 Muse：

```
帮我用 muse-vx-ilink 把微信接入你：https://github.com/Afeng-ovo/muse-vx-ilink
```

剩下的 Muse 全包：装依赖、出二维码、绑定、起驱动、验证。你只做两件事：**扫码**，然后**给机器人发首条消息**完成绑定。全程约 5 分钟。

前提：微信已开通 ClawBot（微信「我 → 设置 → 插件 → 微信 ClawBot」能看到入口）。

## 效果

- 长轮询秒级收消息，"正在输入"秒亮
- 连发几条只回一条合并回复，防重复发送
- 主人白名单，陌生人消息直接丢弃
- 主动推送：简报、提醒、待审批事项直接发到微信
- 断线/登录过期自动告警，恢复了报平安

部署细节、回复契约与已知边界见 [SKILL.md](SKILL.md)。

## 安全吗？

开源 MIT，全部代码就在仓库里，无混淆、无二进制、无遥测。运行时只连接腾讯官方 iLink 域名，登录凭证只保存在你自己机器的本地文件里，绝不外传。安装前请让你的 Muse 先读 [SECURITY.md](SECURITY.md) 并逐项审查代码——审查清单、网络范围、卸载方法都写在里面。审查通过再装，任何一步都可回滚。

抖音 @一只阿风 出品。
