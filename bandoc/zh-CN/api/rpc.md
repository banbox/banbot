---
title: "notify/channel 包"
---

通知和远程控制通过每个 Runtime 的 channel.Session 绑定任务，避免通知频道、订单管理器、钱包或语言配置跨任务串用。

本页属于宿主/引擎 API，不在[策略稳定 import 集合](../guide/strat_custom.md#sdk_imports)内，签名可能随版本调整；策略代码只依赖稳定集合。

## Session

`NewSession(snapshot *config.Spec, accounts map[string]*config.AccountConfig) *Session` 根据配置快照和执行账户创建会话。`Core`、`Clock`、`Orders`、`Wallets` 字段必须绑定同一任务；通知消息和远程命令使用这些实例依赖。

`Session.Start(ctx context.Context) error` 构造已配置频道并启动消费；`Notify(ctx, msg notify.Message) error` 发送消息（`notify.SendMap(ctx, session, values)` 从 map 构造），`SetScripts(provider)` 绑定该任务的脚本命令提供者。`Stop`、`Join`（`Close` 等同 `Join`）与 Runtime 生命周期连接，关闭后不再接纳发送，等待已接纳消费者。SMTP sender 从会话 mail 配置构造，不使用另一个 Runtime 的全局 mail 设置。

渠道可全局配置，也可经 `accounts.<账户名>.rpc_channels` 引用全局渠道并按账户覆盖，生成的渠道名为 `<name>_<账户名>`（`no_trade` 账户跳过）。支持 Telegram、企业微信和 email 渠道；`webhook` 是消息内容模板配置，并非通用 HTTP 发送渠道。远程交易指令使用所属会话的订单/钱包接口，不是查找“当前 Runtime”。实盘任务的通知和定时任务消息经所属 Session 发送，channel 包没有包级发送函数或进程默认渠道。

`NotificationChannels(cfg, account) []NotificationChannel` 列出一个账户生效的渠道，`TestNotifications(ctx, cfg, account) []NotificationTestResult` 向这些渠道发送固定测试消息并返回各渠道结果。

`RegisterChannel(chlType, Factory)` 在 init 中注册自定义渠道类型（重复类型 panic）。`StartSignalPush(state, cfg *config.SignalPushConfig, botName, proxy, logger) *SignalPusher` 启动信号推送队列，`Enqueue` 入队、`Stop` 停止；不在下单路径上拨号。

本地 Session/lifecycle 测试不表示真实邮件或通知平台验收。见[runtime](runtime.md)。

用户配置与完整示例见[消息通知](../guide/notifications.md)。
