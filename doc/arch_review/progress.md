# 重构执行进度

按 [../architecture_refactor_plan.md](../architecture_refactor_plan.md) 分波次执行。每个任务在 `.worktrees/w1-<name>`（分支 `refactor/w1-<name>`，基于 `bridge`，不得基于 `main`）完成并自测，经主控 review 后合并到 `bridge`。中断后从本表恢复。

## 撮合统一决策

- 状态：已决策（W1-MATCH，见 [match_decision.md](match_decision.md)）：保持回测专用撮合与 dry_run Paper 撮合分离；第 2 波只做 `execution/sim` 纯搬迁与 `SimBroker` 去实盘分支。
- 约束：回测效率优先；模拟实盘用本地撮合；若统一会损害回测性能，保持回测专用撮合与订单管理分离。

## 第 1 波（阶段 0 + 独立热路径）

| 任务 | 范围 | 条目 | 状态 | 分支/提交 |
|---|---|---|---|---|
| W1-MATCH | biz 本地撮合 vs execution Paper/OHLCProfile（调研+基准，必要时共享纯撮合内核） | BIZ-2, EXE-4 | 已合并 | refactor/w1-match 16760091 |
| W1-INFRA | internal/archtest, internal/lock, internal/registry | XC-1/2/3 护栏, ENT-12 | 已合并 | refactor/w1-infra 64034cd4, 83e8eddb |
| W1-DATA | data/（feeder/provider/spider 热路径、go-deadlock→internal/lock） | DATA-2, DATA-7 | 已合并 | refactor/w1-data 8716b1e3, 59289456；strat 增加 `InfoJobsVersion()`；`syncSymbolState` 仍在 SetSeek/SubTfs |
| W1-ORM | derive/、orm 读取热路径 | ORM-7, ORM-6 | 已合并 | refactor/w1-orm fdc9f1db, 482f0e57 |
| W1-FACTOR | factor/ 顶层 Session 热路径与 helper 合并 | FAC-3(内部部分), FAC-13, FAC-2(子集) | 已合并 | refactor/w1-factor fe5d0fc6..8e5a0bab；遗留：expr 读注册表、fork/commit 写时复制、Batch 稠密列 |
| W1-BIZ | biz/ Trader 账户预解析、死代码、全局注册表 | BIZ-4, BIZ-13, BIZ-11, BIZ-6 | 已合并 | refactor/w1-biz 800993cf, ec41973f, 7378b3ec；遗留进程级：killGuard、approvalNotifier、scriptPreAuthDefault |
| W1-STRAT | strat/、core/、com/ 热路径与残留全局 | FND-5, FND-7(部分), FND-12 | 已合并 | refactor/w1-strat c5cc5045, deba6fbb（mixed 回测补挂 ScriptHost）；遗留：core.AddExitCall/Ctx/StopAll、rpc excCache 全局、FND-6 |
| W1-WEB | web/ 全局状态、分页上限、bt_tasks 卡片、WS 扇出、同源 | WEB-8, WEB-7, WEB-9, WEB-5 | 已合并 | refactor/w1-web 8b69a687..a945011a；CSRF 已复现并修复；遗留：统一游标分页、合并三套 WS |
| W1-ENTRY | entry/、opt/、llm/、rpc/ 死代码与 env 侧信道 | ENT-11, ENT-10(llm), ENT-8, ENT-7(trials.jsonl) | 已合并 | refactor/w1-entry 4fff54a9..；遗留：`normalizeLegacyFlags`（web/dev 仍写单横线参数）、opt 拆包、`BacktestOptions{Mode}`、采样器注册表、bayes 种子 |

## 合并注意

- 合并删除或新增包级全局的分支后，运行 `UPDATE_GLOBALS_ALLOWLIST=1 go test ./internal/archtest/ -run TestGlobals` 刷新白名单并复核差异；消除反向依赖后删除 `layers_test.go` 对应豁免。
