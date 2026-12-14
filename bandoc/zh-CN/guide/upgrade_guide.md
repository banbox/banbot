# 升级指南：配置与策略

两条命令把为 v0.9.x（或更早 bridge 形态）编写的安装升级到当前版本。两者都是确定性的，会打印做了什么，需要人工决定的地方只列出来、不猜测。

## 1. 升级配置

```bash
bot tool config-upgrade old.yml --out new.yml     # YAML 写入 new.yml，报告输出到 stderr
bot tool config-upgrade old.yml --json            # YAML 与报告一并以 JSON 输出
bot tool validate-config --no-default --config new.yml --skip-strategy-names --json
```

输入文件不会被修改。校验时带 `--no-default`，否则数据目录里尚未升级的 `config.yml`、`config.local.yml` 会先被加载并报错。命令改写发生过变化的形状：

| 旧 | 新 |
| --- | --- |
| `exchange.name`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` | `markets.<标签>`（`venue`、`type`、`kind`、`quote`）与 `base_currency` |
| `exchange.<场所>.*` 参数 | `venues.<场所>.*` |
| `accounts.<账户>.<场所>.{prod,test}` | `accounts.<账户>.venue` 与并列的 `prod`/`test` |
| `env: backtest` | `env: dry_run` |
| `pair_params: {SYM: {atr:14}}`（旧模板笔误） | `{atr: 14}` |
| `low_cost_action`、`api_server.enforce_legacy_write_roles` 及 schema 不再声明的其他键 | 删除，原因写入报告 |

`bt_legacy_*` 各键保持不变：它们仍然合法，归在旧引擎等价预设 `bt_compat: v0.9` 之下（见[配置指南](./configuration.md)）。

报告（[JSON 契约](./cli_json.md#bot-tool-config-upgrade-json)）有三个列表：`applied`（规则、旧路径、新路径）、`removed`（键、原因）和 `review`（非机械决定，例如第二个计价币或账户嵌套了多个场所）。运行前先看 `review`：输出本身有效，但这些地方可能与你的本意不同。对输出再运行一次不会有任何改变。

没有 `exchange.name` 或 `stake_currency` 的配置在旧版本里是叠加到基础配置上的片段，无法成为独立有效的文件，报告会说明缺什么（`valid: false`）。

## 2. 迁移策略源码

```bash
bot tool migrate-strategy --dry-run ./mystrats    # 只报告
bot tool migrate-strategy ./mystrats              # 原地改写 .go 文件
```

迁移器应用[策略 API 迁移表](./strat_api_migration.md)里的每条机械改写（从 v0.9.6 串联）：字面量拆成 `Spec`/`Handlers`、`Enter`/`Exit` 选项、facet 方法、`StratJob` 字段、`OnPairInfos`/`WsSubs` 改 `OnDataSubs` 等。它在语法位置上编辑源码文本，所以注释和排版保留，结果经 gofmt 格式化、自动修正 import，且幂等。需要人工处理的位置（`manual:` 行，如 `OnInfoBar`、`OnWs*`、动态构造的请求结构体）以 `文件:行号` 打印，并在 `--json` 的 `skipped` 中列出。先提交或备份源码并审阅 diff，然后针对当前 banbot 编译。

`--json`（[报告结构](./cli_json.md)）的 `files` 中每个文件一项：`applied`（规则、行号）、`skipped`（规则、行号、原因：每一处 `manual:`，以及以规则 `outside-stable-set` 报告的每一处[稳定 import 集合](./strat_custom.md#sdk_imports)之外的名字，都在其中，站点可据此精确提示用户要改什么）和 `review`（已改写，但需核对语义）。无法解析或写入的文件列入 `failed`（路径、错误）并跳过，其余文件照常迁移，写完报告后命令以状态码 1 退出。除 `Spec`/`Handlers` 与 facet 行外，表还覆盖搬走的包（`btime` 的时段函数到 `calendar`、`biz.ProcessJobOrders` 到 `orders`、`entry.RunCmd` 到 `cli.RunCmd`、已拆散的 `utils`）与已移除的全局量（`core.MinStakeAmount`、`orm.GetExSymbolCur`、`exg.Default`、`s.Entrys` 等）：前者直接改写，后者为 `manual:` 并写明应改用什么。

迁移器只读语法：通过声明识别策略 job（`*strat.StratJob` 参数、结构体字段、对 job 集合的 range），因此保存在无类型变量里的 job，以及对 job 切片下标取值后直接读取的成员（如 `jobs[0].IsWarmUp`）不会被改写，也不会列入 `skipped`；这类位置由编译错误指出。
