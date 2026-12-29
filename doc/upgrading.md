# 升级依赖 banexg

升级前先对账本副本做启动检查；行为变化见下。

## 账户账本的金额精度（money_scale）

新版 banexg 改了 `Currency.Precision` 的推导（小数位数，8 或场所给出的更细值），同一币种在升级前后可能得到不同的值。账本里的金额是精确十进制，品种描述符里的 `money_scale` 只决定新计算的舍入位数，并参与描述符比较与规则版本哈希。

banbot 的规则（`execution/store/money_scale.go:ReadMoneyScales`）：

- 账本里出现过的品种沿用自己保存的 `money_scale`；同一结算币种首次出现的品种取该币种已存的最大值；账本里没有该币种时才用场所当前精度。已存金额不舍入、不改写。
- 同一品种的两条**持仓**记录（实际持仓、外部持仓、未平 lot）存有不同值时拒绝启动（登记、挂单定义与在途订单之间不一致不拒绝），按报错提示从备份恢复账本，或在场所平仓后换新账本（见下“换新账本”）。
- Hub 的机器人经 `money-scales` 路由向 Hub 取同一组值，所以 Hub 与机器人要一起升级。
- `execution.instruments` 里显式声明的 `money_scale` 仍须与账本一致（不必与场所当前精度一致）。
- Hub 尚无账本、且带凭据读到的币种精度细于机器人公开读到的精度时，注册会以 `money_scale declared X, exchange Y` 被拒绝；在该品种的 `execution.instruments` 条目里加 `money_scale: Y`（只写 `id` 与 `money_scale` 即可，其余单位仍由场所推导）。

## OKX 衍生品账本

新版 banexg 给 OKX 衍生品市场补上了 `Base`/`Quote`（`Product` 随之改变），它们参与规则版本哈希，因此升级前已有 OKX 合约登记的账本会以描述符版本不一致被拒绝启动。没有自动兼容：升级前在场所平仓，升级后用 `tool new-ledger` 换新账本。


## 换新账本（`tool new-ledger`）

账本被拒绝启动（旧合约单位、资金尺度冲突）或现金长期对不上而冻结时，停掉机器人后在运行它的机器上执行：

```
banbot tool new-ledger <数据目录> --name <机器人名> [--dry-run] [--force-with-open-positions] --json
```

`--name` 是配置里的 `name`（账户为该名或 `<名>_*`）。账户账本目录、策略进程记录（`execution/robots/*.json`）和订单库（`orders_<名>.db*`）一起移到 `<数据目录>/execution-archive/<名>-<时间>-*/`，什么都不删除；下次启动开新账本。只移走账本是不够的：进程记录里的游标会超过新账本，机器人一直降级。任一相关锁被持有（机器人在运行）时拒绝执行，不移动任何文件。账本里还有未平仓位或可能仍在场所的订单时拒绝执行（错误码 `open_positions`），逐条列出账户、品种、方向、数量与订单号，这些归档后无人管理；`--dry-run` 在 `data.unmanaged` 里列出同样内容。先在场所核对、平仓撤单或决定自行接管，再加 `--force-with-open-positions` 执行：账本不会因为你在场所手动平仓而清零，因此这种情况下也需要该参数。挂单账本里只在本地等待的软件止损与限价单不在列表中，它们随账本一起失效。名为 `<名>_x` 且有自己订单库的另一个机器人不会被移动。

## 启动检查

`banbot tool check-ledger <ledger.db 或 execution 目录> [--account 名] --json` 只读账本与公开市场数据，不启动、不写入、不取凭据，可与运行中的机器人并存。`data` 为：

```json
{"schema_version":1,"refused":true,"ledgers":[{"path":"…/ledger.db","venue_session":"binance/linear","account":"default","settlement":"USDT","env":"prod","refused":true,
  "problems":[{"code":"old_contract_units","instrument":"BTC/USDT:USDT","message":"…"}],"unchecked":[],"note":"","size_bytes":49152}]}
```

`problems[].code`：`unreadable`、`money_scale_conflict`、`old_contract_units`、`rule_version_changed`（如 OKX 衍生品）、`instrument_mismatch`、`instrument_unusable`。`unchecked` 非空（`money_scale`、`instruments`：账本旁没有 Hub 登记，或场所市场表取不到，原因见 `note`）时 `refused=false` 不代表这些项通过。有账本会被拒时退出码为 2。

`size_bytes` 是账本文件加 `-wal`。达到 1 GiB 时带 `oversized: true` 与 `tables`（占用最多的表：`name`、`bytes` 含索引、`rows`）；大小本身不导致拒绝。

过大的账本（通常是 `exec_plan`：旧版本为每个空闲节拍、每条没有可改内容的平仓命令各存一份计划）不需要手工处理：新版本打开账户时清理几秒，其余在运行中分批完成并归还空间，订单、事件、回执与记账记录不动。清理前卷上要有余量；机器人已删除的账本不会再被打开，确认交易所无遗留持仓与挂单后归档或删除其账户目录即可。不要在账户运行时手工删行或 `VACUUM`。

升级 banexg 前另用脚本对比数字：

```bash
# 账本副本：停机后复制，或 sqlite3 ledger.db ".backup copy.db"；保持每个账户一个目录
scripts/check_ledger_scales.sh /path/to/copy/execution ../banexg /path/to/report
```

参数是账本目录、要升级到的 banexg 源码目录、报告目录。脚本用 `go.mod` 的版本和给定的 banexg 各检查一遍（`entry/ledger_copy_check_test.go`），比较每个账本的余额、持仓、成本与登记校验结果；`diff.txt` 为空且每个账户 `result = "OK"` 才算通过。只读公开市场数据，不使用凭据；`dry_run` 账户会按 Hub 的方式实际启动（模拟场所），真实账户只做品种与数字检查。只有账本旁带 `host-declaration-v1.json` 的 Hub 账户会做品种校验。本机时钟须已同步（场所行情时间超前本机 1 秒以上且场所没有时钟接口时启动会失败）。

## 脱离托管运行：解除下单租约绑定

Hub 账户把实盘机器人的下单租约文件绑定到它的策略并持久化（见 [06](project/06_execution.md)「下单租约」）。没有租约启动、而账本里还留着别的运行的绑定时，启动以 `lease_bound` 失败。仍由站点托管的机器人，从站点启动即带着租约。把机器人从站点搬走、改为手工运行时：

```bash
banbot tool release-lease <数据目录> --name <机器人名> --dry-run --json   # 列出绑定
banbot tool release-lease <数据目录> --name <机器人名>                    # 解除
```

先停掉机器人和拥有该账户的 `bot hub`。任一账本锁被持有时拒绝（`robot_running`），任一绑定的租约仍有效时拒绝（`lease_valid`：原来的机器人视为还活着，先让续写租约的一方停下并等它过期），两种情况都什么都不改。只删除绑定，持仓、订单与保护单不动；每次解除向账本旁的 `lease-release.jsonl` 追加一行。解除后手工运行的进程不受任何租约约束，须确认站点上没有同一机器人还能被启动。

## 线性合约的合约乘数

banexg 对线性加密合约的数量一律用标的币，适配器自行换算张数。banbot 旧版本又把场所的合约乘数乘了一次：OKX、Gate、KuCoin、HTX、MEXC 上合约乘数不为 1 的线性合约（BTC 合约乘数小于 1，部分小币大于 1），真实账户与模拟盘的时序账本里成本、名义金额、保证金、风险额度和盈亏按该倍数出错；按资金定仓的订单实际下单量是预期的 1/乘数 倍（OKX BTC 为 100 倍，Gate BTC 为 10000 倍），`MaxNotional` 等上限用同一错误单位，拦不住。显式给 `Amount` 的订单数量正确，只有金额类数字错。反向合约的真实账本把面值当作标的币金额、成交价记为 1。

现在乘数为 1。账本里保存过按旧乘数描述的品种（记过账的，或只在 Hub 登记过、从未成交的）会让启动失败，没有自动改写：

```bash
banbot tool check-ledger /path/to/execution --json    # 只读；与启动同一套检查，problems[].code=old_contract_units 给出品种与乘数
```

1. 停机，在场所核对每个受影响品种的真实持仓、挂单与止损单（账本的金额与盈亏不可信，数量以场所为准；只有登记、从未成交的品种没有持仓可核对），手动平掉或自行接管。
2. `banbot tool new-ledger <数据目录> --name <机器人名> --force-with-open-positions`（账本仍记着已手动处理的持仓，故需该参数）：账本、进程记录与订单库一起归档（历史记录保留原值，金额需按上面的倍数解读），下次启动开新账本。只移走账本目录会让机器人一直降级。
3. 在 `execution.instruments` 里显式写过 `contract_size` 的，改为 1 或删掉单位字段。
4. 品种主表在下一次同步市场时写入乘数 1 的新版本。回测在受影响品种上的数量口径变为标的币，最小下单量与步长按场所实际值生效，结果会与旧版本不同；旧回测报告里的数量是“张数口径”。

Binance U 本位、Bybit、Bitget、BingX、Kraken、Deribit、Hyperliquid 等合约乘数为 1 的市场不受影响。

## 币本位（反向）合约

币本位合约可以在真实账户（`env: prod`、`test`）交易。账户的结算币是合约的结算币（如 `BTC`），`base_currency` 必须写这个结算币（否则 `execution_settlement_ambiguous`），`stake_amount`、`wallet_amounts` 按币计；一份配置只能交易一种结算币的反向合约。账本按张数和结算币记账，场所成交回报须带均价。下单、成交与手续费回报的处理只以离线假场所验证过，首次实盘请用小额核对账本与场所。

## 期权数量单位

banexg 的加密期权数量以标的币数计，账本按“数量 × 权利金”记账，合约乘数为 1。`TestBanexgOptionQuantityUnits`（`execution/venue/banexg_option_units_test.go`）在 banexg 改变单位时失败。
