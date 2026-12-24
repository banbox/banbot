# 升级依赖 banexg

升级前先对账本副本做启动检查；两项行为变化见下。

## 账户账本的金额精度（money_scale）

新版 banexg 改了 `Currency.Precision` 的推导（小数位数，8 或场所给出的更细值），同一币种在升级前后可能得到不同的值。账本里的金额是精确十进制，品种描述符里的 `money_scale` 只决定新计算的舍入位数，并参与描述符比较与规则版本哈希。

banbot 的规则（`execution/store/money_scale.go:ReadMoneyScales`）：

- 账本里出现过的品种沿用自己保存的 `money_scale`；同一结算币种首次出现的品种取该币种已存的最大值；账本里没有该币种时才用场所当前精度。已存金额不舍入、不改写。
- 同一品种在未平的持仓/登记里存有两个不同的值时拒绝启动，按报错提示从备份恢复账本，或在场所平仓后删除该账本。
- Hub 的机器人经 `money-scales` 路由向 Hub 取同一组值，所以 Hub 与机器人要一起升级。
- `execution.instruments` 里显式声明的 `money_scale` 仍须与账本一致。
- Hub 尚无账本、且带凭据读到的币种精度细于机器人公开读到的精度时，注册会以 `money_scale` 不一致被拒绝；在 `execution.instruments` 里声明该值。

## OKX 衍生品账本

新版 banexg 给 OKX 衍生品市场补上了 `Base`/`Quote`（`Product` 随之改变），它们参与规则版本哈希，因此升级前已有 OKX 合约登记的账本会以描述符版本不一致被拒绝启动。没有自动兼容：升级前在场所平仓，升级后用新账本。

## 启动检查

```bash
# 账本副本：停机后复制，或 sqlite3 ledger.db ".backup copy.db"；保持每个账户一个目录
scripts/check_ledger_scales.sh /path/to/copy/execution ../banexg /path/to/report
```

参数是账本目录、要升级到的 banexg 源码目录、报告目录。脚本用 `go.mod` 的版本和给定的 banexg 各检查一遍（`entry/ledger_copy_check_test.go`），比较每个账本的余额、持仓、成本与登记校验结果；`diff.txt` 为空且每个账户 `result = "OK"` 才算通过。只读公开市场数据，不使用凭据；`dry_run` 账户会按 Hub 的方式实际启动（模拟场所），真实账户只做品种与数字检查。只有账本旁带 `host-declaration-v1.json` 的 Hub 账户会做品种校验。本机时钟须已同步（场所行情时间超前本机 1 秒以上且场所没有时钟接口时启动会失败）。

## 期权数量单位

banbot 账本按“数量 × 合约乘数 × 权利金”记账。部分 banexg 版本的期权数量以场所张数计，另一些（含 `main` 的 `option_units.go`）以标的币数计，后者会使乘数被算两次。因此 `execution/venue/banexg_instrument.go` 拒绝合约乘数不为 1 的加密期权。`TestBanexgOptionQuantityUnits`（`execution/venue/banexg_option_units_test.go`）在 banexg 改变单位时失败；接入新单位前须先去掉账本对期权数量的乘数，再放开拒绝。
