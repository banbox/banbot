---
title: "配置"
---

banbot有非常丰富的配置选项，默认情况下，这些都是通过`yaml`配置文件配置的。

完整字段参考及可选的因子、账户、历史回放示例统一维护在 [doc/config.yml](https://github.com/banbox/banbot/blob/main/doc/config.yml)。各 key 的变化见[升级指南](./upgrade_0_4.md)。可选示例需按运行模式选择，并填入实际资源。

## 数据目录

普通入口默认需要数据目录：使用 `--datadir /path/to/data`，或设置环境变量 `BanDataDir`；显式参数优先。默认读取目录中存在的 `config.yml`、`config.local.yml`。

使用 `--no-default --config /absolute/config.yml` 可跳过默认文件；仅提供显式配置时，配置加载本身不要求数据目录。但 `@`/`$` 前缀的配置路径仍需要数据目录，输出、存储及运行命令还可能有自己的目录要求。不要把加载成功等同于资源已就绪。

数据目录可以保存多个 YAML；回测默认在其 `backtest` 子目录输出报告。

## Yaml配置文件
banbot可以从命令行参数中接收若干个配置文件路径，后面的配置文件如果有和前面相同的配置，前面的会被覆盖。
您可以将配置文件分为多个部分，依次传入，方便维护。

#### 默认配置文件
banbot会尝试从数据目录下默认读取两个配置文件：`config.yml`和`config.local.yml`。
您可直接创建这两个配置文件，在启动banbot时无需传入，将会自动读取。

`config.yml`中建议存放比较全的不需要经常修改的默认配置。  
`config.local.yml`中建议存放本地相关的配置，如交易所api/secret，api_server等配置。


## 配置分层与覆盖

加载顺序为：数据目录的 `config.yml` → `config.local.yml` → 按出现顺序重复传入的 `--config` → `--config-data` 内联 YAML → 命令支持且显式传入的 CLI 覆盖。`--no-default` 只跳过前两个文件。不要依赖未传入的 flag 默认值覆盖 YAML。

```bash
bot backtest --datadir /path/to/data --config base.yml --config experiment.yml --pairs BTC/USDT
bot backtest --datadir /path/to/data --no-default --config experiment.yml
```

映射通常按字段合并；列表由后层替换。`run_policy`、`wallet_amounts`、`fatal_stop`、`historical_coverage` 整块替换，因此覆盖 `run_policy` 时要提供完整策略列表。后层声明 `timerange` 会取代前层 `time_start/time_end`，反之亦然。

配置只接受单文档、根为 mapping、无重复键的 YAML，不支持 JSON 配置。字符串值里的 `${VAR}` 在 YAML 解码后展开，未设置的变量报错（见[凭据与环境变量](#凭据与环境变量)）。普通加载不会迁移、备份或改写文件。

配置键按声明校验：任何结构化层级上的未知键都会在加载时报错并给出最接近的已知键（`database.urll is not a configuration key (did you mean "url"?)`），枚举与范围越界同样报错；以 `x-` 开头的根键被忽略，可用来存放 YAML 锚点（`x-common: &common {...}`）。策略参数、`venues`、`options` 等开放 map 接受任意键。默认值在为 Runtime 准备运行时生效；每个值都保留来源（文件、内联、`cli`、`default` 或 `${VAR}` 展开）供 Web 预检显示。见本页末尾生成的配置键参考与 `doc/config.schema.json`。

配置文件路径的 `@` / `$` 前缀表示数据目录；在 shell 中使用引号保护 `$`。因子归档和执行存储等配置字段的相对路径按最终提供该字段的配置文件定位，不统一按最后一个文件定位。

## 凭据与环境变量

**环境变量引用。** 命令行下，任一配置层（文件、`--config-data`、stdin）的每个字符串值都可引用进程环境，这是对外承诺的语法（解析配置的库调用方须自行选择展开策略，见下文「展开策略」）：

| 写法 | 含义 |
| --- | --- |
| `${VAR}` | `VAR` 的值；未设置或为空是错误 `env_var_missing`，报错只含字段路径和变量名，不含任何值 |
| `${VAR:-默认}` | `VAR` 的值，未设置或为空时取默认 |
| `$${` | 字面量 `${`（转义）；单独的 `$` 与 `$VAR` 不展开 |

展开发生在 YAML 解码之后，只作用于值：映射键、注释与 YAML 结构不展开，展开出来的文本也不能改变文档结构。未加引号的标量按展开后的文本定型（`port: ${PORT}` 得整数），加引号的保持字符串；含 `$` 的 bcrypt 哈希请写成 `"${HASH_VAR}"`。合并后的字段若被后面的层覆盖，被覆盖层里的占位符不需要变量（`config.yml` 写 `${VAR}`、`config.local.yml` 写字面值是合法的）。引用语法不合法（如 `${A-B}`、缺少 `}`）报 `env_var_invalid`。两个错误码都是类型化问题，`tool validate-config` 会在 `problems` 中给出。`venues.<id>`、`accounts.<name>.prod/test`、`database.url`、通知渠道与 `llm_models` 的凭据都用同一语法；`tool config-upgrade` 保留 `${VAR}` 原文，不写入展开后的值。

**展开策略。** 谁能让 `${VAR}` 读到进程环境，由解析方决定，而不是由配置文本决定：

| 策略 | 谁用 | `${VAR}` 的行为 |
| --- | --- | --- |
| 全部展开（`config.EnvExpandAll()`） | 命令行（默认）、Web 服务自己的 `--config` 文件 | 读整个进程环境 |
| 禁用（`config.EnvDisabled()`，零值） | 解析不是自己写的配置的宿主；Web 请求提交的配置（默认）；已存快照 | 每个引用都是错误 `env_expand_disabled`（字段仍被生效层提供时才致命；`$${` 转义仍可用，已存快照解析时降为警告） |
| 保留原文（`config.EnvKeepLiteral()`） | 只存储、重新展示配置而从不运行它的宿主 | `${VAR}` 作为普通文本原样保留，无问题；得到的 `Spec` 标记为不可运行（`env_literal_not_runnable`），写出时不转义 |
| 允许名单 / 查询函数（`config.EnvAllow(names...)`、`config.EnvLookup(fn)`） | 只想让用户引用少数变量的宿主 | 只读名单内（或 `fn` 返回）的变量，其余按未设置处理（`env_var_missing` 或取默认值） |

命令行：`--no-env-expand` 改用「禁用」。每个读取配置（`--config`/`--config-data`）的命令都有这个参数，由 `cmdkit.EnvFlag` 统一提供：运行类命令（`backtest`、`trade`、`hub`、`optimize`、`bt-opt`、`research`、`kline`/`data`/`series`/`tick`/`live` 的各子命令等）、`tool` 下的查询与校验命令（`validate-config`、`check-account`、`symbols`、`markets`、`bars`、`fx-rates`、`inspect`、`config-upgrade`、`db-migrate` 等）、`web` 与 `mcp` 服务（`web` 的该参数只作用于服务自己的 `--config`）。Web：`web --env-expand` 让请求提交的配置（编辑器内联文件、草稿、优化请求）也读服务环境，默认关闭；服务自己的 `--config` 与数据目录文件始终展开。写出的有效配置（`EffectiveYAML`、`MarshalYAML`、托管部署的配置）会把字面 `${` 转义为 `$${`，因此在另一个进程中重新加载时不会被再次展开。

**展开出来的值不会进入任何消息。** 校验错误会引用出错的值（`env must be one of prod, test, dry_run, got "…"`）；值来自 `${VAR}` 时，问题、错误、警告、`tool validate-config` 与 `tool config-upgrade` 的输出里一律替换为 `***`（本字段及其父子字段全部替换，其他字段只替换 4 个字符及以上的值）。

**两级配置。** 站点或平台把配置分成两层，凭据不进用户编辑的文件：

| 层 | 内容 | 位置 |
| --- | --- | --- |
| 用户级 | `markets`、`run_policy`、`data`、`execution` 等策略与数据选择 | 用户的 YAML，经 `--config` 或 `--config-data` 传入 |
| worker 本地 | `venues`、`accounts`（`prod`/`test` 凭据与账户绑定）、`database`、通知渠道 | worker 数据目录的 `config.local.yml`（或任一层里的 `${VAR}`） |

用户 YAML 只含 `markets` 与 `run_policy` 是受支持的：账户由 `accounts.<name>` 在 `config.local.yml` 声明，策略通过 `run_policy[].account` 引用；`markets.<label>.venue` 只写场所 id，凭据在加载账户时按场所与环境选取。合并顺序固定，后者覆盖前者：`config.yml` → `config.local.yml` → 按出现顺序的 `--config` → `--config-data` → 显式 CLI 覆盖。因此用户文件里的 `venues`/`accounts` 会覆盖 worker 本地的同名键，平台应在提交前拒绝或剥离它们。

**用户级守卫。** `tool validate-config --user-level` 把所有 `--config` 文件和 `--config-data` 视为用户级（数据目录的 `config.yml`/`config.local.yml` 不算），其中的字面凭据产生警告 `secret_in_user_config`：键名含 secret、password、token、api_key、access_key、private_key 等，`accounts.*.prod/test` 下除 `uid` 外的值，以及内嵌口令的 URL。来自 `${VAR}` 的值、`*_env` 与 `*_file` 键不报。警告不使 `ok` 为 false，字段是配置路径，消息不含值，见 [CLI JSON 契约](./cli_json.md)。

**快照脱敏。** 回测、优化与组合结果目录里的 `config.yml` 是脱敏副本：丢弃账户的 `prod`/`test` 与账户级 `api_server`、`venues`、市场的 `options`、`database.url`、`mail`，以及通知渠道（含账户级渠道）里名含 secret、token、password、key 的键和 `url`、`proxy`、`corp_id`、`chat_id`、`agent_id`、`touser`、`webhook`，`signal_push.secret`，`api_server` 的 `jwt_secret_key`、Turnstile 密钥、MCP 网关条目与用户口令/哈希，`llm_models.*.api_key`。任何位置、键名像凭据的项（含 cookie、authorization、credential，以及 `universe.args` 里的 `api_key` 等自由参数），和内嵌口令的值（`user:password@`、连接串里的 `password=`、URL 的 `token=`）也会连键一起删除；重放该文件时这些值由本地配置或环境提供。

开发端提交的回测与优化，从提交那一刻起写入结果目录和任务库的配置就不含凭据（失败、取消的任务也一样）。运行时凭据来自提交时的内存副本或数据目录的 `config.yml`/`config.local.yml`，经仅本人可读、任务结束即删的临时文件传给任务。因此只写在编辑器里的凭据在服务重启或事后重跑时不可用，请把它放进本地配置。开发服务启动时会自动清理旧版本遗留在结果目录和任务库里的明文凭据。

## 展示时区

服务端默认用运行机器的本地时区显示日志、报告和通知。可在 YAML 顶层设置 `display_timezone: Asia/Shanghai`，或通过 `--tz America/New_York` 为单次命令指定时区。使用 `UTC` 可固定为 UTC。Banexg 与 Banta 的诊断日志也使用这个时区。

Web 默认使用浏览器所在设备的本地时区，可在设置或 K 线图表中切换。浏览器会把输入的本地时间转成绝对时间再发起查询。命令行的时间范围参数按服务端展示时区解释无偏移时间。YAML 中没有偏移的时间按 UTC 读取，含偏移的 RFC3339 时间可明确指定所需时刻。

K 线页（研究端 `/kline` 与仪表盘 K 线）打开后即加载上次的品种和周期，切换品种、周期或日期后自动刷新，「加载」按钮用于手动刷新。开始日期留空表示最近 500 根，结束日期留空或填当天表示到当前时刻并实时更新；日期未输完整或开始不早于结束时不会请求数据。研究端支持用地址参数直接打开，例如 `/kline?pair=ETH/USDT:USDT&tf=1h`。

## 完整Yaml配置
> 您可使用环境变量替换配置中的敏感内容，比如`${bnb_user1_key}`

这是字段参考模板，不是可直接交易的配置。`Demo` 必须由应用注册；凭据是占位内容，需按实际市场、账户和可用标的调整。因子配置参见本页末尾与[因子指南](./factor.md)。

```yaml
name: local  # 机器人名称，用于在消息通知中区分不同机器人
env: dry_run  # 字段参考；默认实时入口的环境/市场限制见模板后的说明
leverage: 2  # 杠杆倍数，仅期货合约市场有效
margin_mode: cross  # 合约保证金模式 cross(全仓,默认)/isolated(逐仓)；可被 accounts.<名>.margin_mode、markets.<标签>.margin_mode 覆盖；现货忽略
limit_vol_secs: 5  # 按成交量取订单簿价格的过期时间，单位：秒，默认10
markets:  # 市场，必填；键是自取的市场标签，详见下文「市场、场所与账户」
  crypto:
    venue: binance  # 行情与下单同一场所；也可分别写 data 与 broker
    type: spot  # 市场类型：spot现货，margin杠杆，linear：U本位合约，inverse：币本位合约，option：期权合约
    quote: [USDT, TUSD]  # 只交易以这些币计价的品种；也是简写品种名展开的计价币优先顺序
venues:  # 场所参数，键是场所 id
  binance:  # 这里传入banexg初始化场所的参数，key会自动从蛇形转为驼峰。
    # proxy: http://127.0.0.1:10808  # 代理地址；no 表示不使用代理；不配置则自动探测，见下文网络代理
    fees:
      linear:  # 键可以是：linear/inverse/main(spot or margin)
        taker: 0.0005
        maker: 0.0002
base_currency: USDT  # 基准货币：单笔金额、钱包与账户权益以它表示
concur_num: 2  # 标的K线并发下载数，默认2个标的
order_type: market  # 下单类型：market市价单  limit限价单
stop_enter_bars: 20  # 限价入场单超过多少个蜡烛未成交则取消入场，默认0不启用
prefire: 0  # 是否在bar即将完成时，提前10%时间触发
stake_amount: 15  # 单笔订单默认本金，优先级低于stake_pct
stake_pct: 50 # 单笔开单金额百分比，名义价值
max_stake_amt: 5000 # 单笔上限5k，仅stake_pct有值时有效
draw_balance_over: 0  # 余额超过此值时，超出部分自动提现，不用于后续交易，仅用于回测
charge_on_bomb: false # 回测爆仓时自动充值继续回测
take_over_strat: ma:demo # 实盘时接管用户开单的策略，默认为空
close_on_stuck: 20  # 超时20分钟未收到K线时自动全部平仓，默认20。（仅实盘生效）
open_vol_rate: 1 # 未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值，默认1
min_open_rate: 0.5 # 最小开单比率，余额不足单笔金额时，余额/单笔金额高于此比率允许开单，默认0.5即50%
pending_entry_reserve: false # 已创建但未成交的入场单是否占用策略可见的可用余额（初始保证金与入场手续费），默认 false 不占用
max_simul_open: 0 # 在一个bar上最大同时打开订单数量
order_guard: # 实盘下单安全策略（可省略，均为默认值）；详见 live_trading 的“订单提交失败策略”
  max_orders: 300 # 窗口内每账户最大下单数，超过后账户进入 halted 状态停止下单；负数关闭
  window_secs: 60 # 速率保护滑动窗口
  throttle_attempts: 4 # 被限流订单的发送次数（含首次）
  throttle_base_ms: 250 # 首次退避，每次翻倍并带抖动
  throttle_cap_ms: 4000 # 单次退避上限
  throttle_total_ms: 10000 # 每单退避总时长上限
  protection_retry_secs: 60 # 止损/止盈退出被拒后再次触发的间隔
  protection_attempts: 3 # 止损/止盈退出的发送次数上限
  unknown_deadline_secs: 900 # 结果未知超过该时长后向策略给出类型化失败（订单继续对账，不重发）
bt_net_cost: 15 # 回测时下单延迟，可用于模拟滑点，单位：秒，默认15
bt_strict: false # 严格历史回放校验；普通回测也使用稳定的执行顺序
bt_slippage_bps: 0 # 市价/止损成交的单边不利滑点，单位bp，默认0不启用
bt_funding_apr: 0 # 线性合约近似资金费，百分比/年，多空双边对称，默认0不启用
bt_gap_bars: 0 # K线空洞守卫：品种两根K线间缺失超过N根时，按最后已知价强平其未平仓订单，默认0不启用
bt_gap_min_hours: 48 # 空洞同时需超过的小时数，默认48
bt_rules_before_first: relaxed # 早于品种最早规则版本的时点：relaxed(默认，去掉最小数量/成交额)/earliest(沿用最早版本)
bt_rules_floor_notional: 0 # relaxed 时最小成交额下限，0=去掉
bt_rules_floor_qty: 0 # relaxed 时最小数量下限，0=去掉
bt_delist_penalty_bps: 0 # 退市出场在滑点之外额外的不利bp，默认0不启用
relay_sim_unfinish: false  # 交易新品种时(回测/实盘)，是否从开始时间未平仓订单接力开始交易
order_bar_max: 500  # 查找开始时间未平仓订单向前模拟最大bar数量
ntp_lang_code: none  # ntp真实时间同步，默认none不启用，支持的代码：zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, global(表示全球ntp服务器：google、apple、facebook...)
wallet_amounts:  # 钱包余额，用于回测
  USDT: 10000
# 固定汇率（可选）："FROM/TO": 1 FROM 折合多少 TO。仅用于没有行情可换算的货币对（如挂钩货币）；
# 其余货币对取本地已存的该货币对品种价格。查不到汇率时相关订单被拒、账户估值报告为不可用，不会按 0 计。
# fx_rates:
#   USD/CNY: 7.2
fatal_stop:  # 全局止损，当全局损失达到限制时，禁止下单
  '1440': 0.1  # 一天损失10%
  '180': 0.2  # 3小时损失20%
  '30': 0.3  # 半小时损失30%
fatal_stop_hours: 8  # 触发全局止损时，禁止开单的小时；默认8
time_start: "20240701"  # K线起始时间，支持时间戳、日期、日期时间等，用于回测、数据导出等
time_end: "20250701"
run_timeframes: [5m]  # 机器人允许运行的所有时间周期。策略会从中选择适合的最小周期，此处优先级低于run_policy
run_policy:  # 运行的策略，可以多个策略同时运行；也可以一个策略配置不同参数同时运行多个版本
  - engine: time_series
    name: Demo  # 策略名称
    # markets: [crypto]  # 此策略运行的市场标签；省略 = 全部市场
    run_timeframes: [5m]  # 此策略支持的时间周期，提供时覆盖根层级的run_timeframes
    refine_tf: 1m  # 撮合周期，字符串或数字，数字表示相对timeframes减少倍数：'1m', '5m', '3-6', 5
    filters:  # 可使用pairlists中的所有过滤器
    - name: OffsetFilter  # 偏移限定数量选择。一般用在最后
      offset: 10  # 从第10个开始取
      limit: 30  # 最多取30个
    max_pair: 999  # 此策略允许的最大标的数量
    max_open: 10  # 此策略最大开单数量
    max_simul_open: 0  # 在一个bar上，最大同时打开订单数量
    order_bar_max: 0  # 非0时覆盖全局默认order_bar_max
    # min_tf_score: 0  # 覆盖策略的最小K线质量分数(默认0.75)；0表示固定品种池不按评分剔除品种
    stake_rate: 1 # 此策略的开单倍率
    stop_loss: 0  # 此策略的止损比率，如 5% 或 0.05
    dirt: any # any/long/short
    pairs: [BTC]
    params: {atr: 15}
    pair_params:
      BTC: {atr: 14}
    strat_perf: # 和根strat_perf配置相同
      enable: false
strat_perf:
  enable: false # 是否启用策略币对效果追踪，自动降低亏损较多的币种开单金额
  # 评分按机器人名、环境和账户分别保存在 <数据目录>/strat_perfs/，模拟盘不会改写实盘的评分。
  # 数据目录里旧版本的 strat_perfs.yml 仍会读取（用于还没有自己评分的任务），实盘不再改写它。
  min_od_num: 5 # 最小5，默认5，少于5个不计算性能
  max_od_num: 30 # 最大job订单数，最小8，默认30
  min_job_num: 10 # 最小标的数量，默认10，最小7
  mid_weight: 0.2 # 收益中间档的开单权重，默认0.3
  bad_weight: 0.1 # 收益较差档开单权重，默认0.15
pairs: [SOL, UNFI, SFP]  # 给定交易币种，如不为空，pairlists会被忽略
pairmgr:
  cron: '25 1 0 */2 * *' # 秒 分钟 小时 天 月 星期
  offset: 0  # 标的列表忽略前n个
  limit: 999 # 标的列表最多保留n个
  force_filters: false  # 是否对pairs应用pairlists，默认false
  pos_on_rotation: hold  # hold/close 品种列表切换时，持仓保留还是立刻平仓
  use_latest: false  # 未启用cron时，是否使用最新时间刷新品种，仅对回测生效
pairlists:  # 交易对过滤器，按从上到下的顺序逐个过滤应用。
  - name: VolumePairList  # 按成交量价值倒序排序所有交易对
    limit: 100  # 取前100个
    limit_rate: 1 # 按比例截取
    min_value: 100000  # 最低成交量价值
    cache_secs: 7200  # 保留字段，当前不生效
    back_period: 3d  # 计算成交量时间周期
  - name: PriceFilter  # 价格过滤器
    max_unit_value: 100  # 最大允许的单位价格变动对应的价值(针对定价货币，一般是USDT)。
    precision: 0.0015  # 按价格精度过滤交易对，默认要求价格变动最小单位是0.1%
    min: 0.001  # 最低价格
    max: 100000  # 最高价格
  - name: RateOfChangeFilter  # 波动性过滤器
    back_days: 5  # 回顾的K线天数
    min: 0.03  # 最小价格变动比率
    max: 10  # 最大价格变动比率
    cache_secs: 1440  # 保留字段，当前不生效
  - name: SpreadFilter  # 当前直接放行，不做过滤
    max_ratio: 0.005  # 公式：1-bid/ask，买卖价差占价格的最大比率
  - name: CorrelationFilter  # 相关性过滤器
    min: -1  # 用于过滤当前币种与全市场平均相关性；默认0，表示不启用
    max: 1  # 用于过滤当前币种与全市场平均相关性；默认0，表示不启用
    timeframe: 5m  # 用于计算相关性的数据周期
    back_num: 70  # 计算相关性回顾数据长度
    sort: asc  # asc/desc/""
    top_n: 50  # 只返回相关性最低的前n个币种，默认0不限制
  - name: VolatilityFilter  # 波动性过滤器，公式：std(log(c/c1)) * sqrt(back_days)
    back_days: 10  # 回顾的K线天数
    max: 1  # 波动分数最大值，此值越大，允许一些在1d级别上变化非常剧烈的标的
    min: 0.05  # 波动分数最小值，此值越小，允许一些在1d级别上变化非常小的标的
  - name: AgeFilter  # 按标的的上市天数过滤
    min: 5
  - name: OffsetFilter  # 偏移限定数量选择。一般用在最后
    reverse: false  # reverse array
    offset: 10  # 从第10个开始取
    rate: 0.5  # 50% of array
    limit: 30  # 最多取30个
  - name: ShuffleFilter  # 随机打乱
    seed: 42  # 随机数种子，可选
accounts:
  user1:  # 这里是账户名字，可任意，会在通知消息中使用
    no_trade: false  # 是否禁止此账户交易
    stake_rate: 1  # 开单金额倍率，相对于默认的
    leverage: 0  # 合约杠杆，优先级高于默认的
    max_stake_amt: 0  # 允许的单笔最大金额
    max_pair: 0  # 此账户允许的最大品种数量
    max_open_orders: 0  # 此账户允许的最大同时持仓订单数
    venue: binance  # 此账户下单的场所，须是某个市场的下单场所；全部市场只有一个下单场所时可省略
    prod:  # 生产网络的key和secret，指定env: prod时此项必填
      api_key: ${bnb_user1_key}
      api_secret: ${bnb_user1_secret}
      # password: ${bnb_user1_password}  # 需要交易密码/口令的场所填写
      # uid: '123456'  # 账户/用户 id，场所要求时填写
      # token: ${user1_token}  # 访问令牌，场所要求时填写
      # extra: {refresh_token: ${user1_refresh}}  # 场所专有的账户选项，键从蛇形转驼峰后原样传给场所
    test:  # 测试网络的key和secret，指定env: test时此项必填
      api_key: vvv
      api_secret: vvv
    rpc_channels:  # 通过社交app控制，或发通知到社交app
      - name: wx_bot
        to_user: ChannelUserID
    api_server:  # 通过Dashboard访问的密码和角色
      pwd_hash: "<bcrypt hash>"
      role: admin  # 可选admin/guest
database:  # 数据库配置，支持 QuestDB 和 TimescaleDB
  max_pool_size: 50  # 连接池最大大小
  auto_create: true  # 连接成功后是否初始化/升级 banbot schema
  migrate: false  # true 才允许删除/重命名数据的升级步骤，先看 `banbot tool db-migrate --plan`
  db_type: questdb  # questdb 或 timescale
  # sid_registry_url: postgresql://...  # 仅 QuestDB 多写入方：用于分配 SID 的 PostgreSQL 注册表地址
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  qdb_mem_pct: 0.3 # 仅 QuestDB：内存使用占比，范围0~1
  qdb_max_mem_mb: 16384 # 仅 QuestDB：数据库最大内存使用量，单位MB
  # ilp_addr: 127.0.0.1:9000 # 仅 QuestDB：批量写入使用的 ILP(HTTP) 端点（host:port 或 http(s)://host:port）；不填时取 url 的主机加端口 9000；填 off 则改用参数化 INSERT
spider_addr: 127.0.0.1:6789  # 爬虫监听的端口和地址
rpc_channels:  # 支持的全部rpc渠道
  # 邮件通知渠道
  mail_notify:  # 渠道名称（可自定义）
    type: mail  # 渠道类型：mail
    disable: false  # 是否禁用此渠道
    msg_types: [exception]  # 消息类型：exception（异常）
    accounts: []  # 指定账户（空表示所有账户）
    keywords: []  # 关键词过滤（空表示不过滤）
    retry_delay: 5  # 重试间隔，秒（按当前发送实现）
    min_intv_secs: 300  # 最小发送间隔（秒）
    touser: 'recipient@abc.com'  # 收件人邮箱地址
  # 企业微信通知渠道
  wx_notify:  # 通知渠道名
    corp_id: ww0f5246485154fgf
    agent_id: '100034234'
    corp_secret: brfgnkerntkjbvheokrgmkg-BfgmierBfgvcx
    touser: '@all'
    type: wework  # 通知渠道类型
    msg_types: [exception]  # 允许发送的消息类型
    accounts: []  # 允许的账户，为空允许所有
    keywords: []  # 消息过滤关键词
    retry_delay: 5  # 重试间隔，秒（按当前发送实现）
    disable: true  # 是否禁用
signal_push:  # 把实盘订单成交腿推送到 bansite 信号（跟单）；仅实盘，详见消息通知
  enable: false
  addr: www.banbot.site:6788  # 可省略
  api_url: https://www.banbot.site  # 可省略；自建 bansite 需与 addr 一起设置
  secret: ""  # bansite 信号密钥；不写日志，配置展示时屏蔽
  accounts: []  # 空表示全部账户
  strategies: []  # 空表示全部策略
  max_delay_secs: 0  # 默认最大跟单延迟；0 表示用 bansite 信号默认值
webhook:  # 发送消息的配置
  entry:  # 入场消息
    content: "{name} {action}\n标的：{pair} {timeframe}\n信号：{strategy}  {enter_tag}\n价格：{price:.5f}\n花费：{value:.2f}"
  exit:  # 出场消息
    content: "{name} {action}\n标的：{pair} {timeframe}\n信号：{strategy}  {exit_tag}\n价格：{price:.5f}\n得到：{value:.2f}\n利润：{profit:.2f}"
  status:  # 机器人状态消息：启动，停止等
    content: '{name}: {status}'
  exception:
    content: '{name}: {status}'
mail:  # 邮件通知配置
  enable: false  # 是否启用邮件功能
  host: smtp.example.com  # SMTP服务器地址
  port: 465  # SMTP端口（通常为465或587）
  username: user1@example.com  # 邮箱用户名
  password: your_password  # 邮箱密码或应用密码
show_lang_code: "zh-CN"  # 显示语言代码，支持 zh-CN, en-US 等
api_server:  # 供外部通过api控制机器人
  enable: true
  bind_ip: 0.0.0.0
  port: 8081
  jwt_secret_key: bnlkrehnt40uyvjgnb234ro97gvb24  # 至少 32 位随机串，可用 openssl rand -base64 48 生成
  trusted_proxy_header: ""  # 部署在 Cloudflare/反向代理后时填 CF-Connecting-IP 或 X-Forwarded-For，默认空=不信任任何头。仅在确有可信代理时配置，否则客户端可伪造 IP 绕过限流
  login_guard:  # 登录防暴力破解（按 IP 与用户名统计，指数退避锁定），均可省略
    max_failures: 5  # 窗口内失败次数达到后锁定
    window_seconds: 900  # 统计窗口
    lock_seconds: 30  # 首次锁定时长，之后每次翻倍
    max_lock_seconds: 3600  # 锁定时长上限
    global_per_minute: 120  # 全站每分钟登录尝试上限
  pow_captcha:  # 内置工作量证明验证码：无需注册、无第三方依赖；与 turnstile 互斥，默认关闭
    enable: false
    max_number: 300000  # 基础难度，浏览器平均尝试 max_number/2 次哈希；范围 1000~5000000，持续失败的 IP 会被自动加倍（最多 8 倍）
    ttl_seconds: 120  # 题目有效期，范围 30~600
    challenge_per_minute: 30  # 每个 IP 每分钟可领取的题目数
  turnstile:  # Cloudflare Turnstile 验证码，默认关闭
    enable: false
    site_key: ""  # 公开站点密钥；测试用 1x00000000000000000000AA（永远通过）、2x00000000000000000000AB（永远失败）
    secret_env: BANBOT_TURNSTILE_SECRET  # 优先从该环境变量读取服务端密钥
    secret_key: ""  # 或直接填写；测试用 1x0000000000000000000000000000000AA
  CORS_origins: []  # 通过 banweb 访问时，需在此加入其来源地址
  users:
    - user: ban
      pwd_hash: "<bcrypt hash>"  # htpasswd -nBC 12 ban 输出中冒号后的内容
      allow_ips: []
      exp_hours: 168  # token 过期小时数，默认168
      acc_roles:
        user1: admin  # 这里的键对应accounts，值可选admin/guest
llm_models:  # LLM 模型配置，键为模型名；需由策略项目或工具显式调用，见 advanced/ai
  base:
    api_type: openai  # API 类型
    api_key: ${LLM_API_KEY}
    base_url: https://api.example.com/v1
    timeout: 60  # 单次调用超时，秒
    concurrency: 2  # Web 助手并发请求上限（实际不超过 4）
  fast:
    extend: base  # 继承其它模型配置，字符串或列表
    name: model-name  # 上游模型名
    temperature: 0.2

```

上方是字段参考，不是可启动的实时配置。普通 `trade`（含纯时序）默认共享 Hub，接受 `prod`、`test`、`dry_run`，需要完整账户执行声明（能从普通配置推导的自动推导）；现货、股票、线性与反向合约按品种注册；单腿期权与债券受支持（见[期权与债券](./options_bonds.md)）；多腿期权、反向期权与实物交割期货被拒绝。切勿仅改 `env: prod` 就执行模板。先按[共享账户与 Hub](./execution.md)准备 instrument、资金费、风险、store、发送租约及账户配置，并先启动 Hub。


## 市场、场所与账户

`markets` 声明一个运行实例交易和研究的全部市场，至少一个，可以同时配置多个；没有“当前交易所”或“主市场”。键是你取的市场标签（须匹配 `^[a-z][a-z0-9_]*$`），多个市场按标签字典序处理。场所 id 是 banexg 的注册名（如 `binance`、`okx`、`bybit`、`tushare`、`eodhd`、`longbridge`）。从 v0.9.x 升级时被拒绝的旧键与改写示例见[从 v0.9.x 升级 · 配置](./upgrade_0_4.md#config)。

| 键 | 含义 |
| --- | --- |
| `adjust` | K 线读取时的复权方式：`none` 不复权、`pre` 动态前复权（默认，最新一根 bar 是原始可成交价，除权/换月时自动重放预热并换算止损止盈价位）、`post` 后复权。库中始终存原始价，详见[复权](./adjustment.md) |
| `roll` | 连续合约换月规则（仅期货）：`rule`（`lead` 默认/`calendar`/`venue`）、`rank`、`lead_days`、`expiry_days`、`guard_days`、`close_retry_bars`（见[换月表](./continuous_futures.md#roll_table)）；`run_policy[].roll`（`auto` 默认/`manual`/`close_only`）决定换月时持仓如何处理，详见[连续合约](./continuous_futures.md#roll_policy) |
| `profile` | 规则 profile（交易日历、手数、T+N、费用模板）。内置：`bond`、`cn_future`、`cn_stock`、`crypto`、`forex`、`hk_stock`、`us_future`、`us_stock` |
| `venue` | 行情与下单是同一个场所时的简写；不能与 `data`/`broker` 同时写 |
| `data` | 行情与参考数据场所，须能提供 K 线 |
| `broker` | 下单场所，须支持交易。省略时该市场只能研究和回测 |
| `type` | 场所的市场类型：`spot`、`margin`、`linear`（U 本位合约）、`inverse`（币本位合约）、`option`；省略时用场所默认值 |
| `asset` | 资产类别过滤：`crypto`、`stock`、`etf`、`index`、`future`、`forex`、`cfd`、`bond` |
| `kind` | 合约形态过滤：`spot`、`perp`（永续）、`future`（到期合约）、`option`。只写 `perp` 或 `future` 一个值时，场所连接同时被限定到该合约类型 |
| `quote` | 计价币过滤；同时是简写品种名展开时的计价币优先顺序 |
| `settle` | 结算币过滤 |
| `options` | 仅对本市场生效的场所参数，覆盖在 `venues.<场所 id>` 之上 |

多市场的任务式说明见[多市场配置](./multi_market.md)；`asset`、`kind`、`quote`、`settle` 为空表示不限制，可以写单个值（`quote: USDT`）或列表（`quote: [USDT, USDC]`）。

相关根键：

- `venues.<场所 id>`：传给 banexg 初始化该场所的参数，key 自动从蛇形转为驼峰（如 `proxy`、`fees`、行情场所的 `api_key`；`market_snapshot` 为回测使用的历史品种表快照）。
- `base_currency`：基准货币，单笔金额、钱包与账户权益以它表示。
- `run_policy[].markets`：该策略运行的市场标签。
- `accounts.<账户名>`：`venue`（下单场所）与并列的 `prod`/`test` 凭据。凭据字段为 `api_key`、`api_secret`、`password`、`uid`（账户/用户 id）、`token`（访问令牌）和 `extra`（场所专有的账户选项，键从蛇形转为驼峰后原样传给场所，如 `refresh_token`）。哪些字段必填由场所声明：非空的 `prod`/`test` 在加载配置时按所绑定场所校验；整块留空或省略合法（纸面/dry_run 账户）。导出与脱敏输出中除 `uid` 外的凭据字段及 `extra` 的全部值均被遮蔽。

#### 默认值规则

- `profile`：标签本身是内置 profile 时可省略（取标签）；其他标签必须写 `profile`。
- `base_currency`：省略时，只有每个声明了 `quote` 的市场都只写一个 `quote`、这些 `quote` 是同一种货币、且没有 `type: inverse` 的市场，才自动取该值；否则报 `base_currency_ambiguous`（某个市场写了多个 `quote`，或有币本位市场）或 `base_currency_required`（无法推导），必须显式填写，引擎不会静默取第一个 `quote`。
- 账户的 `venue`：全部市场只有一个下单场所时可省略；有多个下单场所时，带凭据的账户必须填写。没有凭据也没有 `venue` 的账户是纸面账户，可在 `dry_run` 与回测中交易所有市场。
- `run_policy[].markets`：省略时策略运行在全部市场。

#### 品种名如何解析

`pairs`、`run_policy[].pairs` 与 `pair_params` 的键可以写：

1. 场所的完整品种代码：`BTC/USDT`（现货）、`BTC/USDT:USDT`（U 本位永续）、`600519.SH`、`AAPL.US`；
2. 简写（基础币或代码）：按市场的 `quote`、再按 `base_currency` 的优先顺序，在场所品种表与本地证券主表中展开为唯一品种。例如 `quote: USDT` 的 `linear` 市场中，`BTC` 展开为 `BTC/USDT:USDT`。

启动时逐个解析：根 `pairs` 在全部市场中按标签顺序查找，策略的 `pairs` 只在该策略的市场中查找；策略只为属于自己市场的品种创建任务。同一个品种代码可以同时属于多个市场（例如两个市场都列出 `AAA`），它们是各自独立的品种（不同 sid）：不带标签的名字在每个所属市场各取一个品种，写成 `label@symbol`（如 `us@AAA`）只取该市场的品种。需要单个品种的接口（脚本、命令行参数）遇到跨市场同名且没有标签时报错 `symbol X is ambiguous: markets a, b; pass the market label`。

#### 常见校验错误

以下错误在加载配置时给出，不访问网络：

| 情况 | 报错要点 |
| --- | --- |
| 仍写 `exchange`、`market_type`、`contract_type`、`extra_markets`、`stake_currency` | `` `<key>` is no longer a configuration key ``，并提示替代写法 |
| 凭据仍嵌套在场所名下（`accounts.<名>.<场所>.prod`） | `credentials are no longer nested under the venue name` |
| 未配置 `markets` | `` `markets` is required `` |
| 标签不合法；`markets.<标签>` 下有未知键 | `a market label must match ...`；`... is not a configuration key` |
| `venue` 与 `data`/`broker` 同时出现；没有行情场所 | `use either venue ... or data with an optional broker`；`a data venue is required` |
| 场所 id 未注册 | `unknown venue ...`，并列出已注册的场所 |
| 行情场所不能提供 K 线；下单场所不能交易 | `cannot serve klines`；`cannot trade` |
| 标签不是内置 profile 且未写 `profile`；`profile` 不存在 | `profile is required`；`unknown rule profile` |
| `type`、`asset`、`kind` 取值不在允许范围 | `unknown market type`；`unknown value` |
| `base_currency` 省略且无法推导 | `` `base_currency` is required ``（`base_currency_required`；多个 `quote` 或币本位市场为 `base_currency_ambiguous`） |
| 账户 `venue` 不是任何市场的下单场所；多个下单场所时带凭据的账户未写 `venue` | `is not the broker of any market`；`venue is required` |
| 非空的 `prod`/`test` 缺少场所要求的凭据字段 | `accounts.main.prod: venue longbridge requires credential token` |
| `prod`/`test` 下有未知键（如拼错 `api_keyy`） | `... is not a credential key` |
| `run_policy[].markets` 引用了未配置的标签 | `unknown market` |

品种在场所品种表加载后解析，可能报：品种不属于所列市场（`is not an instrument of market`）、简写对应多个同优先级品种（`is ambiguous in market`，写完整代码或设置该市场的 `quote`）、单品种查找时同一代码属于多个市场而未写标签（`is ambiguous: markets a, b`，写成 `label@symbol`）。

#### 示例

以下每个示例都是一份完整的最小配置；`Demo` 需替换为已注册的策略，凭据为占位内容。各场所需要的凭据字段与额外参数以 banexg 对应场所的说明为准。默认实时入口对市场类型的限制见上文。

示例 1：纯加密货币（binance U本位永续）

```yaml
name: crypto_perp
env: dry_run
markets:
  crypto:  # 标签即内置 profile crypto
    venue: binance  # 行情与下单同一场所
    type: linear
    kind: perp
    quote: USDT
venues:
  binance:
    fees:
      linear: {taker: 0.0005, maker: 0.0002}
base_currency: USDT  # 可省略：由 quote 推导
leverage: 2
stake_amount: 100
wallet_amounts: {USDT: 10000}
time_start: "20240101"
time_end: "20250101"
run_timeframes: [1h]
run_policy:
  - name: Demo
pairs: [BTC, 'ETH/USDT:USDT']  # BTC 按 quote 展开为 BTC/USDT:USDT
accounts:
  main:  # 只有一个下单场所，venue 可省略
    prod: {api_key: vvv, api_secret: vvv}
    test: {api_key: vvv, api_secret: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

示例 2：A 股研究（只有行情场所，无下单场所）

```yaml
name: ashare_research
env: dry_run
markets:
  cn_stock:  # 标签即内置 profile cn_stock
    data: tushare
    asset: stock
venues:
  tushare:
    api_key: your-tushare-token  # 行情场所的令牌
base_currency: CNY
stake_amount: 20000
wallet_amounts: {CNY: 1000000}
time_start: "20220101"
time_end: "20250101"
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [600519.SH, 000001.SZ]
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

示例 3：美股实盘（行情场所 + 下单场所 + 账户）

```yaml
name: us_live
env: prod
markets:
  us_stock:  # 标签即内置 profile us_stock
    data: eodhd
    broker: longbridge
    asset: [stock, etf]
venues:
  eodhd:
    api_key: your-eodhd-token
base_currency: USD
stake_amount: 2000
run_timeframes: [1d]
run_policy:
  - name: Demo
pairs: [AAPL.US, MSFT.US]
accounts:
  main:
    venue: longbridge  # 须是某个市场的 broker
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

示例 4：混合（加密货币 + A 股 + 美股在同一个运行实例）

```yaml
name: mixed
env: dry_run
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
  cn_stock: {data: tushare, asset: stock}  # 无 broker：仅研究/回测
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues:
  tushare: {api_key: your-tushare-token}
  eodhd: {api_key: your-eodhd-token}
base_currency: USD
stake_amount: 1000
wallet_amounts: {USD: 100000}
time_start: "20240101"
time_end: "20250101"
run_policy:
  - name: Demo
    markets: [crypto]  # 只在 crypto 市场运行
    run_timeframes: [1h]
  - name: Demo
    markets: [cn_stock, us_stock]
    run_timeframes: [1d]
pairs: [BTC, 600519.SH, AAPL.US]  # 根 pairs 在全部市场中解析，各策略只取自己市场内的品种
accounts:
  crypto_acc:
    venue: binance
    prod: {api_key: vvv, api_secret: vvv}
  stock_acc:
    venue: longbridge
    prod: {api_key: vvv, api_secret: vvv, token: vvv}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

## 重要细节配置
#### 保证金模式
合约保证金模式由 `margin_mode`（`cross` 全仓默认 / `isolated` 逐仓）配置，可在根级、`accounts.<名>` 与 `markets.<标签>` 三级设置，优先级依次升高；现货忽略。逐仓下每个持仓预留自己的保证金、自由资金不计浮盈、单仓亏损以其保证金为限并只强平该持仓。语义、实盘限制与对 `Wallet().Available()` 的影响见[回测指南](./backtest.md)「保证金模式」。

#### 配置单笔订单金额
最低开单金额取决于交易所和货币对，通常会列在交易所支持页面上。

机器人启动时会自动加载交易所市场信息，即包含所有品种的开单金额等限制。banbot 没有全局最小开单金额：最小下单量由品种规则集决定（手数、数量步长、最小数量与最小名义金额），不满足时订单被拒并以 `EvtOrderRejected`（`below_lot` 等）通知策略。单笔金额（`stake_amount`、`LegalCost`）都是 `base_currency` 金额，其他货币计价的品种按汇率换算。

您可通过`stake_pct`或`stake_amount`配置单笔交易金额，注意对于期货合约，这两个参数指的是名义价值，而非占用的保证金。

如果您需要对不同的账户使用不同的交易金额，您可在`accounts.user1.stake_rate`配置金额倍率，默认为1；改为`<1`则会减少此账户的开单金额。`>1`会增加此账号开单金额

同样，可通过 `run_policy[].stake_rate` 设置策略开单倍率。

#### 全局止损
`fatal_stop` 表示账户在最近 x 分钟内的亏损率达到阈值时，停止开仓 `fatal_stop_hours` 小时。默认 Hub 实时路径由账户 owner 执行：亏损率 = 窗口内账户权益的回落比例，权益包含已实现盈亏、手续费、资金费和当前持仓的浮动盈亏，因此未平仓的浮亏同样会触发。暂停状态保存在账户账本中，机器人重启或多个机器人共用账户时都生效；只暂停新开仓，平仓与止损止盈不受影响。同一账户的多个机器人应使用相同的 `fatal_stop` 配置。回测不启用。

默认 Hub 实时路径把 `leverage`（账户级优先于根级，须为 1–125 的整数）作为该账户全部品种的固定杠杆：随账户注册声明，由 Hub 账户 owner 上线时逐品种设置到交易所，设置失败则账户不上线。它只决定交易所侧的保证金倍数，不放大下单名义金额；要求 `execution.margin_rate >= 1/leverage`。策略请求里的逐单 `Leverage` 仍被拒绝。杠杆是账户注册内容的一部分，变更需按账户配置变更流程处理。内嵌 execution provider 不支持声明杠杆。

`max_open_orders`、`max_simul_open` 及策略 `max_open` / `max_simul_open` 修改后重启即生效：Hub 路径采用配置值覆盖机器人日志中保存的旧限额，并记一条告警（旧值→新值）。dry_run 与 prod 一样拒绝逐单 `Leverage`。

#### 默认 Hub 实时路径上不生效的配置
默认的 prod/dry-run 路径（共享账户与 Hub）不运行钱包轮询与选币轮动机制。下列键可以保留但不起作用；启动时对值被改动过的键各记一条告警（零值和默认值不报告）：

- `pairlists`：仅当没有静态 `pairs`（根级或任一 `run_policy`）或开启 `pairmgr.force_filters` 时才报告；品种在启动时固定，须写在配置里。
- `pairmgr.cron`（定期选币刷新与轮动不会运行）、`min_open_rate`（非 0.5 时）与 `charge_on_bomb`。

相关：该路径拒绝 `--out` 并报错；策略动态调用 `UpdatePairs` 会返回 `pair updates are not available in this runtime`。

#### 运行环境
`env`的可选值：
- `prod`：生产网络
- `test`：场所的测试网/沙盒/模拟盘，实盘与 `prod` 同一条下单路径；凭据取 `accounts.<名>.test`，场所没有测试环境时启动报 `venue_no_testnet`；行情读生产公共数据（见[实盘能力支持矩阵](./live_trading.md#实盘能力支持矩阵)）。非实盘运行里按 `dry_run` 处理
- `dry_run`：`trade` 的 Hub paper 实时模拟，不向交易所发单；仍需启动 Hub 并提供完整执行声明。

不要把切换 `env` 当作历史数据隔离；切换网络前核对数据库及市场标识，保留已有数据并使用独立配置/数据库进行验证。

#### 品种过滤和定期刷新
您除了通过`pairs`配置固定品种外，还可以配置`universe`（`markets.<label>.universe` 或 `run_policy[].universe`）或`pairlists`来动态确定交易品种。选品来源的优先级、各产出器、排名、`pairmgr` 刷新与回测时点语义详见[品种池](./universe.md)，过滤器参数见[品种过滤器](./pair_filters.md)。`pairmgr.cron` 与 `pairlists` 只在回测中生效；默认的实盘/模拟盘路径在启动时固定品种，见上文“默认 Hub 实时路径上不生效的配置”。

策略按 K 线质量分数（默认阈值 0.75）决定品种能否开启任务，低于阈值的品种会被剔除并打印警告（含阈值和各周期评分）。固定品种池（`pairs` 且没有 `pairlists`、`force_filters`、策略 `filters`）只有一个候选周期时，评分无周期可选：低于阈值的品种仍用该周期开启任务，评分记在 `detail.json` 的 `tfScoreMisses`（`action: kept_fixed_pool`）；没有 K 线可评分的品种仍被剔除。多个候选周期、动态品种池，以及 `bt_compat: v0.9` / `bt_legacy_tf_score: true`，仍按阈值剔除；回测中所有品种都被剔除时报 `ErrBadConfig`，逐个品种列出评分。要无条件保留品种，在对应 `run_policy` 中设置 `min_tf_score: 0`。

在回测中启用`pairmgr`和`pairlists`时会使用历史数据进行过滤，结果仍取决于历史数据覆盖、品种元数据和配置，不能保证与后来实盘筛选完全一致。

#### 真实时间同步设置
请求交易所的需要鉴权的接口时一般需要带时间戳，如果本地计算机的时间与网络时间误差过大，可能会导致请求失败。

banbot提供了`ntp_lang_code`配置项，可用于自动检测本地时间误差（向指定的NTP服务器发起请求计算时间误差），然后可使用真实网络时间发起交易所请求。

`ntp_lang_code`的可选值：
- `none`：不启用
- `zh-CN`：中国
- `zh-HK`：香港
- `zh-TW`：台湾
- `ja-JP`：日本
- `ko-KR`：韩国
- `zh-SG`：新加坡
- `global`：全球ntp服务器：google、apple、facebook...

#### 多账户配置
您可以在`accounts`中配置多个账户，每个账户可以配置不同的参数。

每个账户可以配置的参数：
- `venue`：此账户下单的场所；`prod`/`test`：对应环境的凭据（见「市场、场所与账户」）
- `no_trade`：是否禁止此账户交易
- `stake_rate`：账户相对基准的开单倍率；策略倍率使用 `run_policy[].stake_rate`
- `leverage`：合约杠杆
- `max_stake_amt`：允许的单笔最大金额
- `max_pair`：此账户允许的最大品种数量
- `max_open_orders`：此账户允许的最大同时持仓订单数

旧时序模拟配置的默认账户选择不能推广到所有引擎；显式引擎配置通过 `run_policy[].account` 绑定账户。因子和混合策略按账户执行，同账户多策略需明确 `capital_weight`，合计不能超过 1。

没有写 `account` 的策略在每个可交易账户上运行，`prod`、`test`、`dry_run` 一样；多场所模拟盘每个场所一个账户即可。只想让策略跑在某个账户上时写 `run_policy[].account`（需显式 `engine: time_series`）。所有账户共用一个 `api_server`（一个端口，按 `X-Account` 分发，见 [Dashboard API](./dashboard_api.md#多账户)），用户在 `api_server.users[].acc_roles` 里按账户授权。

#### 订单接力入场
对于大周期持仓时间较长的策略，可能一个订单持仓一两个月，您启动机器人时可能按交易信号应该已经有一些持仓了，要完全按信号交易您应该立即入场并持有对应的持仓而不是等待下一个信号发出才入场。

`relay_sim_unfinish`配置为`true`时，会在开始交易某个品种时，自动向前回测至多`order_bar_max`（默认500，可被`run_policy[].order_bar_max`覆盖）根K线，得到未平仓订单，然后按这些订单立即入场。

此配置项在回测和实盘中都有效。

## LLM 模型配置

根 `llm_models` 是以模型名为键的映射，每项支持：`name`、`extend`（字符串或列表，继承其它模型配置）、`api_type`、`api_key`、`base_url`、`timeout`（秒）、`temperature`、`concurrency`（Web 助手并发请求上限，实际不超过 4）、`payload`（附加请求字段）。仅添加配置不会让普通回测或实盘自动调用 LLM，用法见 [AI 与外部模型](../advanced/ai.md)。

## 邮件通知配置

banbot支持邮件通知功能，可以在发生异常或其他重要事件时发送邮件通知。

### 基础邮件配置

在配置文件中添加邮件服务器配置：

```yaml
mail:
  enable: true                    # 是否启用邮件功能
  host: smtp.example.com         # SMTP服务器地址
  port: 465                      # SMTP端口（通常为465或587）
  username: user1@example.com    # 邮箱用户名
  password: your_password        # 邮箱密码或应用密码
```

> **授权密码**: 一般需要使用授权密码而非登录密码  
> **防火墙**: 确保服务器放行SMTP端口

### 邮件通知渠道配置

在`rpc_channels`中配置邮件通知渠道：

```yaml
rpc_channels:
  mail_notify:                   # 渠道名称（可自定义）
    type: mail                   # 渠道类型：mail
    disable: false               # 是否禁用此渠道
    msg_types: [exception]       # 消息类型：exception（异常）
    accounts: []                 # 指定账户（空表示所有账户）
    keywords: []                 # 关键词过滤（空表示不过滤）
    retry_delay: 5  # 重试间隔，秒（按当前发送实现）
    min_intv_secs: 300          # 最小发送间隔（秒）
    touser: 'recipient@abc.com'  # 收件人邮箱地址
```
> **发送频率**: 建议设置`min_intv_secs`避免频繁发送邮件

## 因子与混合配置字段

配置使用根 key 和 run_policy 列表，无需 config_version。普通 YAML 加载只读，不自动备份或改写。省略 engine 保留旧时序策略及开放参数语义；显式 engine: time_series 或 factor 才启用新 id/account/capital_weight 语义。capital_weight 分配资本而非 stake_rate；因子只接受一个 run_timeframes。已启用的高级配置拒绝未知键和非法 NULL。

| Path | Fields |
| --- | --- |
| data | namespace, page_rows, prefetch_rows, prefetch_concurrency, page_bytes, archive, max_records, pit_policy |
| execution / accounts.&lt;name&gt; | mode, store, history, sender_lease_dir, hub_socket, live_provider, funding_policy, protection_mode, order_mode, near_limit_bps, paper_fill_model, instruments, margin_rate, max_account_margin, max_virtual_gross, strategy_gross_limit |
| run_policy[] | archive/chunks, snapshot, definition or expressions, combo, portfolio, decision, research, manifest, prices, funding_source, initial_nav, max_records, option_expiry_source, terminal_settlement_source, pit_min_universe_ratio, pit_delist_penalty_bps, universe, rolling_universe |
| run_policy[].decision | interval_ms, delay_ms, latency_ms, expiry_ms, max_pending, source_event_decisions, source, timeframe |
| run_policy[].snapshot | universe, sid_map, schemas, source_versions, adjustment_version, visibility_policy, grid_time, decision_time, replay_time |
| run_policy[].expressions | schema_version, timeframe, bindings, params, lets, outputs, combine |
| run_policy[].expressions.bindings.&lt;name&gt; | source, timeframe, sampling, max_age_ms |
| run_policy[].combo / run_policy[].expressions.combine | method: equal/fixed/history-ic/history-rank-ic/history-icir/history-rank-icir/history-ewma, columns, weights, min_samples, min_pairs, min_confidence, decay, direction, fallback, label |
| run_policy[].portfolio | builder, k, long_notional, short_notional, long_min_score, short_max_score, unfilled_slot_policy (cash/rescale), asset_cap, drift_threshold, mode (full/patch), policy, policy_params, rebalance, selection, holding, transition, allocation, universe, rolling_universe |
| run_policy[].portfolio.rebalance | every_bars, anchor, phase, duration, calendar, calendar_version, timezone, drift_threshold |
| run_policy[].portfolio.selection | long_k, short_k, long_quantile, short_quantile, long_min_score, short_max_score, unfilled_slot_policy, retain_rank, dropout, group_quota, missing_scores |
| run_policy[].portfolio.holding | min_bars, max_bars, min_duration, max_duration, stop_loss_pct, trailing_stop_pct, by_asset, adopt, cooldown_bars |
| run_policy[].portfolio.transition | mode: direct/linear-exit/cohort/geometric/target-step, exit_steps, basis, period_bars, startup, sizing, on_reselect, ratio, final_threshold, alpha, entry_window_bars, by_asset |
| run_policy[].portfolio.allocation | method: equal/score/fixed-notional/inverse-volatility/vol-target/erc/risk-parity/hrp/min-variance/mean-variance, volatility_column, beta_column, risk_window, shrinkage, risk_aversion, reserve_ratio, fixed_notional, vol_target, asset_cap, group_caps, turnover_limit, drift_threshold, net_cap, beta_cap |
| run_policy[].universe / rolling_universe (also under portfolio) | mode: rolling_liquid_top/liquid_top/static, top_n, lookback_days, lookback_bars, min_listing_days, min_age_bars, reconstitute_days, reconstitute_bars, schedule: daily/weekly/monthly, always_include |
| run_policy[].research | labels, label_wait_ms, panel (all/none) |
| run_policy[].prices | source, timeframe, field |

内嵌生产时序账户（`env: prod` 且 `live_provider` 为自定义名）恒使用进程内 Hub 订单管理器；`ts_facade` 不是配置键，配置它会在加载时报错（须删除）。详见[执行](./execution.md)。

accounts.&lt;account&gt; 覆盖账户设置；保证金和 gross 风险额度为比例约束，具体取值应与执行模式及账户净值匹配。archive/store/history/sender_lease_dir 相对字段来源文件定位，多 --config 不以最后一文件统一定位。最新值存储需 static-approximation；page_bytes 是逻辑载荷，不是 RSS。见[因子示例](./factor.md)。


账户凭据、stake、leverage 等旧字段继续放在根 accounts.&lt;name&gt;；该账户的 mode/store/history/funding_policy/instruments 和风险覆盖也直接放在此处，公共默认值保留在 execution。因子字段直接放在 run_policy[]，无需 factor 包装层；expressions、snapshot、portfolio、decision、research 等具有内聚含义的分组继续保留。旧 config_version: 1/2、嵌套 factor 与 execution.accounts 输入仍可读取，但新文档及规范导出采用浅层结构。


```yaml
execution:
  mode: events
  funding_policy: explicit-zero
accounts:
  default:
    stake_rate: 0.1
    leverage: 2
    history: cold/default-history.sqlite
    max_virtual_gross: "2"
```

这是账户覆盖片段；保留原账户凭据。`history` 仅供 memory paper 冷历史归档，不可与 durable `store` 或真实 trade 合用，也不是恢复快照。未设置的执行项继承 `execution`；账户 `mode` 为保留字段，普通因子回测读取根 `execution.mode`。

同一配置文件中的每个字段只使用一种路径：同时写 `run_policy[].factor.archive` 与 `run_policy[].archive`，或在根 `accounts` 与旧 `execution.accounts` 重复写同一账户执行字段，会报冲突。跨文件先规范别名，再按后层覆盖规则合并；相对路径跟随最终字段的来源文件。规范导出不输出 `config_version` 或旧包装层。

周期字段为 `run_timeframes`（旧键 `timeframes` 已删除，`tool migrate-strategy`/`config-upgrade` 改写为 `run_timeframes`）；因子相关配置统一使用 `timeframe`，没有 `frequency` 别名。未显式声明引擎的策略保留 More，包括 `id`、`account`、`archive`、`factor` 等同名自定义参数；`engine` 本身是保留键：写了就必须是 `time_series`、`factor` 或二进制注册的引擎名，拼错会报 `policy_engine_unsupported` 并提示最接近的名字，策略参数不能叫 `engine`。若自定义参数与 `engine: factor`、`engine: time_series` 的字段同名，需核对冲突。

## 网络代理

场所代理读取`venues.<场所 id>.proxy`（或该市场的`options.proxy`）：
- 非空 URL：使用该地址。
- `no`：不使用代理。
- 未配置：依次尝试环境变量代理、系统代理（macOS 读取`scutil --proxy`）；都没有则不使用代理。自动探测结果在进程内只解析一次。

## 回测成本与撮合字段

| Key | 说明 |
| --- | --- |
| `bt_net_cost` | 回测下单延迟，秒，默认15；不能代替滑点 |
| `bt_slippage_bps` | 市价/止损成交的单边不利滑点，bp，默认0不启用 |
| `bt_funding_apr` | 线性合约近似资金费，百分比/年；正值时多头支付、空头收取，反向合约跳过，默认0不启用。不能代替交易所真实历史结算 |
| `bt_legacy_approx_funding` | `true` 时 `bt_funding_apr` 仅对多头计费（空头不付不收） |
| `bt_gap_bars` / `bt_gap_min_hours` | K线空洞守卫：同一品种两根K线间缺失超过 `bt_gap_bars` 根且超过 `bt_gap_min_hours` 小时（默认48）时，按最后已知价强平其未平仓订单；`bt_gap_bars` 为0不启用 |
| `bt_rules_before_first` / `bt_rules_floor_notional` / `bt_rules_floor_qty` | 回测使用品种的历史规则版本（见 [交易规则](trading_rules.md)）；早于最早版本的时点：`relaxed`（默认）保留步长与价位取整并去掉最小数量与最小成交额，`bt_rules_floor_*` 大于0时改为取现值与下限的较小者；`earliest` 沿用最早版本 |
| `bt_delist_penalty_bps` | 退市出场在 `bt_slippage_bps` 之外额外的不利bp，默认0不启用 |
| `bt_fresh_equity` | 默认开启：权益曲线、日权益、回撤与爆仓检查按当前未平仓订单盈亏计算；仅显式 `false` 使用钱包缓存的未实现盈亏（用于与旧结果对比） |
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_exit_price` / `bt_legacy_open_equity` / `bt_legacy_stability` / `bt_legacy_tf_score` / `bt_legacy_date_groups` | `true` 时恢复对应的旧版回测行为，仅用于与旧结果对比。`bt_legacy_exit_price`（出场价不取整到价格 tick）、`bt_legacy_open_equity`（权益曲线按余额加未平订单利润）、`bt_legacy_stability`（稳定性分数的旧系数）、`bt_legacy_tf_score`（单一周期的固定品种池也按 K 线质量分数剔除）与 `bt_legacy_date_groups`（`dateGrps` 按入场时间）属于 `bt_compat: v0.9` 预设；`bt_legacy_intrabar`（v0.4.2 之前的价格路径）与 `bt_legacy_order_metrics` 不属于预设。旧的 `bt_legacy_wallet_price` 已删除（转换工具会移除它） |
| `bt_bar_order` | 同一 bar 多品种的处理顺序：`hash`（默认，配合 `bt_bar_order_seed`）或 `symbol`（品种升序） |
| `bt_bar_order_seed` | 同一 bar 上多个品种的确定性排序盐值，默认0 |

## 历史回放字段

普通回测已使用稳定顺序；`bt_bar_order_seed` 可改变同一 bar 内多品种的确定性哈希顺序。`bt_strict` 启用严格历史校验；`bt_no_kline_download` 可独立禁止回测隐式 K 线下载，但单独使用不证明数据完整。有效 `historical_coverage` 与这两个开关一起构成严格历史回放合同；覆盖字段和准备/回放边界见[回测指南](./backtest.md#严格回放与历史覆盖)。配置快照只读，执行账户由 Runtime 单独管理；不要通过修改配置全局变量切换活动任务。

通知渠道的 `type` 当前只支持 `wework`、`mail`/`email`、`telegram`。根 `webhook` 是消息模板配置，不表示支持 `type: webhook` 的通用 HTTP 渠道。

`retry_delay` 和 `min_intv_secs` 的实际单位均为秒；失败重试时等待间隔取二者较大值，并扣除距上次发送已过时间。`retry_delay: 1000` 表示约 1000 秒，不是 1 秒。完整示例见[通知指南](./notifications.md)。

## 配置键参考

下列表格由配置结构体的 tag（`config/types.go` 及同目录文件）生成；`doc/config.schema.json` 是同一份声明的 JSON Schema，供 Web 编辑器与 MCP 工具使用。未知键在加载时报错并给出最接近的已知键；以 `x-` 开头的根键会被忽略，可用来存放 YAML 锚点。默认值在为 Runtime 准备运行时生效。

<!-- config-reference:begin (generated by `go test ./config -run TestGeneratedConfigReferenceIsCurrent` with UPDATE_CONFIG_DOCS=1; edit the struct tags, not this block) -->

#### `Root keys`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `name` | string |  |  | 机器人名称，用于在消息通知与 ai_advice 记录中区分不同机器人；ai_advice 的 paper 模式必填 |
| `env` | string | dry_run | `prod` / `test` / `dry_run` | 运行环境：prod 生产网络，test 交易场所的测试网/沙盒/模拟交易（订单真实发往测试环境，使用 accounts.&lt;name>.test 凭据；K 线仍取自生产），dry_run 模拟实盘交易 |
| `leverage` | number |  | >= 0 | 杠杆倍数，仅合约市场有效 |
| `margin_mode` | string |  |  | 合约保证金模式 cross(全仓,默认)/isolated(逐仓)；可被 accounts.&lt;名>.margin_mode、markets.&lt;标签>.margin_mode 覆盖；现货忽略 |
| `limit_vol_secs` | integer | 10 | >= 0 | 按成交量取订单簿价格的过期时间，单位：秒 |
| `markets` | map |  |  | 运行实例的市场，键为标签（^[a-z][a-z0-9_]*$）：行情来源、下单场所、规则 profile |
| `venues` | map |  |  | 按场所 id 的 banexg 参数（代理、费用、超时等）；markets.&lt;标签>.options 叠加其上 |
| `base_currency` | string |  |  | 账户计价币；所有市场 quote 一致时可省略 |
| `pegged_currencies` | list |  |  | 与 base_currency 1:1 的币种（如稳定币）；省略时只有 base_currency 视为平价 |
| `stop_enter_bars` | integer |  | >= 0 | 限价入场单超过多少个蜡烛未成交则取消入场，0 不启用 |
| `concur_num` | integer | 2 | >= 0 | 标的K线并发下载数 |
| `order_type` | string |  |  | 下单类型：market 市价单，limit 限价单 |
| `prefire` | number |  | >= 0 | 在 bar 即将完成时提前触发的比例，0 表示收盘触发 |
| `charge_on_bomb` | bool |  |  | 回测爆仓时自动充值继续回测 |
| `take_over_strat` | string |  |  | 实盘时接管用户开单的策略，默认为空 |
| `close_on_stuck` | integer | 20 | >= 0 | 超时多少分钟未收到K线时自动全部平仓（仅实盘） |
| `stake_amount` | number |  | >= 0 | 单笔订单默认本金，优先级低于 stake_pct |
| `stake_pct` | number |  | >= 0 | 单笔开单金额占权益的百分比（名义价值） |
| `max_stake_amt` | number |  | >= 0 | 单笔上限，仅 stake_pct 有值时有效 |
| `open_vol_rate` | number | 1 | >= 0 | 未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值 |
| `min_open_rate` | number | 0.5 | >= 0 | 余额不足单笔金额时，余额/单笔金额高于此比率允许开单 |
| `bt_reserve_pending_margin` | bool |  |  | 回测可选严格模式：挂单（限价/触发入场）按余额提交，余额不足禁止挂单。挂单从下单起占用初始保证金与入场手续费，直到成交、撤销或过期；扣除其他在途入场单后自由资金不足时下单即拒（insufficient_funds_pending）。默认 false：按设计挂单可超过可用余额（挂单只在本地记录，快成交时才提交；先成交者胜，其余由 StopBars 或余额不足自动取消）。bt_compat 下不生效 |
| `bt_volume_cap_pct` | number |  |  | 回测：入场成交量不超过成交 bar 成交额（计价币）的该百分比，超出部分不成交（余量低于最小手数按 below_lot 拒单）。0（默认）不限制；超过 bar 成交额 5% 的成交会记入 CAPACITY_VOLUME_PARTICIPATION 警告。bt_compat 下不生效 |
| `bt_liquidation_intrabar` | bool |  |  | 回测：每根 bar（含撮合用的细周期 bar）都按不利价检测爆仓（权益低于维持保证金，逐仓持仓低于自身维持保证金），多头用最低价、空头用最高价，同一时刻的所有持仓同时取不利价，而不只看收盘价。默认开启（false 只看收盘价，粗周期 bar 内的影线爆仓会被漏掉）。bt_compat 下不生效 |
| `pending_entry_reserve` | bool |  |  | 已创建但未成交的入场单是否占用策略可见的可用余额（初始保证金与入场手续费），默认 false 不占用，仅已成交持仓扣减 |
| `bt_net_cost` | number | 15 | >= 0 | 回测时下单延迟，可用于模拟滑点，单位：秒 |
| `bt_compat` | string |  | `v0.9` | 旧引擎等价预设：v0.9 复现 v0.9.7 的回测，打开 bt_legacy_exit_price（v0.9.x 的出场价从不取整到 tick）、bt_legacy_open_equity（v0.9.x 的权益曲线重复扣除未平订单的入场费）、bt_legacy_stability（v0.9.x 稳定性分数的系数笔误）、bt_legacy_tf_score（v0.9.x 单一周期的固定品种池也按 K 线质量分数剔除品种）与 bt_legacy_date_groups（v0.9.x 报告的日期分组按入场时间）；显式设置的单项优先 |
| `bt_intrabar_policy` | string |  | `legacy` / `adverse` | 单根粗周期 bar 内事件顺序无法由 bar 本身确定时的裁决：legacy（合成路径按阳/阴线颜色，而颜色要到收盘才知道）/adverse（默认；bar 内入场成交的订单，只要悲观窗口〔默认为包含入场的 5m 子 bar，见 bt_intrabar_adverse_tf〕触及其止损即按止损出场，且先于同窗口的止盈；bt_compat 下不生效） |
| `bt_intrabar_adverse_tf` | string |  |  | bt_intrabar_policy: adverse 裁决的分辨率（默认 5m）：订单入场所在 bar（周期 T）内，悲观窗口为包含入场时刻的该周期子 bar（其整个范围视为入场之后发生），其后的该周期子 bar 按真实时序。取任意合法周期，如 1m、15m；bar 或 0 表示恒用整根 bar。T 等于该周期：整根 bar；T 更细：不施加 adverse 裁决（按 legacy 顺序）。需要库内有该周期 K 线，缺失时回退整根 bar 并在结果中记录 ADVERSE_FALLBACK_WHOLE_BAR。legacy 策略与 bt_compat 下不生效 |
| `bt_bar_order` | string |  | `hash` / `symbol` | 同一根 bar 多品种的处理顺序：hash（默认，配合 bt_bar_order_seed 的中性哈希）/symbol（品种升序，6 级之前的旧顺序） |
| `bt_legacy_intrabar` | bool |  |  | 使用 v0.4.2 之前的 bar 内价格路径（比 v0.9.x 默认路径更早，不属于 bt_compat） |
| `bt_legacy_order_metrics` | bool |  |  | 对比历史结果时保留旧版订单回撤统计 |
| `bt_no_kline_download` | bool |  |  | 回测是否禁止隐式 K 线下载；严格历史回放还需要 historical_coverage |
| `bt_strict` | bool |  |  | 严格回测模式（重放覆盖/兼容钱包语义） |
| `bt_record_signals` | bool |  |  | 回测时记录全部策略信号 |
| `bt_slippage_bps` | number |  | >= 0 | 回测市价/止损成交的单边不利滑点（基点），0 关闭 |
| `bt_funding_apr` | number |  |  | 回测线性合约持仓的近似资金费率（年化百分比，正数多头付空头收），0 关闭 |
| `bt_legacy_exit_price` | bool |  |  | 回测：出场按未取整的模拟价成交，与 v0.9.x 一致（入场价始终按价格 tick 取整） |
| `bt_legacy_equity_sampling` | bool |  |  | 回测权益曲线按 v0.9.x 的方式采样：每个 bar 时间只在其第一根 bar 处理完后采一次，同一 bar 时间的其他品种仍按上一根 bar 的收盘价估值，多品种回测的曲线、日权益与回撤因此滞后一根 bar。默认关闭：在该 bar 时间的所有 bar 都处理完之后采样（按该 bar 时间的收盘价估值） |
| `bt_legacy_open_equity` | bool |  |  | 回测权益曲线按 v0.9.x 计值未平订单：钱包余额（已扣入场费）加各未平订单利润（再次扣除同一笔入场费），曲线因而低估未平订单的入场费；破产检查不变 |
| `bt_legacy_stability` | bool |  |  | 报告：稳定性分数沿用 v0.9.x 的归一化系数（笔误，1e5 应为 1e-5，使回撤部分失去意义），以与 v0.9.x 结果一致 |
| `bt_legacy_tf_score` | bool |  |  | 单一 run_timeframes 时固定品种池也按 K 线质量分数剔除品种，同 v0.9.x（已包含在 bt_compat 中） |
| `bt_legacy_date_groups` | bool |  |  | 报告的日期分组（dateGrps）按订单入场时间，同 v0.9.x；默认按出场时间（已包含在 bt_compat 中） |
| `bt_legacy_approx_funding` | bool |  |  | 恢复旧版仅多头单边计费的 bt_funding_apr |
| `bt_bar_order_seed` | integer |  |  | 同一根 bar 多品种处理顺序 hash(bar时间, 品种, 盐) 的盐 |
| `bt_gap_bars` | integer |  | >= 0 | 回测数据缺口保护：同一品种两根 bar 间缺失超过 N 根时按最后已知价强平，0 关闭 |
| `bt_delist_penalty_bps` | number |  | >= 0 | 退市退出时在 bt_slippage_bps 之外额外的不利基点，0 关闭 |
| `bt_fresh_equity` | bool |  |  | 回测权益曲线与破产检查按持仓当前收益计算（默认开）；false 复现旧版曲线 |
| `bt_gap_min_hours` | number |  | >= 0 | 数据缺口还须超过的小时数（默认48） |
| `bt_rules_before_first` | string |  | `relaxed` / `earliest` | 早于品种最早已存规则版本的时点：relaxed(默认，保留步长，去掉最小数量与最小成交额)/earliest(沿用最早版本) |
| `bt_rules_floor_notional` | number |  | >= 0 | relaxed 时最小成交额的下限，0=去掉 |
| `bt_rules_floor_qty` | number |  | >= 0 | relaxed 时最小数量的下限，0=去掉 |
| `historical_coverage` | map |  |  | 严格历史回放的覆盖声明 |
| `relay_sim_unfinish` | bool |  |  | 交易新品种时是否从开始时间未平仓订单接力开始交易 |
| `ntp_lang_code` | string | none |  | ntp 真实时间同步，默认 none 不启用 |
| `show_lang_code` | string | zh-CN | `zh-CN` / `en-US` | 显示语言代码：zh-CN 或 en-US |
| `report_tag_names` | map |  |  | 回测入场标签图表显示的名称：入场标签或 策略:标签 对应显示名；未列出的标签原样显示 |
| `display_timezone` | string |  |  | 展示时区；省略使用服务端本地时区 |
| `order_bar_max` | integer | 500 | >= 0 | 查找开始时间未平仓订单向前模拟的最大 bar 数量 |
| `max_open_orders` | integer |  | >= 0 | 全局最大未平仓订单数，0 不限制 |
| `max_simul_open` | integer |  | >= 0 | 在一个bar上最大同时打开订单数量 |
| `order_guard` | map |  |  | 实盘下单安全策略；零值取默认 |
| `wallet_amounts` | map |  |  | 钱包余额，按币种代码：回测与 dry_run 的初始资金；prod/test 下是分配给机器人的资本（按结算币种，不是账户余额；账户取其结算币种的金额，accounts.&lt;名>.wallet_amounts 可按账户覆盖） |
| `fx_rates` | map |  |  | 固定汇率 "FROM/TO": 数值，用于没有行情序列覆盖的币对 |
| `draw_balance_over` | number |  | >= 0 | 回测余额超过此值时超出部分自动提现，不再用于交易 |
| `fatal_stop` | map |  |  | 全局止损：某周期内损失达到限制时禁止下单（键：分钟数，值：损失比例） |
| `fatal_stop_hours` | integer | 8 | >= 0 | 触发全局止损时禁止开单的小时 |
| `timerange` | string |  |  | time_start/time_end 的替代写法，不能同时声明 |
| `time_start` | string |  |  | 数据起始时间，支持时间戳、日期、日期时间 |
| `time_end` | string |  |  | 数据结束时间，省略为当前时间 |
| `run_timeframes` | list |  |  | 机器人允许运行的时间周期；策略选取其中适合的最小周期，优先级低于 run_policy |
| `run_policy` | list |  |  | 运行的策略，可同时运行多个；engine 选择 time_series（默认）或 factor |
| `data` | map |  |  | 因子引擎数据源覆盖 |
| `execution` | map |  |  | 因子引擎执行覆盖 |
| `strat_perf` | map |  |  | 按策略近期表现调整仓位 |
| `pairs` | list |  |  | 给定交易币种；归属的市场不再使用 universe/pairlists（除非 pairmgr.force_filters） |
| `pairmgr` | map |  |  | 交易对管理：刷新计划与轮换行为 |
| `pairlists` | list |  |  | 交易对过滤器，从上到下逐个应用 |
| `accounts` | map |  |  | 交易账户，按名称；一个账户绑定一个交易场所 |
| `database` | map |  |  | 数据库连接配置（url、连接池大小、后端类型及 QuestDB 调优），行情与订单存储通过它连接 |
| `spider_addr` | string | 127.0.0.1:6789 |  | 爬虫监听的端口和地址 |
| `ingress_workers` | integer |  |  | 实盘数据接入的 worker 数；每个品种固定由其中一个按到达顺序处理（默认 CPU 核数，最多 64） |
| `api_server` | map |  |  | 供外部通过 api 控制机器人的服务 |
| `rpc_channels` | map |  |  | 消息通知渠道，按名称 |
| `mail` | map |  |  | 发送通知邮件的 SMTP 账号，供 mail 类型的 rpc_channels 使用；mail.enable 为 true 才生效 |
| `webhook` | map |  |  | 发送消息的 webhook 配置 |
| `entry_gate` | map |  |  | 每个执行账户的开仓闸门启动状态（见 POST /api/bot/open_gate） |
| `signal_push` | map |  |  | 实盘订单成交后推送到 bansite 信号，供跟单使用 |
| `llm_models` | map |  |  | LLM 模型定义 |
| `ai_advice` | map |  |  | 实验功能：模型可放行、缩小或拦截模拟盘的新开仓，其决策录制可在回测中回放。省略即关闭 |

#### `markets.<label>`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `profile` | string |  |  | 规则 profile（交易日历、手数、T+N、费用模板）；标签本身是内置 profile 时可省略 |
| `venue` | string |  |  | 场所 id（banexg 注册名）；行情与交易同一场所的简写，不能与 data/broker 同时写 |
| `data` | string |  |  | 行情与参考数据场所，须能提供 K 线 |
| `broker` | string |  |  | 下单场所；省略 = 只能研究和回测 |
| `type` | string |  | `spot` / `margin` / `linear` / `inverse` / `option` | 场所的市场类型；省略使用场所默认值，随每个请求传给场所 |
| `asset` | list |  |  | 资产类别过滤；为空不限制 |
| `kind` | list |  |  | 合约形态过滤：spot perp future option；为空不限制 |
| `quote` | list |  |  | 计价币过滤，同时是简写品种名展开时的计价币优先顺序 |
| `settle` | list |  |  | 结算币过滤；为空不限制 |
| `margin_mode` | string |  |  | 覆盖本市场合约的 margin_mode |
| `adjust` | string |  | `none` / `pre` / `post` | K 线读取时的复权方式；省略为 pre，库中始终存原始价 |
| `rules` | map |  |  | 本市场的规则补丁：class 对全部品种，symbols 按品种 |
| `options` | map |  |  | 仅对本市场生效的场所参数，覆盖在 venues.&lt;id> 之上 |
| `roll` | map |  |  | 本市场连续合约的换月规则 |
| `universe` | map |  |  | 本市场的默认品种池 |

#### `markets.<label>.roll`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `rule` | string |  | `lead` / `calendar` / `venue` | 换月表推导规则：lead（默认）交易成交量与持仓量领先的合约，calendar 交易第 rank 近的未到期合约，venue 使用场所给出的主力合约；为空即 lead |
| `rank` | integer |  | >= 0 | 跟踪第几个合约：1 为主力/最近月合约，2 为次主力/次近月，依此类推（0 即 1） |
| `lead_days` | integer |  | >= 0 | lead 规则：其他合约的成交量和持仓量都需连续领先多少个交易日才换月（0 即 1） |
| `expiry_days` | integer |  | >= 0 | 0 为关闭；N > 0 时，持有合约距到期不足 N 个交易日也换到更晚到期的合约 |
| `guard_days` | integer |  |  | 到期保护的交易日数：持仓合约距到期不足该交易日数（含到期后）仍未平仓时强制平仓，避免进入交割（0 即默认值，负数为关闭） |
| `close_retry_bars` | integer |  |  | 换月时旧合约平仓失败后，在换月 bar 之后最多再重试多少根 bar（0 即 5，负数不重试） |
| `on_close_fail` | string |  |  | 平仓失败时的处理 |

#### `accounts.<name>`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `venue` | string |  |  | 账户绑定的交易场所；只有一个交易场所（或 market_type 能唯一确定）时可省略。一个账户只对应一个场所会话：多个交易场所时，实盘和模拟盘需要每个场所各配一个账户 |
| `market_type` | string |  | `spot` / `margin` / `linear` / `inverse` / `option` | 账户交易的场所会话的市场类型（spot、margin、linear、inverse、option，对应 markets.&lt;label>.type）。场所有多个市场类型时必填：一个账户只对应一个场所会话，同一场所的现货和合约要各配一个账户；只有一个类型时可省略 |
| `prod` | map |  |  | prod 环境（env: prod）使用的凭据；缺省时该账户在 prod 下没有凭据 |
| `test` | map |  |  | test 环境（env: test，交易所测试网）使用的凭据；不会用于 prod，也不会回退到 prod 凭据 |
| `no_trade` | bool |  |  | 账户不参与 bar 处理、不下单，仅用于携带读取数据的凭据；交易、通知与 API 登录都会跳过它 |
| `stake_rate` | number |  | >= 0 | 相对基准的开单金额倍数 |
| `max_stake_amt` | number |  | >= 0 | 允许的单笔最大金额 |
| `leverage` | number |  | >= 0 | 该账户的杠杆倍数，覆盖顶层 leverage；0 即沿用顶层值；仅合约市场有效，固定杠杆的场所以其规定为准 |
| `margin_mode` | string |  |  | 覆盖根 margin_mode |
| `position_mode` | string |  |  | 交易所账户的持仓模式：oneway（默认，对冲账户会启动失败）、hedge（账户必须为双向持仓，多空 lot 对应两侧）、auto（账户是什么模式就用什么）。切换账户模式只能手动执行（Dashboard，或停机后用 tool position-mode），不会自动切换；交易所要求账户没有持仓和挂单 |
| `wallet_amounts` | map |  |  | 该账户的资金，按币种（分配给该账户的机器人额度），对其列出的币种覆盖顶层 wallet_amounts。prod/test 下多个账户以同一币种结算时必须写：顶层金额不会在它们之间拆分 |
| `max_pair` | integer |  | >= 0 | 最多同时交易的品种数 |
| `max_open_orders` | integer |  | >= 0 | 账户最大未平仓订单数 |
| `rpc_channels` | list |  |  | 绑定到账户的通知渠道 |
| `api_server` | map |  |  | 账户级 API 服务口令与角色 |

#### `accounts.<name>.prod / test`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `api_key` | string |  |  | 交易所账户的 API key，作为 ApiKey 传给场所；多数场所需与 api_secret 一起提供 |
| `api_secret` | string |  |  | API secret |
| `password` | string |  |  | 部分场所需要的口令 |
| `uid` | string |  |  | 部分场所需要的账户/用户 id（标识，非密钥） |
| `token` | string |  |  | 用令牌而非 key/secret 认证的场所所用的访问令牌；仅在设置时作为 Token 传给场所 |
| `extra` | map |  |  | 场所专有的账户选项，全部视为密钥 |

#### `database`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `url` | string |  |  | 数据库连接 URL |
| `max_pool_size` | integer |  | >= 0 | 数据库连接池最大连接数；0 即 max(40, 4 倍 CPU 核数)；低于 30 会告警，批量下载时可能耗尽连接 |
| `auto_create` | bool |  |  | 缺失时自动建 schema 与表；数据库本身须已存在 |
| `migrate` | bool |  |  | 允许删除/丢弃/重命名既有数据的升级步骤；未开启时遇到此类步骤会中止启动（先用 tool db-migrate --plan 查看） |
| `db_type` | string |  | `questdb` / `timescale` | questdb 或 timescale；省略时按端口判定（8812 为 questdb、5432 为 timescale，其他端口先假定 questdb）。端口不是这两个时请设置，此时 tool validate-config 会告警。无论取值，banbot 都不会自行安装任何软件 |
| `sid_registry_url` | string |  |  | QuestDB 多写入方 SID 分配用的 PostgreSQL 注册库 |
| `qdb_mem_pct` | number |  | >= 0, <= 1 | QuestDB 内存占比，默认 0.3 |
| `qdb_max_mem_mb` | integer |  | >= 0 | QuestDB 最大内存 MB，默认 16384 |
| `ilp_addr` | string |  |  | QuestDB ILP 批量写入 HTTP 地址；默认 &lt;url 主机>:9000；off 关闭 |

#### `run_policy[]`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `name` | string |  | required | 策略名，必填：已注册的策略名或 factor 定义名；多个策略项可同名，按顺序区分为 name、name_2、name_3 |
| `markets` | list |  |  | 策略运行的市场标签；为空 = 全部市场 |
| `filters` | list |  |  | 应用于策略所选品种的过滤器 |
| `universe` | map |  |  | 覆盖所属市场的品种池 |
| `run_timeframes` | list |  |  | 策略允许运行的周期 |
| `refine_tf` | any |  |  | 精细化周期：带单位的周期（如 5m）原样使用；数字或区间比例（如 3、2-4）表示把运行周期拆成相应份数的子周期；为空不精细化（1m 周期不会被精细化） |
| `max_pair` | integer |  | >= 0 | 策略最多交易的品种数 |
| `max_open` | integer |  | >= 0 | 策略最大未平仓订单数 |
| `max_simul_open` | integer |  | >= 0 | 单根 bar 最大同时开单数 |
| `order_bar_max` | integer |  | >= 0 | 向前模拟未平仓订单的最大 bar 数 |
| `min_tf_score` | number |  |  | 覆盖 TradeStrat.MinTfScore，0 保留所有评分的品种 |
| `stake_rate` | number |  | >= 0 | 本策略开单金额倍数 |
| `dirt` | string |  | `long` / `short` / `any` | 方向限制：long、short、any（默认） |
| `stop_loss` | any |  |  | 默认止损比例（相对入场价、不含杠杆）：数字如 0.05 或字符串如 5%，须大于 0，单笔订单自带的止损优先；不支持 map |
| `strat_perf` | map |  |  | 仅对本策略生效的按表现调整仓位，优先于顶层 strat_perf，参数含义见 strat_perf |
| `pairs` | list |  |  | 本策略交易的品种，如 BTC/USDT；设置后不再使用市场 universe、pairlists 与顶层 pairs；为空则回退到顶层 pairs 或 universe |
| `roll` | string |  | `auto` / `manual` / `close_only` | 合约换月时的持仓策略 |
| `no_review_apply` | bool |  |  | 本策略不接受 ai_advice.review.apply：仍复核并记录，但复核结果不改动其订单 |
| `params` | map |  |  | 策略参数，名称 -> 数值，策略通过参数接口读取；策略未声明的名称也会原样传入 |
| `pair_params` | map |  |  | 按品种覆盖参数，键为 market@symbol（market 为市场标签，如 spot@BTC/USDT）或纯 symbol，前者优先；命中的条目整体替换该品种的 params，不与 params 合并 |
| `engine` | string |  | `time_series` / `factor` | 运行引擎：time_series（默认）、factor，或运行的二进制注册的引擎名；其他值会被拒绝（该键保留，策略参数写在 params 下） |
| `id` | string |  |  | 策略唯一标识（需显式 engine） |
| `account` | string |  |  | 策略交易的账户（需显式 engine） |
| `capital_weight` | number |  | >= 0, <= 1 | 账户资金占比 [0,1]，不同于 stake_rate。同账户的时序策略不写 engine 也生效（未设置的平分剩余部分；单个且未写 engine 的策略忽略此项）；账户上有 factor 策略或显式 engine 的权重时，每个策略都要设置。合计不能超过 1，时序策略的权重不能为 0 |
| `<因子键>` | 映射 | | | `engine: factor` 的因子引擎键，直接写在策略下：`archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe`, `screen` |

#### `pairmgr`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `cron` | string |  |  | 交易对刷新的 cron 表达式 |
| `offset` | integer |  | >= 0 | 偏移限定数量选择 |
| `limit` | integer |  | >= 0 | 在应用 offset 之后，最多保留这么多个品种；0 表示不限制 |
| `force_filters` | bool |  |  | 对静态品种也强制应用过滤器 |
| `pos_on_rotation` | string |  |  | 品种切换时保留(hold)还是退出(close)仓位 |
| `use_latest` | bool |  |  | 刷新时使用最新数据 |

#### `strat_perf`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 按每个策略任务的近期表现评分缩放开单金额；策略级 strat_perf 优先于顶层，缺省或未启用时不缩放 |
| `min_od_num` | integer |  |  | 参与评估的最少订单数（最小 5） |
| `max_od_num` | integer |  |  | 评估使用的最大订单数（默认30，最小8） |
| `min_job_num` | integer |  |  | 最少 job 数（默认10，最小7） |
| `mid_weight` | number |  |  | 中等表现权重（默认0.3） |
| `bad_weight` | number |  |  | 较差表现权重（默认0.15） |

#### `order_guard`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `max_orders` | integer |  |  | 窗口内每账户最多下单数，超过则停止（默认300；负数关闭） |
| `window_secs` | integer |  |  | 限速窗口秒数（默认60） |
| `throttle_attempts` | integer |  |  | 被场所限速的订单发送次数（默认4） |
| `throttle_base_ms` | integer |  |  | 首次退避毫秒（默认250） |
| `throttle_cap_ms` | integer |  |  | 单次退避上限毫秒（默认4000） |
| `throttle_total_ms` | integer |  |  | 单订单退避总时长上限毫秒（默认10000） |
| `protection_retry_secs` | integer |  |  | 被拒绝的止损/止盈退出再次触发前的等待秒数（默认60） |
| `protection_attempts` | integer |  |  | 止损/止盈退出放弃前的发送次数（默认3） |
| `unknown_deadline_secs` | integer |  |  | 结果未知超过该秒数的订单按失败上报（默认900） |
| `late_fee_cap` | number |  |  | Gate、KuCoin 合约在成交之后才给出手续费：未读到期间场所现金允许低于账本的上限，占账户现金的比例（默认 0.002；负数为不允许） |

#### `entry_gate`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `allow_open` | bool |  |  | false 启动时关闭新开仓（平仓、止损、止盈、只减仓订单照常）；true 重新打开此前存储的关闭；省略则保持已存状态 |

#### `signal_push`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 把实盘（非回测、非 dry_run）订单成交腿推送到 bansite 信号用于跟单；需配置 secret |
| `addr` | string |  |  | BanConn 地址 |
| `api_url` | string |  |  | 签发 BanConn 密钥的 bansite 地址，默认 https://www.banbot.site；需与 addr 一起设置 |
| `secret` | string |  |  | bansite 签发的信号密钥 |
| `accounts` | list |  |  | 只推送这些账户；为空 = 全部 |
| `strategies` | list |  |  | 只推送这些策略；为空 = 全部 |
| `max_delay_secs` | integer |  | >= 0 | 默认最大跟单延迟，0 使用 bansite 信号默认值 |

#### `mail`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用 SMTP 邮件发送；为 false 时 mail 类型的通知渠道无法发送 |
| `host` | string |  |  | SMTP 服务器主机；使用隐式 TLS 直连（非 STARTTLS），并按该主机名校验证书 |
| `port` | integer |  | >= 0 | SMTP 隐式 TLS 端口，通常为 465 |
| `username` | string |  |  | SMTP 用户名 |
| `password` | string |  |  | username 对应的 SMTP 密码或授权码（PLAIN 认证）；username 同时用作发件人地址 |

#### `api_server`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用 API 服务 |
| `bind_ip` | string |  |  | 绑定地址，0.0.0.0 表示暴露到公网 |
| `port` | integer |  | >= 0, <= 65535 | API 服务监听的 TCP 端口，与 bind_ip 组成监听地址 bind_ip:port |
| `jwt_secret_key` | string |  |  | 用于签名 token 的密钥 |
| `CORS_origins` | list |  |  | 允许访问的来源（banweb 地址） |
| `users` | list |  |  | Dashboard / API 登录用户；配置了 api_server 口令的账户会自动作为用户加入；每个用户需 pwd_hash（bcrypt，推荐）或 pwd（明文，会告警），两者都没有则无法登录 |
| `mcp` | map |  |  | API 服务的 MCP 入口与审批设置；mcp.enable 为 true 才开启 |
| `allow_unauthenticated_chart_api` | bool |  |  | 允许未登录访问图表接口 |
| `turnstile` | map |  |  | 登录接口的 Cloudflare Turnstile |
| `pow_captcha` | map |  |  | 内置工作量证明登录验证码，与 turnstile 互斥 |
| `trusted_proxy_header` | string |  |  | 可信反向代理传递真实客户端 IP 的请求头；为空不信任 |
| `login_guard` | map |  |  | 登录防暴力破解参数 |

#### `api_server.users[]`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `user` | string |  |  | 登录用户名，登录时按该名称匹配用户 |
| `pwd` | string |  |  | 明文登录口令（常量时间比较）；设置了 pwd_hash 时忽略；建议改用 pwd_hash |
| `pwd_hash` | string |  |  | bcrypt 口令哈希 |
| `allow_ips` | list |  |  | 允许的客户端 IP |
| `acc_roles` | map |  |  | 对不同账户的角色 |
| `exp_hours` | number |  | >= 0 | token 过期小时数（默认168） |
| `mcp_level` | string |  |  | MCP 权限级别 |

#### 因子引擎高级区块

`data`、`execution`、`accounts.<名>` 的执行覆盖键与策略下的因子键由内置表校验（未知键、空值与类型/范围错误在加载时报错）。

| 区块 | 键 | 说明 |
| --- | --- | --- |
| `data` | `namespace` | 自由标签，追加到历史输入的存储标识后（&lt;标识>/namespace/&lt;标签>），使共用同一数据库的多次运行拥有互不混淆的输入与缓存身份。 |
| `data` | `page_rows` | 从存储读取历史输入时每个逻辑页的行数，默认 20000；由 data.archive 驱动时不能设置。 |
| `data` | `prefetch_rows` | 后台预取最多可领先回放缓存的总行数。省略时取 max_records 的一半（多个存储驱动因子取最小值），结果为 0 时回退为 page_rows 乘以流数量。 |
| `data` | `prefetch_concurrency` | 所有数据流并发进行的后台分页读取上限，默认 4，取值须在 1 到 32 之间。 |
| `data` | `page_bytes` | 单个已解码输入页的字节上限（0 表示不限制）。它只约束逻辑页载荷，不等于进程堆内存或 RSS。 |
| `data` | `archive` | 改为回放历史归档文件而非数据库存储，相对路径以声明它的配置文件为基准。仅当策略自身没有 chunks 时生效，此时 data 下只能保留 max_records、archive、pit_policy。 |
| `data` | `max_records` | 因子回放可同时保留的输入记录数上限（正整数），覆盖策略默认的 500000，同时影响默认预取行数。 |
| `data` | `pit_policy` | 历史输入的时点可见性策略。数据库存储必须显式写 static-approximation（使用最新值，不保证修订精确）且拒绝 strict；归档输入接受 available-at 或 strict。 |
| `execution` | `ts_facade` | 已移除的键：共享订单门面已不存在，内嵌时序机器人固定使用 Hub 订单管理器。写入会直接报配置错误，请删除。 |
| `execution` | `mode` | 因子回测的回放方式：events（默认）经账本回放订单事件，weights 只按目标权重评估；含时序引擎的混合回测必须用 events。枚举中的其他值可通过校验，但回测不读取。 |
| `execution` | `store` | 内嵌账户的账本 SQLite 文件路径（相对声明它的配置文件）。未设时为 &lt;数据目录>/execution/ledgers/&lt;env>/&lt;场所>-&lt;类型>/&lt;账户>/ledger.db；Hub 自行选择账本位置。 |
| `execution` | `history` | 回测账本冷历史的输出路径（相对声明它的配置文件），仅用于回测输出；不同账户不能共用同一路径。 |
| `execution` | `sender_lease_dir` | 用于跨进程围栏下单的发送方租约目录，必须与此前发送方使用的绝对目录完全一致。未设时为 &lt;数据目录>/execution/sender-leases（租约在目录内按账户区分）。 |
| `execution` | `hub_socket` | 执行 Hub 的 Unix socket 路径，默认 &lt;数据目录>/execution/hub.sock。父目录不得对组或其他用户可写，macOS 下路径约限 104 字节。 |
| `execution` | `live_provider` | 实盘订单的执行来源：留空、banexg 或 hub 都走 Hub（Hub 缺失时拒绝运行，不回退本地发送）；经 RegisterFactorLiveBinding 注册的自定义名称走内嵌执行路径。 |
| `execution` | `funding_policy` | 模拟中永续合约资金费的计法：explicit-zero 明确选择不计费，venue-rate 按交易所公布费率结算（dry_run 时序账户），required-stream 与 storage 在因子回测中从数据流取资金费。dry_run Hub 上的因子引擎必须写 explicit-zero。 |
| `execution` | `protection_mode` | 止损等保护单的存放位置：software 由本地监控，native_preferred 在适配器声明支持时下交易所原生条件单。省略时随 order_mode（local 对应 software，exchange_first 对应 native_preferred）。 |
| `execution` | `order_mode` | 下单摆放策略：local 把远离市价的限价单和休眠的特殊单留在本地，只把可成交部分发往交易所；exchange_first 对独占的限价单取消距离条件直接挂到交易所。止损、追踪激活和到期从不放宽。 |
| `execution` | `near_limit_bps` | local 模式下限价单离现价多近（基点，0 到 10000）才会挂到交易所，0 或省略取 10 基点。它只是相对距离，并不允许在限价之外内部成交。 |
| `execution` | `paper_fill_model` | 模拟订单的成交假设：midpoint（留空时的默认）按中间价成交，bid-ask 穿越买卖价差，mid-entry-market-exit 假设入场限价按中间价成交、离场按市价穿越。内嵌生产时序机器人不接受该键。 |
| `execution` | `instruments` | 账户的账本品种声明，键为正整数 SID（数字或数字字符串），值为含品种字段的映射。无法从市场规则推导单位的内嵌与回放账户必须声明。 |
| `execution` | `margin_rate` | 风控准入对持仓名义金额计提的保证金率，取 (0, 1] 的小数比例（0.1 即 10%）。生产与纸面账户必填；设置了 leverage 时 margin_rate 不得低于 1/leverage。 |
| `execution` | `max_account_margin` | 账户总保证金的绝对上限，单位为结算币种（十进制数）。增加保证金的订单一旦超过该上限或账户权益就会被拒绝，减仓不受限。 |
| `execution` | `max_virtual_gross` | 所有策略虚拟持仓名义总额（gross）的绝对上限，单位为结算币种（十进制数）。使总额超过该值的订单会被拒绝，减仓不受限。 |
| `execution` | `strategy_gross_limit` | 单个策略的名义总额上限，单位为结算币种（十进制数），同时作为该策略的最大名义金额。存储回测中省略或为 0 时取初始净值乘以杠杆。 |
| `execution` | `accounts` | 按账户名组织的旧式账户级覆盖：每个账户可写同一组执行键并覆盖全局 execution 的值；推荐改用根级 accounts，同一字段两处都写会报冲突。 |
| `account` | `ts_facade` | 已移除的键：共享订单门面已不存在，内嵌时序机器人固定使用 Hub 订单管理器。写入会直接报配置错误，请删除。 |
| `account` | `mode` | 因子回测的回放方式：events（默认）经账本回放订单事件，weights 只按目标权重评估；含时序引擎的混合回测必须用 events。枚举中的其他值可通过校验，但回测不读取。 |
| `account` | `store` | 内嵌账户的账本 SQLite 文件路径（相对声明它的配置文件）。未设时为 &lt;数据目录>/execution/ledgers/&lt;env>/&lt;场所>-&lt;类型>/&lt;账户>/ledger.db；Hub 自行选择账本位置。 |
| `account` | `history` | 回测账本冷历史的输出路径（相对声明它的配置文件），仅用于回测输出；不同账户不能共用同一路径。 |
| `account` | `sender_lease_dir` | 用于跨进程围栏下单的发送方租约目录，必须与此前发送方使用的绝对目录完全一致。未设时为 &lt;数据目录>/execution/sender-leases（租约在目录内按账户区分）。 |
| `account` | `hub_socket` | 执行 Hub 的 Unix socket 路径，默认 &lt;数据目录>/execution/hub.sock。父目录不得对组或其他用户可写，macOS 下路径约限 104 字节。 |
| `account` | `live_provider` | 实盘订单的执行来源：留空、banexg 或 hub 都走 Hub（Hub 缺失时拒绝运行，不回退本地发送）；经 RegisterFactorLiveBinding 注册的自定义名称走内嵌执行路径。 |
| `account` | `funding_policy` | 模拟中永续合约资金费的计法：explicit-zero 明确选择不计费，venue-rate 按交易所公布费率结算（dry_run 时序账户），required-stream 与 storage 在因子回测中从数据流取资金费。dry_run Hub 上的因子引擎必须写 explicit-zero。 |
| `account` | `protection_mode` | 止损等保护单的存放位置：software 由本地监控，native_preferred 在适配器声明支持时下交易所原生条件单。省略时随 order_mode（local 对应 software，exchange_first 对应 native_preferred）。 |
| `account` | `order_mode` | 下单摆放策略：local 把远离市价的限价单和休眠的特殊单留在本地，只把可成交部分发往交易所；exchange_first 对独占的限价单取消距离条件直接挂到交易所。止损、追踪激活和到期从不放宽。 |
| `account` | `near_limit_bps` | local 模式下限价单离现价多近（基点，0 到 10000）才会挂到交易所，0 或省略取 10 基点。它只是相对距离，并不允许在限价之外内部成交。 |
| `account` | `paper_fill_model` | 模拟订单的成交假设：midpoint（留空时的默认）按中间价成交，bid-ask 穿越买卖价差，mid-entry-market-exit 假设入场限价按中间价成交、离场按市价穿越。内嵌生产时序机器人不接受该键。 |
| `account` | `instruments` | 账户的账本品种声明，键为正整数 SID（数字或数字字符串），值为含品种字段的映射。无法从市场规则推导单位的内嵌与回放账户必须声明。 |
| `account` | `margin_rate` | 风控准入对持仓名义金额计提的保证金率，取 (0, 1] 的小数比例（0.1 即 10%）。生产与纸面账户必填；设置了 leverage 时 margin_rate 不得低于 1/leverage。 |
| `account` | `max_account_margin` | 账户总保证金的绝对上限，单位为结算币种（十进制数）。增加保证金的订单一旦超过该上限或账户权益就会被拒绝，减仓不受限。 |
| `account` | `max_virtual_gross` | 所有策略虚拟持仓名义总额（gross）的绝对上限，单位为结算币种（十进制数）。使总额超过该值的订单会被拒绝，减仓不受限。 |
| `account` | `strategy_gross_limit` | 单个策略的名义总额上限，单位为结算币种（十进制数），同时作为该策略的最大名义金额。存储回测中省略或为 0 时取初始净值乘以杠杆。 |
| `instrument` | `id` | 品种的规范标识（非空、首尾无空白），账本的批次、订单和计划都用它引用；在账户内必须唯一，且不得等于期权的标的标识。 |
| `instrument` | `version` | 品种描述的规范版本号（非空、首尾无空白）。规则变化即为新版本，已持久化的批次保留开仓时的版本。 |
| `instrument` | `valuation` | 估值模型：linear_perpetual、linear_future 按价差乘合约乘数结算盈亏；inverse_perpetual、inverse_future 以基础币种结算（1/开仓价 - 1/平仓价）；spot 以全额现金换入换出；cash_european_option 到期按期权收益结算（需配 option）。 |
| `instrument` | `option` | 期权条款（标的标识、call 或 put、行权价、到期时间、压力上限、行权方式、交割方式）。valuation 为 cash_european_option 时必填，其他估值模型下会被拒绝。 |
| `instrument` | `bond` | 债券条款（面值、年票息率、付息频率、发行与到期时间、计息规则、数量单位、报价方式），只能与 spot 估值一起使用。 |
| `instrument` | `settlement_currency` | 该品种的盈亏、手续费和保证金的结算币种（非空、首尾无空白）。 |
| `instrument` | `quantity_step` | 最小可交易数量步长（正十进制数）。账本按整数步长记数量，名义金额 = 步数 × quantity_step × contract_size × 价格。 |
| `instrument` | `contract_size` | 账本一个数量单位的价值（正十进制数），是名义金额和盈亏计算中的乘数。加密货币现货与线性合约的数量是基础币，填 1（不是场所的张面值，OKX、Gate 等也一样）；反向合约填每张的计价币面值；期货、CFD 等按手计价的品种填每手对应的标的数量。 |
| `instrument` | `price_tick` | 品种报价的最小价格变动单位（正十进制数）。 |
| `instrument` | `money_scale` | 金额取整的小数位数（0 到 18），用于结果不是有限小数的场景，例如反向合约名义金额（四舍五入）。 |
| `instrument` | `min_steps` | 最小下单量，以数量步长数计（非负整数），小于它的订单会被拒绝。绑定了带日期的规则版本时不再使用，改按当时的规则集。 |
| `instrument` | `min_notional` | 最小下单名义金额，单位为结算币种（非负十进制数），低于它的订单按低于最小名义金额拒绝。已绑定规则集时不再使用。 |
| `instrument` | `expiry_ms` | 有到期日合约的最后交易时间，Unix 毫秒时间戳；0 或省略表示无到期日或未知。 |
| `instrument` | `calendar` | 交易日历名称：该日历的日切会老化此品种持仓（今仓转昨仓）并释放卖出锁定与未交收现金；留空使用账户默认日历。 |
| `factor` | `archive` | 作为唯一输入分块回放的不可变归档文件路径（相对声明它的配置文件，且限制在数据目录内）。是 chunks 只有一项时的简写；设置后该策略不再使用 data.archive。 |
| `factor` | `chunks` | 归档回放区间列表，每项为 {path, from, to}。区间必须严格按时间递增且互不重叠；省略则改为从数据库读取。 |
| `factor` | `snapshot` | 声明输入数据的谱系（宇宙、SID 映射、schema、数据源版本、可见性）。归档回放缺失的部分由扫描文件推导，数据库存储则由引擎自动填充。 |
| `factor` | `combo` | 把各表达式输出列合成为每个标的一个分数的方式。这里设置了 method 就会整体覆盖 expressions.combine；省略则使用 expressions.combine（默认等权）。 |
| `factor` | `portfolio` | 把分数转成目标持仓：构建器、多空数量与名义额、调仓、选股、持仓、过渡与资金分配规则。具体键见 portfolio 分区。 |
| `factor` | `decision` | 决策节奏与成交窗口：网格间隔与延迟、下单延迟与有效期、在途上限，以及源事件决策。默认值来自 run_timeframes。 |
| `factor` | `research` | 研究输出设置：未来收益标签、等待标签成熟的时长，以及是否输出每次决策的面板行。 |
| `factor` | `manifest` | 标识本次运行的可复现清单：币种、代码版本、参数与成本。因子计划哈希、宇宙版本、可见性策略和延迟假设由引擎在运行时覆盖，写了也无效。 |
| `factor` | `prices` | 提供标价与成交报价的价格流 {source, timeframe, field}。省略时：数据库回放在 events 模式用 1m 收盘价，其他模式用决策周期收盘价；归档回放有 tick 流时用 tick。 |
| `factor` | `funding_source` | 承载资金费率记录的数据源名。资金费政策为 required-stream 或 storage 时必须有；数据库回放默认取内置 funding_rate 源，归档回放默认取名为 funding 的源。 |
| `factor` | `initial_nav` | 策略的初始净值，单位为 manifest 币种。默认取 wallet_amounts 中该币种的金额，没有则为 10000；设置了 capital_weight 时按其比例缩放。 |
| `factor` | `max_records` | 回放在内存中保留的输入记录数上限（正整数，默认 500000）。设置了 data.max_records 时以后者为准。 |
| `factor` | `definition` | 要运行的已注册 Go 因子定义名。与 expressions 互斥；两者都不写时默认取策略名，表达式策略不使用它。 |
| `factor` | `expressions` | 内联因子公式：周期、数据绑定、参数、中间量 lets、命名输出和合成规则。与 Go 定义互斥；其 timeframe 必须与 run_timeframes 一致。 |
| `factor` | `option_expiry_source` | 驱动期权到期结算的数据源名。仅 events 模式的纸面账户回放可用，且必须不同于价格源和资金费源；实盘不接受。 |
| `factor` | `terminal_settlement_source` | 驱动标的终局交割结算的数据源名。仅 events 或 weights 回放可用，且必须不同于价格源、资金费源和期权到期源；实盘不接受。 |
| `factor` | `pit_min_universe_ratio` | Weights 模式的时点保护：决策网格上缺输入的标的被剔除，只要存活比例不低于上次被接受决策的该比例，决策就继续。0 表示 0.5（且至少 2 个标的），负数关闭剔除，大于 1 会报错。 |
| `factor` | `pit_delist_penalty_bps` | 持仓标的退出时点宇宙并按最后标价平仓时额外扣除的不利成本，单位为名义额的基点；若其数据之后恢复则退回。0 表示 100，负数关闭。 |
| `factor` | `universe` | 滚动流动性宇宙：在每次重选时按可见成交额对 pairs 候选重新排名，只交易靠前的品种。不能与 rolling_universe 同时设置，也可写在 portfolio 下。 |
| `factor` | `rolling_universe` | universe 的别名，键和行为完全相同。同时设置 universe 与 rolling_universe 会报错。 |
| `factor` | `screen` | 每次决策时执行的选股漏斗：steps 逐步过滤候选，再由 rank 与 top 保留排名靠前的 N 个。使用与 expressions 相同的表达式语言，并把可投资与可交易集合收窄为选出的品种。 |
| `expressions` | `schema_version` | 表达式规格的格式版本。必须为 1，其他值会导致编译失败。 |
| `expressions` | `timeframe` | 公式的决策周期（如 1h）。必须与策略的 run_timeframes 一致；省略时取自它。 |
| `expressions` | `bindings` | 别名到数据绑定的映射。公式用 field(别名, 字段名) 读取原始字段，因此每个别名都要指明数据源、周期和采样规则。 |
| `expressions` | `params` | 公式中以 param.名称 引用的具名有限数值，使可调常量集中在一处。 |
| `expressions` | `lets` | 具名的中间公式，可被 outputs 和其他 lets 引用。每个 let 即使未被使用也会校验，但只有 outputs 能触达的部分才会计算。 |
| `expressions` | `outputs` | 输出列名到公式文本的映射，至少要有一个。每个输出是一列分数，由 combine 合成为每个标的的最终分数。 |
| `expressions` | `combine` | 把各输出列合成为一个分数。键与 combo 相同；省略 columns 时使用全部非保留输出，省略 method 时等权。 |
| `binding` | `source` | 该别名读取的数据源，如 kline 或 funding_rate。必填且不能为空。 |
| `binding` | `timeframe` | 数据源行的原生周期（如 1h、1d，非周期源用 event）。必填；与决策周期不同时必须使用 asof 采样。 |
| `binding` | `sampling` | 源数据行与决策网格的对齐方式。省略或 source-events 读取当前事件的行，且要求与决策周期相同；asof 与 asof-latest 等效，取当时可见且不超过 max_age_ms 的最新一行。 |
| `binding` | `max_age_ms` | as-of 观测允许的最大陈旧时间，单位毫秒，超过后该数据流无效。asof 采样必须为正，source-events 必须为 0。 |
| `decision` | `interval_ms` | 一个决策网格步长，单位毫秒。默认等于 run_timeframes 的 K 线时长且必须为正；使用表达式时须与表达式 timeframe 一致。 |
| `decision` | `delay_ms` | 从网格时刻到实际做出决策的毫秒数，数据只在该截止时间之前可见。默认 0 表示在网格时刻决策；启用 source_event_decisions 时必须为 0。 |
| `decision` | `latency_ms` | 从决策到可成交的第一个报价之间的延迟，单位毫秒。必须为正，默认 1。 |
| `decision` | `expiry_ms` | 决策之后目标仍可成交的毫秒数，成交只使用 latency_ms 到 expiry_ms 之间的报价。必须大于 latency_ms，默认 60000。 |
| `decision` | `max_pending` | 同时等待结束报价的标签评估个数上限（正数，默认 64）。超过会中止回放。 |
| `decision` | `source_event_decisions` | true 表示决策在 decision.source/timeframe 的已闭合 K 线发布时触发，而不是按固定时钟网格。需要同时写 decision.source 与 timeframe、delay_ms 为 0，实盘不接受。 |
| `decision` | `source` | 其已闭合 K 线驱动决策的数据源。仅在 source_event_decisions 为 true 时允许且必填。 |
| `decision` | `timeframe` | 驱动决策的时钟源的周期。仅在 source_event_decisions 为 true 时允许且必填。 |
| `prices` | `source` | 提供价格的数据源，如 kline 或 tick。最终价格流必须有它；省略时由运行推导。 |
| `prices` | `timeframe` | 价格流的周期（如 1m，tick 用 event）。events 模式和实盘只接受 event 或 1m。周期过粗会让成交落在下一根 K 线，通常已超过有效期。 |
| `prices` | `field` | 从每条价格记录读取作为报价的字段，如 K 线用 close、tick 用 price。最终价格流必须有它。 |
| `combo` | `method` | 各列之间的加权方式。equal 为等权，fixed 直接使用 weights，history-* 按标签上已成熟的历史 IC / 秩 IC / ICIR / EWMA 加权。实盘只接受 equal 和 fixed。 |
| `combo` | `columns` | 参与合成的输出列。表达式策略默认取所有非保留的组合列输出；每个名称必须是已有输出且不能重复。 |
| `combo` | `weights` | 列名到权重的映射。method 为 fixed 或 fallback 为 fixed 时，每一列都必须提供；固定权重按原值使用，不会归一化。 |
| `combo` | `min_samples` | 历史方法：某列获得权重前所需的已成熟 IC 截面数下限（0 与 1 都表示 1）。不足的列被跳过。 |
| `combo` | `min_pairs` | 历史方法：一个截面要计入 IC 样本所需的有效标的数下限（实际下限为 2）。更小的截面被忽略。 |
| `combo` | `min_confidence` | 历史方法：某列保留权重所需的 \|平均 IC\| / 标准误（类 t 统计量，非负）下限。0 表示不检查。 |
| `combo` | `decay` | history-ewma 的平滑系数 alpha，取值 0 到 1，作用于每个新的 IC 样本。0 表示 0.2；其他方法忽略。 |
| `combo` | `direction` | 历史方法：signed（默认）允许预测方向为负的列带负权重；positive 把负权重截为 0。 |
| `combo` | `fallback` | 历史方法在没有任何列拥有足够合格历史时的处理：equal（默认）用等权，fixed 用 weights，error 直接报错。使用回退时会产生诊断。 |
| `combo` | `label` | 为 IC 历史提供已成熟收益的研究标签名。声明了多个标签而省略时取最短期限（同期限按名称排序）；必须是已声明的标签。 |
| `portfolio` | `builder` | 已注册的组合构造器名称，由它产出理想权重；省略时使用内置 top-bottom-k-v1（按分数取头尾 K 个），配置了 policy 或子块时则走生命周期策略。 |
| `portfolio` | `k` | 每侧持仓数量（整数，入口默认 10）。top-bottom-k-v1 使用它；生命周期策略在未配置 selection 块时把它作为 long_k/short_k，这些路径下必须为正。 |
| `portfolio` | `long_notional` | 多头侧预算，占策略净值的比例（默认 0.5）。多空预算之和必须为正；0 表示不做多。 |
| `portfolio` | `short_notional` | 空头侧预算，占策略净值的比例（默认 0.5）。0 表示不做空。 |
| `portfolio` | `long_min_score` | 多头绝对分数门槛：仅分数 >= 该值的标的可入选。省略表示不设门槛，显式 0 是有效门槛；selection.long_min_score 优先。 |
| `portfolio` | `short_max_score` | 空头绝对分数门槛：仅分数 &lt;= 该值的标的可入选。省略表示不设门槛，显式 0 是有效门槛；selection.short_max_score 优先。 |
| `portfolio` | `unfilled_slot_policy` | 门槛导致名额未满时的处理：cash 每个入选标的各得预算/K，余额留作现金；rescale 把该侧预算平摊给实际入选标的（仍受 asset_cap 限制）。selection.unfilled_slot_policy 优先。 |
| `portfolio` | `asset_cap` | 单个标的的最大绝对权重（占净值比例），0 表示不限制。allocation.asset_cap 未设时以此为准。 |
| `portfolio` | `drift_threshold` | 漂移缓冲，范围 [0,1)，按净值比例：持仓权重与新目标差距小于该值时保持原数量不调仓。0 表示关闭；rebalance/allocation 中的 drift_threshold 优先。 |
| `portfolio` | `mode` | 新目标如何替换旧目标：full（默认）把新目标中缺席的标的视为权重 0 并平仓；patch 只更新列出的标的，其余保持不变。 |
| `portfolio` | `policy` | 组合策略名称。lifecycle-v1 为内置策略（选股、分配、持有、过渡、约束）；配置了 rebalance/selection/holding/transition/allocation 子块且无 policy_params 时默认即为它。其它名称对应自定义已注册策略。 |
| `portfolio` | `policy_params` | 原样传给自定义策略的参数映射；必须显式指定 policy，数值须有限。内置 lifecycle-v1 不使用。 |
| `portfolio` | `rebalance` | 生命周期策略的调仓节奏子块（见 rebalance 各键）；省略时每根 K 线都调仓。 |
| `portfolio` | `selection` | 生命周期策略的选股子块：每侧数量、分数门槛、保留与分组限制（见 selection 各键）。 |
| `portfolio` | `holding` | 持有规则子块：最短/最长持有期、止损、既有持仓接管与冷却（见 holding 各键）。 |
| `portfolio` | `transition` | 过渡子块：被淘汰标的如何退出、权重如何向新目标移动（见 transition 各键）；省略时为 direct。 |
| `portfolio` | `allocation` | 分配子块：每侧预算如何分给入选标的，以及组合约束（见 allocation 各键）；省略时等权。 |
| `portfolio` | `universe` | 滚动流动性宇宙重组配置（mode、top_n、回看窗口、调整节奏、always_include）；不能与 rolling_universe 同时设置。 |
| `portfolio` | `rolling_universe` | 本块内 universe 的别名；与 universe 同时设置会报错。 |
| `rebalance` | `every_bars` | 每 N 根基础决策 K 线调仓一次（N >= 1）。与 duration、calendar 互斥；三者都未设置时默认为 1。 |
| `rebalance` | `anchor` | 按 K 线数/时长调仓的绝对锚点，Unix 毫秒（默认 0）。轮次从该时间起算，相同锚点下调仓网格与数据起点无关；不能与 calendar 同用。 |
| `rebalance` | `phase` | 调仓节奏的偏移，单位为 K 线数（0 &lt;= phase &lt; every_bars，默认 0），决定每个周期内哪一根触发调仓；不能与 calendar 同用。 |
| `rebalance` | `duration` | 调仓间隔，正的 Go 时长字符串（如 4h、90m），在 anchor 网格上计量。与 every_bars、calendar 互斥。 |
| `rebalance` | `calendar` | 按日历调仓：daily、weekly（ISO 周）或 monthly，在 timezone 内每个新的日/周/月的第一根 K 线调仓。必须同时给出 calendar_version；与 every_bars、duration 互斥。 |
| `rebalance` | `calendar_version` | 设置 calendar 时必填的日历规则版本标签。它只计入策略身份，不影响调仓时点；规则变更时改变它以区分版本。 |
| `rebalance` | `timezone` | calendar 调仓切分日/周/月所用的 IANA 时区（默认 UTC）；仅在设置 calendar 时有意义。 |
| `rebalance` | `drift_threshold` | 漂移缓冲，范围 [0,1)，按净值比例：同向持仓与目标差距小于该值时保持原数量。0 表示关闭；与 allocation.drift_threshold 同时设置时必须相等。 |
| `selection` | `long_k` | 多头持仓数量（整数 >= 0）。与 long_quantile 互斥；整个 selection 块缺省时取 portfolio.k。 |
| `selection` | `short_k` | 空头持仓数量（整数 >= 0）。与 short_quantile 互斥。 |
| `selection` | `long_quantile` | 多头数量按有效打分标的的比例 (0,1] 计算（向上取整）；取代 long_k，二者不能同时设置。 |
| `selection` | `short_quantile` | 空头数量按有效打分标的的比例 (0,1] 计算（向上取整）；取代 short_k，二者不能同时设置。 |
| `selection` | `long_min_score` | 多头绝对分数门槛：分数低于它的候选不入选。省略表示不设门槛，显式 0 是有效门槛；被保留的旧持仓同样需要通过。 |
| `selection` | `short_max_score` | 空头绝对分数门槛：分数高于它的候选不入选。省略表示不设门槛，显式 0 是有效门槛；被保留的旧持仓同样需要通过。 |
| `selection` | `unfilled_slot_policy` | 入选数量少于名额时的权重：cash 按名额数均分预算，未用部分留作现金；rescale 按实际入选数均分，使该侧满仓。省略时设了分数门槛则为 cash，否则为 rescale。 |
| `selection` | `retain_rank` | 名次滞后保留（整数，0 表示关闭）：已持有标的只要仍在本侧前 retain_rank 名内，即使跌出前 K 也继续保留，并挤掉最弱的新入选标的。 |
| `selection` | `dropout` | 限制换手（整数，0 表示关闭）：被选股淘汰的持仓中，每轮只真正剔除最弱的 dropout 个，其余保持上次权重。 |
| `selection` | `group_quota` | 分组名到每侧最多入选数量的映射；要求标的有可见的分组标签。 |
| `selection` | `missing_scores` | 有效分数少于名额时的行为：skip（默认）跳过本次选股并保持现有持仓；shrink 少选几个；cash 目标全部转为现金。 |
| `holding` | `min_bars` | 最短持有的决策 K 线数：被淘汰的标的须持有满该时长才会退出（止损与强制退出不受限）。不能与 min_duration 同用；cohort 过渡下不得超过 period_bars。 |
| `holding` | `max_bars` | 最长持有的决策 K 线数：持有满该时长后强制退出（并进入冷却）。不能与 max_duration 同用；须 >= min_bars。 |
| `holding` | `min_duration` | 最短持有时长，正的 Go 时长字符串（如 24h），含义同 min_bars 但按时间计。不能与 min_bars 或 cohort 过渡同用。 |
| `holding` | `max_duration` | 最长持有时长，正的 Go 时长字符串（如 72h），含义同 max_bars 但按时间计。不能与 max_bars 同用；须 >= min_duration。 |
| `holding` | `stop_loss_pct` | 相对入场价的止损比例，价格比例，范围 [0,1)（0.05 表示 5%，默认 0 关闭）；触发后强制退出并进入冷却。 |
| `holding` | `trailing_stop_pct` | 相对入场后最有利价格的移动止损比例，价格比例，范围 [0,1)（0.05 表示 5%，默认 0 关闭）；触发后强制退出并进入冷却。 |
| `holding` | `by_asset` | 按标的名称覆盖持有规则的映射；每项可含 min_bars、max_bars、min_duration、max_duration、stop_loss_pct、trailing_stop_pct，显式 0 同样会覆盖基础值。 |
| `holding` | `adopt` | 对启动时已存在但成交时间未知的持仓的处理：adopt 视为此刻开仓；reject（默认）在配置了最短/最长持有规则而无法确定持仓年龄时报错。 |
| `holding` | `cooldown_bars` | 标的被强制退出（止损、风控、最长持有）后禁止再次入场的 K 线数，整数 >= 0（默认 0，下一轮即可再入选）。 |
| `holding_asset` | `min_bars` | 该标的的最短持有 K 线数；覆盖基础值（并清除基础 min_duration），显式 0 表示关闭。同一项内不能与 min_duration 同用。 |
| `holding_asset` | `max_bars` | 该标的的最长持有 K 线数；覆盖基础值（并清除基础 max_duration），显式 0 表示关闭。同一项内不能与 max_duration 同用。 |
| `holding_asset` | `min_duration` | 该标的的最短持有时长（Go 时长字符串）；覆盖基础值（并清除基础 min_bars）。 |
| `holding_asset` | `max_duration` | 该标的的最长持有时长（Go 时长字符串）；覆盖基础值（并清除基础 max_bars）。 |
| `holding_asset` | `stop_loss_pct` | 该标的的止损比例，相对入场价的价格比例，范围 [0,1)；覆盖基础值，显式 0 表示对该标的关闭。 |
| `holding_asset` | `trailing_stop_pct` | 该标的的移动止损比例，相对入场后最有利价格的价格比例，范围 [0,1)；覆盖基础值，显式 0 表示对该标的关闭。 |
| `transition` | `mode` | 持仓如何变化：direct（默认）被淘汰即一次性平仓；linear-exit、geometric 分多轮缩减；target-step 每轮把各权重向目标移动 alpha 比例；cohort 把仓位拆成错开的多批，每批存活 period_bars。 |
| `transition` | `exit_steps` | linear-exit 模式下被淘汰标的降到 0 所需的轮数（整数 > 0，必填），每轮缩减锚定仓位的 1/steps；其它模式不允许设置。 |
| `transition` | `basis` | 退出节奏缩放的对象（linear-exit、geometric 必填）：quantity 按退出锚点的持仓数量缩放；weight 按净值权重缩放。其它模式不允许设置。 |
| `transition` | `period_bars` | cohort 模式下每批的存活时长，决策 K 线数，必填且须为 rebalance.every_bars 的整数倍；仓位被拆成 period_bars/every_bars 批（最多 1024）。 |
| `transition` | `startup` | cohort 启动方式：gradual（默认）每次调仓开一批直到建满；seed-all 首次按当前排名一次开满所有批次并错开到期。仅 cohort 模式可用。 |
| `transition` | `sizing` | cohort 仓位口径：entry-nav（默认）按入场时净值固定各批数量；current-nav 在每次有效调仓时按当前净值重新计算各批数量。仅 cohort 模式可用。 |
| `transition` | `on_reselect` | 正在退出的标的被重新选中时的处理（仅退出类模式，默认 restore）：restore 取消退出；resume 在当前仓位暂停退出；finish、new-cohort 继续完成退出并忽略本轮重选。 |
| `transition` | `ratio` | 仅 geometric 模式（必填，范围 (0,1)）：每轮保留锚定仓位的 ratio^step，例如 0.5 表示每轮减半。 |
| `transition` | `final_threshold` | 仅 geometric 模式（必填，范围 (0,1)）：剩余比例降到该值及以下时一次性清仓。 |
| `transition` | `alpha` | 仅 target-step 模式（必填，范围 (0,1]）：每次调仓把权重从上次值向目标移动的比例；1 等同于 direct。 |
| `transition` | `entry_window_bars` | 仅 cohort 模式：每批创建后允许继续向计划数量建仓的 K 线数（默认 every_bars）；之后只保留已成交部分。 |
| `transition` | `by_asset` | 按标的名称覆盖 exit_steps（linear-exit）或 ratio（geometric）的映射；其它模式不允许设置。 |
| `transition_asset` | `exit_steps` | linear-exit 模式下该标的的退出轮数（整数 > 0 覆盖基础值，0 沿用基础值）；其它模式无效。 |
| `transition_asset` | `ratio` | geometric 模式下该标的的衰减比例，范围 (0,1)（0 沿用基础值）；其它模式无效。 |
| `allocation` | `method` | 每侧预算在入选标的间的分配方式（默认 equal）：equal 等权；score 按分数绝对值加权；fixed-notional 每个标的固定 fixed_notional（不超过等分额）；inverse-volatility 按 1/波动率加权；vol-target 把每个标的风险贡献封顶在 vol_target；erc（别名 risk-parity）、hrp、min-variance、mean-variance 基于近期收益协方差。 |
| `allocation` | `volatility_column` | inverse-volatility、vol-target 使用的因子输出列名，存放各标的波动率（默认 volatility）；仅正的有限值有效。 |
| `allocation` | `beta_column` | beta_cap 使用的因子输出列名，存放各标的 beta（默认 beta）；设置 beta_cap 时持仓标的必须有有限的 beta。 |
| `allocation` | `risk_window` | erc/hrp/min-variance/mean-variance 估计协方差所用的决策 K 线收益观测数（默认 20，整数 2..10000）；观测不足时退化为按波动率倒数或等权。 |
| `allocation` | `shrinkage` | 协方差收缩强度，范围 [0,1]（默认 0）：0 用样本协方差，越大则把非对角项向 0 收缩得越多。 |
| `allocation` | `risk_aversion` | mean-variance 的风险厌恶系数（> 0，默认 1）；仅 method 为 mean-variance 时允许设置。 |
| `allocation` | `reserve_ratio` | 每侧预算中保留为现金的比例，范围 [0,1)（默认 0）：实际预算为 long/short_notional * (1 - reserve_ratio)。 |
| `allocation` | `fixed_notional` | 每个标的的名义金额，策略预算币种，method 为 fixed-notional 时必填（> 0），其它方法不允许；权重为 fixed_notional / 净值，并不超过该侧预算的等分额。 |
| `allocation` | `vol_target` | 风险目标，method 为 vol-target 时必填（> 0），其它方法不允许，单位与波动率列一致：每个标的权重不超过 vol_target / (波动率 * 标的数)。 |
| `allocation` | `asset_cap` | 单个标的的最大绝对权重，占净值比例（0 表示不限）；分配时截断，并作为组合约束再次按比例缩减。 |
| `allocation` | `group_caps` | 分组名到该组绝对权重上限（占净值比例）的映射；每个持仓标的必须有可见分组，超限的组整体按比例缩减。 |
| `allocation` | `turnover_limit` | 单次调仓的最大单边换手，占净值比例（权重变化 L1 的一半，0 表示不限）；普通调整向上次权重插值，强制退出不受限，风险上限仍然优先。 |
| `allocation` | `drift_threshold` | 漂移缓冲，范围 [0,1)，按净值比例：与目标差距小于该值的持仓保持原数量。0 表示关闭；优先于 rebalance.drift_threshold，二者同时设置时必须相等。 |
| `allocation` | `net_cap` | 净敞口（多头权重减空头权重）绝对值上限，占净值比例，0 表示不限；超限时所有权重按比例缩减。 |
| `allocation` | `beta_cap` | 组合 beta（权重 * beta 之和）绝对值上限，0 表示不限；要求每个持仓标的有有限的 beta，超限时所有权重按比例缩减。 |
| `research` | `labels` | 未来收益标签列表，每项含 name、kind、horizon、overlapping、periods_per_year。省略时每个决策周期默认一个 executable-return 标签；空列表仅在没有 research 模式和历史合成时允许。 |
| `research` | `label_wait_ms` | 在标签期限之后额外等待其结束报价的毫秒数，超过则该标签记为未完成。非负，默认 0。 |
| `research` | `panel` | all（默认）在每次决策为每个标的和列输出一行面板；none 不输出面板行。事件、汇总和账本数字不受影响。 |
| `research` | `quantiles` | 评估中因子值分层的桶数，2 到 50，默认 5。只改变评估报告，不改变策略。 |
| `research` | `lags` | 要扫描的执行延迟，为以决策次数计的正整数列表（加载时排序去重，最多 32 个，每个不超过 1000）。每个延迟度量更早那么多次决策的因子值对当前标签的预测力。空（默认）不保留任何帧。 |
| `research` | `group` | 映射 {source, field}，指定保存每个标的所属分组（行业、板块等）的 DataSeries 字段，绑定方式与 group.demean(x, "source", "field") 相同，按每次决策时刻读取。NULL 或缺失表示无分组。默认不分组。 |
| `research_group` | `source` | 分组字段所在的数据源，如提供行业标签的数据源。必填；会按决策周期为所有标的订阅，并按每次决策时刻读取。 |
| `research_group` | `field` | 该数据源中给出分组名的字段；字符串、整数等标量按可读形式保留，NULL 表示无分组。必填。 |
| `snapshot` | `grid_time` | 逻辑决策网格时刻（毫秒时间戳）。引擎在每次决策时覆盖它，写入的值对运行没有影响。 |
| `snapshot` | `decision_time` | 快照的可见性截止时间（毫秒时间戳）。引擎在每次决策时覆盖它，写入的值对运行没有影响。 |
| `snapshot` | `replay_time` | 任何非零值都会让可见性额外要求每行的本地接收时间不晚于截止时间（复现系统当时实际知道的内容），值本身会被替换为决策时间。默认 0 不考虑接收时间。 |
| `snapshot` | `universe` | 运行使用的标的池（可投资、参照、可交易、评估、跟踪）及版本标签。归档回放省略时默认取文件中出现的所有 SID。 |
| `snapshot` | `sid_map` | SID 到稳定品种名的映射，池中每个 SID 都必须有对应项。归档缺失的映射由其记录推导。 |
| `snapshot` | `schemas` | 数据源名到 schema 哈希的映射；未声明 schema 的数据源其行会被拒绝。省略时由归档字段类型推导。 |
| `snapshot` | `source_versions` | 数据源名到期望数据版本的映射；版本不同的行会被拒绝。省略时由归档推导。 |
| `snapshot` | `adjustment_version` | 数据所用价格复权方式的标签，记录在 manifest 谱系中。默认 raw（未复权）。 |
| `snapshot` | `visibility_policy` | 决定哪些行的修订可见的时点规则。归档默认 available-at；数据库存储取自 data.pit_policy。 |
| `snapshot_universe` | `version` | 该宇宙的标识，快照必需并记录在 manifest 中。归档回放未写时取 archive-static。 |
| `snapshot_universe` | `investable` | 策略可以持有的 SID，即目标持仓所基于的池，也是数据缺失时被缩减的池。每个都必须出现在 sid_map 中。 |
| `snapshot_universe` | `reference` | 作为截面统计（排名、标准化）总体的 SID，可包含不可投资的标的，例如基准。 |
| `snapshot_universe` | `tradable` | 执行侧可以交易的 SID。生产装配中与 investable 相同。 |
| `snapshot_universe` | `evaluation` | 参与研究标签与 IC 评估并写入面板的 SID。生产装配中与 investable 相同。 |
| `snapshot_universe` | `tracked` | 即使不可投资也要跟踪报价以监控持仓的 SID。每个都需要 sid_map 映射。 |
| `snapshot_universe` | `static` | true 表示成员固定，manifest 会据此标注幸存者偏差风险；启用滚动宇宙后忽略。 |
| `screen` | `steps` | 按顺序执行的过滤步骤（至多 32 步）。每步保留表达式取值有效且大于 0 的品种；没有有效取值的品种被剔除并计入 invalid。 |
| `screen` | `rank` | 过滤步骤之后的排名规则，必须与 top 同时设置。 |
| `screen` | `top` | 排名后保留的品种数，必须与 rank 同时设置。 |
| `screen` | `detail` | 为 true 时在每次决策的 screen-funnel 诊断中同时输出各步之后剩余的品种名单；默认 false 只输出数量。 |
| `screen_step` | `name` | 步骤名称，格式 [a-z][a-z0-9_]*，至多 32 个字符；rank 为保留名，且不能与 expressions 的输出重名。该步编译为 screen_&lt;名称> 列。 |
| `screen_step` | `expr` | 该步的条件表达式；取值有效且大于 0 的品种通过。 |
| `screen_rank` | `expr` | 对通过全部步骤的品种进行排名的表达式，编译为 screen_rank 列。 |
| `screen_rank` | `order` | 排名方向：desc（留空时的默认）保留取值最大的，asc 保留取值最小的。 |
| `universe` | `mode` | rolling_liquid_top（别名 liquid_top）按回看窗口内的成交额对候选排名并保留前 top_n；members（别名 index_members）按 group 成分取全部合格品种、不排名；static 关闭滚动宇宙。留空时写了 top_n 按 rolling_liquid_top 处理，只写 group 或 exclude_groups 按 members 处理。 |
| `universe` | `top_n` | 每次重选保留的品种数，1 到 10000。rolling_liquid_top 必填；static 下不能设置。 |
| `universe` | `lookback_days` | 累计成交额的回看窗口，单位天（取 quote 字段，缺失时回退为 close 乘 volume）。默认 30；与 lookback_bars 互斥。 |
| `universe` | `lookback_bars` | 以决策周期的 K 线根数代替天数的回看窗口。与 lookback_days 互斥。 |
| `universe` | `min_listing_days` | 候选入选前所需的最短可见上市天数。默认 14，-1 表示关闭；与 min_age_bars 互斥。 |
| `universe` | `min_age_bars` | 以决策周期 K 线根数计的最短上市跨度。-1 表示关闭；与 min_listing_days 互斥。 |
| `universe` | `reconstitute_days` | 两次宇宙重排之间的天数。没有任何重选键时默认 30；reconstitute_days、reconstitute_bars、schedule 三者只能写一个。 |
| `universe` | `reconstitute_bars` | 以决策周期 K 线根数计的重排间隔。与 reconstitute_days、schedule 互斥。 |
| `universe` | `schedule` | 按日历边界而非固定间隔重排：daily、weekly（ISO 周）或 monthly，均按 UTC。与 reconstitute_days、reconstitute_bars 互斥。 |
| `universe` | `always_include` | 无论排名都保留在宇宙中的品种，可写完整符号或 BTC 这样的基础币种。空白项会报错，重复项会去重。 |
| `universe` | `group` | 把宇宙限定在该成分分组内（如 index:000300.SH），每个决策网格按时点读取。members 模式必须写 group 或 exclude_groups 之一；与 rolling_liquid_top 同用时只在成分内排名；static 模式不能带它。 |
| `universe` | `exclude_groups` | 要从宇宙中剔除其成分的分组（如 flag:risk_warning），每个决策网格按时点读取。空白项忽略、重复项去重；static 模式不能带它。 |
| `manifest` | `currency` | 本次运行的结算币种，所有执行标的都必须以它结算。默认取根配置 base_currency，没有则为 USD。 |
| `manifest` | `code_revision` | 记录在 manifest 标识中的代码版本。默认取当前程序版本，不能为空。 |
| `manifest` | `factor_plan_hash` | 已编译因子计划的哈希。引擎运行时按计划覆盖，写入的值无效。 |
| `manifest` | `universe_version` | manifest 中的宇宙版本标签。运行时按 snapshot.universe.version 覆盖，写入的值无效。 |
| `manifest` | `visibility_policy` | manifest 中的可见性策略。运行时按 snapshot.visibility_policy 覆盖，写入的值无效。 |
| `manifest` | `execution_mode` | manifest 中的执行模式。运行时被实际模式（research、weights、events 或 trade）覆盖，写入的值无效。 |
| `manifest` | `latency_assumption` | manifest 中描述延迟假设的文本。运行时由 delay_ms、latency_ms 和回放设置重新生成，写入的值无效。 |
| `manifest` | `static_universe` | 宇宙是否固定。运行时根据快照宇宙与滚动宇宙重新计算，写入的值无效。 |
| `manifest` | `combo` | 记录在 manifest 中的合成设置。运行时被实际生效的 combo 替换，请改用 combo 或 expressions.combine 设置。 |
| `manifest` | `portfolio` | 记录在 manifest 中的组合定义（键与 portfolio 分区相同）。策略层的 portfolio 键在其之后应用并优先生效，建议直接设置 portfolio。 |
| `manifest` | `labels` | 本次运行的标签规格，与 research.labels 是同一个列表，任一写法都生效。默认每个决策周期一个 executable-return 标签。 |
| `manifest` | `parameters` | 记录在 manifest 标识中的具名数值参数。策略的 params 会合并进来，重名时以 params 为准。 |
| `manifest` | `costs` | 本次运行的交易成本与资金费政策：fee_rate、slippage_rate、funding_policy、funding_apr。账户 execution 的 funding_policy 会覆盖这里的资金费政策。 |
| `manifest` | `snapshots` | 记录在 manifest 中的快照谱系引用。归档回放时引擎为每个分块追加一项（内容摘要、schema、数据源版本）；每项都需要 id、摘要、schemas 与 source versions。 |
| `costs` | `fee_rate` | 交易手续费，按成交名义额的比例（0.001 即 0.1%），回放中每笔成交都收取。非负，默认 0；评估标签时也用它折算换手成本。 |
| `costs` | `slippage_rate` | 每笔成交相对报价的不利滑点比例。须大于等于 0 且小于 1，默认 0；评估标签时也计入成本。 |
| `costs` | `funding_policy` | 资金费处理方式：explicit-zero 显式声明没有，required-stream 需要资金费数据流（funding_source），storage 从数据库读取内置 funding_rate 源。数据库回放必须显式声明。 |
| `costs` | `funding_apr` | weights 模式账本的近似年化资金费，单位为百分比/年（10 即 10%），按多空净多头名义额在标价之间计提；0 表示关闭。funding_policy 使用真实数据流时忽略。 |
| `chunk` | `path` | 该分块的归档文件，相对声明它的配置文件，且限制在数据目录内。必填；文件必须存在且非空。 |
| `chunk` | `from` | 该分块回放的起点（毫秒时间戳）。默认取文件中最早的事件时间；各分块必须严格递增。 |
| `chunk` | `to` | 该分块回放的终点（毫秒时间戳），不得早于 from。默认取文件中最晚的事件时间。 |
| `label` | `name` | 标签的唯一名称，由 combo.label 引用。必填且不能重复；默认标签以决策周期命名。 |
| `label` | `kind` | executable-return 衡量从决策后第一个可成交报价起的收益，close-to-close 从决策时刻本身起算。当前归档流程只接受 executable-return。 |
| `label` | `horizon` | 未来收益的跨度，单位毫秒；标签在起始报价之后该时长成熟。必填且为正。 |
| `label` | `overlapping` | true 声明期限与相邻决策重叠；manifest 会据此提示 ICIR 只是描述性统计，不能当作独立样本的显著性结论。 |
| `label` | `periods_per_year` | 一年中包含多少个该期限长度的周期，用于年化标签统计。必填且为正；默认标签由标的交易日历推导。 |

<!-- config-reference:end -->
