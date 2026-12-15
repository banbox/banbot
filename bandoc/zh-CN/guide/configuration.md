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

映射通常按字段合并；列表由后层替换。`run_policy`、`wallet_amounts`、`fatal_stop`、`watch_jobs`、`historical_coverage` 整块替换，因此覆盖 `run_policy` 时要提供完整策略列表。后层声明 `timerange` 会取代前层 `time_start/time_end`，反之亦然。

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

**快照脱敏。** 回测、优化与组合结果目录里的 `config.yml` 是脱敏副本：丢弃账户的 `prod`/`test` 与账户级 `api_server`、`venues`、市场的 `options`、`database.url`、`mail`，以及通知渠道（含账户级渠道）里名含 secret、token、password、key 的键和 `url`、`proxy`、`corp_id`、`chat_id`、`agent_id`、`touser`、`webhook`，`signal_push.secret`，`api_server` 的 `jwt_secret_key`、Turnstile 密钥、MCP 网关条目与用户口令/哈希，`llm_models.*.api_key`。

## 展示时区

服务端默认用运行机器的本地时区显示日志、报告和通知。可在 YAML 顶层设置 `display_timezone: Asia/Shanghai`，或通过 `--tz America/New_York` 为单次命令指定时区。使用 `UTC` 可固定为 UTC。Banexg 与 Banta 的诊断日志也使用这个时区。

Web 默认使用浏览器所在设备的本地时区，可在设置或 K 线图表中切换。浏览器会把输入的本地时间转成绝对时间再发起查询。命令行的时间范围参数按服务端展示时区解释无偏移时间。YAML 中没有偏移的时间按 UTC 读取，含偏移的 RFC3339 时间可明确指定所需时刻。

## 完整Yaml配置
> 您可使用环境变量替换配置中的敏感内容，比如`${bnb_user1_key}`

这是字段参考模板，不是可直接交易的配置。`Demo` 必须由应用注册；凭据是占位内容，需按实际市场、账户和可用标的调整。因子配置参见本页末尾与[因子指南](./factor.md)。

```yaml
name: local  # 机器人名称，用于在消息通知中区分不同机器人
env: dry_run  # 字段参考；默认实时入口的环境/市场限制见模板后的说明
leverage: 2  # 杠杆倍数，仅期货合约市场有效
margin_mode: cross  # 合约保证金模式 cross(全仓,默认)/isolated(逐仓)；可被 accounts.<名>.margin_mode、markets.<标签>.margin_mode 覆盖；现货忽略
limit_vol_secs: 5  # 按成交量取订单簿价格的过期时间，单位：秒，默认10
put_limit_secs: 180  # 在此预期时间内能成交的限价单，才提交到交易所，单位：秒，默认180（execution 实盘路径忽略）
account_pull_secs: 60  # 定期更新账户余额和持仓的间隔秒数，默认60秒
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
odbook_ttl: 1000  # 订单簿过期时间，单位毫秒，默认500（execution 实盘路径忽略）
concur_num: 2  # 标的K线并发下载数，默认2个标的
order_type: market  # 下单类型：market市价单  limit限价单
stop_enter_bars: 20  # 限价入场单超过多少个蜡烛未成交则取消入场，默认0不启用
prefire: 0  # 是否在bar即将完成时，提前10%时间触发
margin_add_rate: 0.66  # 已废弃（v1 忽略，回测与实盘均不追加保证金；设为非默认值会告警）。全仓按账户权益强平，逐仓按预留保证金强平
stake_amount: 15  # 单笔订单默认本金，优先级低于stake_pct
stake_pct: 50 # 单笔开单金额百分比，名义价值
max_stake_amt: 5000 # 单笔上限5k，仅stake_pct有值时有效
draw_balance_over: 0  # 余额超过此值时，超出部分自动提现，不用于后续交易，仅用于回测
charge_on_bomb: false # 回测爆仓时自动充值继续回测
take_over_strat: ma:demo # 实盘时接管用户开单的策略，默认为空
close_on_stuck: 20  # 超时20分钟未收到K线时自动全部平仓，默认20。（仅实盘生效）
open_vol_rate: 1 # 未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值，默认1
min_open_rate: 0.5 # 最小开单比率，余额不足单笔金额时，余额/单笔金额高于此比率允许开单，默认0.5即50%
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
      pwd: abc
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
bt_in_live:  # 实盘定时回测对比功能（已删除，配置后仅告警）
  cron: "0 0 0 * * *"  # Cron表达式，每天0点执行
  account: "account1"  # 指定执行回测的账户
  mail_to:  # 邮件通知收件人列表
    - "trader1@example.com"
    - "manager@example.com"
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
  verbosity: ""  # 详细程度
  CORS_origins: []  # 通过 banweb 访问时，需在此加入其来源地址
  users:
    - user: ban
      pwd: "123"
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

上方是字段参考，不是可启动的实时配置：`env: test` 不受默认 Hub 实时入口支持。普通 `trade`（含纯时序）默认共享 Hub，只接受 `prod` / `dry_run` 及完整账户执行声明；现货、股票、线性与反向合约按品种注册，期权与实物交割合约按品种拒绝。切勿仅改 `env: prod` 就执行模板。先按[共享账户与 Hub](./execution.md)准备 instrument、资金费、风险、store、发送租约及账户配置，并先启动 Hub。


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
- `pairmgr.cron`（定期选币刷新与轮动不会运行）、`min_open_rate`（非 0.5 时）、`charge_on_bomb`、`margin_add_rate`（非 0.66 时）、`put_limit_secs`（非 180 时）、`odbook_ttl`（非 500 时）、`account_pull_secs`（非 60 时），以及 `bt_in_live`（设置了 `cron` 时）。

相关：实盘 `env: test`（测试网）在启动时被拒绝；该路径拒绝 `--out` 并报错；策略动态调用 `UpdatePairs` 会返回 `pair updates are not available in this runtime`。

#### 运行环境
`env`的可选值：
- `prod`：生产网络
- `test`：旧适配器测试网络语义，默认 Hub 实时入口不支持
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

`prod` 下没有写 `account` 的策略在每个可交易账户上运行；`dry_run` 下没有写 `account` 的策略只在默认（`default`，否则按名称排序的第一个）账户上运行，启动时记一条警告。要在模拟盘同时跑多个账户，给每个策略写明 `run_policy[].account`。所有账户共用一个 `api_server`（一个端口，按 `X-Account` 分发，见 [Dashboard API](./dashboard_api.md#多账户)），用户在 `api_server.users[].acc_roles` 里按账户授权。

#### 订单接力入场
对于大周期持仓时间较长的策略，可能一个订单持仓一两个月，您启动机器人时可能按交易信号应该已经有一些持仓了，要完全按信号交易您应该立即入场并持有对应的持仓而不是等待下一个信号发出才入场。

`relay_sim_unfinish`配置为`true`时，会在开始交易某个品种时，自动向前回测至多`order_bar_max`（默认500，可被`run_policy[].order_bar_max`覆盖）根K线，得到未平仓订单，然后按这些订单立即入场。

此配置项在回测和实盘中都有效。

## LLM 模型配置

根 `llm_models` 是以模型名为键的映射，每项支持：`name`、`extend`（字符串或列表，继承其它模型配置）、`api_type`、`api_key`、`base_url`、`timeout`（秒）、`timeout_rate`、`temperature`、`concurrency`（Web 助手并发请求上限，实际不超过 4）、`prompt_price`、`completion_price`、`cache_price`、`payload`（附加请求字段）。仅添加配置不会让普通回测或实盘自动调用 LLM，用法见 [AI 与外部模型](../advanced/ai.md)。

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

周期字段为 `timeframes`、`run_timeframes`；因子相关配置统一使用 `timeframe`，没有 `frequency` 别名。未显式声明引擎的策略保留 More，包括 `id`、`account`、`archive`、`factor` 等同名自定义参数；`engine` 本身是保留键：写了就必须是 `time_series`、`factor` 或二进制注册的引擎名，拼错会报 `policy_engine_unsupported` 并提示最接近的名字，策略参数不能叫 `engine`。若自定义参数与 `engine: factor`、`engine: time_series` 的字段同名，需核对冲突。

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
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_exit_price` / `bt_legacy_open_equity` / `bt_legacy_stability` / `bt_legacy_tf_score` / `bt_legacy_date_groups` | `true` 时恢复对应的旧版回测行为，仅用于与旧结果对比。`bt_legacy_exit_price`（出场价不取整到价格 tick）、`bt_legacy_open_equity`（权益曲线按余额加未平订单利润）、`bt_legacy_stability`（稳定性分数的旧系数）、`bt_legacy_tf_score`（单一周期的固定品种池也按 K 线质量分数剔除）与 `bt_legacy_date_groups`（`dateGrps` 按入场时间）属于 `bt_compat: v0.9` 预设；`bt_legacy_intrabar`（v0.4.2 之前的价格路径）与 `bt_legacy_order_metrics` 不属于预设。`bt_legacy_wallet_price` 仅为兼容已存配置而接受，无效果 |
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
| `name` | string |  |  | 机器人名称，用于在消息通知中区分不同机器人 |
| `env` | string | dry_run | `prod` / `test` / `dry_run` | 运行环境：prod 生产网络，test 测试网络，dry_run 模拟实盘交易 |
| `leverage` | number |  | >= 0 | 杠杆倍数，仅合约市场有效 |
| `margin_mode` | string |  |  | 合约保证金模式 cross(全仓,默认)/isolated(逐仓)；可被 accounts.&lt;名>.margin_mode、markets.&lt;标签>.margin_mode 覆盖；现货忽略 |
| `limit_vol_secs` | integer | 10 | >= 0 | 按成交量取订单簿价格的过期时间，单位：秒 |
| `put_limit_secs` | integer | 180 | >= 0 | 在此预期时间内能成交的限价单才提交到交易所，单位：秒（execution 实盘路径忽略） |
| `account_pull_secs` | integer | 60 | >= 0 | 定期更新账户余额和持仓的间隔秒数 |
| `markets` | map |  |  | 运行实例的市场，键为标签（^[a-z][a-z0-9_]*$）：行情来源、下单场所、规则 profile |
| `venues` | map |  |  | 按场所 id 的 banexg 参数（代理、费用、超时等）；markets.&lt;标签>.options 叠加其上 |
| `base_currency` | string |  |  | 账户计价币；所有市场 quote 一致时可省略 |
| `pegged_currencies` | list |  |  | 与 base_currency 1:1 的币种（如稳定币）；省略时只有 base_currency 视为平价 |
| `odbook_ttl` | integer | 500 | >= 0 | 订单簿过期时间，单位毫秒（execution 实盘路径忽略） |
| `stop_enter_bars` | integer |  | >= 0 | 限价入场单超过多少个蜡烛未成交则取消入场，0 不启用 |
| `concur_num` | integer | 2 | >= 0 | 标的K线并发下载数 |
| `order_type` | string |  |  | 下单类型：market 市价单，limit 限价单 |
| `prefire` | number |  | >= 0 | 在 bar 即将完成时提前触发的比例，0 表示收盘触发 |
| `margin_add_rate` | number | 0.66 |  | 已废弃，不追加保证金；非默认值会告警 |
| `charge_on_bomb` | bool |  |  | 回测爆仓时自动充值继续回测 |
| `take_over_strat` | string |  |  | 实盘时接管用户开单的策略，默认为空 |
| `close_on_stuck` | integer | 20 | >= 0 | 超时多少分钟未收到K线时自动全部平仓（仅实盘） |
| `stake_amount` | number |  | >= 0 | 单笔订单默认本金，优先级低于 stake_pct |
| `stake_pct` | number |  | >= 0 | 单笔开单金额占权益的百分比（名义价值） |
| `max_stake_amt` | number |  | >= 0 | 单笔上限，仅 stake_pct 有值时有效 |
| `open_vol_rate` | number | 1 | >= 0 | 未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值 |
| `min_open_rate` | number | 0.5 | >= 0 | 余额不足单笔金额时，余额/单笔金额高于此比率允许开单 |
| `bt_net_cost` | number | 15 | >= 0 | 回测时下单延迟，可用于模拟滑点，单位：秒 |
| `bt_compat` | string |  | `v0.9` | 旧引擎等价预设：v0.9 复现 v0.9.7 的回测，打开 bt_legacy_exit_price（v0.9.x 的出场价从不取整到 tick）、bt_legacy_open_equity（v0.9.x 的权益曲线重复扣除未平订单的入场费）、bt_legacy_stability（v0.9.x 稳定性分数的系数笔误）、bt_legacy_tf_score（v0.9.x 单一周期的固定品种池也按 K 线质量分数剔除品种）与 bt_legacy_date_groups（v0.9.x 报告的日期分组按入场时间）；显式设置的单项优先 |
| `bt_bar_order` | string |  | `hash` / `symbol` | 同一根 bar 多品种的处理顺序：hash（默认，配合 bt_bar_order_seed 的中性哈希）/symbol（品种升序，6 级之前的旧顺序） |
| `bt_legacy_intrabar` | bool |  |  | 使用 v0.4.2 之前的 bar 内价格路径（比 v0.9.x 默认路径更早，不属于 bt_compat） |
| `bt_legacy_order_metrics` | bool |  |  | 对比历史结果时保留旧版订单回撤统计 |
| `bt_legacy_wallet_price` | bool |  |  | 仅为兼容已存配置而接受；已无效果（钱包估值不再受其影响） |
| `bt_no_kline_download` | bool |  |  | 回测是否禁止隐式 K 线下载；严格历史回放还需要 historical_coverage |
| `bt_strict` | bool |  |  | 严格回测模式（重放覆盖/兼容钱包语义） |
| `bt_record_signals` | bool |  |  | 回测时记录全部策略信号 |
| `bt_slippage_bps` | number |  | >= 0 | 回测市价/止损成交的单边不利滑点（基点），0 关闭 |
| `bt_funding_apr` | number |  |  | 回测线性合约持仓的近似资金费率（年化百分比，正数多头付空头收），0 关闭 |
| `bt_legacy_exit_price` | bool |  |  | 回测：出场按未取整的模拟价成交，与 v0.9.x 一致（入场价始终按价格 tick 取整） |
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
| `display_timezone` | string |  |  | 展示时区；省略使用服务端本地时区 |
| `bt_in_live` | map |  |  | 已删除：配置后仅告警 |
| `order_bar_max` | integer | 500 | >= 0 | 查找开始时间未平仓订单向前模拟的最大 bar 数量 |
| `max_open_orders` | integer |  | >= 0 | 全局最大未平仓订单数，0 不限制 |
| `max_simul_open` | integer |  | >= 0 | 在一个bar上最大同时打开订单数量 |
| `order_guard` | map |  |  | 实盘下单安全策略；零值取默认 |
| `wallet_amounts` | map |  |  | 回测钱包余额，按币种代码 |
| `fx_rates` | map |  |  | 固定汇率 "FROM/TO": 数值，用于没有行情序列覆盖的币对 |
| `draw_balance_over` | number |  | >= 0 | 回测余额超过此值时超出部分自动提现，不再用于交易 |
| `fatal_stop` | map |  |  | 全局止损：某周期内损失达到限制时禁止下单（键：分钟数，值：损失比例） |
| `fatal_stop_hours` | integer | 8 | >= 0 | 触发全局止损时禁止开单的小时 |
| `timerange` | string |  |  | time_start/time_end 的替代写法，不能同时声明 |
| `time_start` | string |  |  | 数据起始时间，支持时间戳、日期、日期时间 |
| `time_end` | string |  |  | 数据结束时间，省略为当前时间 |
| `timeframes` | string |  |  | 旧版逗号分隔周期写法，优先使用 run_timeframes |
| `run_timeframes` | list |  |  | 机器人允许运行的时间周期；策略选取其中适合的最小周期，优先级低于 run_policy |
| `kline_source` | string |  |  | 旧版保留字段，当前入口不使用 |
| `watch_jobs` | map |  |  | 保留的额外观察任务映射 |
| `run_policy` | list |  |  | 运行的策略，可同时运行多个；engine 选择 time_series（默认）或 factor |
| `data` | map |  |  | 因子引擎数据源覆盖 |
| `execution` | map |  |  | 因子引擎执行覆盖 |
| `strat_perf` | map |  |  | 按策略近期表现调整仓位 |
| `pairs` | list |  |  | 给定交易币种；归属的市场不再使用 universe/pairlists（除非 pairmgr.force_filters） |
| `pairmgr` | map |  |  | 交易对管理：刷新计划与轮换行为 |
| `pairlists` | list |  |  | 交易对过滤器，从上到下逐个应用 |
| `accounts` | map |  |  | 交易账户，按名称；一个账户绑定一个交易场所 |
| `database` | map |  |  | 数据库配置 |
| `spider_addr` | string | 127.0.0.1:6789 |  | 爬虫监听的端口和地址 |
| `ingress_workers` | integer |  |  | 实盘数据接入的 worker 数；每个品种固定由其中一个按到达顺序处理（默认 CPU 核数，最多 64） |
| `api_server` | map |  |  | 供外部通过 api 控制机器人的服务 |
| `rpc_channels` | map |  |  | 消息通知渠道，按名称 |
| `mail` | map |  |  | 发送邮件配置 |
| `webhook` | map |  |  | 发送消息的 webhook 配置 |
| `entry_gate` | map |  |  | 每个执行账户的开仓闸门启动状态（见 POST /api/bot/open_gate） |
| `signal_push` | map |  |  | 实盘订单成交后推送到 bansite 信号，供跟单使用 |
| `llm_models` | map |  |  | LLM 模型定义 |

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
| `rule` | string |  | `lead` / `calendar` / `venue` | 换月表推导规则 |
| `rank` | integer |  | >= 0 | 跟踪的合约序号 |
| `lead_days` | integer |  | >= 0 | lead 规则：其他合约的成交量和持仓量都需连续领先多少个交易日才换月（0 即 1） |
| `expiry_days` | integer |  | >= 0 | 0 为关闭；N > 0 时，持有合约距到期不足 N 个交易日也换到更晚到期的合约 |
| `guard_days` | integer |  |  | 保护窗口天数 |
| `close_retry_bars` | integer |  |  | 换月时旧合约平仓失败后，在换月 bar 之后最多再重试多少根 bar（0 即 5，负数不重试） |
| `on_close_fail` | string |  |  | 平仓失败时的处理 |

#### `accounts.<name>`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `venue` | string |  |  | 账户绑定的交易场所；只有一个交易场所时可省略 |
| `prod` | map |  |  | 生产环境凭据 |
| `test` | map |  |  | 测试网凭据 |
| `no_trade` | bool |  |  | 账户不下单 |
| `stake_rate` | number |  | >= 0 | 相对基准的开单金额倍数 |
| `max_stake_amt` | number |  | >= 0 | 允许的单笔最大金额 |
| `leverage` | number |  | >= 0 | 账户杠杆覆盖 |
| `margin_mode` | string |  |  | 覆盖根 margin_mode |
| `max_pair` | integer |  | >= 0 | 最多同时交易的品种数 |
| `max_open_orders` | integer |  | >= 0 | 账户最大未平仓订单数 |
| `rpc_channels` | list |  |  | 绑定到账户的通知渠道 |
| `api_server` | map |  |  | 账户级 API 服务口令与角色 |

#### `accounts.<name>.prod / test`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `api_key` | string |  |  | API key |
| `api_secret` | string |  |  | API secret |
| `password` | string |  |  | 部分场所需要的口令 |
| `uid` | string |  |  | 部分场所需要的账户/用户 id（标识，非密钥） |
| `token` | string |  |  | 访问令牌 |
| `extra` | map |  |  | 场所专有的账户选项，全部视为密钥 |

#### `database`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `url` | string |  |  | 数据库连接 URL |
| `max_pool_size` | integer |  | >= 0 | 最大连接池大小 |
| `auto_create` | bool |  |  | 不存在时自动创建数据库 |
| `migrate` | bool |  |  | 允许删除/丢弃/重命名既有数据的升级步骤；未开启时遇到此类步骤会中止启动（先用 tool db-migrate --plan 查看） |
| `db_type` | string |  | `questdb` / `timescale` | questdb 或 timescale，省略时自动探测 |
| `sid_registry_url` | string |  |  | QuestDB 多写入方 SID 分配用的 PostgreSQL 注册库 |
| `qdb_mem_pct` | number |  | >= 0, <= 1 | QuestDB 内存占比，默认 0.3 |
| `qdb_max_mem_mb` | integer |  | >= 0 | QuestDB 最大内存 MB，默认 16384 |
| `ilp_addr` | string |  |  | QuestDB ILP 批量写入 HTTP 地址；默认 &lt;url 主机>:9000；off 关闭 |

#### `run_policy[]`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `name` | string |  | required | 策略名 |
| `markets` | list |  |  | 策略运行的市场标签；为空 = 全部市场 |
| `filters` | list |  |  | 应用于策略所选品种的过滤器 |
| `universe` | map |  |  | 覆盖所属市场的品种池 |
| `timeframes` | string |  |  | 旧版逗号分隔周期，优先使用 run_timeframes |
| `run_timeframes` | list |  |  | 策略允许运行的周期 |
| `refine_tf` | any |  |  | 精细化周期 |
| `max_pair` | integer |  | >= 0 | 策略最多交易的品种数 |
| `max_open` | integer |  | >= 0 | 策略最大未平仓订单数 |
| `max_simul_open` | integer |  | >= 0 | 单根 bar 最大同时开单数 |
| `order_bar_max` | integer |  | >= 0 | 向前模拟未平仓订单的最大 bar 数 |
| `min_tf_score` | number |  |  | 覆盖 TradeStrat.MinTfScore，0 保留所有评分的品种 |
| `stake_rate` | number |  | >= 0 | 本策略开单金额倍数 |
| `dirt` | string |  | `long` / `short` / `any` | 方向限制：long、short、any（默认） |
| `stop_loss` | any |  |  | 止损 |
| `strat_perf` | map |  |  | 按表现调整仓位 |
| `pairs` | list |  |  | 策略交易的品种 |
| `roll` | string |  | `auto` / `manual` / `close_only` | 合约换月时的持仓策略 |
| `params` | map |  |  | 策略参数 |
| `pair_params` | map |  |  | 按品种覆盖参数 |
| `engine` | string |  | `time_series` / `factor` | 运行引擎：time_series（默认）、factor，或运行的二进制注册的引擎名；其他值会被拒绝（该键保留，策略参数写在 params 下） |
| `id` | string |  |  | 策略唯一标识（需显式 engine） |
| `account` | string |  |  | 策略交易的账户（需显式 engine） |
| `capital_weight` | number |  | >= 0, <= 1 | 账户资金占比 [0,1]（需显式 engine） |
| `<因子键>` | 映射 | | | `engine: factor` 的因子引擎键，直接写在策略下：`archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe` |

#### `pairmgr`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `cron` | string |  |  | 交易对刷新的 cron 表达式 |
| `offset` | integer |  | >= 0 | 偏移限定数量选择 |
| `limit` | integer |  | >= 0 | 限制币种数量 |
| `force_filters` | bool |  |  | 对静态品种也强制应用过滤器 |
| `pos_on_rotation` | string |  |  | 品种切换时保留(hold)还是退出(close)仓位 |
| `use_latest` | bool |  |  | 刷新时使用最新数据 |

#### `strat_perf`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用 |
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

#### `entry_gate`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `allow_open` | bool |  |  | false 启动时关闭新开仓（平仓、止损、止盈、只减仓订单照常）；true 重新打开此前存储的关闭；省略则保持已存状态 |

#### `signal_push`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用信号推送 |
| `addr` | string |  |  | BanConn 地址 |
| `secret` | string |  |  | bansite 签发的信号密钥 |
| `accounts` | list |  |  | 只推送这些账户；为空 = 全部 |
| `strategies` | list |  |  | 只推送这些策略；为空 = 全部 |
| `max_delay_secs` | integer |  | >= 0 | 默认最大跟单延迟，0 使用 bansite 信号默认值 |

#### `mail`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用邮件 |
| `host` | string |  |  | SMTP 主机 |
| `port` | integer |  | >= 0 | SMTP 端口 |
| `username` | string |  |  | SMTP 用户名 |
| `password` | string |  |  | SMTP 密码 |

#### `api_server`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `enable` | bool |  |  | 启用 API 服务 |
| `bind_ip` | string |  |  | 绑定地址，0.0.0.0 表示暴露到公网 |
| `port` | integer |  | >= 0, <= 65535 | 本地监听端口 |
| `verbosity` | string |  |  | 详细程度 |
| `jwt_secret_key` | string |  |  | 用于签名 token 的密钥 |
| `CORS_origins` | list |  |  | 允许访问的来源（banweb 地址） |
| `users` | list |  |  | 登录用户 |
| `mcp` | map |  |  | MCP 设置 |
| `allow_unauthenticated_chart_api` | bool |  |  | 允许未登录访问图表接口 |
| `turnstile` | map |  |  | 登录接口的 Cloudflare Turnstile |
| `pow_captcha` | map |  |  | 内置工作量证明登录验证码，与 turnstile 互斥 |
| `trusted_proxy_header` | string |  |  | 可信反向代理传递真实客户端 IP 的请求头；为空不信任 |
| `login_guard` | map |  |  | 登录防暴力破解参数 |

#### `api_server.users[]`

| 键 | 类型 | 默认值 | 约束 | 说明 |
| --- | --- | --- | --- | --- |
| `user` | string |  |  | 用户名 |
| `pwd` | string |  |  | 密码 |
| `pwd_hash` | string |  |  | bcrypt 口令哈希 |
| `allow_ips` | list |  |  | 允许的客户端 IP |
| `acc_roles` | map |  |  | 对不同账户的角色 |
| `exp_hours` | number |  | >= 0 | token 过期小时数（默认168） |
| `mcp_level` | string |  |  | MCP 权限级别 |

#### 因子引擎高级区块

`data`、`execution`、`accounts.<名>` 的执行覆盖键与策略下的因子键由内置表校验（未知键、空值与类型/范围错误在加载时报错）。

| Section | Keys |
| --- | --- |
| `data` | `namespace`, `page_rows`, `prefetch_rows`, `prefetch_concurrency`, `page_bytes`, `archive`, `max_records`, `pit_policy` |
| `execution` | `ts_facade`, `mode`, `store`, `history`, `sender_lease_dir`, `hub_socket`, `live_provider`, `funding_policy`, `protection_mode`, `order_mode`, `near_limit_bps`, `paper_fill_model`, `instruments`, `margin_rate`, `max_account_margin`, `max_virtual_gross`, `strategy_gross_limit`, `accounts` |
| `account` | `ts_facade`, `mode`, `store`, `history`, `sender_lease_dir`, `hub_socket`, `live_provider`, `funding_policy`, `protection_mode`, `order_mode`, `near_limit_bps`, `paper_fill_model`, `instruments`, `margin_rate`, `max_account_margin`, `max_virtual_gross`, `strategy_gross_limit` |
| `instrument` | `id`, `version`, `valuation`, `option`, `bond`, `settlement_currency`, `quantity_step`, `contract_size`, `price_tick`, `money_scale`, `min_steps`, `min_notional`, `expiry_ms`, `calendar` |
| `factor` | `archive`, `chunks`, `snapshot`, `combo`, `portfolio`, `decision`, `research`, `manifest`, `prices`, `funding_source`, `initial_nav`, `max_records`, `definition`, `expressions`, `option_expiry_source`, `terminal_settlement_source`, `pit_min_universe_ratio`, `pit_delist_penalty_bps`, `universe`, `rolling_universe` |
| `expressions` | `schema_version`, `timeframe`, `bindings`, `params`, `lets`, `outputs`, `combine` |
| `binding` | `source`, `timeframe`, `sampling`, `max_age_ms` |
| `decision` | `interval_ms`, `delay_ms`, `latency_ms`, `expiry_ms`, `max_pending`, `source_event_decisions`, `source`, `timeframe` |
| `prices` | `source`, `timeframe`, `field` |
| `combo` | `method`, `columns`, `weights`, `min_samples`, `min_pairs`, `min_confidence`, `decay`, `direction`, `fallback`, `label` |
| `portfolio` | `builder`, `k`, `long_notional`, `short_notional`, `long_min_score`, `short_max_score`, `unfilled_slot_policy`, `asset_cap`, `drift_threshold`, `mode`, `policy`, `policy_params`, `rebalance`, `selection`, `holding`, `transition`, `allocation`, `universe`, `rolling_universe` |
| `rebalance` | `every_bars`, `anchor`, `phase`, `duration`, `calendar`, `calendar_version`, `timezone`, `drift_threshold` |
| `selection` | `long_k`, `short_k`, `long_quantile`, `short_quantile`, `long_min_score`, `short_max_score`, `unfilled_slot_policy`, `retain_rank`, `dropout`, `group_quota`, `missing_scores` |
| `holding` | `min_bars`, `max_bars`, `min_duration`, `max_duration`, `stop_loss_pct`, `trailing_stop_pct`, `by_asset`, `adopt`, `cooldown_bars` |
| `holding_asset` | `min_bars`, `max_bars`, `min_duration`, `max_duration`, `stop_loss_pct`, `trailing_stop_pct` |
| `transition` | `mode`, `exit_steps`, `basis`, `period_bars`, `startup`, `sizing`, `on_reselect`, `ratio`, `final_threshold`, `alpha`, `entry_window_bars`, `by_asset` |
| `transition_asset` | `exit_steps`, `ratio` |
| `allocation` | `method`, `volatility_column`, `beta_column`, `risk_window`, `shrinkage`, `risk_aversion`, `reserve_ratio`, `fixed_notional`, `vol_target`, `asset_cap`, `group_caps`, `turnover_limit`, `drift_threshold`, `net_cap`, `beta_cap` |
| `research` | `labels`, `label_wait_ms`, `panel` |
| `snapshot` | `grid_time`, `decision_time`, `replay_time`, `universe`, `sid_map`, `schemas`, `source_versions`, `adjustment_version`, `visibility_policy` |
| `snapshot_universe` | `version`, `investable`, `reference`, `tradable`, `evaluation`, `tracked`, `static` |
| `universe` | `mode`, `top_n`, `lookback_days`, `lookback_bars`, `min_listing_days`, `min_age_bars`, `reconstitute_days`, `reconstitute_bars`, `schedule`, `always_include` |
| `manifest` | `currency`, `code_revision`, `factor_plan_hash`, `universe_version`, `visibility_policy`, `execution_mode`, `latency_assumption`, `static_universe`, `combo`, `portfolio`, `labels`, `parameters`, `costs`, `snapshots` |
| `costs` | `fee_rate`, `slippage_rate`, `funding_policy`, `funding_apr` |
| `chunk` | `path`, `from`, `to` |
| `label` | `name`, `kind`, `horizon`, `overlapping`, `periods_per_year` |

<!-- config-reference:end -->
