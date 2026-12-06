banbot有非常丰富的配置选项，默认情况下，这些都是通过`yaml`配置文件配置的。

完整字段参考及可选的因子、账户、历史回放示例统一维护在 [doc/config.yml](https://github.com/banbox/banbot/blob/main/doc/config.yml)。各 key 的变化见 [v0.5 兼容性对比](https://github.com/banbox/banbot/blob/main/doc/config_compatibility.md)。可选示例需按运行模式选择，并填入实际资源。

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

配置只接受单文档、根为 mapping、无重复键的 YAML，不支持 JSON 配置。`${VAR}` / `$VAR` 在 YAML 解码前展开；未设置的变量可能变成空值，请先设置凭据环境变量。普通加载不会迁移、备份或改写文件。

配置文件路径的 `@` / `$` 前缀表示数据目录；在 shell 中使用引号保护 `$`。因子归档和执行存储等配置字段的相对路径按最终提供该字段的配置文件定位，不统一按最后一个文件定位。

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
limit_vol_secs: 5  # 按成交量取订单簿价格的过期时间，单位：秒，默认10
put_limit_secs: 120  # 在此预期时间内能成交的限价单，才提交到交易所，单位：秒，默认180（execution 实盘路径忽略）
account_pull_secs: 60  # 定期更新账户余额和持仓的间隔秒数，默认60秒
market_type: spot  # 市场：spot现货，linear：U本位合约，inverse：币本位合约，option：期权合约
extra_markets: [spot]  # 同一交易所额外准入的市场类型，可选 spot/linear/inverse/margin/option；与 market_type 相同的项被忽略，默认不启用
contract_type: swap # swap永续合约，future到期合约
odbook_ttl: 1000  # 订单簿过期时间，单位毫秒，默认500（execution 实盘路径忽略）
concur_num: 2  # 标的K线并发下载数，默认2个标的
order_type: market  # 下单类型：market市价单  limit限价单
stop_enter_bars: 20  # 限价入场单超过多少个蜡烛未成交则取消入场，默认0不启用
prefire: 0  # 是否在bar即将完成时，提前10%时间触发
margin_add_rate: 0.66  # 交易合约时，如出现亏损，亏损达到初始保证金比率的此值时，进行追加保证金，避免强平，默认0.66
stake_amount: 15  # 单笔订单默认本金，优先级低于stake_pct
stake_pct: 50 # 单笔开单金额百分比，名义价值
max_stake_amt: 5000 # 单笔上限5k，仅stake_pct有值时有效
draw_balance_over: 0  # 余额超过此值时，超出部分自动提现，不用于后续交易，仅用于回测
charge_on_bomb: false # 回测爆仓时自动充值继续回测
take_over_strat: ma:demo # 实盘时接管用户开单的策略，默认为空
close_on_stuck: 20  # 超时20分钟未收到K线时自动全部平仓，默认20。（仅实盘生效）
open_vol_rate: 1 # 未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值，默认1
min_open_rate: 0.5 # 最小开单比率，余额不足单笔金额时，余额/单笔金额高于此比率允许开单，默认0.5即50%
low_cost_action: ignore # 开单金额不足最小金额时的动作：ignore/keepBig/keepAll
max_simul_open: 0 # 在一个bar上最大同时打开订单数量
bt_net_cost: 15 # 回测时下单延迟，可用于模拟滑点，单位：秒，默认15
bt_strict: false # 严格历史回放校验；普通回测也使用稳定的执行顺序
bt_slippage_bps: 0 # 市价/止损成交的单边不利滑点，单位bp，默认0不启用
bt_funding_apr: 0 # 线性合约近似资金费，百分比/年，多空双边对称，默认0不启用
bt_gap_bars: 0 # K线空洞守卫：品种两根K线间缺失超过N根时，按最后已知价强平其未平仓订单，默认0不启用
bt_gap_min_hours: 48 # 空洞同时需超过的小时数，默认48
bt_delist_penalty_bps: 0 # 退市出场在滑点之外额外的不利bp，默认0不启用
relay_sim_unfinish: false  # 交易新品种时(回测/实盘)，是否从开始时间未平仓订单接力开始交易
order_bar_max: 500  # 查找开始时间未平仓订单向前模拟最大bar数量
ntp_lang_code: none  # ntp真实时间同步，默认none不启用，支持的代码：zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, global(表示全球ntp服务器：google、apple、facebook...)
wallet_amounts:  # 钱包余额，用于回测
  USDT: 10000
stake_currency: [USDT, TUSD]  # 限定只交易定价币为这些的交易对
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
  user1:  # 这里是账户名字，可任意，会在rpc消息中使用
    no_trade: false  # 是否禁止此账户交易
    stake_rate: 1  # 开单金额倍率，相对于默认的
    leverage: 0  # 合约杠杆，优先级高于默认的
    max_stake_amt: 0  # 允许的单笔最大金额
    max_pair: 0  # 此账户允许的最大品种数量
    max_open_orders: 0  # 此账户允许的最大同时持仓订单数
    binance:
      prod:  # 生产网络的key和secret，指定env: prod时此项必填
        api_key: ${bnb_user1_key}
        api_secret: ${bnb_user1_secret}
      test:  # 测试网络的key和secret，指定env: test时此项必填
        api_key: vvv
        api_secret: vvv
    okx:
      prod:
        api_key: ${okx_user1_key}
        api_secret: ${okx_user1_secret}
        password: ${okx_user1_password}
    bybit:
      prod:
        api_key: ${bybit_user1_key}
        api_secret: ${bybit_user1_secret}
    rpc_channels:  # 通过社交app控制，或发通知到社交app
      - name: wx_bot
        to_user: ChannelUserID
    api_server:  # 通过Dashboard访问的密码和角色
      pwd: abc
      role: admin  # 可选admin/guest
exchange:  # 交易所配置
  name: binance  # 当前使用的交易所
  binance:  # 这里传入banexg初始化交易所的参数，key会自动从蛇形转为驼峰。
    # proxy: http://127.0.0.1:10808  # 代理地址；no 表示不使用代理；不配置则自动探测，见下文网络代理
    fees:
      linear:  # 键可以是：linear/inverse/main(spot or margin)
        taker: 0.0005
        maker: 0.0002
database:  # 数据库配置，支持 QuestDB 和 TimescaleDB
  retention: all
  max_pool_size: 50  # 连接池最大大小
  auto_create: true  # 连接成功后是否初始化/升级 banbot schema
  db_type: questdb  # questdb 或 timescale
  # sid_registry_url: postgresql://...  # 仅 QuestDB 多写入方：用于分配 SID 的 PostgreSQL 注册表地址
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  qdb_mem_pct: 0.3 # 仅 QuestDB：内存使用占比，范围0~1
  qdb_max_mem_mb: 16384 # 仅 QuestDB：数据库最大内存使用量，单位MB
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
  wx_notify:  # rpc的渠道名
    corp_id: ww0f5246485154fgf
    agent_id: '100034234'
    corp_secret: brfgnkerntkjbvheokrgmkg-BfgmierBfgvcx
    touser: '@all'
    type: wework  # rpc类型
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
    concurrency: 10  # 并发上限，默认10
  fast:
    extend: base  # 继承其它模型配置，字符串或列表
    name: model-name  # 上游模型名
    temperature: 0.2

```

上方是字段参考，不是可启动的实时配置：`market_type: spot`、`env: test`、反向合约不受默认 Hub 实时入口支持。普通 `trade`（含纯时序）默认共享 Hub，只接受 `prod` / `dry_run` 的线性永续及完整账户执行声明。切勿仅改 `env: prod` 就执行模板。先按[共享账户与 Hub](./execution.md)准备 instrument、资金费、风险、store、发送租约及账户配置，并先启动 Hub。


## 重要细节配置
#### 配置单笔订单金额
最低开单金额取决于交易所和货币对，通常会列在交易所支持页面上。

机器人启动时会自动加载交易所市场信息，即包含所有品种的开单金额等限制。banbot 的内部最小开单金额常量为 5.5；仍需满足交易所对具体品种的数量、精度和名义金额限制。

您可通过`stake_pct`或`stake_amount`配置单笔交易金额，注意对于期货合约，这两个参数指的是名义价值，而非占用的保证金。

如果您需要对不同的账户使用不同的交易金额，您可在`accounts.user1.stake_rate`配置金额倍率，默认为1；改为`<1`则会减少此账户的开单金额。`>1`会增加此账号开单金额

同样，可通过 `run_policy[].stake_rate` 设置策略开单倍率。

#### 全局止损
`fatal_stop` 表示账户在最近 x 分钟内的亏损率达到阈值时，停止开仓 `fatal_stop_hours` 小时。默认 Hub 实时路径由账户 owner 执行：亏损率 = 窗口内账户权益的回落比例，权益包含已实现盈亏、手续费、资金费和当前持仓的浮动盈亏，因此未平仓的浮亏同样会触发。暂停状态保存在账户账本中，机器人重启或多个机器人共用账户时都生效；只暂停新开仓，平仓与止损止盈不受影响。同一账户的多个机器人应使用相同的 `fatal_stop` 配置。回测不启用。

默认 Hub 实时路径把 `leverage`（账户级优先于根级，须为 1–125 的整数）作为该账户全部品种的固定杠杆：随账户注册声明，由 Hub 账户 owner 上线时逐品种设置到交易所，设置失败则账户不上线。它只决定交易所侧的保证金倍数，不放大下单名义金额；要求 `execution.margin_rate >= 1/leverage`。策略请求里的逐单 `Leverage` 仍被拒绝。杠杆是账户注册内容的一部分，变更需按账户配置变更流程处理。内嵌 execution provider 不支持声明杠杆。

`max_open_orders`、`max_simul_open` 及策略 `max_open` / `max_simul_open` 修改后重启即生效：Hub 路径采用配置值覆盖机器人日志中保存的旧限额，并记一条告警（旧值→新值）。dry_run 与 prod 一样拒绝逐单 `Leverage`。

#### 默认 Hub 实时路径上不生效的配置
默认的 prod/dry-run 路径（共享账户与 Hub）不运行旧的钱包与选币轮动机制。下列键可以保留但不起作用；启动时对值被改动过的键各记一条告警（零值和默认值不报告）：

- `pairlists`：仅当没有静态 `pairs`（根级或任一 `run_policy`）或开启 `pairmgr.force_filters` 时才报告；品种在启动时固定，须写在配置里。
- `pairmgr.cron`（定期选币刷新与轮动不会运行）、`min_open_rate`（非 0.5 时）、`charge_on_bomb`、`margin_add_rate`（非 0.66 时）、`put_limit_secs`（非 180 时）、`odbook_ttl`（非 500 时）、`account_pull_secs`（非 60 时），以及 `bt_in_live`（设置了 `cron` 时）。

相关：实盘 `env: test`（测试网）与 spot/margin/inverse 市场在启动时被拒绝；该路径拒绝 `--out`（K 线/API 转储）并报错；策略动态调用 `UpdatePairs` 会返回 `pair updates are not available in this runtime`。

#### 运行环境
`env`的可选值：
- `prod`：生产网络
- `test`：旧适配器测试网络语义，默认 Hub 实时入口不支持
- `dry_run`：`trade` 的 Hub paper 实时模拟，不向交易所发单；仍需启动 Hub 并提供完整执行声明。

不要把切换 `env` 当作历史数据隔离；切换网络前核对数据库及市场标识，保留已有数据并使用独立配置/数据库进行验证。

#### 品种过滤和定期刷新
您除了通过`pairs`配置固定品种外，还可以配置`pairlists`来动态过滤并确定交易品种。如需启用，请确保`pairs`为空。

`pairlists`提供了若干个过滤器，可按交易量、价格、波动性、流动性、相关性等维度进行过滤。

如果您需要定期重新计算品种列表，可以配置`pairmgr.cron`，当`force_filters`设置为`true`时，会强制应用`pairlists`过滤器到`pairs`中（第一个过滤器是品种生成器，对固定品种不生效）。

如需按历史时点排名（例如每月按成交额重新选币），请不要在根级或任何 `run_policy` 中配置 `pairs`，把 `VolumePairList` 放在 `pairlists` 首位并设置 `pairmgr.cron`（6 段，含秒，如 `0 0 0 1 * *` 表示每月 1 日）。候选只来自当前市场列表或 `market_snapshot`，其中没有的已下架品种不会入选。

策略按 K 线质量分数（默认阈值 0.75）决定品种能否开启任务，低于阈值的品种会被剔除并打印警告。需要完整保留固定品种池时，在对应 `run_policy` 中设置 `min_tf_score: 0`。

`pairmgr`和`pairlists`都同时支持实盘和回测，如果您在回测中启用时，会使用历史数据进行过滤，结果仍取决于历史数据覆盖、品种元数据和配置，不能保证与后来实盘筛选完全一致。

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
- `no_trade`：是否禁止此账户交易
- `stake_rate`：账户相对基准的开单倍率；策略倍率使用 `run_policy[].stake_rate`
- `leverage`：合约杠杆
- `max_stake_amt`：允许的单笔最大金额
- `max_pair`：此账户允许的最大品种数量
- `max_open_orders`：此账户允许的最大同时持仓订单数

旧时序模拟配置的默认账户选择不能推广到所有引擎；显式引擎配置通过 `run_policy[].account` 绑定账户。因子和混合策略按账户执行，同账户多策略需明确 `capital_weight`，合计不能超过 1。

#### 订单接力入场
对于大周期持仓时间较长的策略，可能一个订单持仓一两个月，您启动机器人时可能按交易信号应该已经有一些持仓了，要完全按信号交易您应该立即入场并持有对应的持仓而不是等待下一个信号发出才入场。

`relay_sim_unfinish`配置为`true`时，会在开始交易某个品种时，自动向前回测至多`order_bar_max`（默认500，可被`run_policy[].order_bar_max`覆盖）根K线，得到未平仓订单，然后按这些订单立即入场。

此配置项在回测和实盘中都有效。

## LLM 模型配置

根 `llm_models` 是以模型名为键的映射，每项支持：`name`、`extend`（字符串或列表，继承其它模型配置）、`api_type`、`api_key`、`base_url`、`timeout`（秒）、`timeout_rate`、`temperature`、`concurrency`（默认10）、`prompt_price`、`completion_price`、`cache_price`、`payload`（附加请求字段）。仅添加配置不会让普通回测或实盘自动调用 LLM，用法见 [AI 与外部模型](../advanced/ai.md)。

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

## 实盘定时回测对比功能

此功能允许在实盘运行期间定时执行回测，并将回测订单结果与实盘订单进行对比，帮助确认策略在实盘中的表现是否符合预期。

### 配置实盘回测

```yaml
bt_in_live:
  cron: "30 3 0 * * *"           # Cron表达式(秒 分钟 小时 日 月 星期)，每天00:03:30执行
  account: "user1"               # 指定执行回测的账户
  mail_to:                       # 邮件通知收件人列表
    - "trader1@example.com"
    - "manager@example.com"
```


## 因子与混合配置字段

配置沿用 v0.5 的根 key 和 run_policy 列表，无需 config_version。普通 YAML 加载只读，不自动备份或改写。省略 engine 保留旧时序策略及开放参数语义；显式 engine: time_series 或 factor 才启用新 id/account/capital_weight 语义。capital_weight 分配资本而非 stake_rate；因子只接受一个 run_timeframes。已启用的高级配置拒绝未知键和非法 NULL。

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

内嵌生产时序账户（`env: prod` 且 `live_provider` 为自定义名）恒使用进程内 Hub 订单管理器；原 `ts_facade` 键已移除，配置它会在加载时报错（须删除）。详见[执行](./execution.md)。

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

v0.5 的 `timeframes`、`run_timeframes` 保持原名；仅 v0.6 新增的 `frequency` 统一为 `timeframe`，不保留别名。未显式声明引擎的旧策略继续保留 More，包括 `id`、`account`、`archive`、`factor` 等同名自定义参数。如果旧参数已使用 `engine: factor` 或 `engine: time_series`，升级前需核对该同名冲突。

## 网络代理

交易所代理读取`exchange.<name>.proxy`：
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
| `bt_delist_penalty_bps` | 退市出场在 `bt_slippage_bps` 之外额外的不利bp，默认0不启用 |
| `bt_fresh_equity` | 默认开启：权益曲线、日权益、回撤与爆仓检查按当前未平仓订单盈亏计算；仅显式 `false` 使用钱包缓存的未实现盈亏（用于与旧结果对比） |
| `bt_legacy_intrabar` / `bt_legacy_order_metrics` / `bt_legacy_wallet_price` | `true` 时恢复对应的旧版回测行为，仅用于与旧结果对比 |
| `bt_bar_order_seed` | 同一 bar 上多个品种的确定性排序盐值，默认0 |

## 历史回放字段

普通回测已使用稳定顺序；`bt_bar_order_seed` 可改变同一 bar 内多品种的确定性哈希顺序。`bt_strict` 启用严格历史校验；`bt_no_kline_download` 可独立禁止回测隐式 K 线下载，但单独使用不证明数据完整。有效 `historical_coverage` 与这两个开关一起构成严格历史回放合同；覆盖字段和准备/回放边界见[回测指南](./backtest.md#严格回放与历史覆盖)。配置快照只读，执行账户由 Runtime 单独管理；不要通过修改配置全局变量切换活动任务。

通知渠道的 `type` 当前只支持 `wework`、`mail`/`email`、`telegram`。根 `webhook` 是消息模板配置，不表示支持 `type: webhook` 的通用 HTTP 渠道。

`retry_delay` 和 `min_intv_secs` 的实际单位均为秒；失败重试时等待间隔取二者较大值，并扣除距上次发送已过时间。`retry_delay: 1000` 表示约 1000 秒，不是 1 秒。完整示例见[通知指南](./notifications.md)。
