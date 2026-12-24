---
title: "数据库"
---

banbot 的行情、时序数据和相关元数据可使用 QuestDB 或 TimescaleDB 存储。两者都通过 PostgreSQL 协议连接，策略、回测、K 线工具和自定义时序数据的使用方式相同；只需在配置中选择一个后端。从 v0.9.x 升级时的表结构变化见[从 v0.9.x 升级 · 数据库](./upgrade_0_4.md#database)。

## 选择后端

| 后端 | 适用场景 | 部署方式 |
| --- | --- | --- |
| QuestDB | 本地快速开始、以行情写入和读取为主 | 先用 `bot tool install-questdb` 显式安装（或自行安装）；本机未运行时 banbot 会启动已安装的版本 |
| TimescaleDB | 已有 PostgreSQL 基础设施、希望由运维统一管理数据库 | 请先自行部署 PostgreSQL 和 TimescaleDB 扩展 |

不要让同一个 `BanDataDir` 下的不同机器人以不同后端交替运行。两种后端的表结构和数据文件不能直接互换；迁移前请单独规划数据导出、转换和导入流程。

## QuestDB 配置

QuestDB 的默认 PGWire 端口为 `8812`。配置中明确指定 `db_type`，可避免端口变化时识别错误。

```yaml
database:
  db_type: questdb
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
  max_pool_size: 50
  auto_create: true
  qdb_mem_pct: 0.3       # 系统总内存的分配比例，有效范围 (0,1]
  qdb_max_mem_mb: 16384  # 内存使用上限，单位 MB
  # ilp_addr: 127.0.0.1:9000  # 批量写入使用的 ILP(HTTP) 端点（默认取 url 的主机，端口 9000；off 关闭）
```

banbot 任何命令都不会隐式安装数据库（`trade`、`hub`、`backtest`、`spider`、`web`、MCP 与各 `tool` 子命令皆然，`--net-off` 与否都一样）。（另外，`bot web` 在 Web UI 文件缺失或过旧时会下载它们，`--net-off` 时不下载。）QuestDB 的安装只有一个入口：`bot tool install-questdb`（macOS 优先 Homebrew，否则下载发布包到 `/opt/questdb` 或 `~/.local/share/questdb`；已安装则不动；`--net-off` 下在发出任何请求前拒绝，退出码 5 / `net_error`）。连接失败且后端为 QuestDB、数据库主机是本机（`127.0.0.1`、`localhost`、`::1`、unix socket）时，读写打开会启动**已安装**的 QuestDB（数据目录 `<BanDataDir>/qdbdata`，需要 `--datadir` 或 `BanDataDir`）；未安装则以 `storage_backend_missing`（退出码 10，与可重试的数据库失败分开）失败，消息写明缺什么与要执行的命令。只读打开（`tool db-migrate --plan`、读模型）与远程主机从不启动任何东西，连接失败即 `db_conn_failed`。离线机器请预先安装数据库，或改用 TimescaleDB（banbot 对 TimescaleDB 没有任何安装或启动动作）。

`qdb_mem_pct` 默认 0.3，`qdb_max_mem_mb` 默认 16384，仅在 banbot 启动本机 QuestDB 时用于内存调优，不是已有远程服务或整个进程的硬内存限制。比例基于系统总内存，0 或无效值采用默认值。

K 线批量写入经 QuestDB 行协议（ILP）的 HTTP 端点完成，地址为 `ilp_addr`（默认取 `url` 的主机、端口 9000，并以 `url` 中的用户名密码做 Basic 认证）。NULL 值不写入该列，数值按列类型转换；遇到 ILP 无法表示的值（如 JSON）或请求失败时，回落为参数化 INSERT（K 线表按 `(sid, ts)` 去重，重写安全）。一次失败后 30 秒内不再尝试 ILP。设置 `ilp_addr: off` 则始终使用 INSERT。ILP 与 INSERT 一样异步可见：依赖读取前须先等待可见。

QuestDB WAL 写入异步可见，成功写入不保证下一次查询立即读到数据。手动 SQL 维护时应等待预期数据可见，替换表前核实新表内容，超时保留恢复标记；不要因一次空查询删除旧表或清理恢复状态。

## TimescaleDB 配置

TimescaleDB 必须由您先部署，并确保目标数据库已安装 TimescaleDB 扩展。banbot 不会下载或启动 PostgreSQL/TimescaleDB。默认 PostgreSQL 端口为 `5432`。

```yaml
database:
  db_type: timescale
  url: postgresql://banbot:your-password@127.0.0.1:5432/banbot?sslmode=disable
  max_pool_size: 50
  auto_create: true
```

`auto_create: true` 时，需要连接行情数据库的命令（如 `kline down`、`backtest`、`trade`、`web`）在连接成功后都会初始化或升级 banbot 所需的 schema（表、hypertable 和迁移版本），该过程幂等，可重复执行；删除、丢弃或重命名既有数据的步骤另需 `database.migrate: true`（见 [Schema 保护](#schema-protection)）。它不会创建 PostgreSQL 服务、用户或数据库。若设为 `false`，请确保 schema 已由其他启用 `auto_create` 的实例初始化，否则会出现 `relation "instrument" does not exist` 等错误。生产环境请为 banbot 使用单独的数据库账号，并按您的部署要求设置 TLS、密码和网络访问控制。

多个进程可以同时在同一个数据库上启动（例如并行运行多个回测）：schema 的初始化与升级在进程之间串行执行，后启动的进程等待先启动的完成；已是最新的数据库在启动时不执行任何 DDL。TimescaleDB/PostgreSQL 使用数据库级 advisory lock，对任意主机上的进程都有效；QuestDB 没有服务器端锁，只在同一台主机的进程之间互斥，多台主机共用一个 QuestDB 时请先让一个进程完成首次建库或升级。

### 部署 TimescaleDB

无论使用哪种安装方式，都需要满足：

1. `postgresql.conf` 中 `shared_preload_libraries` 包含 `timescaledb`，修改后重启 PostgreSQL；
2. 为 banbot 创建用户和数据库；
3. 由超级用户在目标数据库中执行 `CREATE EXTENSION IF NOT EXISTS timescaledb;`。banbot 初始化 schema 时也会执行此语句，但普通账号通常没有创建该扩展的权限，提前创建可避免初始化失败。

以下 Docker 示例将数据持久化到 `/opt/tsdb`；镜像版本应与您选择的 PostgreSQL/TimescaleDB 版本匹配。macOS 原生安装时，按安装输出确认 PostgreSQL 服务名与配置路径，不要直接套用其他机器的版本号或 Homebrew 路径。

```shell
docker run -d --name timescaledb -p 5432:5432 \
  -e POSTGRES_PASSWORD=your-password \
  -v /opt/tsdb:/var/lib/postgresql/data \
  timescale/timescaledb:latest-pg17
```

然后创建用户、数据库和扩展（Docker 方式请通过 `docker exec -it timescaledb psql -U postgres` 执行）：

```sql
CREATE ROLE banbot LOGIN PASSWORD 'your-password';
CREATE DATABASE banbot OWNER banbot;
\c banbot
CREATE EXTENSION IF NOT EXISTS timescaledb;
```

`bot init` 生成的 `config.yml` 默认使用 QuestDB。使用 TimescaleDB 时，请在 `config.local.yml` 中按上文配置 `database`，覆盖默认值。

## Schema 保护 {#schema-protection}

`auto_create: true` 时启动命令不会自行删除或重命名已有数据：

- 缺失即创建的工作（表、索引、hypertable、参考表）与增量步骤（新增列、新表、带入行）自动执行。
- 待执行的升级步骤若删除行、删除表或重命名数据，即为**破坏性步骤**。当它会触及数据行（或行数无法在限时内读到）时，启动在执行任何语句之前停止，并报 `schema upgrade needs destructive steps and was not run ...`。目标表不存在或为空的步骤（如全新数据库上的所有步骤）不计入。
- 备份之后，设置 `database.migrate: true`（默认 `false`）或运行一次 `banbot tool db-migrate --apply` 表示同意。

`banbot tool db-migrate` 列出一次启动会执行的内容而不执行任何东西（默认即 `--plan`；`--apply` 执行迁移，含破坏性步骤）：

```bash
banbot tool db-migrate --plan --json --datadir /path/to/data
```

JSON 结果含 `schema_version`（1）、`mode`、`applied`、`resulting_version` 与 `plan`：`backend`、`current_version`、`target_version`、`pending_versions`、`requires_migrate`、`steps`。每个步骤有 `version`（0 表示每次启动都执行的缺失即创建环节）、`seq`、`kind`（`create`、`alter`、`rename`、`drop`、`delete`、`truncate`、`insert`、`update`、`other`）、`tables`、`destructive`、`description`、`statement`、`affected_rows`（被触及表的行数；条件删除时为上界；读不到时为 `null`）、`requires_migrate`。计划由迁移执行器实际执行的同一批语句生成。QuestDB 上的行数在该表 WAL 应用完毕后才读取，仍在追赶的表报告为未知而不是空表。计划以只读方式打开数据库，不会启动本机 QuestDB，输出不含连接串。`--apply` 在迁移之后还会给从旧 `exsymbol` 带入的品种（只有身份与上下市时间）按代码补上基础币、计价币和结算币，结果的 `instruments_completed` 为补齐数；QuestDB 上等写入可见后才返回，超时则报 `instrument_completion_failed`，可重复执行 `--apply`。stdout 只有结果文档，日志写入 stderr。

回退到旧版本见[回退升级](./upgrade_0_4.md#rollback)。

### 只读访问

不得修改数据库的工具或嵌入程序用 `storage.OpenStorage(ctx, dbCfg, dataDir, storage.ReadOnly())` 打开存储。只读存储拒绝 `EnsureSchema`、迁移、批量写入、压缩 worker 以及任何非读取语句，错误可用 `orm.ErrReadOnly` 匹配。TimescaleDB 的每条连接另以 `default_transaction_read_only=on` 启动，绕过 banbot 的写入也会被服务器拒绝。QuestDB 没有这个开关，防护只在 banbot 内，不可信工具的账号请同时在 QuestDB 侧限为只读。

## 连接池与多进程写入

未设置 `max_pool_size` 时默认取 `max(40, CPU 核数 × 4)`。低于 30 会产生连接池告警，大批量下载时可能耗尽连接。命令行 `--max-pool-size` 可临时覆盖配置值。

多个进程共同向 QuestDB 注册新标的时，可配置 `database.sid_registry_url` 指向一个独立 PostgreSQL SID 注册库，例如 `postgresql://banbot:your-password@127.0.0.1:5432/sid_registry?sslmode=disable`。相关进程应共享同一注册库；请先创建服务、用户和数据库，`auto_create` 仅负责注册表 schema。它不存储行情，也不把 QuestDB 切换成 TimescaleDB。标的身份由 scope 与 symbol 决定：上市品种的 scope 是上市交易所的 MIC，其余为场所 ID，自定义标的为 `custom`。

## 只读目录与覆盖

站点、笔记本等只需要“看库”的工具，不必启动运行时：`bot tool symbols|markets|calendar|ranges|sid --json` 直连数据库（TimescaleDB 会话为只读事务），Go 程序可直接使用无运行时依赖的 `orm/readmodel` 包（`readmodel.Connect` 取得只读 `Reader`）。两种后端结果相同。

兼容承诺（`schema_version` 1）：

- 命令输出的每个 `data` 都有 `schema_version` 与 `backend`（`questdb` 或 `timescale`）。已文档化的字段不改名、不改类型和含义；只会新增字段，读取方应忽略不认识的字段。删除字段或改变含义会提高 `schema_version`。列表永远是数组，不会是 `null`。
- 顺序属于契约：品种按 sid，覆盖按 `(sid, table, timeframe, has_data)`，日历交易日按日期，SID 映射按 `(scope, symbol)`。翻页游标是不透明字符串，取上一页的 `next`，空串表示末页。
- 品种的稳定身份是 `(scope, symbol)`，`sid` 是某个库为它分配的编号。搜索字段：`--scope`、`--market`（配置的 `markets.<label>`，用与运行时相同的场所、别名和 asset/kind/quote/settle 过滤）、`--asset`、`--kind`、`--q`（symbol、base、product、来源别名、显示名）。
- 输出不含数据库地址、凭据和本机路径。

`bot tool markets --tables --json` 返回稳定的表与列清单（逻辑名、TimescaleDB 与 QuestDB 的物理表名、列、类型、主键列和读取说明），覆盖：`instrument`、`symbol_alias`、`instrument_name`、`sranges`、`calendar_day`、`calendar_coverage`、`membership`、`membership_sync`、`fx_rate`、`fin_income`、`fin_balance`、`fin_cashflow`、`fin_valuation`。清单是列的最低保证：物理表可以有更多列，已列出的列在同一 `schema_version` 内不改名、不改类型。QuestDB 的版本化表保留每个键的全部版本，读取时取每个键的最新版本并跳过 `is_deleted = true` 的行；TimescaleDB 每个键一行。直接写 SQL 的工具应按清单读取，或优先使用上述命令。

### K 线读取与表结构

`bot tool bars --sid N --timeframe 1h --json` 读已收盘 K 线（分页、升降序、`--adjust none|pre|post`），`--unfinished` 读缓存中的未完成 K 线，`--coverage` 读窗口内已覆盖、已检查为空和从未取得的区间，`--factors` 读复权因子点；Go 程序用 `readmodel.Reader` 的 `ReadBars`、`UnfinishedBar`、`BarCoverage`、`AdjustFactors`。每一行的 `values` 是按列名的映射，自定义列保持原类型，NULL 为 `null`；复权（股票等有因子的品种）与引擎使用同一段代码，默认 `none` 返回存储的原始价，连续合约序列不支持复权。读到的缺口只是信息：回填是写操作，请用 `bot kline down`（补下载）和 `bot kline repair-ranges`（重建覆盖元数据），读取接口不写库。

`bar_<族>_<周期>`、`kline_un`/`kline_un_q`、`adj_factors` 等行情表的物理结构属于内部实现，可能变化，不在兼容承诺内；读取请使用 `tool bars` 与 `readmodel`，只有 `tool markets --tables` 清单中的表是稳定的。库内迁移版本与本构建期望的版本见 `bot tool db-migrate --plan --json` 的 `plan.current_version`/`target_version`/`pending_versions`，`bot version --json` 的 `migrations.*.latest` 给出本构建内嵌的最新版本，Go 读取方用 `Reader.SchemaStatus`。

### 品种的 scope 与场所原名

品种的 `scope` 是上市范围：上市品种取上市交易所的 MIC（旧库的 `exg_real`），其余取场所 ID；从 0.3.x 迁移时，`exg_real` 非空则 `scope = exg_real`，否则取旧 `exchange`。这是有意的：同一品种不论经哪个场所接入都是同一个身份。旧的 `exchange`（场所原名）保留为别名行（`symbol_alias`，`source` 为该场所 ID，`raw_id` 为原符号），所以仍可经场所别名找到该品种。读取时 `tool symbols` 的 `venues[]`（`readmodel.Instrument.Venues`）按字母序给出该品种的别名来源，需要原交易所名称的读取方用它，不必读 `symbol_alias`。

### 品种显示名

`instrument_name` 表保存品种的显示名，键为 `(sid, lang, source)`：`lang` 是语言标签（`zh`、`en`、`zh-HK`、`ko`），`source` 是报告该名称的场所 ID，或 `user`（用户自定义名称）。名称来自各场所自己的接口（例如 tushare 的中文简称与英文名、长桥的中/英/繁体名称、Saxo、Alpaca 等券商的英文名称），没有的语言就没有：不会翻译，也不会从一种语言回退到另一种；加密货币通常没有显示名（用 `base`）。启动时的品种同步把变化的名称写入该表，重复同步不会重复写入；表在 `auto_create` 下由初始化步骤创建，旧库没有该表时读取方按“没有名称”处理。

读出时每个品种带 `names`：每个语言一条 `{lang, name, source}`，按 `lang` 排序，没有名称为 `[]`；同一语言有多个来源时取 `user`，其次是该品种所属场所的名称，再按来源 ID 字母序。`tool symbols --q` 会匹配任意语言、任意来源的名称。`names` 是新增字段，`schema_version` 仍为 1。

**导入用户名称。** `banbot tool instrument-names import --file FILE [--format auto|csv|json] [--dry-run] [--json]` 把自己的显示名写成 `source=user`（读出时优先于场所名称）。输入：CSV 表头 `scope,symbol,lang,name`（或 `sid,lang,name`），或 JSON `[{scope,symbol|sid,lang,name}]`（也接受 `{items:[...]}` 与 `--json` 信封）；只给 `symbol` 而不给 `scope` 时，该符号在库内必须唯一。命令是全有或全无：任何记录有问题（`unknown_instrument`、`ambiguous_symbol`、`invalid_record`、`conflicting_records`）就什么都不写，退出码 1，`problems[]` 给出记录序号与原因（不回显名称）。幂等：库里已是同名的行不重写，重复导入 `written` 为 0；`--dry-run` 只读库并给出会写入的行数。写入经与启动同步相同的版本化写路径，两个后端都等到行可读后才返回；结果 `{schema_version, backend, source, dry_run, applied, records, written, unchanged, problems[]}`。写入前按 `database.auto_create` 与迁移开关确保 `instrument_name` 表存在（`migration_required` 表示需要先运行 `tool db-migrate --apply`，`migration_failed` 为建表失败）。写入在 TimescaleDB 上是一个事务：失败时一行都不留。QuestDB 没有跨语句事务，大批量按每 1000 行一条语句写入，中途失败（`write_failed`）可能留下已写入的部分行，因此重跑是恢复方式：已写入的行按幂等规则跳过，只补缺的行；写入后在限定时间内读不回时同样是 `write_failed`（消息说明已写入但未能读回），同样重跑确认即可，命令不会回滚或删除任何已写数据。

## 跨库稳定的标的身份

同一个 `(scope, symbol)` 在不同数据库里的 `sid` 可以不同（各库独立分配，除非共用 SID 注册库）。持久化 sid 的外部系统应保存 `(scope, symbol)`，并在换库、恢复或合并数据前校验：

```bash
bot tool sid export --out sids.json                     # 导出当前库的存活品种映射
bot tool sid verify --mapping sids.json --json          # 在另一个库里校验，有差异时退出码为 1
bot tool sid export --from registry --out registry.json # 导出 SID 注册库（database.sid_registry_url）
```

`verify` 返回 `ok`、`matched`，以及 `conflicts`（同一身份在两个库里 sid 不同，两个库的数据不能直接混用）、`missing`（目标库没有这个身份）、`taken`（缺失身份的 sid 已被目标库里另一个身份占用）、`extra`（目标库在映射涉及的 scope 内多出的身份数）。

`database.sid_registry_url` 的用法：QuestDB 没有序列和唯一约束，多个进程或多台机器向同一个 QuestDB 注册新品种时，必须让它们共用同一个独立的 PostgreSQL 注册库，由它保证 `(scope, symbol)` 到 `sid` 全局唯一（表 `instrument_sid_registry`）。所有写入方配置同一个 `sid_registry_url`；`database.auto_create` 开启时才会创建或修复注册表。多个 QuestDB 想要一致的 sid，让它们共用同一个注册库即可。TimescaleDB 的 sid 来自数据库自己的序列，不需要注册库。

## 自动识别

未设置 `db_type` 时，banbot 会根据连接端口识别：`8812` 视为 QuestDB，`5432` 视为 PostgreSQL/TimescaleDB；其他端口时先假定为 QuestDB，连接后再探测。端口不是这两个时请设置 `db_type`：`tool validate-config --for live`（及 `--for backtest`）的结果**总是**含 `storage`（`backend`、`source` 为 `db_type`/`port`/`assumed_probe`/`local_default`、`local`、`questdb_installed`、`questdb_listening`、`needs_install`），未设置 `db_type` 且端口不是默认端口时给出 `db_type_ambiguous` 警告；本机 QuestDB 既未运行也未安装时给出 `storage_backend_missing` 警告（不连库、不下载，只检查文件与本机端口），让部署方在启动前发现问题。配置没有 `database.url`（站点生成的配置把连接串放在工作机的本机层）时 `source` 为 `local_default`，报告的是运行校验的这台机器的本机默认后端（QuestDB 在 127.0.0.1:8812，`db_type: timescale` 时为 TimescaleDB），QuestDB 缺失给警告 `storage_local_default_missing`；两者都只是警告，因为启动机器可能不是校验机器。

## 时序数据语义

无论选用哪个后端，banbot 都通过统一的时序接口管理 K 线和自定义数据，包括建表、写入、读取、覆盖范围和缺口回填。K 线覆盖范围由内部 `sranges` 机制维护，不应依赖历史版本中的 `KInfo`、`KHole` 等表作为外部集成契约。

时序字段按 schema 写入固定列，支持 float/int/string/bool/json（json 在 QuestDB 中保存为字符串，在 TimescaleDB 中为 `JSONB`）；默认 K 线和扩展字段统一通过 DataSeries.Values 传递。数据库整数为 64 位，JSON 的数据库编码与运行时任意 Go 类型不是同一合同；缺键与显式 NULL 的差别不能在固定列往返后恢复。

删除、回填和覆盖范围更新应通过数据工具或 `SeriesStore` 完成，不要直接改写覆盖元数据。订单状态和 UI 任务保存在独立 SQLite 文件中，不受上述行情数据库后端选择影响。

聚合出的大周期 K 线（如由 1m 聚合的 5m）按已确认抓取过的源数据生成：没有成交的分钟不影响生成，两个后端结果一致；开高低收按有成交的源 K 线计算（与交易所一致），整个周期无成交时取全部源 K 线的首开、最高、最低、末收；从未抓取过的部分（例如下载从中间开始）不会被拿来生成或覆盖大周期 K 线。交易时段内超过 1 小时的静默（午休、夜间、休市不计）视为未知，下次下载会再请求，即使交易所确实没有数据。归档缺口向接口补请求失败时只告警，保留归档数据。下载只把实际取到的 K 线记为已覆盖；若覆盖记录与库里数据不符（例如数据被手工删除），用 `bot kline repair-ranges` 按实际行重建后即可补下。

1m 等源周期上的自定义扩展列在两个后端都会聚合进大周期，规则取品种或字段注册的聚合规则，默认取最后一个值。

自定义时序数据的接入、存储和策略消费请参阅[自定义时序数据](./custom_data.md)。
