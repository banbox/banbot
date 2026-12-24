---
title: "快速开始"
---

## docker一键启动
推荐使用 Docker 版 [runbanbot](https://github.com/banbox/runbanbot)，并交给 AI 智能体操作：让智能体克隆它并按其中的 `AGENTS.md` 执行。智能体会生成随机 Web 密码，把宿主机的 `./strats` 与 `./data` 挂载进容器（重建容器不会丢失策略和数据），以独立服务运行 QuestDB，并通过 `docker exec` 的 MCP 自行连接（容器内 MCP 端口仅监听回环地址，不适用“连接 AI”配对语句）。

启动成功后，浏览器访问[127.0.0.1:8000/zh-CN](http://127.0.0.1:8000/zh-CN)即可打开Web UI；

您可在WebUI中添加/修改策略、回测、数据管理等；也可使用VsCode或GoLand打开`docker-compose.yml`同目录下的`strats`策略项目，直接编辑策略（这需要本地安装golang）

如果您使用runbanbot启动，则无需再阅读当前页面。安装完成后，您可能希望了解[banbot从入门到进阶](https://www.bilibili.com/video/BV1b72CBXEQu/)

如果希望本地安装启动，您可按照下面步骤快速在本地配置并运行banbot：

## Step 1. 本地安装
当前源码的 `go.mod` 要求 Go 1.26.0，并声明 Go 1.26.8 工具链；请安装匹配的工具链，或允许 Go 自动下载项目声明的版本。banbot 支持 QuestDB 和 TimescaleDB 存储 K 线及其他时序数据：`bot init` 生成的默认配置使用 QuestDB，banbot 从不自行下载或安装软件：首次使用先执行一次 `bot tool install-questdb`（需要网络；也可自行安装 QuestDB），之后本机未运行时 banbot 会启动已安装的 QuestDB，未安装时以 `storage_backend_missing` 报错并给出该命令；使用 TimescaleDB 时请先自行部署 PostgreSQL 和 TimescaleDB 扩展，并在配置中切换数据库。详细配置请参阅[数据库](./database.md)。

您也可以查看B站的[安装教程视频](https://www.bilibili.com/video/BV1QuLozqEzg/)

:::tip[通用二进制与策略二进制]
每个 Release 会附带通用预编译二进制（`banbot_<tag>_<os>_<arch>.tar.gz`，Windows 为 `.zip`，另有 `checksums.txt`），可用 `scripts/install/install.sh`（Windows 用 `install.ps1`）安装，足以运行 `bot mcp connect`、`bot mcp doctor`、`bot mcp skills`，让 AI 助手接入已有服务。策略研究（编辑、回测自己的策略）仍需在策略项目中自行编译包含策略的 `bot`，即下面 Step 2。详见 [MCP 接入指南](../advanced/mcp.md)。
:::

### 安装golang
请从golang的官网下载[安装](https://go.dev/doc/install)

:::tip[TIP]
如果您的网络环境不能直接访问golang.org，请配置[国内源](https://learnku.com/go/wikis/38122)
:::

## Step 2. 获取示例策略项目并编译
您可使用git直接拉取示例项目：`git clone https://github.com/banbox/banstrats`  
如果您没有安装git工具，也可直接打开[banstrats](https://github.com/banbox/banstrats)网页，下载zip压缩包并解压。

准备好示例策略项目后，进入项目根目录（有`go.mod`的文件夹），在终端（命令行）执行下面命令：

```shell title="Linux/MacOS"
# 初始化依赖
go mod tidy

# 将策略和banbot编译为单个可执行文件
go build -o bot
```
```shell title="Windows"
# 初始化依赖
go mod tidy

# 将策略和banbot编译为单个可执行文件
go build -o bot.exe
```
<img style="width:480px;margin-top:10px" src="/img/compile.jpg"/>

当您在策略项目下执行`go build`时，您的策略将和banbot源码一起打包为单个可执行文件，您可使用此文件回测、实盘、或启动WebUI等。

## Step 3. 配置环境变量
为方便后续使用，建议设置环境变量 `BanDataDir` 和 `BanStratDir`。也可使用 `--datadir` 指定数据目录，显式参数优先。

`BanDataDir`建议设置为一个空目录。是banbot运行过程中回测结果、前端UI资源文件保存的目录。不建议设置为策略项目的子目录。

`BanStratDir`即您的交易策略项目(banstrats)的路径，每次回测时，banbot会自动保存您此次回测对应的策略代码版本，方便您及时恢复到之前的某个版本。

比如设置环境变量如下：

```shell title="MacOS"
nano ~/.zshrc
# 如果您使用的Catalina以前的版本，请使用nano ~/.bash_profile
# 在文件末尾追加：
export BanDataDir=/Users/YourName/bandata
export BanStratDir=/Users/YourName/banstrats
# 然后Ctrl+O保存，Ctrl+X退出
# 执行下面命令使修改生效
source ~/.zshrc
```
```shell title="Linux"
nano ~/.bashrc
# 在文件末尾追加：
export BanDataDir=/home/YourName/bandata
export BanStratDir=/home/YourName/banstrats
# 然后Ctrl+O保存，Ctrl+X退出
# 执行下面命令使修改生效
source ~/.bashrc
```
```text title="Windows"
BanDataDir=E:\quant\bandata
BanStratDir=E:\quant\banstrats
```
注意一般修改后需要打开新的终端窗口才会生效。

## Step 4. 修改配置文件
在策略项目下，Linux/macOS 执行 `./bot init`，Windows PowerShell 执行 `.\bot.exe init`，即可在 `BanDataDir` 下初始化 `config.yml` 和 `config.local.yml`。未设置环境变量时，可用 `./bot init --datadir /path/to/bandata`

`init` 会打印下一步命令。想立即验证，可执行 `./bot backtest --datadir /path/to/bandata`：它会下载本次回测所需的公开 K 线（无需 API 密钥），打印报告并保存到 `BanDataDir/backtest`，Web UI 的「回测」页面可查看。如果报错无法连接交易所，请检查网络，或设置 `venues.binance.proxy`。
<img style="width:780px;margin-top:10px" src="/img/init_config.jpg"/>

生成的 `config.local.yml` 不需要任何环境变量：`init` 和之后的 `backtest` 等命令都可直接运行。实盘用的交易所凭据块（`accounts.user1.prod`，值为 `${BNB_API_KEY}`、`${BNB_API_SECRET}`）以注释形式附在文件末尾；做实盘时取消注释并在启动前导出这两个变量，变量未设置时实盘命令会以 `env_var_missing` 拒绝启动（见[凭据与环境变量](./configuration.md#凭据与环境变量)）。

然后编辑 `config.local.yml`，设置单笔金额、虚拟钱包、策略和周期。下面是时序回测示例；`ma:demo` 必须已注册到所编译的策略项目中。

示例：
```yaml
stake_amount: 100
wallet_amounts:
  USDT: 1000
time_start: "20240701"
time_end: "20250701"
pairs: ['ETH']
run_policy:
  - name: ma:demo
    run_timeframes: [15m]

```

:::tip[TIP]
回测和下载 K 线不需要 API 密钥；未配置时只会输出一条警告，并使用默认的杠杆分层计算维持保证金。实盘交易才必须配置密钥。
:::

如果使用 TimescaleDB，请在 `config.local.yml` 中追加数据库配置覆盖默认的 QuestDB，部署步骤见[数据库](./database.md#部署-timescaledb)：
```yaml
database:
  db_type: timescale
  url: postgresql://banbot:your-password@127.0.0.1:5432/banbot?sslmode=disable
  auto_create: true  # 首次运行任意命令时自动建表
```
请先创建数据库本身（`createdb banbot`），banbot 只负责建表。

## Step 5. 启动WebUI
在策略项目下，Linux/macOS 执行 `./bot web --datadir /path/to/bandata`，Windows PowerShell 执行 `.\bot.exe web --datadir E:\quant\bandata`。默认监听 `127.0.0.1:8000`；不带子命令也会进入 WebUI。监听回环地址且有桌面环境时，启动后会自动在默认浏览器打开 WebUI（容器内不会），`--open=false` 可关闭。首次启动会把 WebUI 文件下载到数据目录（需要网络；也可单独执行 `bot tool install-ui`）。

您也可以访问`http://127.0.0.1:8000/zh-CN` 体验。

<img style="width:780px;margin-top:10px" src="/img/run_webui.jpg"/>

新工作区的首页会检查数据目录、数据库、本地 K 线、已编译策略和回测记录。打开「设置」填写数据库 URL、交易所、市场、计价币种和回测开始日期。保存前可以测试数据库和交易所公共行情连接。如果服务处于设置模式，保存后需重启开发服务。

若当前二进制已编入时序示例且工作区尚无策略配置，可在「首次回测策略」选择示例，并填写交易对、K 线周期、默认下单本金和起始余额。到「数据」下载对应交易对和时段的 K 线，再打开「新建回测」预检并提交。首页可续接当前浏览器中最近查看且经工作区验证的下载或回测。

扩展配置可在「高级 YAML」编辑。已有掩码请留在原位置，新凭据可使用环境变量引用。YAML 预览省略注释，使用锚点、别名或合并键的文件在主机侧编辑。

开发端不返回明文凭据：编辑器里的密钥、数据库连接串、通知令牌与收件人显示为 `<secret:…>` 占位符，保存或提交回测时从磁盘文件还原。请让占位符留在原键上；服务重启后需重新打开文件。表单和 YAML 保存前会检查合并后的配置，会让原本可加载的配置无法加载时拒绝保存并给出原因。首次配置时可以分多次填写，缺少的部分不会阻止保存，但写错的值（如不存在的交易所、无效的 `env`）同样会被拒绝。

「策略」页新建、重命名、复制、移动文件时不会覆盖同名条目（提示目标已存在）；「编译」在 `BanStratDir`（未设置时为启动目录）执行。

`bot web` 同时在 `127.0.0.1:8001/api/mcp` 启动开发端 MCP（默认开启，`--mcp=false` 关闭，`--mcp-port` 改端口）。本机 AI 客户端可据此读取数据、提交回测，并默认可编辑策略源码和触发构建（`--mcp-write=false` 改为只读/运行）。在 Web 中点击「连接 AI」即可一句话接入，见[用 AI 操作 Banbot](../advanced/ai_operate.md)。完整流程见[典型使用流程](./workflow.md)。

WebUI 设置页的「主题」可切换亮色、暗色或跟随系统，偏好保存在浏览器本地。

接下来您可能希望了解[banbot从入门到进阶](https://www.bilibili.com/video/BV1b72CBXEQu/)

管理策略项目时，我们推荐使用AI IDE；您也可以使用`Visual Studio Code`或`GoLand`

绑定 `0.0.0.0` 或 `::` 时必须提供 `--password`，包括容器中的默认通配监听地址；Basic Auth 用户名固定为 `banbot`。例如 `./bot web --datadir /path/to/bandata --host 0.0.0.0 --password YOUR_PASSWORD`。开发 WebUI 有文件管理和编译能力，建议仅供可信用户访问；实盘 Dashboard 使用独立的 `api_server` 配置，见[实盘交易](./live_trading.md)。

安装后，可先运行 `./bot backtest --datadir /path/to/bandata` 验证示例配置，再阅读[自定义策略](./strat_custom.md)或[多因子与截面指南](./factor.md)。
