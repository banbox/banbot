package pkg

// Static scripts and README templates of the deployment package. In templates
// the character ¬ stands for a backtick (Go raw strings cannot contain one).

const packageStartSh = `#!/usr/bin/env bash
# Start banbot live trading in the foreground. Safe for paths containing spaces.
set -euo pipefail
umask 077
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"
# Optional environment file with credentials (see banbot.env.example).
if [ -f "$DIR/banbot.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "$DIR/banbot.env"
  set +a
fi
mkdir -p "$DIR/data"
chmod +x "$DIR/banbot" 2>/dev/null || true
ARGS=(trade --datadir "$DIR/data" --no-default --config "$DIR/config.yml")
if [ -f "$DIR/config.local.yml" ]; then
  ARGS+=(--config "$DIR/config.local.yml")
fi
exec "$DIR/banbot" "${ARGS[@]}" "$@"
`

const packageSystemdUnit = `[Unit]
Description=banbot live trading robot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=__BANBOT_USER__
WorkingDirectory=__BANBOT_DIR__
ExecStart="__BANBOT_DIR__/start.sh"
Restart=always
RestartSec=5
TimeoutStopSec=120
LimitNOFILE=65535
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
`

const packageInstallSh = `#!/usr/bin/env bash
# Install banbot as a systemd service (needs root). Remove it with --uninstall.
set -euo pipefail
NAME="banbot-live"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT="/etc/systemd/system/${NAME}.service"
ASSUME_YES=0
UNINSTALL=0
SERVICE_USER=""
while [ $# -gt 0 ]; do
  case "$1" in
    -y|--yes) ASSUME_YES=1 ;;
    --uninstall) UNINSTALL=1 ;;
    --user) shift; SERVICE_USER="${1:-}" ;;
    -h|--help) echo "Usage: sudo ./install-service.sh [--user NAME] [-y] | --uninstall"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done
if [ "$(id -u)" -ne 0 ]; then
  echo "Run as root: sudo ./install-service.sh" >&2
  exit 1
fi
command -v systemctl >/dev/null 2>&1 || { echo "systemd (systemctl) not found" >&2; exit 1; }
if [ "$UNINSTALL" -eq 1 ]; then
  systemctl disable --now "$NAME" 2>/dev/null || true
  rm -f "$UNIT"
  systemctl daemon-reload
  echo "Service $NAME removed. Files in $DIR are kept."
  exit 0
fi
SERVICE_USER="${SERVICE_USER:-${SUDO_USER:-}}"
if [ -z "$SERVICE_USER" ] || [ "$SERVICE_USER" = "root" ]; then
  echo "Pass a non-root service user: sudo ./install-service.sh --user NAME" >&2
  exit 1
fi
id "$SERVICE_USER" >/dev/null 2>&1 || { echo "user $SERVICE_USER does not exist" >&2; exit 1; }
echo "Service name : $NAME"
echo "Run as user  : $SERVICE_USER"
echo "Directory    : $DIR"
echo "Unit file    : $UNIT"
if [ "$ASSUME_YES" -ne 1 ]; then
  read -r -p "Install and start the service? [y/N] " ans
  case "$ans" in y|Y|yes|YES) ;; *) echo "aborted"; exit 1 ;; esac
fi
chmod +x "$DIR/banbot" "$DIR/start.sh"
mkdir -p "$DIR/data"
chown -R "$SERVICE_USER" "$DIR/data"
for f in config.yml config.local.yml banbot.env; do
  if [ -f "$DIR/$f" ]; then
    chown "$SERVICE_USER" "$DIR/$f"
    chmod 600 "$DIR/$f"
  fi
done
UNIT_DIR="${DIR//%/%%}"
: > "$UNIT"
while IFS= read -r line || [ -n "$line" ]; do
  line=${line//__BANBOT_DIR__/"$UNIT_DIR"}
  line=${line//__BANBOT_USER__/"$SERVICE_USER"}
  printf '%s\n' "$line" >> "$UNIT"
done < "$DIR/banbot.service"
chmod 644 "$UNIT"
systemctl daemon-reload
systemctl enable --now "$NAME"
echo "Done. Logs: journalctl -u $NAME -f    Stop: systemctl stop $NAME"
`

const packageStartBat = `@echo off
rem Start banbot live trading in the foreground.
setlocal
cd /d "%~dp0"
if exist "%~dp0env.bat" call "%~dp0env.bat"
if not exist "%~dp0data" mkdir "%~dp0data"
set "LOCAL_ARGS="
if exist "%~dp0config.local.yml" set LOCAL_ARGS=--config "%~dp0config.local.yml"
"%~dp0banbot.exe" trade --datadir "%~dp0data" --no-default --config "%~dp0config.yml" %LOCAL_ARGS% %*
exit /b %ERRORLEVEL%
`

const packageInstallPS1 = `# Register banbot as a scheduled task that starts at boot with highest privileges
# and restarts on failure. Run in an elevated PowerShell:
#   powershell -ExecutionPolicy Bypass -File .\install-service.ps1
# Uninstall:
#   powershell -ExecutionPolicy Bypass -File .\install-service.ps1 -Uninstall
param(
    [switch]$Uninstall,
    [switch]$Yes,
    [string]$TaskName = "BanbotLive"
)
$ErrorActionPreference = "Stop"
$identity = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
if (-not $identity.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Error "Run this script in an elevated (Administrator) PowerShell."
    exit 1
}
$dir = Split-Path -Parent $MyInvocation.MyCommand.Path
if ($Uninstall) {
    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    Write-Host "Task $TaskName removed. Files in $dir are kept."
    exit 0
}
Write-Host "Task name : $TaskName"
Write-Host "Directory : $dir"
Write-Host "Account   : SYSTEM (starts at boot, highest privileges, restarts on failure)"
if (-not $Yes) {
    $answer = Read-Host "Register and start the task? [y/N]"
    if ($answer -notmatch "^(y|yes)$") { Write-Host "aborted"; exit 1 }
}
$arg = '/c ""{0}\start.bat" --logfile "{0}\data\banbot.log""' -f $dir
$action = New-ScheduledTaskAction -Execute "cmd.exe" -Argument $arg -WorkingDirectory $dir
$trigger = New-ScheduledTaskTrigger -AtStartup
$principal = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest
$settings = New-ScheduledTaskSettingsSet -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) ¬
    -ExecutionTimeLimit ([TimeSpan]::Zero) -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName $TaskName
Write-Host "Done. Log file: $dir\data\banbot.log"
`

const packageReadmeZH = `# banbot 实盘部署包

构建时间：{{.BuiltAt}}　版本：{{.Version}}　目标平台：{{.OS}}/{{.Arch}}

{{if .IncludeSecrets -}}
> **警告：本包包含明文凭据。** ¬config.local.yml¬ 里有导出时写入的交易所 API 密钥、数据库连接串等敏感信息。
> 请通过加密通道传输，解压后确认只有运行用户可读（Linux：¬chmod 600 config.local.yml¬），不要提交到 Git、不要发给他人，用完后及时更换密钥。

{{end -}}
这是由开发端 WebUI 导出的、可直接部署的实盘包：已包含你当前的全部策略（交叉编译的 ¬{{.Exe}}¬）和按当前工作区配置生成的实盘配置（¬env: prod¬）。

## 目录

~~~
banbot-live/
├── {{.Exe}}                {{.OS}}/{{.Arch}} 可执行文件（含当前策略）
├── config.yml              实盘配置（不含明文凭据）
{{- if .HasLocal}}
├── config.local.yml        本机私有配置（含凭据，权限 0600）
{{- end}}
├── data/                   数据目录（日志、执行账本、检查点；升级时保留）
{{- if .Windows}}
├── start.bat               前台启动
├── install-service.ps1     注册为开机自启计划任务（可 -Uninstall 卸载）
├── env.bat.example         环境变量示例
{{- else}}
├── start.sh                前台启动
├── banbot.service          systemd 单元模板
├── install-service.sh      安装为 systemd 服务（需 root，可 --uninstall）
├── banbot.env.example      环境变量示例
{{- end}}
├── MANIFEST.json           版本、平台、文件清单与哈希
└── SHA256SUMS              文件校验和
~~~

{{if .Windows}}校验：在 PowerShell 中用 ¬Get-FileHash¬ 对照 SHA256SUMS。{{else}}校验：¬sha256sum -c SHA256SUMS¬（在解压目录内执行）。{{end}}

## 1. 部署前提

1. **数据库**：实盘需要可访问的 QuestDB / TimescaleDB（配置项 ¬database.url¬）。服务器必须能连到它；推荐与机器人放在同一台机器或内网。
2. **行情与执行**：配置沿用了开发端的 ¬spider_addr¬ 与 ¬execution¬ 设置（状态路径已改写到 ¬data/execution/¬）。如果你的配置使用本机 Hub 或 Spider，请先按文档「共享账户与 Hub」启动它们；检查 ¬config.yml¬ 中所有指向开发机的地址和路径。
3. **防火墙**：放行 Dashboard 端口 **{{.Port}}/tcp**（云服务器还需在安全组中放行）。更推荐只放行反向代理端口，见第 6 节。
4. **服务器时间**需与 NTP 同步；**交易所 IP 白名单**需包含服务器出口 IP。
5. 导出时已移除：回测专用项（¬bt_*¬、¬timerange¬ 等）、LLM 模型配置、各账户在开发端的 ¬api_server¬ 登录、交易所 ¬proxy¬（服务器自动探测）、测试网凭据。

## 2. 填写密钥

交易所 API 密钥等敏感信息{{if .IncludeSecrets}}已写入 ¬config.local.yml¬（见顶部警告）。{{else}}**没有**写入本包。¬config.yml¬ 中对应位置是环境变量占位（形如 ¬${BANBOT_...}¬）。{{end}}
{{if .EnvVars}}
需要设置的环境变量：

| 变量 | 对应配置 |
|---|---|
{{- range .EnvVars}}
| ¬{{.Name}}¬ | {{.Desc}} |
{{- end}}
{{end}}
两种方式任选其一：

- **环境变量文件（推荐）**：{{if .Windows}}复制 ¬env.bat.example¬ 为 ¬env.bat¬，填入值；¬start.bat¬ 启动时自动加载。{{else}}复制 ¬banbot.env.example¬ 为 ¬banbot.env¬，¬chmod 600 banbot.env¬，填入值；¬start.sh¬ 启动时自动加载。{{end}}
- **config.local.yml**：新建/编辑 ¬config.local.yml¬，写入同路径的真实值（它覆盖 ¬config.yml¬），例如：

~~~yaml
accounts:
  {{if .Accounts}}{{index .Accounts 0}}{{else}}your_account{{end}}:
    <交易所名>:
      prod:
        api_key: "..."
        api_secret: "..."
database:
  url: "postgresql://user:password@host:port/dbname"
~~~

交易所 API Key 只授予交易权限，**不要开启提现**，并设置 IP 白名单。

## 3. 启动

{{if .Windows -}}
- 前台运行：双击或在命令行执行 ¬start.bat¬。
- 开机自启：在**管理员** PowerShell 执行 ¬powershell -ExecutionPolicy Bypass -File .\install-service.ps1¬（注册计划任务 ¬BanbotLive¬，以 SYSTEM 在开机时启动，失败自动重启，日志在 ¬data\banbot.log¬）。卸载：¬... -File .\install-service.ps1 -Uninstall¬。
{{- else -}}
- 前台运行：¬./start.sh¬（Ctrl+C 优雅退出）。路径含空格也可正常运行。
- systemd 服务：¬sudo ./install-service.sh --user <运行用户>¬（会列出将执行的操作并要求确认；加 ¬-y¬ 跳过确认）。查看日志：¬journalctl -u banbot-live -f¬；卸载：¬sudo ./install-service.sh --uninstall¬。
{{- end}}

先在前台运行一次，确认数据库连接、账户校验和策略预热均正常，再转入服务。

## 4. 访问地址与访问密钥

- Dashboard 地址：{{if .Address}}¬{{.Address}}/dash¬{{else}}¬http://<服务器地址>:{{.Port}}/dash¬{{end}}
- 用户名：¬{{.Username}}¬
- 访问密钥：**导出时在开发端 WebUI 显示的访问密钥**（以 ¬bbk_¬ 开头）。密钥只在导出那一刻显示一次，本包与开发端只保存它的 bcrypt 哈希，**无法找回**；丢失请重新导出，或按第 7 节更换。
- 授权：用户 ¬{{.Username}}¬ 对账户 {{range $i, $a := .Accounts}}{{if $i}}、{{end}}¬{{$a}}¬{{end}} 拥有 ¬{{.Role}}¬ 角色（read 只读；trade 可平仓/下单类操作；admin 另可改配置与运维操作）。角色校验始终开启。

**在浏览器直接访问**：打开上面的 Dashboard 地址，用用户名和访问密钥登录。

**在开发端 WebUI 接入**：打开开发端 WebUI 的「接入」表单，填入服务器地址、用户名和访问密钥，或直接粘贴导出时给出的**连接码**（¬banbot-connect:v1:...¬）。开发端 WebUI 的来源（例如 ¬http://127.0.0.1:8000¬）需要加入 ¬config.yml¬ 的 ¬api_server.CORS_origins¬ 后重启机器人；{{if .Address}}导出时已按服务器地址自动加入对应的 http/https 来源（见文件）{{else}}导出时未填写服务器地址，CORS 来源列表为空{{end}}。

## 5. 明文 HTTP 警告

Dashboard 默认监听 ¬0.0.0.0:{{.Port}}¬，明文 HTTP。**不要把明文 HTTP 直接暴露到公网**：访问密钥会在登录请求里明文传输。

## 6. HTTPS、反向代理与验证码

- 把 Dashboard 放到 Cloudflare / Nginx / Caddy 等 HTTPS 反向代理之后，并只对代理开放端口；可将 ¬api_server.bind_ip¬ 改为 ¬127.0.0.1¬ 让端口只对本机可见。反向代理需保留 WebSocket（¬/api/ws¬）。
- 图表接口 ¬/api/kline¬、¬/api/ws¬ 与 ¬/api/kline/csv/upload¬ 默认都要求登录（JWT）；上传还要求某个账户上有 operate、trade 或 admin 角色。仅当 ¬api_server.allow_unauthenticated_chart_api: true¬ 时 ¬/api/kline¬ 与 ¬/api/ws¬ 不需要登录（上传仍需要登录和写角色）。该开关默认关闭，请保持关闭；公网部署仍应在反向代理处限制这些路径的来源。
- 登录验证码：{{if .Pow}}本包默认启用**内置工作量证明验证码**（¬api_server.pow_captcha.enable: true¬）：登录时浏览器先做一小段哈希计算，无需注册任何第三方服务；它不能证明访问者是真人，只是抬高每次猜密码的算力成本，需与登录锁定、强访问密钥和 HTTPS 一起使用。{{else if .Turnstile}}{{else}}本包未启用内置验证码（¬api_server.pow_captcha.enable¬ 默认关闭）。{{end}}Turnstile 为可选方案（与内置验证码互斥）：建议启用 Cloudflare Turnstile 验证码{{if .Turnstile}}（本包已启用：{{if .TurnstileEnv}}密钥读取环境变量 ¬BANBOT_TURNSTILE_SECRET¬{{else}}密钥在 ¬config.local.yml¬ 的 ¬api_server.turnstile.secret_key¬，请保护该文件{{end}}）{{else}}：在 ¬config.yml¬ 的 ¬api_server.turnstile¬ 下设置 ¬enable: true¬、¬site_key¬ 和 ¬secret_env: BANBOT_TURNSTILE_SECRET¬（密钥放环境变量），或重新导出时填写{{end}}。

## 7. 升级与更换密钥

- **升级策略/程序**：在开发端重新导出，停止服务，只替换 ¬{{.Exe}}¬（需要时合并新的 ¬config.yml¬），保留 ¬data/¬ 和 ¬config.local.yml¬ 后重启。升级前备份 ¬data/¬。
- **更换访问密钥**：最简单是重新导出并替换 ¬config.yml¬ 中 ¬api_server.users[0].pwd_hash¬（旧密钥随之失效）。手动方式：生成 cost≥12 的 bcrypt 哈希，设置环境变量 ¬BANBOT_DASH_PWD_HASH¬ 为该哈希，并把 ¬pwd_hash¬ 改成 ¬"${BANBOT_DASH_PWD_HASH}"¬（环境变量展开发生在 YAML 解析前，哈希中的 ¬$¬ 不会被破坏）。
- **使所有已登录会话失效**：更换 ¬api_server.jwt_secret_key¬ 后重启。
- 更换交易所密钥：先在交易所创建新密钥，更新环境变量或 ¬config.local.yml¬，重启后再删除旧密钥。
`

const packageReadmeEN = `# banbot live deployment package

Built: {{.BuiltAt}}  Version: {{.Version}}  Target: {{.OS}}/{{.Arch}}

{{if .IncludeSecrets -}}
> **WARNING: this package contains plaintext credentials.** ¬config.local.yml¬ holds the exchange API keys and database URL written at export time. Transfer it over an encrypted channel, keep it readable only by the service user (Linux: ¬chmod 600¬), never commit or share it, and rotate the keys when done.

{{end -}}
The package holds the cross-compiled binary (¬{{.Exe}}¬, built with your current strategies) and a prod live configuration generated from the workspace. The Chinese guide (README.zh-CN.md) is the complete reference; this is the short version.

1. **Prerequisites**: a reachable QuestDB/TimescaleDB (¬database.url¬), Hub/Spider as required by your ¬execution¬ settings, firewall open for **{{.Port}}/tcp** (prefer exposing only a reverse proxy), exchange IP allow-list including this server.
2. **Credentials** {{if .IncludeSecrets}}are in ¬config.local.yml¬.{{else}}are NOT in the package. ¬config.yml¬ uses environment placeholders; fill them via {{if .Windows}}¬env.bat¬ (copy ¬env.bat.example¬){{else}}¬banbot.env¬ (copy ¬banbot.env.example¬, ¬chmod 600¬){{end}} or ¬config.local.yml¬ (it overrides ¬config.yml¬).{{end}}
{{- if .EnvVars}} Variables:{{range .EnvVars}} ¬{{.Name}}¬{{end}}.{{end}}
3. **Start**: {{if .Windows}}¬start.bat¬ (foreground); elevated PowerShell ¬powershell -ExecutionPolicy Bypass -File .\install-service.ps1¬ registers a boot-time scheduled task (¬-Uninstall¬ removes it).{{else}}¬./start.sh¬ (foreground); ¬sudo ./install-service.sh --user NAME¬ installs a systemd unit (¬--uninstall¬ removes it; logs via ¬journalctl -u banbot-live -f¬).{{end}} Run once in the foreground first.
4. **Dashboard**: {{if .Address}}¬{{.Address}}/dash¬{{else}}¬http://SERVER:{{.Port}}/dash¬{{end}}, user ¬{{.Username}}¬, role ¬{{.Role}}¬ on {{range $i, $a := .Accounts}}{{if $i}}, {{end}}¬{{$a}}¬{{end}}. The password is the **access key shown once at export** (starts with ¬bbk_¬); only its bcrypt hash is stored here and it cannot be recovered. To connect from the development WebUI, use the Connect form (server address, user, key) or paste the connection code, and add the WebUI origin to ¬api_server.CORS_origins¬.
5. **HTTPS and captcha**: put the dashboard behind Cloudflare/Nginx with HTTPS. {{if .Pow}}The package enables the built-in proof-of-work login captcha (¬api_server.pow_captcha.enable: true¬): the browser solves a small hash puzzle on login, no third-party service or registration needed. It does not prove the visitor is human; it only raises the CPU cost of each password guess, so keep the login lockout, a strong access key and HTTPS.{{else if .Turnstile}}{{else}}The built-in captcha is off in this package (¬api_server.pow_captcha.enable¬).{{end}} Cloudflare Turnstile is an optional alternative (mutually exclusive with the built-in captcha; ¬api_server.turnstile¬, secret via ¬BANBOT_TURNSTILE_SECRET¬ or ¬config.local.yml¬). The chart routes ¬/api/kline¬, ¬/api/ws¬ and ¬/api/kline/csv/upload¬ require a login by default, and the upload also needs an operate, trade or admin role on some account; only ¬api_server.allow_unauthenticated_chart_api: true¬ opens the reads and the WebSocket (the upload still needs the login and a write role). The switch is off by default; keep it off and still restrict those paths at the proxy for public deployments.
6. **Upgrade**: export again, stop the service, replace only the binary, keep ¬data/¬ and ¬config.local.yml¬. **Rotate the access key**: export again, or set ¬pwd_hash: "${BANBOT_DASH_PWD_HASH}"¬ and provide a bcrypt (cost 12+) hash in that environment variable. Rotating ¬api_server.jwt_secret_key¬ logs out all sessions.
7. Verify files with ¬SHA256SUMS¬ / ¬MANIFEST.json¬.
`
