<#
.SYNOPSIS
  Banbot installer for Windows (PowerShell 5.1+).
.DESCRIPTION
  irm https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.ps1 | iex
  .\install.ps1 -DryRun        # show the plan, change nothing

  Expected release assets (publish with each release):
    banbot_<tag>_windows_<amd64|arm64>.zip   containing bot.exe (or banbot.exe)
    checksums.txt                            `sha256sum` format
  No administrator rights are needed; the default directory is %LOCALAPPDATA%\Banbot\bin.
#>
param(
  [string]$Version = "",
  [string]$Dir = (Join-Path $env:LOCALAPPDATA "Banbot\bin"),
  [switch]$DryRun
)
$ErrorActionPreference = "Stop"
$Repo = if ($env:BANBOT_REPO) { $env:BANBOT_REPO } else { "banbox/banbot" }

function Fail($msg) { Write-Error "install: $msg"; exit 1 }

$arch = switch ($env:PROCESSOR_ARCHITECTURE) { "AMD64" { "amd64" } "ARM64" { "arm64" } default { Fail "unsupported CPU $env:PROCESSOR_ARCHITECTURE" } }

if (-not $Version) {
  if ($DryRun) { $Version = "<latest release tag>" }
  else {
    $Version = (Invoke-RestMethod "https://api.github.com/repos/$Repo/releases/latest").tag_name
    if (-not $Version) { Fail "cannot determine the latest release of $Repo; pass -Version" }
  }
}
$asset = "banbot_${Version}_windows_${arch}.zip"
$base = "https://github.com/$Repo/releases/download/$Version"
Write-Host "Platform:   windows/$arch"
Write-Host "Release:    $Version"
Write-Host "Download:   $base/$asset"
Write-Host "Checksums:  $base/checksums.txt"
Write-Host "Install to: $Dir\bot.exe"
if ($DryRun) { Write-Host "Dry run: nothing was downloaded or written."; return }

$tmp = Join-Path ([IO.Path]::GetTempPath()) ("banbot-" + [Guid]::NewGuid())
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
  try { Invoke-WebRequest "$base/$asset" -OutFile (Join-Path $tmp $asset) -UseBasicParsing }
  catch { Fail "download failed (a 404 means $Version has no generic binary $asset). Try an older release with -Version vX.Y.Z (see https://github.com/$Repo/releases), or build from source: go install github.com/$Repo@$Version (binary is named banbot.exe; copy it to $Dir\bot.exe)" }
  try { Invoke-WebRequest "$base/checksums.txt" -OutFile (Join-Path $tmp "checksums.txt") -UseBasicParsing }
  catch { Fail "checksums.txt is not published for $Version; refusing to install an unverified binary" }
  $line = Get-Content (Join-Path $tmp "checksums.txt") | Where-Object { $_ -match "\s\*?$([regex]::Escape($asset))$" } | Select-Object -First 1
  if (-not $line) { Fail "checksums.txt has no entry for $asset" }
  $want = ($line -split "\s+")[0].ToLower()
  $got = (Get-FileHash (Join-Path $tmp $asset) -Algorithm SHA256).Hash.ToLower()
  if ($want -ne $got) { Fail "checksum mismatch for $asset; refusing to install" }
  Write-Host "Checksum OK"
  Expand-Archive (Join-Path $tmp $asset) -DestinationPath $tmp -Force
  $bin = @("bot.exe", "banbot.exe") | ForEach-Object { Join-Path $tmp $_ } | Where-Object { Test-Path $_ } | Select-Object -First 1
  if (-not $bin) { Fail "the archive does not contain bot.exe or banbot.exe" }
  New-Item -ItemType Directory -Path $Dir -Force | Out-Null
  Copy-Item $bin (Join-Path $Dir "bot.exe") -Force
} finally { Remove-Item $tmp -Recurse -Force -ErrorAction SilentlyContinue }

Write-Host "Installed $Dir\bot.exe"
if (($env:Path -split ";") -notcontains $Dir) {
  Write-Host "Note: $Dir is not on your PATH. Add it for this session with:  `$env:Path += ';$Dir'"
}
Write-Host "Next: run   bot mcp connect <pairing-code> --client auto"
Write-Host "(the code comes from the Banbot web page: Agent settings -> Connect an Agent)"
