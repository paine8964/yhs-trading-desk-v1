﻿param(
    [int]$StartupWaitSec = 8,
    [int]$RelayPort = 8765,
    [switch]$NoPopup
)

$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$RunOnlyBat = Join-Path $RepoRoot "run_only.bat"
$VenvPython = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$EnvFile = Join-Path $RepoRoot ".env"
$LogDir = Join-Path $RepoRoot "data_lake\logs"

function Get-CollectorProcesses {
    Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object {
        $_.Name -match '^python(\w*)\.exe$' -and $_.CommandLine -and $_.CommandLine -match 'collector\.main'
    }
}

function Get-RelayHealth {
    param([int]$Port = 8765)
    try {
        $resp = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/health" -TimeoutSec 2 -ErrorAction Stop
        return $resp
    } catch {
        return $null
    }
}

function Get-RecentLogTail {
    param([int]$Lines = 6)
    if (-not (Test-Path $LogDir)) {
        return ""
    }
    $latest = Get-ChildItem -Path $LogDir -Filter "collector_*.log" -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTime -Descending |
        Select-Object -First 1
    if (-not $latest) {
        return ""
    }
    try {
        return (Get-Content -Path $latest.FullName -Tail $Lines -Encoding UTF8 -ErrorAction SilentlyContinue) -join "`r`n"
    } catch {
        return ""
    }
}

function Show-DetachedPopup {
    param(
        [string]$Title,
        [string]$Message,
        [ValidateSet("Information", "Warning", "Error")]
        [string]$Icon = "Information"
    )
    if ($NoPopup) {
        Write-Host "[$Icon] $Title`n$Message"
        return
    }

    $titleB64 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($Title))
    $msgB64 = [Convert]::ToBase64String([System.Text.Encoding]::UTF8.GetBytes($Message))

    $popupScript = @"
Add-Type -AssemblyName System.Windows.Forms
`$t = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('$titleB64'))
`$m = [System.Text.Encoding]::UTF8.GetString([Convert]::FromBase64String('$msgB64'))
`$owner = New-Object System.Windows.Forms.Form
`$owner.TopMost = `$true
`$owner.StartPosition = 'CenterScreen'
`$owner.Opacity = 0
`$owner.ShowInTaskbar = `$false
`$owner.Show()
`$owner.Activate()
[System.Windows.Forms.MessageBox]::Show(
    `$owner,
    `$m,
    `$t,
    [System.Windows.Forms.MessageBoxButtons]::OK,
    [System.Windows.Forms.MessageBoxIcon]::$Icon
) | Out-Null
`$owner.Close()
`$owner.Dispose()
"@

    $encoded = [Convert]::ToBase64String([System.Text.Encoding]::Unicode.GetBytes($popupScript))
    Start-Process -FilePath "powershell.exe" `
        -ArgumentList "-NoProfile", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-EncodedCommand", $encoded `
        -WindowStyle Hidden
}

function Format-HealthSummary {
    param($Health)
    if ($null -eq $Health) {
        return "Relay (127.0.0.1:$RelayPort) 暂未响应（可能刚启动或已关闭 Relay）"
    }
    $flowCount = if ($Health.published_counts -and $null -ne $Health.published_counts.flow) { $Health.published_counts.flow } else { 0 }
    $tradeCount = if ($Health.published_counts -and $null -ne $Health.published_counts.stock_trades) { $Health.published_counts.stock_trades } else { 0 }
    return "Relay 正常 | 交易日: $($Health.session_date) | clients: $($Health.clients) | flow: $flowCount | trades: $tradeCount"
}

$nowStr = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
$title = "YHS 数据采集器 — 自启动检查"

try {
    # 1. Check if collector is already running (never closed / manually started)
    $existing = @(Get-CollectorProcesses)
    if ($existing.Count -gt 0) {
        $pids = ($existing | ForEach-Object { $_.ProcessId }) -join ", "
        $health = Get-RelayHealth -Port $RelayPort
        $healthLine = Format-HealthSummary -Health $health
        $msg = @(
            "状态：采集器一直在运行中（未重复启动）"
            "检查时间：$nowStr"
            "进程 PID：$pids"
            $healthLine
        ) -join "`r`n"
        Show-DetachedPopup -Title $title -Message $msg -Icon "Information"
        exit 0
    }

    # 2. Validate prerequisites before launching
    $missing = @()
    if (-not (Test-Path $RunOnlyBat)) { $missing += "run_only.bat" }
    if (-not (Test-Path $VenvPython)) { $missing += ".venv\Scripts\python.exe（请先手动运行一次 update_and_run.bat）" }
    if (-not (Test-Path $EnvFile)) { $missing += ".env（请从 .env.example 复制并填入 API Key）" }

    if ($missing.Count -gt 0) {
        $msg = @(
            "状态：自启动失败（缺少必要文件）"
            "检查时间：$nowStr"
            "缺失项："
            (($missing | ForEach-Object { "  - $_" }) -join "`r`n")
        ) -join "`r`n"
        Show-DetachedPopup -Title $title -Message $msg -Icon "Error"
        exit 1
    }

    # 3. Launch run_only.bat in a visible console window (no git pull / no pip install)
    Start-Process -FilePath "cmd.exe" `
        -ArgumentList "/c", "`"$RunOnlyBat`"" `
        -WorkingDirectory $RepoRoot

    # 4. Wait and verify startup
    $deadline = (Get-Date).AddSeconds([Math]::Max(3, $StartupWaitSec))
    $started = @()
    $health = $null
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 1
        $started = @(Get-CollectorProcesses)
        if ($started.Count -gt 0) {
            $health = Get-RelayHealth -Port $RelayPort
            if ($null -ne $health) {
                break
            }
        }
    }

    if ($started.Count -gt 0) {
        $pids = ($started | ForEach-Object { $_.ProcessId }) -join ", "
        $healthLine = Format-HealthSummary -Health $health
        $msg = @(
            "状态：已成功自动启动数据采集！（未执行自动升级）"
            "启动时间：$nowStr"
            "进程 PID：$pids"
            $healthLine
        ) -join "`r`n"
        Show-DetachedPopup -Title $title -Message $msg -Icon "Information"
        exit 0
    } else {
        $logTail = Get-RecentLogTail -Lines 8
        $msgLines = @(
            "状态：自启动失败（进程未存活）"
            "检查时间：$nowStr"
            "建议：查看控制台窗口或 data_lake\logs\ 下最新日志。"
        )
        if ($logTail) {
            $msgLines += ""
            $msgLines += "最近日志："
            $msgLines += $logTail
        }
        Show-DetachedPopup -Title $title -Message ($msgLines -join "`r`n") -Icon "Error"
        exit 1
    }
} catch {
    $errText = $_.Exception.Message
    $msg = @(
        "状态：自启动脚本执行报错"
        "检查时间：$nowStr"
        "错误信息：$errText"
    ) -join "`r`n"
    Show-DetachedPopup -Title $title -Message $msg -Icon "Error"
    exit 1
}
