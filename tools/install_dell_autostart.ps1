﻿param(
    [string]$TriggerTime = "12:00",
    [string]$TaskName = "YHS-Trading-Desk-AutoStart",
    [switch]$Uninstall,
    [switch]$TestNow
)

$ErrorActionPreference = "Stop"

if ($Uninstall) {
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($existing) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "[YHS] Removed scheduled task '$TaskName'."
    } else {
        Write-Host "[YHS] Scheduled task '$TaskName' does not exist."
    }
    exit 0
}

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$AutoStartScript = Join-Path $RepoRoot "tools\autostart_collector.ps1"

if (-not (Test-Path $AutoStartScript)) {
    throw "Missing script: $AutoStartScript"
}

$actionArgs = "-NoProfile -ExecutionPolicy Bypass -WindowStyle Hidden -File `"$AutoStartScript`""
$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument $actionArgs -WorkingDirectory $RepoRoot

# Monday-Friday at TriggerTime (default 12:00 local CET/CEST covers 07:00 ET across both US/EU DST shifts)
$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday, Tuesday, Wednesday, Thursday, Friday -At $TriggerTime

# Interactive logon ensures both the collector console window and the dismissible status popup are visible
$currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$principal = New-ScheduledTaskPrincipal -UserId $currentUser -LogonType Interactive -RunLevel Limited

$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 5)

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $action `
    -Trigger $trigger `
    -Principal $principal `
    -Settings $settings `
    -Description "YHS Trading Desk: Weekday auto-start collector (no git pull) with dismissible status popup." `
    -Force | Out-Null

Write-Host "[YHS] Registered scheduled task '$TaskName':"
Write-Host "  Schedule : Mon-Fri at $TriggerTime (local time)"
Write-Host "  Script   : $AutoStartScript"
Write-Host "  User     : $currentUser (Interactive)"

if ($TestNow) {
    Write-Host "[YHS] Triggering task now for verification..."
    Start-ScheduledTask -TaskName $TaskName
}
