@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul

cd /d "%~dp0"

REM Prevent duplicate collector.main instance
powershell -NoProfile -ExecutionPolicy Bypass -Command "$p = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object { $_.CommandLine -and $_.CommandLine -match 'collector\.main' -and $_.Name -match '^python' }; if ($p) { exit 2 } else { exit 0 }"
if "%ERRORLEVEL%"=="2" (
    echo [YHS] Collector is already running. Skipping duplicate launch.
    goto END
)

if not exist ".venv\Scripts\python.exe" (
    echo [YHS][ERROR] Missing .venv\Scripts\python.exe. Run update_and_run.bat once to initialize environment.
    exit /b 1
)

if not exist ".env" (
    echo [YHS][ERROR] Missing .env file! Copy .env.example to .env and fill in your API keys.
    exit /b 1
)

set RETRY_DELAY=15

:LOOP
echo ============================================================
echo [YHS] Starting collector (run-only, no git pull) at %DATE% %TIME%
echo ============================================================
".venv\Scripts\python.exe" -m collector.main
set EXIT_CODE=%ERRORLEVEL%

if "%EXIT_CODE%"=="0" (
    echo [YHS] Collector exited cleanly ^(code 0^).
    goto END
)

echo [YHS][WARN] Collector exited with code %EXIT_CODE%. Restarting in %RETRY_DELAY% seconds...
timeout /t %RETRY_DELAY% /nobreak >nul
goto LOOP

:END
endlocal
