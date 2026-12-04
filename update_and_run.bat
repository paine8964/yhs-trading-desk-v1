@echo off
setlocal enabledelayedexpansion
chcp 65001 >nul

cd /d "%~dp0"

echo [YHS] Pulling latest code from Git...
git pull --ff-only
if errorlevel 1 (
    echo [YHS][WARN] git pull failed or no remote configured; continuing with local code.
)

if not exist ".venv\Scripts\python.exe" (
    echo [YHS] Creating virtual environment .venv...
    python -m venv .venv
    if errorlevel 1 (
        echo [YHS][ERROR] Failed to create .venv. Check Python installation.
        pause
        exit /b 1
    )
)

echo [YHS] Updating Python dependencies...
".venv\Scripts\python.exe" -m pip install --upgrade pip --quiet
".venv\Scripts\python.exe" -m pip install -r requirements.txt --quiet
if errorlevel 1 (
    echo [YHS][ERROR] Dependency installation failed.
    pause
    exit /b 1
)

if not exist ".env" (
    echo [YHS][ERROR] Missing .env file! Copy .env.example to .env and fill in your API keys.
    pause
    exit /b 1
)

set RETRY_DELAY=15

:LOOP
echo ============================================================
echo [YHS] Starting collector at %DATE% %TIME%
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
