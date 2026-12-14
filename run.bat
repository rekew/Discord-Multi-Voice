@echo off
title Multi-Token-Voice Safe Launcher
REM Always run from the folder this script lives in (Run as administrator starts in System32).
cd /d "%~dp0"
cls

echo ====================================================
echo         MULTI-TOKEN VOICE LAUNCHER (Windows)
echo ====================================================

REM 1. Check Python
python --version >nul 2>&1
if errorlevel 1 goto :no_python

REM 2. Create venv on first run
if exist ".venv\Scripts\python.exe" goto :venv_ready

echo [INFO] Dang tao moi truong ao .venv ...
python -m venv .venv
if errorlevel 1 goto :venv_failed

echo [INFO] Dang cai dat thu vien - lan dau, vui long doi...
".venv\Scripts\python.exe" -m pip install --upgrade pip
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 goto :pip_failed
goto :run

:venv_ready
echo [INFO] Phat hien moi truong ao san co.

:run
REM 3. Run Dashboard
echo [INFO] Dang khoi dong Bot...
echo ----------------------------------------------------
".venv\Scripts\python.exe" dashboard.py
echo ----------------------------------------------------
echo [INFO] Bot da dung. Xem log tai logs\dashboard.log
pause
exit /b

:no_python
echo [ERROR] Python chua duoc cai dat! Vui long cai Python 3.10+ tu python.org va tich chon "Add python.exe to PATH".
pause
exit /b 1

:venv_failed
echo [ERROR] Khong the tao venv.
pause
exit /b 1

:pip_failed
echo [ERROR] Cai dat thu vien that bai. Xoa thu muc .venv roi chay lai run.bat.
pause
exit /b 1
