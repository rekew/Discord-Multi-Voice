@echo off
REM Start or update Discord Multi-Voice in Docker (Windows).
REM Pulls the newest image, restarts the container, keeps everything in .\data.
title Discord Multi-Voice (Docker)
cd /d "%~dp0"

docker info >nul 2>&1
if errorlevel 1 (
  echo [!] Docker is not running. Start Docker Desktop and try again.
  pause
  exit /b 1
)

if not exist ".env.docker" copy ".env.docker.example" ".env.docker" >nul
if not exist "data" mkdir "data"

echo [*] Downloading the latest version...
docker compose pull dashboard
if errorlevel 1 (
  echo [!] Could not download the image. If the repository is private, log in once:
  echo     docker login ghcr.io -u YOUR_GITHUB_USERNAME
  echo     password = GitHub token with read:packages
  pause
  exit /b 1
)

echo [*] Starting...
docker compose up -d --remove-orphans dashboard
docker image prune -f >nul 2>&1

set "PORT=8080"
for /f "tokens=2 delims==" %%p in ('findstr /b "DASHBOARD_PORT=" ".env.docker" 2^>nul') do set "PORT=%%p"
echo [v] Running: http://localhost:%PORT%
echo     Logs: docker compose logs -f dashboard
pause
