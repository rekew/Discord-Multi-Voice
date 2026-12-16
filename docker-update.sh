#!/usr/bin/env bash
# Start or update Discord Multi-Voice in Docker (macOS / Linux).
# Pulls the newest image, restarts the container, keeps everything in ./data.
set -euo pipefail
cd "$(dirname "$0")"

if ! docker info >/dev/null 2>&1; then
  echo "[!] Docker is not running. Start Docker Desktop and try again."
  exit 1
fi

[ -f .env.docker ] || cp .env.docker.example .env.docker
mkdir -p data

echo "[*] Downloading the latest version..."
if ! docker compose pull dashboard; then
  echo "[!] Could not download the image. If the repository is private, log in once:"
  echo "    docker login ghcr.io -u <your GitHub username>   (password = GitHub token with read:packages)"
  exit 1
fi

echo "[*] Starting..."
docker compose up -d --remove-orphans dashboard
docker image prune -f >/dev/null 2>&1 || true

port="$(grep -E '^DASHBOARD_PORT=' .env.docker 2>/dev/null | cut -d= -f2)"
echo "[v] Running: http://localhost:${port:-8080}"
echo "    Logs: docker compose logs -f dashboard"
