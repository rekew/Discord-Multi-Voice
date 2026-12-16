# Discord Multi-Voice dashboard — one Linux image for macOS, Windows and Linux.
# Built for linux/amd64 (Windows/Intel) and linux/arm64 (Apple Silicon) by
# .github/workflows/docker.yml and published to GitHub Container Registry.
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # All user data (tokens, .env, settings, logs, voice/Whisper models) lives in
    # the /data volume so it survives image updates.
    DATA_DIR=/data \
    HF_HOME=/data/models/huggingface \
    HOST=0.0.0.0 \
    PORT=8080

# Audio stack:
#   ffmpeg      - decode/encode audio for playback in voice
#   libopus0    - Opus codec (receiving voice for Voice AI)
#   espeak-ng   - "system voice" text-to-speech on Linux (Piper/edge-tts need nothing extra)
#   tini        - proper signal handling so `docker stop` shuts bots down cleanly
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ffmpeg libopus0 espeak-ng ca-certificates curl tini \
    && rm -rf /var/lib/apt/lists/*

# Cloudflare Tunnel binary (optional public link to the dashboard).
ARG TARGETARCH
RUN arch="${TARGETARCH:-$(dpkg --print-architecture)}" \
    && curl -fsSL -o /usr/local/bin/cloudflared \
        "https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-${arch}" \
    && chmod +x /usr/local/bin/cloudflared \
    && cloudflared --version

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
# The startup banner clears the screen; give it a terminal type.
ENV TERM=xterm

VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PORT}/" >/dev/null || exit 1

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "dashboard.py"]
