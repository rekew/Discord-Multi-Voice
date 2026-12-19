"""FastAPI router providing the REST API for the dashboard."""

from __future__ import annotations

import asyncio
import contextlib
import os
import platform
import re
import secrets
import shutil
import signal
import time
from collections import deque
from pathlib import Path
from typing import Any, Literal

import discord
from dotenv import set_key
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from config import DATA_DIR, ENV_FILE, config, save_start_state
from core.auth import create_token
from core import music
from core.engine import AUDIO_CACHE_DIR, bot_manager, synthesize_tts
from core.logger import app_logger, log_handler
from core.tunnel import tunnel_manager
from core.voice_ai import is_piper_voice, piper_tts, voice_ai
from core.voice_hub import receiver_hub

router: APIRouter = APIRouter(prefix="/api")


# -----------------------------------------------------------------------------
# Request models
# -----------------------------------------------------------------------------
class LoginBody(BaseModel):
    """Body for the login endpoint."""

    password: str


class StartBody(BaseModel):
    """Body to start bots in normal, auto_room or relay mode."""

    mode: Literal["normal", "auto_room", "relay"]
    channel_ids: list[str] = Field(default_factory=list)
    delay: float = 0.0
    leader_count: int = 5


class ToggleBody(BaseModel):
    """Body to toggle mic, deaf, video or stream for one or all bots."""

    bot_id: str | None = None
    mute: bool | None = None
    deaf: bool | None = None
    video: bool | None = None
    stream: bool | None = None


class RenameBody(BaseModel):
    """Body to change the nickname of one or all bots."""

    bot_id: str | None = None
    bot_ids: list[str] | None = None
    guild_id: str | None = None
    name: str


class MoveBody(BaseModel):
    """Body to move a bot to another voice channel."""

    target_channel_id: str
    bot_ids: list[str] | None = None


class ReactionBody(BaseModel):
    """Body to add a reaction to a message.

        An empty ``emoji`` defaults to automatically using the first emoji
        that appears in the target message.
    """

    channel_id: str
    message_id: str
    emoji: str = ""


class TokensBody(BaseModel):
    """Body to update the token list."""

    tokens: list[str]


class ChatSingleBody(BaseModel):
    """Body to send a message with one bot."""

    bot_id: str
    channel_id: str
    message: str


class TtsBody(BaseModel):
    """Body to read text aloud in voice."""

    text: str
    bot_id: str | None = None
    voice: str | None = None
    language: Literal["auto", "en", "ru"] = "auto"
    volume: float = 1.0


class VoiceAIConfigBody(BaseModel):
    """Body to update Voice AI config (missing fields = keep as-is)."""

    provider: Literal["groq", "gemini"] | None = None
    groq_api_key: str | None = None
    groq_model: str | None = Field(default=None, max_length=100)
    stt_model: str | None = Field(default=None, max_length=100)
    stt_engine: Literal["local", "groq"] | None = None
    local_stt_model: str | None = Field(default=None, max_length=200)
    api_key: str | None = None
    model: str | None = Field(default=None, max_length=100)
    wake_words: str | None = Field(default=None, max_length=500)
    followup_seconds: float | None = Field(default=None, ge=0.0, le=120.0)
    tts_engine: Literal["piper", "edge", "system"] | None = None
    instructions: str | None = Field(default=None, max_length=8000)
    allowed_user_ids: list[str] | None = None
    auto_reply: bool | None = None
    save_clips: bool | None = None
    tts_language: Literal["auto", "en", "ru"] | None = None
    tts_voice: str | None = Field(default=None, max_length=100)
    volume: float | None = Field(default=None, ge=0.0, le=2.0)
    silence_seconds: float | None = Field(default=None, ge=0.3, le=5.0)


class VoiceAIListenBody(BaseModel):
    """Body to toggle voice listening for one bot."""

    bot_id: str
    enabled: bool


class SoundboardPlayBody(BaseModel):
    """Body to play a soundboard sound (empty bot_id = all bots in voice)."""

    sound_id: str = Field(pattern=r"^\d{1,20}$")
    source_guild_id: str | None = Field(default=None, pattern=r"^\d{1,20}$")
    bot_id: str | None = None
    count: int = Field(default=1, ge=1, le=500)
    interval: float = Field(default=2.0, ge=0.3, le=300.0)
    name: str | None = Field(default=None, max_length=100)


class MusicSearchBody(BaseModel):
    """Search songs by name, or look up a link."""

    query: str = Field(min_length=1, max_length=500)


class MusicPlayBody(BaseModel):
    """Play or queue a song: a name, a YouTube/SoundCloud/Spotify link, or a search result URL."""

    query: str = Field(min_length=1, max_length=500)
    title: str | None = Field(default=None, max_length=300)  # known title (from a search result)
    duration: int | None = None
    bot_id: str | None = None
    volume: float = Field(default=1.0, ge=0.0, le=2.0)
    play_now: bool = True


class MusicRemoveBody(BaseModel):
    """Remove a queued song by position (0 = next up)."""

    index: int = Field(ge=0)


class AudioStopBody(BaseModel):
    """Body to stop audio playback (empty bot_id = all bots)."""

    bot_id: str | None = None


class ChatAllBody(BaseModel):
    """Body to send a message with every ready bot."""

    channel_id: str
    message: str
    delay: float = 0.0


class DirectMessageBody(BaseModel):
    """Body to send a direct message (DM) from one bot to a user."""

    bot_id: str
    user_id: str
    message: str = Field(min_length=1, max_length=2000)


class DmReplyBody(BaseModel):
    """Body to reply within an existing DM conversation."""

    message: str = Field(min_length=1, max_length=2000)


class SettingsBody(BaseModel):
    """Body to update the options config (missing fields = keep as-is)."""

    webhook_url: str | None = None
    auto_filter_tokens: bool | None = None
    auto_start_bots: bool | None = None
    enable_tunnel: bool | None = None


class PasswordBody(BaseModel):
    """Body to change the dashboard password."""

    current_password: str
    new_password: str


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _parse_int(value: str, field_name: str) -> int:
    """Convert an ID string to int, returning a 400 error if invalid."""
    try:
        return int(value)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400, detail=f"Invalid {field_name}: {value}"
        )


def _mask_token(token: str) -> str:
    """Mask a token for safe display on the dashboard."""
    return f"{token[:6]}..."


def _chmod_secret(path: Any) -> None:
    """Set 0o600 permissions on a secret file (.env) - best-effort, never raises."""
    try:
        os.chmod(path, 0o600)
    except OSError as exc:
        app_logger.warning("Could not set 0o600 permissions on %s: %s", path, exc)


# --- Login throttle: at most 5 wrong attempts in 60s per IP -> 429 ---
LOGIN_MAX_FAILED = 5
LOGIN_WINDOW_SECONDS = 60.0
_login_failures: dict[str, deque[float]] = {}


def _client_ip(request: Request) -> str:
    """Client IP for throttling; prefers a header set by Cloudflare/a local proxy."""
    for header in ("cf-connecting-ip", "x-forwarded-for"):
        value = request.headers.get(header, "")
        if value:
            return value.split(",")[0].strip()
    if request.client is not None:
        return request.client.host
    return "unknown"


def _login_retry_after(ip: str) -> int | None:
    """Seconds still to wait if the IP exceeded the failed-login limit, else None."""
    attempts = _login_failures.get(ip)
    if not attempts:
        return None
    now = time.monotonic()
    cutoff = now - LOGIN_WINDOW_SECONDS
    while attempts and attempts[0] <= cutoff:
        attempts.popleft()
    if not attempts:
        _login_failures.pop(ip, None)
        return None
    if len(attempts) >= LOGIN_MAX_FAILED:
        return max(1, int(LOGIN_WINDOW_SECONDS - (now - attempts[0])) + 1)
    return None


def _record_login_failure(ip: str) -> None:
    _login_failures.setdefault(ip, deque()).append(time.monotonic())


SNOWFLAKE_PATTERN = re.compile(r"\d{17,20}")


def _mask_webhook(url: str) -> str:
    """Mask a webhook URL, keeping only the last 4 characters for the dashboard to identify it."""
    if not url:
        return ""
    return "••••" + url[-4:]


def _settings_payload() -> dict[str, Any]:
    """Return safe options config (never exposes the webhook secret)."""
    webhook = getattr(config, "webhook_url", "") or ""
    return {
        "webhook_url_masked": _mask_webhook(webhook),
        "webhook_set": bool(webhook),
        "auto_filter_tokens": bool(getattr(config, "auto_filter_tokens", True)),
        "auto_start_bots": bool(getattr(config, "auto_start_bots", False)),
        "enable_tunnel": bool(getattr(config, "enable_tunnel", True)),
    }


_PROCESS_STARTED_AT: float = time.time()
_restart_scheduled: bool = False


def _mem_used_percent() -> float | None:
    """Percentage of RAM used from /proc/meminfo; None when not on Linux."""
    try:
        fields: dict[str, int] = {}
        with open("/proc/meminfo", encoding="utf-8") as handle:
            for line in handle:
                parts = line.split()
                if len(parts) >= 2 and parts[0] in {"MemTotal:", "MemAvailable:"}:
                    fields[parts[0]] = int(parts[1])
        total = fields.get("MemTotal:", 0)
        available = fields.get("MemAvailable:", 0)
        if total <= 0:
            return None
        return round((total - available) / total * 100, 1)
    except (OSError, ValueError):
        return None


def _system_status_payload() -> dict[str, Any]:
    """Host process/system status for the dashboard (stdlib only)."""
    try:
        load_avg: list[float] = [round(value, 2) for value in os.getloadavg()]
    except (AttributeError, OSError):
        load_avg = [0.0, 0.0, 0.0]
    try:
        disk_free_mb = shutil.disk_usage(DATA_DIR).free // (1024 * 1024)
    except OSError:
        disk_free_mb = 0
    return {
        "process_uptime_s": round(time.time() - _PROCESS_STARTED_AT, 1),
        "load_avg": load_avg,
        "cpu_count": os.cpu_count() or 0,
        "mem_used_percent": _mem_used_percent(),
        "disk_free_mb": int(disk_free_mb),
        "python_version": platform.python_version(),
    }


async def _apply_tunnel_live(enabled: bool) -> None:
    """Apply ENABLE_TUNNEL immediately: off stops the tunnel, on starts it in the background.

        Starting runs in the background because waiting for the URL can take ~25s; the
        new-link notification callback still fires when the tunnel gets a URL (wired in dashboard.py).
    """
    if not enabled:
        await tunnel_manager.stop()
        app_logger.info("Disabled the Cloudflare Tunnel per config from the dashboard.")
        return
    if tunnel_manager.is_running:
        return
    app_logger.info("Re-enabling the Cloudflare Tunnel per config from the dashboard...")
    asyncio.create_task(tunnel_manager.start(config.port))


async def _restart_process_after_response() -> None:
    """Shut down gracefully, then exit the process after the response has been sent.

        Sends SIGTERM to this process so uvicorn runs a graceful shutdown
        (lifespan stops bots + tunnel); if that hangs too long, ``os._exit`` is the
        last resort. Under systemd, ``Restart=always`` restarts it.
    """
    global _restart_scheduled
    await asyncio.sleep(0.5)
    app_logger.warning(
        "Process restart requested from the dashboard; shutting down (systemd "
        "Restart=always will restart it if running under systemd)."
    )
    try:
        await asyncio.wait_for(bot_manager.stop_all(), timeout=10)
    except Exception as exc:
        app_logger.warning("Stopping bots during restart was not clean: %s", exc)
    try:
        await asyncio.wait_for(tunnel_manager.stop(), timeout=10)
    except Exception as exc:
        app_logger.warning("Stopping the tunnel during restart was not clean: %s", exc)
    with contextlib.suppress(Exception):
        os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.sleep(5)
    app_logger.error("Process did not exit after SIGTERM; forcing exit.")
    os._exit(0)


# -----------------------------------------------------------------------------
# Endpoints
# -----------------------------------------------------------------------------
@router.post("/login", response_model=None)
async def login(body: LoginBody, request: Request) -> dict[str, Any] | JSONResponse:
    """Check the password and return a JWT for the dashboard (throttle 5 wrong/min/IP)."""
    ip = _client_ip(request)
    retry_after = _login_retry_after(ip)
    if retry_after is not None:
        app_logger.warning("Blocking login from IP %s: over 5 wrong attempts/min.", ip)
        return JSONResponse(
            status_code=429,
            content={"error": "Too many failed logins, try again in a few minutes"},
            headers={"Retry-After": str(retry_after)},
        )

    if not config.password or not secrets.compare_digest(body.password, config.password):
        _record_login_failure(ip)
        app_logger.warning("Failed login from the dashboard (IP %s).", ip)
        return JSONResponse(status_code=401, content={"error": "Wrong password"})

    _login_failures.pop(ip, None)
    token = create_token()
    expires_in = config.jwt_expire_hours * 3600
    app_logger.info("Dashboard login succeeded.")
    return {"token": token, "expires_in": expires_in}


@router.get("/status")
async def get_status() -> dict[str, Any]:
    """Overview of bot and tunnel status."""
    return {**bot_manager.get_summary(), **tunnel_manager.get_status()}


@router.post("/start")
async def start(body: StartBody) -> dict[str, Any]:
    """Start bots in normal, auto_room or relay mode (runs in the background)."""
    channel_ids = [_parse_int(cid, "channel_id") for cid in body.channel_ids]
    if not channel_ids:
        raise HTTPException(status_code=400, detail="At least one channel ID is required")

    if body.mode == "normal":
        asyncio.create_task(bot_manager.start_normal(channel_ids, body.delay))
        message = (
            f"Started normal mode with {len(channel_ids)} channel(s)"
        )
    elif body.mode == "relay":
        asyncio.create_task(bot_manager.start_relay(channel_ids, body.delay))
        message = f"Started relay mode with {len(channel_ids)} channel(s)"
    else:
        lobby_id = channel_ids[0]
        asyncio.create_task(
            bot_manager.start_auto_room(lobby_id, body.leader_count, body.delay)
        )
        message = (
            f"Started auto_room mode in lobby {lobby_id} "
            f"with {body.leader_count} leader(s)"
        )

    # Save the successful START payload so AUTO_START_BOTS can restore it after a restart.
    save_start_state(
        {
            "mode": body.mode,
            "channel_ids": channel_ids,
            "delay": body.delay,
            "leader_count": body.leader_count,
        }
    )

    app_logger.info(message)
    return {"success": True, "message": message}


@router.post("/stop")
async def stop() -> dict[str, Any]:
    """Stop all bots."""
    voice_ai.stop_all()
    receiver_hub.stop_all()
    await bot_manager.stop_all()
    return {"success": True, "message": "Stopped all bots"}


@router.post("/relay/reset")
async def relay_reset() -> dict[str, Any]:
    """Forget the tokens kicked in relay mode so they can be used again."""
    cleared = bot_manager.reset_relay_kicked()
    return {"success": True, "cleared": cleared, "message": f"Cleared {cleared} kicked token(s)"}


@router.post("/toggle")
async def toggle(body: ToggleBody) -> dict[str, Any]:
    """Toggle mic/deaf/video or stream for one bot or all bots."""
    if body.stream is not None:
        if body.bot_id is not None:
            success = await bot_manager.stream_single(body.bot_id, body.stream)
            return {"success": True, "affected": 1 if success else 0}
        affected = await bot_manager.stream_all(body.stream)
        return {"success": True, "affected": affected}

    if body.bot_id is not None:
        success = await bot_manager.toggle_single(
            body.bot_id, mute=body.mute, deaf=body.deaf, video=body.video
        )
        return {"success": True, "affected": 1 if success else 0}

    affected = await bot_manager.toggle_all(
        mute_toggle=bool(body.mute),
        cam_toggle=bool(body.video),
        deaf_toggle=bool(body.deaf),
    )
    return {"success": True, "affected": affected}


@router.post("/rename")
async def rename(body: RenameBody) -> dict[str, Any]:
    """Change the nickname of one bot or all bots."""
    guild_id = (
        _parse_int(body.guild_id.strip(), "guild_id")
        if body.guild_id and body.guild_id.strip()
        else None
    )
    if body.bot_id is not None:
        success = await bot_manager.rename_single(body.bot_id, body.name, guild_id)
        return {"success": True, "affected": 1 if success else 0}

    if body.bot_ids is not None:
        if not body.bot_ids:
            raise HTTPException(status_code=400, detail="bot_ids must not be empty")
        affected = await bot_manager.rename_all(body.name, body.bot_ids, guild_id)
        return {"success": True, "affected": affected}

    affected = await bot_manager.rename_all(body.name, guild_id=guild_id)
    return {"success": True, "affected": affected}


@router.post("/move")
async def move(body: MoveBody) -> dict[str, Any]:
    """Move a bot to the given voice channel (joins immediately and updates state)."""
    target_channel_id = _parse_int(body.target_channel_id, "target_channel_id")
    moved = await bot_manager.move_bots(target_channel_id, body.bot_ids)
    return {"success": True, "moved": moved}


@router.get("/bots/{bot_id}/voice-channels")
async def get_bot_voice_channels(bot_id: str) -> dict[str, Any]:
    """List the voice/stage channels available to a bot."""
    channels = bot_manager.get_available_voice_channels(bot_id)
    return {"channels": channels}


@router.post("/chat/single")
async def chat_single(body: ChatSingleBody) -> dict[str, Any]:
    """Send a message with one bot to the given text channel."""
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="The message must not be empty")
    channel_id = _parse_int(body.channel_id, "channel_id")
    sent = await bot_manager.chat_single(body.bot_id, channel_id, message)
    return {"success": True, "sent": 1 if sent else 0}


@router.post("/dm")
async def direct_message(body: DirectMessageBody) -> dict[str, Any]:
    """Send a DM to a user (by Discord user ID) with a chosen bot."""
    user_id = body.user_id.strip()
    if not SNOWFLAKE_PATTERN.fullmatch(user_id):
        raise HTTPException(status_code=400, detail="User ID must be 17-20 digits")
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Empty message")
    bot = bot_manager._find_bot(body.bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Bot not found")
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot is not ready")
    sent = await bot.send_dm(int(user_id), message)
    if not sent:
        raise HTTPException(status_code=400, detail=bot.error or "Sending the DM failed")
    return {"success": True}


def _ready_bot(bot_id: str) -> Any:
    bot = bot_manager._find_bot(bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Bot not found")
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot is not ready")
    return bot


@router.get("/bots/{bot_id}/dms")
async def dm_list(bot_id: str) -> dict[str, Any]:
    """List a bot's DM / group DM conversations (newest first)."""
    bot = _ready_bot(bot_id)
    return {"bot_id": bot.bot_id, "channels": bot.list_dm_channels()}


@router.get("/bots/{bot_id}/dms/{channel_id}/messages")
async def dm_messages(bot_id: str, channel_id: str, before: str | None = None, limit: int = 50) -> dict[str, Any]:
    """History of one DM conversation; ``before`` = message ID to load older messages."""
    bot = _ready_bot(bot_id)
    channel = _parse_int(channel_id, "channel_id")
    before_id = _parse_int(before, "before") if before else None
    try:
        return await bot.dm_history(channel, before_id, limit)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except discord.HTTPException as exc:
        raise HTTPException(status_code=400, detail=getattr(exc, "text", "") or str(exc)) from exc


@router.post("/bots/{bot_id}/dms/{channel_id}/send")
async def dm_reply(bot_id: str, channel_id: str, body: DmReplyBody) -> dict[str, Any]:
    """Reply within one DM conversation using that same bot."""
    bot = _ready_bot(bot_id)
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Empty message")
    try:
        sent = await bot.send_in_dm_channel(_parse_int(channel_id, "channel_id"), message)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except discord.HTTPException as exc:
        raise HTTPException(status_code=400, detail=getattr(exc, "text", "") or str(exc)) from exc
    return {"success": True, "message": sent}


@router.post("/chat/all")
async def chat_all(body: ChatAllBody) -> dict[str, Any]:
    """Send a message with every ready bot, with a delay between each bot."""
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="The message must not be empty")
    channel_id = _parse_int(body.channel_id, "channel_id")
    delay = max(0.0, body.delay)
    sent = await bot_manager.chat_all(channel_id, message, delay)
    return {"success": True, "sent": sent}


AUDIO_MAX_BYTES = 25 * 1024 * 1024
AUDIO_EXTENSIONS = {".mp3", ".wav", ".ogg", ".opus", ".m4a", ".aac", ".flac", ".webm", ".aiff"}


def _audio_result(played: int, targets: int, path: Path) -> dict[str, Any]:
    """Shared result for audio playback endpoints (deletes the file when no bot receives it)."""
    if targets == 0:
        path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    return {"success": played > 0, "played": played, "targets": targets}


@router.post("/audio/upload")
async def audio_upload(
    request: Request,
    filename: str,
    bot_id: str | None = None,
    volume: float = 1.0,
    play: bool = True,
) -> dict[str, Any]:
    """Receive an audio file (raw body) and play it with one bot or all bots in voice.

        ``play=false``: just store it and return a ``file_id`` to play later (playlist).
    """
    suffix = Path(filename).suffix.lower()
    if suffix not in AUDIO_EXTENSIONS:
        raise HTTPException(status_code=400, detail="Unsupported audio format")

    AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    target = AUDIO_CACHE_DIR / f"upload-{int(time.time() * 1000)}-{secrets.token_hex(4)}{suffix}"
    size = 0
    try:
        with target.open("wb") as handle:
            async for chunk in request.stream():
                size += len(chunk)
                if size > AUDIO_MAX_BYTES:
                    raise HTTPException(status_code=413, detail="Audio file max 25 MB")
                handle.write(chunk)
    except HTTPException:
        target.unlink(missing_ok=True)
        raise
    if size == 0:
        target.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="Empty audio file")

    if not play:
        return {"success": True, "file_id": target.name}
    played, targets = await bot_manager.play_audio(bot_id or None, target, volume)
    return _audio_result(played, targets, target)


class PlayFilesBody(BaseModel):
    """Play uploaded files in order (``file_id`` from /audio/upload?play=false)."""

    files: list[dict[str, str]] = Field(min_length=1, max_length=100)  # [{"file_id", "name"}]
    bot_id: str | None = None
    volume: float = 1.0


_UPLOAD_ID = re.compile(r"^upload-\d+-[0-9a-f]{8}\.[a-z0-9]{2,5}$")


@router.post("/audio/play-files")
async def audio_play_files(body: PlayFilesBody) -> dict[str, Any]:
    """Play several files in order; missing files (cleaned up) -> 404 with a list to re-upload."""
    items: list[tuple[Path, str, str]] = []
    missing: list[str] = []
    for entry in body.files:
        file_id = str(entry.get("file_id") or "")
        name = str(entry.get("name") or file_id)[:200]
        path = AUDIO_CACHE_DIR / file_id
        if not _UPLOAD_ID.match(file_id) or not path.is_file():
            missing.append(file_id)
            continue
        items.append((path, file_id, name))
    if missing:
        raise HTTPException(status_code=404, detail={"message": "File no longer on the server", "missing": missing})
    targets = bot_manager.start_playlist(body.bot_id or None, items, body.volume)
    if targets == 0:
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    return {"success": True, "total": len(items), "targets": targets}


@router.post("/audio/tts")
async def audio_tts(body: TtsBody) -> dict[str, Any]:
    """Read text aloud and play it into the voice channel.

        macOS/Windows use the OS voice. Linux (including Docker) only has
        espeak-ng - robotic and distorted - so it uses Piper, unless the user
        explicitly picks an espeak voice; it falls back to espeak-ng only if Piper fails.
    """
    text = body.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Empty TTS content")
    voice = (body.voice or "").strip() or None
    native_tts = bool(shutil.which("say")) or os.name == "nt"
    path: Path | None = None
    if not native_tts and (voice is None or is_piper_voice(voice)):
        try:
            path = await piper_tts(text[:1000], voice, body.language)
        except Exception as exc:
            app_logger.warning("Piper error (%s), using espeak-ng.", exc)
            voice = None
    try:
        if path is None:
            path = await synthesize_tts(text, voice, body.language)
    except (RuntimeError, asyncio.TimeoutError) as exc:
        detail = str(exc) or "TTS failed"
        app_logger.error("TTS failed: %s", detail)
        raise HTTPException(status_code=400, detail=detail) from exc
    played, targets = await bot_manager.play_audio(body.bot_id or None, path, body.volume)
    return _audio_result(played, targets, path)


STT_MAX_BYTES = 16000 * 2 * 120 + 1024  # 2 minutes of 16 kHz mono 16-bit WAV


@router.post("/audio/stt")
async def audio_stt(request: Request, language: str = "auto") -> dict[str, Any]:
    """Turn speech recorded from the browser mic (16 kHz mono WAV) into text.

        Uses the same Whisper as Voice AI (local first, then Groq if a key is set).
    """
    import dataclasses

    from core.voice_ai import AIError, transcribe

    wav = await request.body()
    if len(wav) < 44 or wav[:4] != b"RIFF":
        raise HTTPException(status_code=400, detail="A WAV file is required")
    if len(wav) > STT_MAX_BYTES:
        raise HTTPException(status_code=400, detail="The recording is too long (max 2 minutes)")
    cfg = voice_ai.config
    if language in ("en", "ru"):
        cfg = dataclasses.replace(cfg, tts_language=language)  # language hint for Whisper
    elif language == "auto":
        cfg = dataclasses.replace(cfg, tts_language="auto")
    try:
        text, engine = await transcribe(cfg, wav)
    except AIError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        app_logger.warning("Speech recognition failed: %s", exc)
        raise HTTPException(status_code=400, detail=f"Speech recognition failed: {exc}") from exc
    return {"text": text, "engine": engine}


@router.get("/soundboard")
async def soundboard_list(bot_id: str | None = None) -> dict[str, Any]:
    """Default soundboard sounds + the server's (fetched through a bot in voice)."""
    try:
        data = await bot_manager.soundboard_sounds(bot_id or None)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Could not fetch the soundboard: {exc}") from exc
    if data is None:
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    return data


@router.post("/soundboard/play")
async def soundboard_play(body: SoundboardPlayBody) -> dict[str, Any]:
    """Play one soundboard sound with one bot or all bots in voice.

        ``count`` > 1: loop ``count`` times in the background, ``interval`` seconds apart (see /soundboard/status).
    """
    if body.count > 1:
        targets = bot_manager.start_soundboard_loop(
            body.bot_id or None, body.sound_id, body.source_guild_id or None,
            body.count, body.interval, body.name,
        )
        if targets == 0:
            raise HTTPException(status_code=400, detail="No bot is currently in voice")
        return {"success": True, "started": True, "targets": targets, "progress": bot_manager.soundboard_progress}
    played, targets = await bot_manager.play_soundboard(
        body.bot_id or None, body.sound_id, body.source_guild_id or None
    )
    if targets == 0:
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    errors = sorted({
        bot.error for bot in bot_manager._audio_targets(body.bot_id or None)
        if bot.error and bot.error.startswith("Soundboard")
    })
    return {"success": played > 0, "played": played, "targets": targets, "errors": errors[:3]}


@router.get("/soundboard/status")
async def soundboard_status() -> dict[str, Any]:
    """Progress of the current soundboard loop."""
    return bot_manager.soundboard_progress


@router.post("/soundboard/stop")
async def soundboard_stop() -> dict[str, Any]:
    """Stop the soundboard loop."""
    stopped = bot_manager.stop_soundboard_loop()
    return {"success": True, "stopped": stopped, "progress": bot_manager.soundboard_progress}


@router.post("/music/search")
async def music_search(body: MusicSearchBody) -> dict[str, Any]:
    """Search YouTube by name (or resolve a link) - no API key needed."""
    try:
        results = await music.search(body.query)
    except music.MusicError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"success": True, "results": results}


@router.post("/music/play")
async def music_play(body: MusicPlayBody) -> dict[str, Any]:
    """Play a song now, or add it to the queue; the download happens in the background."""
    if not bot_manager._audio_targets(body.bot_id or None):
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    query = body.query.strip()
    if body.title and query.startswith(("http://", "https://")) and "spotify.com" not in query:
        track: dict[str, Any] = {"title": body.title, "url": query, "duration": body.duration}
    else:
        try:
            track = await music.resolve(query)
        except music.MusicError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    targets = bot_manager.queue_music(
        body.bot_id or None, track, body.volume, play_now=body.play_now
    )
    if targets == 0:
        raise HTTPException(status_code=400, detail="No bot is currently in voice")
    app_logger.info(
        "Music: %s %s", "playing" if body.play_now else "queued", track.get("title")
    )
    return {"success": True, "track": track, "targets": targets, "queued": len(bot_manager.music_queue)}


@router.post("/music/skip")
async def music_skip() -> dict[str, Any]:
    """Skip to the next song in the queue."""
    return {"success": bot_manager.skip_music()}


@router.post("/music/remove")
async def music_remove(body: MusicRemoveBody) -> dict[str, Any]:
    """Remove a song from the queue."""
    return {"success": bot_manager.remove_music(body.index)}


@router.post("/audio/stop")
async def audio_stop(body: AudioStopBody) -> dict[str, Any]:
    """Stop the audio playing on one bot or all bots."""
    stopped = bot_manager.stop_audio(body.bot_id or None)
    return {"success": True, "stopped": stopped}


@router.get("/voice-ai")
async def voice_ai_status() -> dict[str, Any]:
    """Voice AI config (API key masked), the listening bots and recent conversations."""
    return voice_ai.status()


@router.put("/voice-ai")
async def voice_ai_update(body: VoiceAIConfigBody) -> dict[str, Any]:
    """Save the Voice AI config."""
    changes = body.model_dump(exclude_none=True)
    if "allowed_user_ids" in changes:
        ids = [s.strip() for s in changes["allowed_user_ids"] if s.strip()]
        for uid in ids:
            if not SNOWFLAKE_PATTERN.fullmatch(uid):
                raise HTTPException(status_code=400, detail=f"Invalid user ID: {uid}")
        changes["allowed_user_ids"] = ids
    for secret in ("api_key", "groq_api_key"):
        if secret in changes:
            changes[secret] = changes[secret].strip()
    voice_ai.update_config(changes)
    app_logger.info("Updated the Voice AI config: %s", ", ".join(sorted(changes)))
    return voice_ai.status()


@router.post("/voice-ai/listen")
async def voice_ai_listen(body: VoiceAIListenBody) -> dict[str, Any]:
    """Toggle voice listening (and AI answering) for one bot."""
    bot = bot_manager._find_bot(body.bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Bot not found")
    if not body.enabled:
        voice_ai.stop(bot)
        return voice_ai.status()
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot is not ready")
    try:
        await voice_ai.start(bot)
    except Exception as exc:
        reason = str(exc) or type(exc).__name__
        app_logger.error("Could not start listening for %s: %s", bot.user, reason)
        raise HTTPException(status_code=400, detail=reason) from exc
    return voice_ai.status()


@router.post("/voice-ai/clear")
async def voice_ai_clear() -> dict[str, Any]:
    """Clear the Voice AI conversation history."""
    voice_ai.clear_history()
    return voice_ai.status()


@router.post("/reaction")
async def reaction(body: ReactionBody) -> dict[str, Any]:
    """Have every bot add a reaction to the given message.

        An empty ``emoji`` means automatically use the first emoji in the target
        message: if no bot can fetch it -> ``fetch_failed``; if the message has
        no emoji -> ``no_emoji``.
    """
    channel_id = _parse_int(body.channel_id, "channel_id")
    message_id = _parse_int(body.message_id, "message_id")

    provided_emoji = body.emoji or ""
    if not provided_emoji.strip():
        detect = getattr(bot_manager, "detect_first_emoji", None)
        if not callable(detect):
            return {
                "success": False,
                "reacted": 0,
                "emoji": None,
                "error": "fetch_failed",
            }
        try:
            detected_emoji, detect_error = await detect(channel_id, message_id)
        except Exception as exc:
            app_logger.warning(
                "Auto-detecting the emoji for message %s failed: %s",
                message_id,
                exc,
            )
            return {
                "success": False,
                "reacted": 0,
                "emoji": None,
                "error": "fetch_failed",
            }
        if detect_error == "fetch_failed" or (
            detect_error is None and detected_emoji is None
        ):
            # detect_error None + no emoji = the message contains no emoji.
            error = "fetch_failed" if detect_error == "fetch_failed" else "no_emoji"
            return {
                "success": False,
                "reacted": 0,
                "emoji": None,
                "error": error,
            }
        if detect_error is not None or not detected_emoji:
            return {
                "success": False,
                "reacted": 0,
                "emoji": None,
                "error": detect_error or "no_emoji",
            }
        emoji = detected_emoji
    else:
        emoji = provided_emoji

    reacted = await bot_manager.spam_reaction(channel_id, message_id, emoji)
    return {"success": True, "reacted": reacted, "emoji": emoji}


def _dead_tokens_masked() -> list[str]:
    """Masked list of the tokens in ``dead_tokens.txt`` next to the token file.

        Invalid tokens are already filtered out of ``tokens.txt`` so they no longer
        appear in items; the UI gets the invalid group from here (server-first sync for
        new browsers). Missing file = empty list.
    """
    tokens_path = Path(bot_manager.tokens_file)
    if not tokens_path.is_absolute():
        tokens_path = DATA_DIR / tokens_path
    dead_path = tokens_path.with_name("dead_tokens.txt")
    try:
        lines = dead_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    return [_mask_token(line.strip()) for line in lines if line.strip()]


@router.get("/tokens")
async def get_tokens() -> dict[str, Any]:
    """Return the token list with masked copies, health status and the filtered dead group."""
    tokens = list(bot_manager.tokens)
    health = list(getattr(bot_manager, "token_health", []) or [])
    known = {"valid", "invalid", "locked", "unknown", "unchecked"}

    def _status(index: int) -> str:
        if index < len(health):
            status = str(health[index].get("status", "unchecked"))
            return status if status in known else "unchecked"
        return "unchecked"

    return {
        "count": len(tokens),
        "tokens": [
            {
                "index": index,
                "masked": _mask_token(token),
                "full": token,
                "status": _status(index),
            }
            for index, token in enumerate(tokens)
        ],
        "dead_tokens": _dead_tokens_masked(),
    }


@router.put("/tokens", response_model=None)
async def update_tokens(body: TokensBody) -> dict[str, Any] | JSONResponse:
    """Save the new token list to file (blocked while bots are running/filtering)."""
    if bot_manager.bots or bot_manager.active_mode != "idle":
        return JSONResponse(
            status_code=400,
            content={"error": "Bots are running; stop them before updating tokens"},
        )
    if bot_manager.is_filtering:
        return JSONResponse(
            status_code=400,
            content={"error": "Filtering tokens, please wait for it to finish"},
        )
    bot_manager.save_tokens(body.tokens)
    return {"success": True, "count": len(bot_manager.tokens)}


@router.post("/tokens/filter", response_model=None)
async def filter_tokens() -> dict[str, Any] | JSONResponse:
    """Check all tokens, removing invalid ones (401) from the token file."""
    if bot_manager.bots or bot_manager.active_mode != "idle":
        return JSONResponse(
            status_code=400,
            content={"error": "Bots are running; stop them before filtering tokens"},
        )
    if bot_manager.is_filtering:
        return JSONResponse(
            status_code=400,
            content={"error": "Filtering tokens, please wait for it to finish"},
        )
    return await bot_manager.filter_tokens()


@router.get("/settings")
async def get_settings() -> dict[str, Any]:
    """Return the options config; the webhook is always masked."""
    return _settings_payload()


@router.put("/settings", response_model=None)
async def update_settings(body: SettingsBody) -> dict[str, Any] | JSONResponse:
    """Save the options config to ``.env`` and apply it immediately in memory.

        A ``webhook_url`` starting with "•" means a masked value sent back
        up from the UI and is kept as-is; an empty string means clear the webhook.
    """
    updates: dict[str, str] = {}

    if body.webhook_url is not None and not body.webhook_url.startswith("•"):
        updates["WEBHOOK_URL"] = body.webhook_url.strip()

    if body.auto_filter_tokens is not None:
        updates["AUTO_FILTER_TOKENS"] = (
            "true" if body.auto_filter_tokens else "false"
        )
    if body.auto_start_bots is not None:
        updates["AUTO_START_BOTS"] = "true" if body.auto_start_bots else "false"
    if body.enable_tunnel is not None:
        updates["ENABLE_TUNNEL"] = "true" if body.enable_tunnel else "false"

    tunnel_was_enabled = bool(getattr(config, "enable_tunnel", True))

    if updates:
        ENV_FILE.touch(exist_ok=True)
        for key, value in updates.items():
            set_key(str(ENV_FILE), key, value)
        _chmod_secret(ENV_FILE)
        config.reload()
        # Sync down to the engine immediately (the engine doesn't import config)
        bot_manager.auto_filter_tokens = bool(config.auto_filter_tokens)
        app_logger.info(
            "Updated the config from the dashboard: %s", ", ".join(sorted(updates))
        )

    tunnel_now_enabled = bool(getattr(config, "enable_tunnel", True))
    if tunnel_now_enabled != tunnel_was_enabled:
        await _apply_tunnel_live(tunnel_now_enabled)

    return _settings_payload()


@router.post("/settings/password", response_model=None)
async def update_password(body: PasswordBody) -> dict[str, Any] | JSONResponse:
    """Change the dashboard password: verify the current one, then save to ``.env``."""
    if not config.password or not secrets.compare_digest(
        body.current_password, config.password
    ):
        app_logger.warning("Password change failed: the current password is wrong.")
        return JSONResponse(
            status_code=401, content={"error": "The current password is wrong"}
        )
    if len(body.new_password) < 8:
        return JSONResponse(
            status_code=400,
            content={"error": "The new password must be at least 8 characters"},
        )

    ENV_FILE.touch(exist_ok=True)
    set_key(str(ENV_FILE), "DASHBOARD_PASSWORD", body.new_password)
    _chmod_secret(ENV_FILE)
    config.reload()
    app_logger.info("Changed the dashboard password from the dashboard.")
    return {"success": True}


@router.post("/tunnel/restart")
async def restart_tunnel() -> dict[str, Any]:
    """Stop and restart the Cloudflare Tunnel; the notify callback fires on the new URL."""
    app_logger.info("Restarting the Cloudflare Tunnel as requested from the dashboard...")
    await tunnel_manager.stop()
    public_url = await tunnel_manager.start(config.port)
    return {"success": public_url is not None, "public_url": public_url}


@router.post("/system/restart", response_model=None)
async def restart_system() -> dict[str, Any]:
    """Schedule a process shutdown after the response is sent (systemd restarts it)."""
    global _restart_scheduled
    if not _restart_scheduled:
        _restart_scheduled = True
        asyncio.create_task(_restart_process_after_response())
    app_logger.warning("Scheduled a process restart from the dashboard.")
    return {
        "success": True,
        "message": (
            "The process will shut down right after this response is sent; "
            "systemd (Restart=always) will restart it if running under systemd."
        ),
    }


@router.get("/system/status")
async def get_system_status() -> dict[str, Any]:
    """Host process and resource status for the dashboard."""
    return _system_status_payload()


@router.get("/logs")
async def get_logs() -> dict[str, Any]:
    """Return the recently buffered logs."""
    return {"logs": log_handler.get_recent_logs()}


@router.delete("/logs")
async def delete_logs() -> dict[str, Any]:
    """Clear all buffered logs."""
    log_handler.clear_logs()
    return {"success": True}
