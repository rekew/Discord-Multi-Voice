"""FastAPI router cung cấp REST API cho dashboard."""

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
    """Body cho endpoint đăng nhập."""

    password: str


class StartBody(BaseModel):
    """Body khởi động bot ở chế độ normal hoặc auto_room."""

    mode: Literal["normal", "auto_room"]
    channel_ids: list[str] = Field(default_factory=list)
    delay: float = 0.0
    leader_count: int = 5


class ToggleBody(BaseModel):
    """Body bật/tắt mic, deaf, video hoặc stream cho một hoặc toàn bộ bot."""

    bot_id: str | None = None
    mute: bool | None = None
    deaf: bool | None = None
    video: bool | None = None
    stream: bool | None = None


class RenameBody(BaseModel):
    """Body đổi nickname cho một hoặc toàn bộ bot."""

    bot_id: str | None = None
    bot_ids: list[str] | None = None
    guild_id: str | None = None
    name: str


class MoveBody(BaseModel):
    """Body di chuyển bot tới voice channel khác."""

    target_channel_id: str
    bot_ids: list[str] | None = None


class ReactionBody(BaseModel):
    """Body thả reaction vào một tin nhắn.

    ``emoji`` rỗng/trống mặc định nghĩa là tự động dùng emoji đầu tiên
    xuất hiện trong tin nhắn đích.
    """

    channel_id: str
    message_id: str
    emoji: str = ""


class TokensBody(BaseModel):
    """Body cập nhật danh sách token."""

    tokens: list[str]


class ChatSingleBody(BaseModel):
    """Body gửi tin nhắn bằng một bot."""

    bot_id: str
    channel_id: str
    message: str


class TtsBody(BaseModel):
    """Body đọc văn bản thành giọng nói trong voice."""

    text: str
    bot_id: str | None = None
    voice: str | None = None
    language: Literal["auto", "en", "vi", "ru"] = "auto"
    volume: float = 1.0


class VoiceAIConfigBody(BaseModel):
    """Body cập nhật cấu hình Voice AI (trường thiếu = giữ nguyên)."""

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
    tts_language: Literal["auto", "en", "vi", "ru"] | None = None
    tts_voice: str | None = Field(default=None, max_length=100)
    volume: float | None = Field(default=None, ge=0.0, le=2.0)
    silence_seconds: float | None = Field(default=None, ge=0.3, le=5.0)


class VoiceAIListenBody(BaseModel):
    """Body bật/tắt nghe voice cho một bot."""

    bot_id: str
    enabled: bool


class SoundboardPlayBody(BaseModel):
    """Body phát soundboard (bot_id trống = mọi bot trong voice)."""

    sound_id: str = Field(pattern=r"^\d{1,20}$")
    source_guild_id: str | None = Field(default=None, pattern=r"^\d{1,20}$")
    bot_id: str | None = None
    count: int = Field(default=1, ge=1, le=500)
    interval: float = Field(default=2.0, ge=0.3, le=300.0)
    name: str | None = Field(default=None, max_length=100)


class AudioStopBody(BaseModel):
    """Body dừng phát âm thanh (bot_id trống = toàn bộ bot)."""

    bot_id: str | None = None


class ChatAllBody(BaseModel):
    """Body gửi tin nhắn bằng toàn bộ bot ready."""

    channel_id: str
    message: str
    delay: float = 0.0


class DirectMessageBody(BaseModel):
    """Body gửi tin nhắn riêng (DM) từ một bot tới một user."""

    bot_id: str
    user_id: str
    message: str = Field(min_length=1, max_length=2000)


class DmReplyBody(BaseModel):
    """Body trả lời trong một hội thoại DM có sẵn."""

    message: str = Field(min_length=1, max_length=2000)


class SettingsBody(BaseModel):
    """Body cập nhật cấu hình tùy chọn (trường thiếu = giữ nguyên)."""

    webhook_url: str | None = None
    auto_filter_tokens: bool | None = None
    auto_start_bots: bool | None = None
    enable_tunnel: bool | None = None


class PasswordBody(BaseModel):
    """Body đổi mật khẩu dashboard."""

    current_password: str
    new_password: str


# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _parse_int(value: str, field_name: str) -> int:
    """Đổi chuỗi ID sang int, trả lỗi 400 nếu không hợp lệ."""
    try:
        return int(value)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400, detail=f"{field_name} không hợp lệ: {value}"
        )


def _mask_token(token: str) -> str:
    """Che token để hiển thị an toàn trên dashboard."""
    return f"{token[:6]}..."


def _chmod_secret(path: Any) -> None:
    """Đặt quyền 0o600 cho file secret (.env) — best-effort, không raise."""
    try:
        os.chmod(path, 0o600)
    except OSError as exc:
        app_logger.warning("Không đặt được quyền 0o600 cho %s: %s", path, exc)


# --- Login throttle: tối đa 5 lần sai trong 60s theo IP -> 429 ---
LOGIN_MAX_FAILED = 5
LOGIN_WINDOW_SECONDS = 60.0
_login_failures: dict[str, deque[float]] = {}


def _client_ip(request: Request) -> str:
    """IP client cho throttle; ưu tiên header do Cloudflare/local proxy đặt."""
    for header in ("cf-connecting-ip", "x-forwarded-for"):
        value = request.headers.get(header, "")
        if value:
            return value.split(",")[0].strip()
    if request.client is not None:
        return request.client.host
    return "unknown"


def _login_retry_after(ip: str) -> int | None:
    """Giây còn phải chờ nếu IP đã vượt giới hạn sai đăng nhập, else None."""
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
    """Che webhook URL, chỉ giữ 4 ký tự cuối để dashboard nhận diện."""
    if not url:
        return ""
    return "••••" + url[-4:]


def _settings_payload() -> dict[str, Any]:
    """Trả cấu hình tùy chọn an toàn (không bao giờ lộ webhook secret)."""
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
    """Tỷ lệ RAM đã dùng (%) từ /proc/meminfo; không có trên Linux = None."""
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
    """Trạng thái tiến trình/hệ thống host cho dashboard (chỉ stdlib)."""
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
    """Áp dụng ENABLE_TUNNEL ngay: tắt thì dừng tunnel, bật thì start nền.

    Start chạy nền vì chờ URL có thể mất tới ~25s; callback thông báo
    link mới vẫn bắn khi tunnel lấy được URL (wiring ở dashboard.py).
    """
    if not enabled:
        await tunnel_manager.stop()
        app_logger.info("Đã tắt Cloudflare Tunnel theo cấu hình từ dashboard.")
        return
    if tunnel_manager.is_running:
        return
    app_logger.info("Đang bật lại Cloudflare Tunnel theo cấu hình từ dashboard...")
    asyncio.create_task(tunnel_manager.start(config.port))


async def _restart_process_after_response() -> None:
    """Shutdown êm rồi thoát tiến trình sau khi response đã được gửi.

    Gửi SIGTERM cho chính tiến trình để uvicorn chạy graceful shutdown
    (lifespan dừng bot + tunnel); nếu treo quá lâu thì ``os._exit`` làm
    chốt chặn cuối. Dưới systemd, ``Restart=always`` sẽ khởi động lại.
    """
    global _restart_scheduled
    await asyncio.sleep(0.5)
    app_logger.warning(
        "Restart tiến trình được yêu cầu từ dashboard; đang tắt (systemd "
        "Restart=always sẽ khởi động lại nếu chạy bằng systemd)."
    )
    try:
        await asyncio.wait_for(bot_manager.stop_all(), timeout=10)
    except Exception as exc:
        app_logger.warning("Dừng bot khi restart chưa sạch: %s", exc)
    try:
        await asyncio.wait_for(tunnel_manager.stop(), timeout=10)
    except Exception as exc:
        app_logger.warning("Dừng tunnel khi restart chưa sạch: %s", exc)
    with contextlib.suppress(Exception):
        os.kill(os.getpid(), signal.SIGTERM)
    await asyncio.sleep(5)
    app_logger.error("Tiến trình chưa thoát sau SIGTERM; ép thoát.")
    os._exit(0)


# -----------------------------------------------------------------------------
# Endpoints
# -----------------------------------------------------------------------------
@router.post("/login", response_model=None)
async def login(body: LoginBody, request: Request) -> dict[str, Any] | JSONResponse:
    """Kiểm tra mật khẩu và trả JWT cho dashboard (throttle 5 lần sai/phút/IP)."""
    ip = _client_ip(request)
    retry_after = _login_retry_after(ip)
    if retry_after is not None:
        app_logger.warning("Chặn đăng nhập IP %s: vượt quá 5 lần sai/phút.", ip)
        return JSONResponse(
            status_code=429,
            content={"error": "Quá nhiều lần đăng nhập thất bại, thử lại sau ít phút"},
            headers={"Retry-After": str(retry_after)},
        )

    if not config.password or not secrets.compare_digest(body.password, config.password):
        _record_login_failure(ip)
        app_logger.warning("Đăng nhập thất bại từ dashboard (IP %s).", ip)
        return JSONResponse(status_code=401, content={"error": "Sai mật khẩu"})

    _login_failures.pop(ip, None)
    token = create_token()
    expires_in = config.jwt_expire_hours * 3600
    app_logger.info("Dashboard đăng nhập thành công.")
    return {"token": token, "expires_in": expires_in}


@router.get("/status")
async def get_status() -> dict[str, Any]:
    """Tổng quan trạng thái bot và tunnel."""
    return {**bot_manager.get_summary(), **tunnel_manager.get_status()}


@router.post("/start")
async def start(body: StartBody) -> dict[str, Any]:
    """Khởi động bot ở chế độ normal hoặc auto_room (chạy nền)."""
    channel_ids = [_parse_int(cid, "channel_id") for cid in body.channel_ids]
    if not channel_ids:
        raise HTTPException(status_code=400, detail="Cần ít nhất một channel ID")

    if body.mode == "normal":
        asyncio.create_task(bot_manager.start_normal(channel_ids, body.delay))
        message = (
            f"Đã bắt đầu chế độ normal với {len(channel_ids)} channel"
        )
    else:
        lobby_id = channel_ids[0]
        asyncio.create_task(
            bot_manager.start_auto_room(lobby_id, body.leader_count, body.delay)
        )
        message = (
            f"Đã bắt đầu chế độ auto_room tại lobby {lobby_id} "
            f"với {body.leader_count} leader"
        )

    # Lưu payload START thành công để AUTO_START_BOTS khôi phục sau restart.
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
    """Dừng toàn bộ bot."""
    voice_ai.stop_all()
    receiver_hub.stop_all()
    await bot_manager.stop_all()
    return {"success": True, "message": "Đã dừng tất cả bots"}


@router.post("/toggle")
async def toggle(body: ToggleBody) -> dict[str, Any]:
    """Toggle mic/deaf/video hoặc stream cho một bot hoặc toàn bộ bot."""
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
    """Đổi nickname cho một bot hoặc toàn bộ bot."""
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
            raise HTTPException(status_code=400, detail="bot_ids không được để trống")
        affected = await bot_manager.rename_all(body.name, body.bot_ids, guild_id)
        return {"success": True, "affected": affected}

    affected = await bot_manager.rename_all(body.name, guild_id=guild_id)
    return {"success": True, "affected": affected}


@router.post("/move")
async def move(body: MoveBody) -> dict[str, Any]:
    """Di chuyển bot tới voice channel chỉ định (join ngay và cập nhật state)."""
    target_channel_id = _parse_int(body.target_channel_id, "target_channel_id")
    moved = await bot_manager.move_bots(target_channel_id, body.bot_ids)
    return {"success": True, "moved": moved}


@router.get("/bots/{bot_id}/voice-channels")
async def get_bot_voice_channels(bot_id: str) -> dict[str, Any]:
    """Liệt kê voice/stage channel khả dụng cho một bot."""
    channels = bot_manager.get_available_voice_channels(bot_id)
    return {"channels": channels}


@router.post("/chat/single")
async def chat_single(body: ChatSingleBody) -> dict[str, Any]:
    """Gửi tin nhắn bằng một bot tới text channel chỉ định."""
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Tin nhắn không được để trống")
    channel_id = _parse_int(body.channel_id, "channel_id")
    sent = await bot_manager.chat_single(body.bot_id, channel_id, message)
    return {"success": True, "sent": 1 if sent else 0}


@router.post("/dm")
async def direct_message(body: DirectMessageBody) -> dict[str, Any]:
    """Gửi DM tới một user (theo Discord user ID) bằng một bot được chọn."""
    user_id = body.user_id.strip()
    if not SNOWFLAKE_PATTERN.fullmatch(user_id):
        raise HTTPException(status_code=400, detail="User ID phải gồm 17–20 chữ số")
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Tin nhắn trống")
    bot = bot_manager._find_bot(body.bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy bot")
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot chưa ready")
    sent = await bot.send_dm(int(user_id), message)
    if not sent:
        raise HTTPException(status_code=400, detail=bot.error or "Gửi DM thất bại")
    return {"success": True}


def _ready_bot(bot_id: str) -> Any:
    bot = bot_manager._find_bot(bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy bot")
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot chưa ready")
    return bot


@router.get("/bots/{bot_id}/dms")
async def dm_list(bot_id: str) -> dict[str, Any]:
    """Danh sách hội thoại DM / group DM của một bot (mới nhất trước)."""
    bot = _ready_bot(bot_id)
    return {"bot_id": bot.bot_id, "channels": bot.list_dm_channels()}


@router.get("/bots/{bot_id}/dms/{channel_id}/messages")
async def dm_messages(bot_id: str, channel_id: str, before: str | None = None, limit: int = 50) -> dict[str, Any]:
    """Lịch sử một hội thoại DM; ``before`` = ID tin nhắn để tải tin cũ hơn."""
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
    """Trả lời trong một hội thoại DM bằng chính bot đó."""
    bot = _ready_bot(bot_id)
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Tin nhắn trống")
    try:
        sent = await bot.send_in_dm_channel(_parse_int(channel_id, "channel_id"), message)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except discord.HTTPException as exc:
        raise HTTPException(status_code=400, detail=getattr(exc, "text", "") or str(exc)) from exc
    return {"success": True, "message": sent}


@router.post("/chat/all")
async def chat_all(body: ChatAllBody) -> dict[str, Any]:
    """Gửi tin nhắn bằng toàn bộ bot ready với delay giữa mỗi bot."""
    message = body.message.strip()
    if not message:
        raise HTTPException(status_code=400, detail="Tin nhắn không được để trống")
    channel_id = _parse_int(body.channel_id, "channel_id")
    delay = max(0.0, body.delay)
    sent = await bot_manager.chat_all(channel_id, message, delay)
    return {"success": True, "sent": sent}


AUDIO_MAX_BYTES = 25 * 1024 * 1024
AUDIO_EXTENSIONS = {".mp3", ".wav", ".ogg", ".opus", ".m4a", ".aac", ".flac", ".webm", ".aiff"}


def _audio_result(played: int, targets: int, path: Path) -> dict[str, Any]:
    """Kết quả chung cho endpoint phát âm thanh (xoá file khi không có bot nhận)."""
    if targets == 0:
        path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="Không có bot nào đang ở trong voice")
    return {"success": played > 0, "played": played, "targets": targets}


@router.post("/audio/upload")
async def audio_upload(
    request: Request,
    filename: str,
    bot_id: str | None = None,
    volume: float = 1.0,
    play: bool = True,
) -> dict[str, Any]:
    """Nhận file audio (raw body) rồi phát bằng một bot hoặc toàn bộ bot trong voice.

    ``play=false``: chỉ lưu lại và trả ``file_id`` để phát sau (danh sách phát).
    """
    suffix = Path(filename).suffix.lower()
    if suffix not in AUDIO_EXTENSIONS:
        raise HTTPException(status_code=400, detail="Định dạng audio không hỗ trợ")

    AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    target = AUDIO_CACHE_DIR / f"upload-{int(time.time() * 1000)}-{secrets.token_hex(4)}{suffix}"
    size = 0
    try:
        with target.open("wb") as handle:
            async for chunk in request.stream():
                size += len(chunk)
                if size > AUDIO_MAX_BYTES:
                    raise HTTPException(status_code=413, detail="File audio tối đa 25 MB")
                handle.write(chunk)
    except HTTPException:
        target.unlink(missing_ok=True)
        raise
    if size == 0:
        target.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail="File audio trống")

    if not play:
        return {"success": True, "file_id": target.name}
    played, targets = await bot_manager.play_audio(bot_id or None, target, volume)
    return _audio_result(played, targets, target)


class PlayFilesBody(BaseModel):
    """Phát lần lượt các file đã tải lên (``file_id`` từ /audio/upload?play=false)."""

    files: list[dict[str, str]] = Field(min_length=1, max_length=100)  # [{"file_id", "name"}]
    bot_id: str | None = None
    volume: float = 1.0


_UPLOAD_ID = re.compile(r"^upload-\d+-[0-9a-f]{8}\.[a-z0-9]{2,5}$")


@router.post("/audio/play-files")
async def audio_play_files(body: PlayFilesBody) -> dict[str, Any]:
    """Phát nhiều file lần lượt; thiếu file (đã bị dọn) → 404 kèm danh sách để tải lại."""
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
        raise HTTPException(status_code=404, detail={"message": "File không còn trên server", "missing": missing})
    targets = bot_manager.start_playlist(body.bot_id or None, items, body.volume)
    if targets == 0:
        raise HTTPException(status_code=400, detail="Không có bot nào đang ở trong voice")
    return {"success": True, "total": len(items), "targets": targets}


@router.post("/audio/tts")
async def audio_tts(body: TtsBody) -> dict[str, Any]:
    """Đọc văn bản thành giọng nói và phát vào voice channel.

    macOS/Windows dùng giọng hệ điều hành. Linux (gồm Docker) chỉ có
    espeak-ng — giọng máy, nghe méo — nên dùng Piper, trừ khi người dùng
    chọn rõ một giọng espeak; Piper lỗi thì mới quay về espeak-ng.
    """
    text = body.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Nội dung TTS trống")
    voice = (body.voice or "").strip() or None
    native_tts = bool(shutil.which("say")) or os.name == "nt"
    path: Path | None = None
    if not native_tts and (voice is None or is_piper_voice(voice)):
        try:
            path = await piper_tts(text[:1000], voice, body.language)
        except Exception as exc:
            app_logger.warning("Piper lỗi (%s), dùng espeak-ng.", exc)
            voice = None
    try:
        if path is None:
            path = await synthesize_tts(text, voice, body.language)
    except (RuntimeError, asyncio.TimeoutError) as exc:
        detail = str(exc) or "TTS thất bại"
        app_logger.error("TTS thất bại: %s", detail)
        raise HTTPException(status_code=400, detail=detail) from exc
    played, targets = await bot_manager.play_audio(body.bot_id or None, path, body.volume)
    return _audio_result(played, targets, path)


STT_MAX_BYTES = 16000 * 2 * 120 + 1024  # 2 minutes of 16 kHz mono 16-bit WAV


@router.post("/audio/stt")
async def audio_stt(request: Request, language: str = "auto") -> dict[str, Any]:
    """Chuyển giọng nói ghi từ micro trình duyệt (WAV 16 kHz mono) thành văn bản.

    Dùng cùng Whisper với Voice AI (local trước, lỗi thì Groq nếu có key).
    """
    import dataclasses

    from core.voice_ai import AIError, transcribe

    wav = await request.body()
    if len(wav) < 44 or wav[:4] != b"RIFF":
        raise HTTPException(status_code=400, detail="Cần file WAV")
    if len(wav) > STT_MAX_BYTES:
        raise HTTPException(status_code=400, detail="Đoạn ghi âm quá dài (tối đa 2 phút)")
    cfg = voice_ai.config
    if language in ("en", "vi", "ru"):
        cfg = dataclasses.replace(cfg, tts_language=language)  # gợi ý ngôn ngữ cho Whisper
    elif language == "auto":
        cfg = dataclasses.replace(cfg, tts_language="auto")
    try:
        text, engine = await transcribe(cfg, wav)
    except AIError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        app_logger.warning("Nhận dạng giọng nói thất bại: %s", exc)
        raise HTTPException(status_code=400, detail=f"Nhận dạng giọng nói thất bại: {exc}") from exc
    return {"text": text, "engine": engine}


@router.get("/soundboard")
async def soundboard_list(bot_id: str | None = None) -> dict[str, Any]:
    """Âm thanh soundboard mặc định + của server (lấy qua một bot trong voice)."""
    try:
        data = await bot_manager.soundboard_sounds(bot_id or None)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Không lấy được soundboard: {exc}") from exc
    if data is None:
        raise HTTPException(status_code=400, detail="Không có bot nào đang ở trong voice")
    return data


@router.post("/soundboard/play")
async def soundboard_play(body: SoundboardPlayBody) -> dict[str, Any]:
    """Phát một âm thanh soundboard bằng một bot hoặc mọi bot trong voice.

    ``count`` > 1: lặp nền ``count`` lần, cách ``interval`` giây (xem /soundboard/status).
    """
    if body.count > 1:
        targets = bot_manager.start_soundboard_loop(
            body.bot_id or None, body.sound_id, body.source_guild_id or None,
            body.count, body.interval, body.name,
        )
        if targets == 0:
            raise HTTPException(status_code=400, detail="Không có bot nào đang ở trong voice")
        return {"success": True, "started": True, "targets": targets, "progress": bot_manager.soundboard_progress}
    played, targets = await bot_manager.play_soundboard(
        body.bot_id or None, body.sound_id, body.source_guild_id or None
    )
    if targets == 0:
        raise HTTPException(status_code=400, detail="Không có bot nào đang ở trong voice")
    errors = sorted({
        bot.error for bot in bot_manager._audio_targets(body.bot_id or None)
        if bot.error and bot.error.startswith("Soundboard")
    })
    return {"success": played > 0, "played": played, "targets": targets, "errors": errors[:3]}


@router.get("/soundboard/status")
async def soundboard_status() -> dict[str, Any]:
    """Tiến độ vòng lặp soundboard hiện tại."""
    return bot_manager.soundboard_progress


@router.post("/soundboard/stop")
async def soundboard_stop() -> dict[str, Any]:
    """Dừng vòng lặp soundboard."""
    stopped = bot_manager.stop_soundboard_loop()
    return {"success": True, "stopped": stopped, "progress": bot_manager.soundboard_progress}


@router.post("/audio/stop")
async def audio_stop(body: AudioStopBody) -> dict[str, Any]:
    """Dừng âm thanh đang phát trên một bot hoặc toàn bộ bot."""
    stopped = bot_manager.stop_audio(body.bot_id or None)
    return {"success": True, "stopped": stopped}


@router.get("/voice-ai")
async def voice_ai_status() -> dict[str, Any]:
    """Cấu hình Voice AI (API key đã che), bot đang nghe và hội thoại gần đây."""
    return voice_ai.status()


@router.put("/voice-ai")
async def voice_ai_update(body: VoiceAIConfigBody) -> dict[str, Any]:
    """Lưu cấu hình Voice AI."""
    changes = body.model_dump(exclude_none=True)
    if "allowed_user_ids" in changes:
        ids = [s.strip() for s in changes["allowed_user_ids"] if s.strip()]
        for uid in ids:
            if not SNOWFLAKE_PATTERN.fullmatch(uid):
                raise HTTPException(status_code=400, detail=f"User ID không hợp lệ: {uid}")
        changes["allowed_user_ids"] = ids
    for secret in ("api_key", "groq_api_key"):
        if secret in changes:
            changes[secret] = changes[secret].strip()
    voice_ai.update_config(changes)
    app_logger.info("Đã cập nhật cấu hình Voice AI: %s", ", ".join(sorted(changes)))
    return voice_ai.status()


@router.post("/voice-ai/listen")
async def voice_ai_listen(body: VoiceAIListenBody) -> dict[str, Any]:
    """Bật/tắt nghe voice (và trả lời bằng AI) cho một bot."""
    bot = bot_manager._find_bot(body.bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy bot")
    if not body.enabled:
        voice_ai.stop(bot)
        return voice_ai.status()
    if not bot.is_ready():
        raise HTTPException(status_code=400, detail="Bot chưa ready")
    try:
        await voice_ai.start(bot)
    except Exception as exc:
        reason = str(exc) or type(exc).__name__
        app_logger.error("Không bật nghe được cho %s: %s", bot.user, reason)
        raise HTTPException(status_code=400, detail=reason) from exc
    return voice_ai.status()


@router.post("/voice-ai/clear")
async def voice_ai_clear() -> dict[str, Any]:
    """Xoá lịch sử hội thoại Voice AI."""
    voice_ai.clear_history()
    return voice_ai.status()


@router.post("/reaction")
async def reaction(body: ReactionBody) -> dict[str, Any]:
    """Cho toàn bộ bot thả reaction vào tin nhắn chỉ định.

    ``emoji`` trống nghĩa là tự động dùng emoji đầu tiên trong tin nhắn
    đích: không fetch được qua bot nào -> ``fetch_failed``; tin nhắn
    không có emoji -> ``no_emoji``.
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
                "Tự động phát hiện emoji cho tin nhắn %s thất bại: %s",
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
            # detect_error None + không có emoji = tin nhắn không chứa emoji.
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
    """Danh sách masked của các token trong ``dead_tokens.txt`` cạnh file token.

    Token invalid đã bị lọc khỏi ``tokens.txt`` nên không còn xuất hiện
    trong items; UI lấy nhóm invalid từ đây (server-first sync cho
    browser mới). Thiếu file = danh sách rỗng.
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
    """Trả danh sách token kèm bản đã che, trạng thái health và nhóm dead đã lọc."""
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
    """Lưu danh sách token mới vào file (chặn khi bot đang chạy/đang lọc)."""
    if bot_manager.bots or bot_manager.active_mode != "idle":
        return JSONResponse(
            status_code=400,
            content={"error": "Đang có bot chạy; dừng bot trước khi cập nhật token"},
        )
    if bot_manager.is_filtering:
        return JSONResponse(
            status_code=400,
            content={"error": "Đang lọc token, vui lòng chờ đợt lọc kết thúc"},
        )
    bot_manager.save_tokens(body.tokens)
    return {"success": True, "count": len(bot_manager.tokens)}


@router.post("/tokens/filter", response_model=None)
async def filter_tokens() -> dict[str, Any] | JSONResponse:
    """Kiểm tra toàn bộ token, loại token invalid (401) khỏi file token."""
    if bot_manager.bots or bot_manager.active_mode != "idle":
        return JSONResponse(
            status_code=400,
            content={"error": "Đang có bot chạy; dừng bot trước khi lọc token"},
        )
    if bot_manager.is_filtering:
        return JSONResponse(
            status_code=400,
            content={"error": "Đang lọc token, vui lòng chờ đợt lọc kết thúc"},
        )
    return await bot_manager.filter_tokens()


@router.get("/settings")
async def get_settings() -> dict[str, Any]:
    """Trả cấu hình tùy chọn; webhook luôn ở dạng đã che."""
    return _settings_payload()


@router.put("/settings", response_model=None)
async def update_settings(body: SettingsBody) -> dict[str, Any] | JSONResponse:
    """Lưu cấu hình tùy chọn vào ``.env`` và áp dụng ngay trong bộ nhớ.

    ``webhook_url`` bắt đầu bằng ký tự "•" nghĩa là giá trị masked gửi
    ngược lên từ UI và được giữ nguyên; chuỗi rỗng nghĩa là xóa webhook.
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
        # Đồng bộ xuống engine ngay (engine không import config)
        bot_manager.auto_filter_tokens = bool(config.auto_filter_tokens)
        app_logger.info(
            "Đã cập nhật cấu hình từ dashboard: %s", ", ".join(sorted(updates))
        )

    tunnel_now_enabled = bool(getattr(config, "enable_tunnel", True))
    if tunnel_now_enabled != tunnel_was_enabled:
        await _apply_tunnel_live(tunnel_now_enabled)

    return _settings_payload()


@router.post("/settings/password", response_model=None)
async def update_password(body: PasswordBody) -> dict[str, Any] | JSONResponse:
    """Đổi mật khẩu dashboard: xác thực mật khẩu hiện tại rồi lưu vào ``.env``."""
    if not config.password or not secrets.compare_digest(
        body.current_password, config.password
    ):
        app_logger.warning("Đổi mật khẩu thất bại: mật khẩu hiện tại không đúng.")
        return JSONResponse(
            status_code=401, content={"error": "Mật khẩu hiện tại không đúng"}
        )
    if len(body.new_password) < 8:
        return JSONResponse(
            status_code=400,
            content={"error": "Mật khẩu mới phải có ít nhất 8 ký tự"},
        )

    ENV_FILE.touch(exist_ok=True)
    set_key(str(ENV_FILE), "DASHBOARD_PASSWORD", body.new_password)
    _chmod_secret(ENV_FILE)
    config.reload()
    app_logger.info("Đã đổi mật khẩu dashboard từ dashboard.")
    return {"success": True}


@router.post("/tunnel/restart")
async def restart_tunnel() -> dict[str, Any]:
    """Dừng rồi khởi động lại Cloudflare Tunnel; callback notify tự bắn theo URL mới."""
    app_logger.info("Restart Cloudflare Tunnel theo yêu cầu từ dashboard...")
    await tunnel_manager.stop()
    public_url = await tunnel_manager.start(config.port)
    return {"success": public_url is not None, "public_url": public_url}


@router.post("/system/restart", response_model=None)
async def restart_system() -> dict[str, Any]:
    """Lên lịch tắt tiến trình sau khi response được gửi (systemd tự start lại)."""
    global _restart_scheduled
    if not _restart_scheduled:
        _restart_scheduled = True
        asyncio.create_task(_restart_process_after_response())
    app_logger.warning("Đã lên lịch restart tiến trình từ dashboard.")
    return {
        "success": True,
        "message": (
            "Tiến trình sẽ tắt ngay sau khi phản hồi này được gửi; "
            "systemd (Restart=always) sẽ tự khởi động lại nếu chạy bằng systemd."
        ),
    }


@router.get("/system/status")
async def get_system_status() -> dict[str, Any]:
    """Trạng thái tiến trình và tài nguyên host cho dashboard."""
    return _system_status_payload()


@router.get("/logs")
async def get_logs() -> dict[str, Any]:
    """Trả các log gần đây đang được buffer."""
    return {"logs": log_handler.get_recent_logs()}


@router.delete("/logs")
async def delete_logs() -> dict[str, Any]:
    """Xoá toàn bộ log đang buffer."""
    log_handler.clear_logs()
    return {"success": True}
