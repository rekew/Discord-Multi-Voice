"""Bot management for the dashboard: the Bot and BotManager classes.

This module is a refactor of ``self-bot.py`` for the web
dashboard. All I/O uses ``app_logger`` from ``core.logger``.

Note: ``self-bot.py`` is kept as-is; this module replaces the terminal
control layer (control_loop) with an API for the dashboard.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import math
import os
import random
import re
import shutil
import time
from pathlib import Path
from typing import Any, Callable

import aiohttp
import discord

from core.logger import app_logger
from core.video_recv import patch_voice_gateway

# Every voice connection negotiates video so cameras / streams can be watched.
patch_voice_gateway()

BotState = dict[str, Any]
StateListener = Callable[[BotState], Any]

# Project root (the folder containing core/) so relative paths stay stable
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
# User data (tokens, audio cache...): DATA_DIR if set (Docker), else the project.
_DATA_DIR = Path(os.getenv("DATA_DIR") or _PROJECT_ROOT)

TOKEN_CHECK_URL = "https://discord.com/api/v9/users/@me"
TOKEN_CHECK_CONCURRENCY = 10
TOKEN_CHECK_TIMEOUT_SECONDS = 10.0
# Login phase timeout (HTTP static_login).
LOGIN_TIMEOUT_SECONDS = 30.0
# Timeout waiting for a bot to become ready after login+connect; past that we drop
# the bot (mark it errored) so one hung token can't hold the fleet forever. Once
# ready, the connect loop runs long-term as before.
READY_TIMEOUT_SECONDS = 120.0
# Time to wait for a leader to be moved to a new room in auto-room.
AUTO_ROOM_LEADER_TIMEOUT_SECONDS = 180.0
# Tokens kicked in relay mode (kept next to the token file, survives restarts).
RELAY_KICKED_FILE = "kicked_tokens.txt"
# First gateway connection attempts per bot before giving up (see _connect_with_retry).
GATEWAY_CONNECT_ATTEMPTS = 3
# Soft open-file limit to request at startup. Each bot holds several descriptors
# (gateway + voice sockets, curl handles, ffmpeg pipes, audio files), and macOS
# defaults to 256, which a few dozen bots exhaust -> "Too many open files" and
# curl "(27) Out of memory".
OPEN_FILE_LIMIT_TARGET = 10240


def raise_open_file_limit(target: int = OPEN_FILE_LIMIT_TARGET) -> None:
    """Raise this process's soft RLIMIT_NOFILE toward ``target`` (no-op on Windows)."""
    try:
        import resource
    except ImportError:
        return
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        wanted = target if hard == resource.RLIM_INFINITY else min(target, hard)
        if soft != resource.RLIM_INFINITY and soft < wanted:
            resource.setrlimit(resource.RLIMIT_NOFILE, (wanted, hard))
            app_logger.info("Raised open-file limit from %d to %d", soft, wanted)
    except (ValueError, OSError) as exc:
        app_logger.warning("Could not raise the open-file limit: %s", exc)



# Audio playback: ffmpeg decodes the file -> Opus; uploads/TTS are stored here temporarily.


def _resolve_ffmpeg() -> str:
    """FFMPEG_PATH > ffmpeg on PATH > the ffmpeg bundled with imageio-ffmpeg."""
    configured = os.getenv("FFMPEG_PATH")
    if configured:
        return configured
    if shutil.which("ffmpeg"):
        return "ffmpeg"
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return "ffmpeg"


FFMPEG_EXECUTABLE = _resolve_ffmpeg()
AUDIO_CACHE_DIR = _DATA_DIR / "audio_cache"
TTS_MAX_CHARS = 1000


# Supported TTS languages: code -> (macOS ``say`` locale, espeak-ng voice).
TTS_LANGUAGES: dict[str, tuple[str, str]] = {
    "en": ("en_US", "en-us"),
    "ru": ("ru_RU", "ru"),
}
# Preferred macOS voices per locale (if installed).
_PREFERRED_SAY_VOICES: dict[str, tuple[str, ...]] = {
    "en_US": ("Samantha", "Alex"),
    "ru_RU": ("Milena", "Yuri", "Katya"),
}
# Windows: use the built-in SAPI (System.Speech) via PowerShell. Parameters are
# passed through environment variables so user text needs no escaping/quoting.
_WINDOWS_CULTURES: dict[str, str] = {"en": "en-US", "ru": "ru-RU"}
_WINDOWS_TTS_SCRIPT = r"""
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Speech
$s = New-Object System.Speech.Synthesis.SpeechSynthesizer
$voices = @($s.GetInstalledVoices() | Where-Object { $_.Enabled } | ForEach-Object { $_.VoiceInfo })
if ($env:TTS_VOICE) {
    $s.SelectVoice($env:TTS_VOICE)
} elseif ($env:TTS_CULTURE) {
    $match = $voices | Where-Object { $_.Culture.Name -eq $env:TTS_CULTURE } | Select-Object -First 1
    if (-not $match) {
        $lang = $env:TTS_CULTURE.Split('-')[0]
        $match = $voices | Where-Object { $_.Culture.TwoLetterISOLanguageName -eq $lang } | Select-Object -First 1
    }
    if (-not $match) {
        $names = ($voices | ForEach-Object { $_.Name + ' (' + $_.Culture.Name + ')' }) -join ', '
        [Console]::Error.WriteLine("Windows has no $($env:TTS_CULTURE) voice installed. Installed: $names. Add one in Settings > Time & Language > Speech.")
        exit 3
    }
    $s.SelectVoice($match.Name)
}
$text = [IO.File]::ReadAllText($env:TTS_TEXT_FILE, [Text.Encoding]::UTF8)
$s.SetOutputToWaveFile($env:TTS_OUT)
$s.Speak($text)
$s.Dispose()
"""


def _find_espeak() -> str | None:
    """espeak-ng on PATH, or the default install location of the Windows build (.msi)."""
    found = shutil.which("espeak-ng") or shutil.which("espeak")
    if found or os.name != "nt":
        return found
    for base in (os.getenv("ProgramFiles"), os.getenv("ProgramFiles(x86)")):
        if base:
            candidate = Path(base) / "eSpeak NG" / "espeak-ng.exe"
            if candidate.is_file():
                return str(candidate)
    return None


_CYRILLIC_RE = re.compile(r"[\u0400-\u04FF]")
_say_voices_cache: dict[str, list[str]] | None = None


def detect_tts_language(text: str) -> str | None:
    """Guess the language from the characters: Cyrillic -> ru, otherwise None (English)."""
    if _CYRILLIC_RE.search(text):
        return "ru"
    return None


async def _say_voices_by_locale(say: str) -> dict[str, list[str]]:
    """Installed ``say`` voices grouped by locale (cached after the first call)."""
    global _say_voices_cache
    if _say_voices_cache is not None:
        return _say_voices_cache
    voices: dict[str, list[str]] = {}
    try:
        proc = await asyncio.create_subprocess_exec(
            say, "-v", "?",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=15)
        for line in stdout.decode("utf-8", "replace").splitlines():
            match = re.match(r"^(.+?)\s+([a-z]{2,3}_[A-Z0-9]{2,3})\s+#", line)
            if match:
                voices.setdefault(match.group(2), []).append(match.group(1).strip())
    except Exception as exc:
        app_logger.warning("Could not read the say voice list: %s", exc)
    _say_voices_cache = voices
    return voices


async def _pick_say_voice(say: str, locale: str) -> str:
    """Pick a ``say`` voice for the locale; raises if none is installed."""
    installed = (await _say_voices_by_locale(say)).get(locale, [])
    for name in _PREFERRED_SAY_VOICES.get(locale, ()):
        if name in installed:
            return name
    if installed:
        return installed[0]
    raise RuntimeError(
        f"macOS has no {locale} voice installed: System Settings > Accessibility > "
        "Spoken Content → System Voice → Manage Voices"
    )


async def synthesize_tts(
    text: str, voice: str | None = None, language: str | None = None
) -> Path:
    """Create a speech file from ``text`` using the OS TTS.

    macOS uses ``say``; Linux uses ``espeak-ng``/``espeak``. ``language``
    is ``en``/``ru`` or ``auto``/None (guessed from the characters);
    ``voice`` (if given) overrides the language-based voice. Raises
    RuntimeError when no engine is available or file creation fails.
    """
    text = text.strip()
    if not text:
        raise RuntimeError("Empty TTS content")
    if len(text) > TTS_MAX_CHARS:
        raise RuntimeError(f"TTS content max {TTS_MAX_CHARS} characters")
    voice = (voice or "").strip() or None
    if voice is not None and not re.fullmatch(r"[\w .()+-]{1,64}", voice):
        raise RuntimeError("Invalid voice name")
    language = (language or "auto").strip().lower()
    if language == "auto":
        language = detect_tts_language(text) or ""
    elif language not in TTS_LANGUAGES:
        raise RuntimeError("Unsupported TTS language")

    AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    stem = f"tts-{int(time.time() * 1000)}-{random.randint(0, 9999):04d}"
    text_file = AUDIO_CACHE_DIR / f"{stem}.txt"
    text_file.write_text(text, encoding="utf-8")

    say = shutil.which("say")
    powershell = (
        shutil.which("powershell") or shutil.which("pwsh") if os.name == "nt" else None
    )
    espeak = _find_espeak()
    env: dict[str, str] | None = None
    try:
        if powershell:
            out = AUDIO_CACHE_DIR / f"{stem}.wav"
            cmd = [
                powershell, "-NoProfile", "-NonInteractive",
                "-ExecutionPolicy", "Bypass", "-Command", _WINDOWS_TTS_SCRIPT,
            ]
            env = {
                **os.environ,
                "TTS_TEXT_FILE": str(text_file),
                "TTS_OUT": str(out),
                "TTS_VOICE": voice or "",
                "TTS_CULTURE": _WINDOWS_CULTURES.get(language, "") if not voice else "",
            }
            voice = None  # passed via env, don't add "-v" to the command
        elif say:
            out = AUDIO_CACHE_DIR / f"{stem}.aiff"
            cmd = [say, "-o", str(out), "-f", str(text_file)]
            if not voice and language:
                voice = await _pick_say_voice(say, TTS_LANGUAGES[language][0])
        elif espeak:
            out = AUDIO_CACHE_DIR / f"{stem}.wav"
            cmd = [espeak, "-w", str(out), "-f", str(text_file)]
            if not voice and language:
                voice = TTS_LANGUAGES[language][1]
        else:
            raise RuntimeError(
                "No TTS available: install espeak-ng (Linux), or use macOS/Windows"
            )
    except RuntimeError:
        text_file.unlink(missing_ok=True)
        raise
    if voice:
        cmd[1:1] = ["-v", voice]

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)
    finally:
        text_file.unlink(missing_ok=True)
    if proc.returncode != 0 or not out.exists():
        detail = stderr.decode("utf-8", "replace").strip() if stderr else ""
        raise RuntimeError(f"TTS failed: {detail or proc.returncode}")
    return out


def cleanup_audio_cache(max_age_seconds: float = 6 * 3600) -> None:
    """Delete temporary audio files older than ``max_age_seconds`` (best-effort)."""
    if not AUDIO_CACHE_DIR.is_dir():
        return
    cutoff = time.time() - max_age_seconds
    for item in AUDIO_CACHE_DIR.iterdir():
        with contextlib.suppress(OSError):
            if item.is_file() and item.stat().st_mtime < cutoff:
                item.unlink()


def _unchecked_health_entry() -> dict[str, Any]:
    """Health status of a token that has never been checked."""
    return {"status": "unchecked", "last_checked_at": None}


def _resolve_tokens_path(filepath: str) -> Path:
    """Make the token file path absolute, anchored to the project folder."""
    path = Path(filepath)
    if path.is_absolute():
        return path
    return _DATA_DIR / path


# -----------------------------------------------------------------------------
# Emoji extraction (pure, stdlib only): the first emoji in a message's content
# -----------------------------------------------------------------------------
_CUSTOM_EMOJI_RE = re.compile(r"<a?:([A-Za-z0-9_]{2,32}):(\d+)>")

# Codepoint ranges treated as emoji base (pragmatic, stdlib-only instead of \p{Emoji}).
_EMOJI_BASE_RANGES: tuple[tuple[int, int], ...] = (
    (0x1F000, 0x1FAFF),  # pictographs, emoticons, transport, flags (RI), skin tones...
    (0x2600, 0x27BF),  # misc symbols + dingbats (☀-➿)
    (0x2300, 0x23FF),  # misc technical (⌚ ⏰ ⏩...)
    (0x2194, 0x2199),  # ↔ ↕ ↖ ↗ ↘ ↙
    (0x21A9, 0x21AA),  # ↩ ↪
    (0x25AA, 0x25AB),  # ▪ ▫
    (0x25FB, 0x25FE),  # ◻ ◼ ◽ ◾
    (0x2934, 0x2935),  # ⤴ ⤵
    (0x2B05, 0x2B07),  # ⬅ ⬆ ⬇
    (0x2B1B, 0x2B1C),  # ⬛ ⬜
)
_EMOJI_BASE_SINGLES: frozenset[int] = frozenset(
    {
        0x00A9,  # ©
        0x00AE,  # ®
        0x203C,  # ‼
        0x2049,  # ⁉
        0x2122,  # ™
        0x2139,  # ℹ
        0x24C2,  # Ⓜ
        0x25B6,  # ▶
        0x25C0,  # ◀
        0x2B50,  # ⭐
        0x2B55,  # ⭕
        0x3030,  # 〰
        0x303D,  # 〽
        0x3297,  # ㊗
        0x3299,  # ㊙
    }
)
_RI_FIRST, _RI_LAST = 0x1F1E6, 0x1F1FF
_SKIN_TONE_FIRST, _SKIN_TONE_LAST = 0x1F3FB, 0x1F3FF
_VS16 = 0xFE0F
_ZWJ = 0x200D
_KEYCAP = 0x20E3
_TAG_FIRST, _TAG_LAST = 0xE0020, 0xE007F
_KEYCAP_BASES = frozenset("#*0123456789")


def _is_emoji_base_codepoint(cp: int) -> bool:
    """True if the codepoint is an emoji base per the pragmatic ranges above."""
    if cp in _EMOJI_BASE_SINGLES:
        return True
    return any(lo <= cp <= hi for lo, hi in _EMOJI_BASE_RANGES)


def _keycap_end(content: str, start: int, limit: int) -> int | None:
    """End index of the keycap sequence at ``start`` (#/* /0-9 [FE0F] 20E3), or None."""
    if start >= limit or content[start] not in _KEYCAP_BASES:
        return None
    j = start + 1
    if j < limit and ord(content[j]) == _VS16:
        j += 1
    if j < limit and ord(content[j]) == _KEYCAP:
        return j + 1
    return None


def _is_emoji_unit_start(content: str, index: int, limit: int) -> bool:
    """True if position ``index`` starts an emoji unit (base / RI / keycap)."""
    if index >= limit:
        return False
    cp = ord(content[index])
    if _is_emoji_base_codepoint(cp) or _RI_FIRST <= cp <= _RI_LAST:
        return True
    return _keycap_end(content, index, limit) is not None


def _consume_emoji_unit(content: str, start: int, limit: int) -> int:
    """Consume one emoji unit at ``start``; return the end index (start if not an emoji)."""
    cp = ord(content[start])

    # National flags: two consecutive regional indicators = one emoji.
    if _RI_FIRST <= cp <= _RI_LAST:
        end = start + 1
        if end < limit and _RI_FIRST <= ord(content[end]) <= _RI_LAST:
            end += 1
        return end

    # Keycap: #/* /0-9 [FE0F] 20E3
    keycap_end = _keycap_end(content, start, limit)
    if keycap_end is not None:
        return keycap_end

    if not _is_emoji_base_codepoint(cp):
        return start

    end = start + 1

    # Subdivision flags (🏴 + tag chars ... + E007F), e.g. England/Scotland/Wales.
    if cp == 0x1F3F4:
        j = end
        while j < limit and _TAG_FIRST <= ord(content[j]) <= _TAG_LAST:
            j += 1
            if ord(content[j - 1]) == _TAG_LAST:
                break
        end = j

    # Modifiers right after the base: VS16 FE0F and skin tone, in any order
    # (e.g. ☝️🏽 = 261D FE0F 1F3FD).
    while end < limit:
        next_cp = ord(content[end])
        if next_cp == _VS16 or _SKIN_TONE_FIRST <= next_cp <= _SKIN_TONE_LAST:
            end += 1
        else:
            break
    return end


def _consume_unicode_emoji(content: str, start: int, limit: int) -> int:
    """Consume the unicode emoji at ``start`` including modifiers and a ZWJ sequence (200D)."""
    end = _consume_emoji_unit(content, start, limit)
    if end == start:  # pragma: no cover - caller already checked unit start
        return end
    while end < limit and ord(content[end]) == _ZWJ:
        next_start = end + 1
        if not _is_emoji_unit_start(content, next_start, limit):
            break
        next_end = _consume_emoji_unit(content, next_start, limit)
        if next_end <= next_start:  # pragma: no cover - checked above
            break
        end = next_end
    return end


def _find_first_unicode_emoji(content: str, limit: int) -> str | None:
    """Find the first unicode emoji in ``content[:limit]``; return the string or None."""
    index = 0
    while index < limit:
        if _is_emoji_unit_start(content, index, limit):
            end = _consume_unicode_emoji(content, index, limit)
            if end > index:
                return content[index:end]
        index += 1
    return None


def extract_first_emoji(content: str) -> str | None:
    """Return the first emoji in ``content`` in text order, or None.

    Prioritized by position (custom and unicode compete by index):
    custom emoji ``<a?:name:id>`` returns ``"name:id"`` (drops the animated prefix);
    unicode returns the original string (including skin tone/VS16, regional
    indicator flag pairs, keycap, and the full ZWJ sequence if any). Pure stdlib,
    no I/O.
    """
    if not content:
        return None

    custom_match = _CUSTOM_EMOJI_RE.search(content)
    # Unicode only wins if it appears before the first custom emoji.
    limit = custom_match.start() if custom_match else len(content)
    unicode_emoji = _find_first_unicode_emoji(content, limit)
    if unicode_emoji is not None:
        return unicode_emoji
    if custom_match is not None:
        return f"{custom_match.group(1)}:{custom_match.group(2)}"
    return None


# -----------------------------------------------------------------------------
# MONKEY PATCH: Fix discord.py-self compatibility with new Discord API
# (kept from self-bot.py, only swapping print for logging)
# -----------------------------------------------------------------------------
def _apply_discord_hotfix() -> None:
    """Patch FriendFlags to avoid a startup crash with discord.py-self."""

    def _patched_friend_flags_from_dict(cls: type, data: dict[str, Any] | None) -> Any:
        if data is None:
            return cls.all()
        try:
            return cls(
                all=data.get("all", True),
                mutual_guilds=data.get("mutual_guilds", True),
                mutual_friends=data.get("mutual_friends", True),
            )
        except Exception:
            return cls.all()

    try:
        target_flags = getattr(discord.enums, "FriendFlags", None)
        if target_flags is None:
            target_flags = getattr(discord.flags, "FriendFlags", None)

        if target_flags is None:
            # discord.py-self >= 2.1 no longer has FriendFlags (already fixed this).
            app_logger.debug("No FriendFlags; skipping the hotfix (not needed on newer versions).")
            return

        target_flags._from_dict = classmethod(_patched_friend_flags_from_dict)
        app_logger.info("Applied the FriendFlags hotfix for discord.py-self.")
    except Exception as exc:
        app_logger.warning("Could not apply the discord.py-self hotfix: %s", exc)


_apply_discord_hotfix()


def _invoke_callback(callback: Callable[..., Any], *args: Any) -> None:
    """Call a sync/async callback safely, without breaking the calling flow."""
    try:
        result = callback(*args)
    except Exception:
        app_logger.exception(
            "Callback %s raised an error", getattr(callback, "__qualname__", callback)
        )
        return

    if not inspect.isawaitable(result):
        return

    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        if inspect.iscoroutine(result):
            result.close()
        app_logger.warning("No running event loop to run the async callback.")
        return

    task = loop.create_task(result)  # type: ignore[arg-type]
    task.add_done_callback(_on_async_callback_done)


def _on_async_callback_done(task: "asyncio.Task[Any]") -> None:
    """Record an error from an async callback without a 'never retrieved' warning."""
    try:
        task.result()
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        app_logger.error("Async callback raised an error: %s", exc)


class Bot(discord.Client):
    """A dedicated client per token, managing the voice connection and state for the API."""

    def __init__(
        self,
        token: str,
        channel_id: int,
    ) -> None:
        super().__init__()
        self.token_str: str = token
        self.target_channel_id: int = channel_id
        # The guild where the last successful rename happened - so renaming works even
        # after the bot has left voice.
        self._last_rename_guild_id: int | None = None
        self.vc: discord.VoiceClient | None = None
        # Serialize connect/play so two simultaneous play commands don't race to open voice.
        self._audio_lock: asyncio.Lock = asyncio.Lock()
        self.is_connected: bool = False
        self.is_streaming: bool = False
        # Voice AI is listening in voice through this bot (set by core/voice_ai.py).
        self.is_listening: bool = False
        self.moved_to_channel: int | None = None
        self.is_leader: bool = False
        self.error: str | None = None
        self.ready_at: float | None = None
        self.on_state_change: Callable[[BotState], Any] | None = None
        # New DM message (sent/received) -> BotManager pushes it to the dashboard in realtime.
        self.on_dm_event: Callable[[dict[str, Any]], Any] | None = None
        # Join the target channel as soon as the bot is ready (relay standbys wait).
        self.auto_join: bool = True
        # Relay mode: watch for being removed from voice by someone else.
        self.watch_voice: bool = False
        self._watch_guild_id: int | None = None
        # True while the bot itself leaves/rejoins voice (e.g. to open audio), so
        # that brief gap isn't mistaken for a kick.
        self._self_leaving: bool = False
        self.voice_lost: asyncio.Event = asyncio.Event()
        # Set on every on_ready (unlike wait_until_ready, usable before login()).
        self.ready_event: asyncio.Event = asyncio.Event()
        self.voice_lost_reason: str | None = None
        # "active" / "standby" / "out" in relay mode, else None.
        self.relay_role: str | None = None

    # ------------------------------------------------------------------
    # State helpers
    # ------------------------------------------------------------------
    @property
    def token_masked(self) -> str:
        """Return the masked token, for safe display on the dashboard."""
        return f"{self.token_str[:6]}..."

    @property
    def bot_id(self) -> str:
        """Unique ID for the dashboard: Discord user ID, or a token hash before login."""
        if self.user is not None:
            return str(self.user.id)
        digest = hashlib.sha256(self.token_str.encode("utf-8")).hexdigest()[:16]
        return f"tok-{digest}"

    @property
    def is_in_voice(self) -> bool:
        """Whether the bot is in a voice channel."""
        return self._current_voice_channel() is not None

    @property
    def latency_ms(self) -> int:
        """Gateway latency (ms); returns -1 when there is no valid measurement yet."""
        latency = self.latency
        if latency is None or not math.isfinite(latency):
            return -1
        return int(round(latency * 1000))

    @property
    def uptime_seconds(self) -> float:
        """How long the bot has been ready (seconds), 0.0 if never ready."""
        if self.ready_at is None:
            return 0.0
        return round(time.time() - self.ready_at, 1)

    def my_voice(self, guild: discord.Guild | None) -> discord.VoiceState | None:
        """The bot's own voice state in ``guild``.

        Reads the guild's voice-state cache directly instead of ``guild.me.voice``:
        with discord.py-self, your own member is often not in the cache on
        large servers (``guild.me`` is None) even though Discord reported the bot in voice.
        """
        if guild is None or self.user is None:
            return None
        voice = guild._voice_state_for(self.user.id)
        if voice is None:
            me = guild.me
            voice = me.voice if me is not None else None
        return voice

    def _current_voice_channel(self) -> discord.abc.GuildChannel | None:
        """Find the bot's current voice channel across the guilds it has joined."""
        for guild in self.guilds:
            voice = self.my_voice(guild)
            if voice is not None and voice.channel is not None:
                return voice.channel
        return None

    def to_dict(self) -> BotState:
        """Return the bot's full state in the schema used by the dashboard/API."""
        voice_channel = self._current_voice_channel()

        is_mute = False
        is_deaf = False
        is_video = False
        if voice_channel is not None:
            state = self.my_voice(voice_channel.guild)
            if state is not None:
                is_mute = bool(state.self_mute)
                is_deaf = bool(state.self_deaf)
                is_video = bool(state.self_video)

        info_channel = voice_channel or self.get_channel(self.target_channel_id)
        guild = getattr(info_channel, "guild", None)

        user = self.user
        if user is None:
            user_info: dict[str, Any] = {
                "id": None,
                "username": None,
                "display_name": None,
                "avatar_url": None,
            }
        else:
            display_avatar = getattr(user, "display_avatar", None)
            user_info = {
                "id": user.id,
                "username": user.name,
                "display_name": getattr(user, "display_name", user.name),
                "avatar_url": str(display_avatar.url) if display_avatar else None,
            }

        return {
            "id": self.bot_id,
            "token_masked": self.token_masked,
            "live_video": self._live_video(voice_channel),
            "ready": self.is_ready(),
            "is_in_voice": voice_channel is not None,
            "target_channel_id": self.target_channel_id,
            "channel_name": getattr(info_channel, "name", None),
            "guild_name": getattr(guild, "name", None),
            "is_mute": is_mute,
            "is_deaf": is_deaf,
            "is_video": is_video,
            "is_streaming": self.is_streaming,
            "is_playing": self.is_playing,
            "is_listening": self.is_listening,
            "is_leader": self.is_leader,
            "relay_role": self.relay_role,
            "error": self.error,
            "latency_ms": self.latency_ms,
            "uptime_seconds": self.uptime_seconds,
            "user": user_info,
        }

    def _live_video(self, channel: Any) -> list[dict[str, Any]]:
        """People in the bot's voice channel with a camera or Go Live stream on."""
        if channel is None:
            return []
        guild = channel.guild
        me = self.user.id if self.user is not None else None
        live: list[dict[str, Any]] = []
        for user_id, state in list(getattr(guild, "_voice_states", {}).items()):
            if user_id == me or state.channel is None or state.channel.id != channel.id:
                continue
            if not (state.self_video or state.self_stream):
                continue
            user = guild.get_member(user_id) or self.get_user(user_id)
            avatar = getattr(user, "display_avatar", None)
            live.append({
                "user_id": str(user_id),
                "name": getattr(user, "display_name", None) or str(user_id),
                "avatar_url": str(avatar.url) if avatar else None,
                "camera": bool(state.self_video),
                "stream": bool(state.self_stream),
            })
        live.sort(key=lambda item: item["name"].lower())
        return live

    def notify_state_change(self) -> None:
        """Notify the callback of new state (if any)."""
        if self.on_state_change is not None:
            _invoke_callback(self.on_state_change, self.to_dict())

    # ------------------------------------------------------------------
    # Discord events
    # ------------------------------------------------------------------
    async def on_ready(self) -> None:
        """Event fired when the bot logs in successfully."""
        self.ready_at = time.time()
        self.error = None
        self.ready_event.set()
        app_logger.info(
            "Logged in: %s (%s...)", self.user, self.token_str[:6]
        )
        if self.auto_join:
            await self.join_vc()
        self.notify_state_change()

    def watch_for_voice_loss(self) -> None:
        """Start reporting (via ``voice_lost``) when someone else removes the bot from voice."""
        channel = self._current_voice_channel()
        self._watch_guild_id = channel.guild.id if channel is not None else None
        self.voice_lost.clear()
        self.voice_lost_reason = None
        self.watch_voice = True

    def _mark_voice_lost(self, reason: str) -> None:
        if self.voice_lost.is_set():
            return
        self.voice_lost_reason = reason
        app_logger.warning("%s was %s", self.user, reason)
        self.voice_lost.set()

    async def on_guild_remove(self, guild: discord.Guild) -> None:
        """Kicked/banned from (or left) a server: relay treats it as losing voice."""
        if self.watch_voice and guild.id == self._watch_guild_id:
            self._mark_voice_lost(f"removed from the server {guild.name}")

    async def on_message(self, message: discord.Message) -> None:
        """Push DM / group DM messages (including the bot's own) to the dashboard."""
        if self.on_dm_event is None or not self._is_dm_channel(message.channel):
            return
        _invoke_callback(
            self.on_dm_event,
            {
                "bot_id": self.bot_id,
                "channel": self._dm_channel_info(message.channel),
                "message": self._message_info(message),
            },
        )

    async def on_voice_state_update(
        self,
        member: discord.Member,
        before: discord.VoiceState,
        after: discord.VoiceState,
    ) -> None:
        """Track auto-room and update state for the dashboard."""
        if self.user is None:
            return
        if member.id != self.user.id:
            # Someone else: refresh the dashboard when camera/stream changes
            # in our channel so its "watch" buttons appear and disappear.
            mine = self._current_voice_channel()
            if mine is None:
                return
            touched = any(
                state.channel is not None and state.channel.id == mine.id
                for state in (before, after)
            )
            changed = (
                before.self_video != after.self_video
                or before.self_stream != after.self_stream
                or getattr(before.channel, "id", None) != getattr(after.channel, "id", None)
            )
            if touched and changed and (
                before.self_video or before.self_stream or after.self_video or after.self_stream
            ):
                self.notify_state_change()
            return

        if (
            self.is_leader
            and before.channel is not None
            and after.channel is not None
            and before.channel.id != after.channel.id
            and before.channel.id == self.target_channel_id
        ):
            self.moved_to_channel = after.channel.id
            app_logger.info(
                "LEADER %s was moved to a room: %s (%s)",
                self.user,
                after.channel.name,
                after.channel.id,
            )

        if (
            self.watch_voice
            and not self._self_leaving
            and before.channel is not None
            and before.channel.id == self.target_channel_id
            and (after.channel is None or after.channel.id != self.target_channel_id)
        ):
            # Our own moves update target_channel_id first, so this is someone else.
            if after.channel is None:
                self._mark_voice_lost("disconnected from voice (kicked)")
            else:
                self._mark_voice_lost(f"moved out to {after.channel.name}")

        self.is_connected = after.channel is not None
        if after.channel is None and self.is_streaming:
            # Leaving voice also ends the stream
            self.is_streaming = False
        self.notify_state_change()

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------
    async def join_vc(self, channel_id: int | None = None) -> bool:
        """Join the voice channel; returns True on success.

        If ``channel_id`` is given, update ``target_channel_id`` first.
        """
        if channel_id is not None:
            self.target_channel_id = channel_id

        max_retries = 3
        for attempt in range(max_retries):
            try:
                channel = self.get_channel(self.target_channel_id)
                if channel is None:
                    # Try fetching the channel if it isn't cached
                    try:
                        channel = await self.fetch_channel(self.target_channel_id)
                    except Exception as exc:
                        app_logger.debug(
                            "Could not fetch channel %s: %s",
                            self.target_channel_id,
                            exc,
                        )

                if channel is None:
                    self.error = f"Channel {self.target_channel_id} not found"
                    app_logger.error("%s (%s)", self.error, self.user)
                    self.notify_state_change()
                    return False

                if not isinstance(
                    channel, (discord.VoiceChannel, discord.StageChannel)
                ):
                    self.error = f"ID {self.target_channel_id} is not a voice channel"
                    app_logger.warning("%s (%s)", self.error, self.user)
                    self.notify_state_change()
                    return False

                guild = channel.guild
                # Join via change_voice_state (lighter, fewer 4006 errors with a selfbot)
                await guild.change_voice_state(
                    channel=channel, self_mute=False, self_deaf=False
                )

                # Poll for the state to update (up to 10s)
                for _ in range(20):
                    await asyncio.sleep(0.5)
                    voice = self.my_voice(guild)
                    if (
                        voice is not None
                        and voice.channel is not None
                        and voice.channel.id == channel.id
                    ):
                        self.is_connected = True
                        self.error = None
                        app_logger.info("Joined %s | %s", channel.name, self.user)
                        self.notify_state_change()
                        return True

                app_logger.warning(
                    "Sent the join signal but state hasn't updated (%s)", self.user
                )
            except Exception as exc:
                self.error = str(exc)
                app_logger.error(
                    "Error joining VC (%s) attempt %d/%d: %s",
                    self.user,
                    attempt + 1,
                    max_retries,
                    exc,
                )
                await asyncio.sleep(2)

        self.notify_state_change()
        return False

    async def toggle_state(
        self,
        mute: bool | None = None,
        deaf: bool | None = None,
        video: bool | None = None,
    ) -> bool:
        """Toggle Mic/Deaf/Video on the voice channel the bot is active in."""
        try:
            # Prefer the active voice channel (the bot may have been moved out of the lobby)
            channel = self._current_voice_channel()
            if channel is None:
                channel = self.get_channel(self.target_channel_id)
            if channel is None:
                try:
                    channel = await self.fetch_channel(self.target_channel_id)
                except Exception as exc:
                    app_logger.debug(
                        "Could not fetch channel %s: %s", self.target_channel_id, exc
                    )

            if channel is None:
                self.error = f"Channel {self.target_channel_id} not found"
                app_logger.warning("%s (cannot toggle)", self.error)
                self.notify_state_change()
                return False

            guild = channel.guild
            current = self.my_voice(guild)
            if current is None or current.channel is None:
                self.error = "Not in voice, so cannot toggle"
                app_logger.warning(
                    "%s is ready but not in voice.", self.user
                )
                self.notify_state_change()
                return False

            new_mute = mute if mute is not None else current.self_mute
            new_deaf = deaf if deaf is not None else current.self_deaf
            new_video = video if video is not None else current.self_video

            await guild.change_voice_state(
                channel=current.channel,
                self_mute=new_mute,
                self_deaf=new_deaf,
                self_video=new_video,
            )
            self.error = None
            app_logger.info(
                "Updated %s: Mute=%s, Deaf=%s, Cam=%s",
                self.user,
                new_mute,
                new_deaf,
                new_video,
            )
            self.notify_state_change()
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.error("Toggle failed for %s: %s", self.user, exc)
            self.notify_state_change()
            return False

    async def start_stream(self) -> bool:
        """Enable streaming (Go Live) via gateway Opcode 18 (STREAM_CREATE)."""
        try:
            channel = self._current_voice_channel()
            if channel is None:
                raise RuntimeError("Bot is not in a voice channel")

            ws = self.ws
            if ws is None or getattr(ws, "closed", False):
                raise RuntimeError("WebSocket is not connected")

            guild = channel.guild
            await ws.send_as_json(
                {
                    "op": 18,
                    "d": {
                        "type": "guild",
                        "guild_id": str(guild.id),
                        "channel_id": str(channel.id),
                        "preferred_region": None,
                    },
                }
            )
            self.is_streaming = True
            self.error = None
            app_logger.info("Enabled stream for %s in %s", self.user, channel.name)
            self.notify_state_change()
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.error("Enabling the stream failed for %s: %s", self.user, exc)
            self.notify_state_change()
            return False

    async def stop_stream(self) -> bool:
        """Disable the stream via gateway Opcode 19 (STREAM_DELETE)."""
        try:
            channel = self._current_voice_channel()
            if channel is None:
                raise RuntimeError("Bot is not in a voice channel")

            ws = self.ws
            if ws is None or getattr(ws, "closed", False):
                raise RuntimeError("WebSocket is not connected")

            guild = channel.guild
            user = self.user
            if user is None:
                raise RuntimeError("Bot is not logged in")

            await ws.send_as_json(
                {
                    "op": 19,
                    "d": {
                        "stream_key": f"guild:{guild.id}:{channel.id}:{user.id}",
                    },
                }
            )
            self.is_streaming = False
            self.error = None
            app_logger.info("Disabled the stream for %s", self.user)
            self.notify_state_change()
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.error("Disabling the stream failed for %s: %s", self.user, exc)
            self.notify_state_change()
            return False

    async def _resolve_rename_guild(
        self, guild_id: int | None
    ) -> discord.Guild | None:
        """Find the guild for a nickname change (nicknames are per-server).

        Order: the given ``guild_id`` -> current voice channel -> target
        channel -> most recently renamed guild -> the only guild the bot is in.
        """
        if guild_id:
            return self.get_guild(guild_id)

        channel = self._current_voice_channel() or self.get_channel(
            self.target_channel_id
        )
        if channel is None and self.target_channel_id:
            try:
                channel = await self.fetch_channel(self.target_channel_id)
            except Exception as exc:
                app_logger.debug(
                    "Could not fetch channel %s: %s", self.target_channel_id, exc
                )
        guild = getattr(channel, "guild", None)
        if guild is not None:
            return guild

        if self._last_rename_guild_id:
            guild = self.get_guild(self._last_rename_guild_id)
            if guild is not None:
                return guild

        guilds = list(self.guilds)
        if len(guilds) == 1:
            return guilds[0]
        return None

    async def rename(self, new_nick: str | None, guild_id: int | None = None) -> bool:
        """Change the nickname; ``None`` or ``"reset"`` restores the default name.

        No need to be in voice: pass ``guild_id`` to choose the server.
        """
        if new_nick is None or new_nick.lower() == "reset":
            target_nick: str | None = None
        else:
            target_nick = new_nick

        try:
            guild = await self._resolve_rename_guild(guild_id)
            if guild is None:
                self.error = (
                    "The bot is not in this server"
                    if guild_id
                    else "Could not determine the server - enter a Server ID to rename"
                )
                app_logger.warning("%s (%s)", self.error, self.user)
                self.notify_state_change()
                return False

            me = guild.me
            if me is None:
                self.error = "Member not found in the guild"
                app_logger.warning("%s (%s)", self.error, self.user)
                self.notify_state_change()
                return False

            await me.edit(nick=target_nick)
            self._last_rename_guild_id = guild.id
            self.error = None
            app_logger.info(
                "Renamed %s -> %s", self.user, target_nick or "(default)"
            )
            self.notify_state_change()
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.error("Rename failed for %s: %s", self.user, exc)
            self.notify_state_change()
            return False

    async def send_message(self, channel_id: int, content: str) -> bool:
        """Send a message to a text channel; returns True on success."""
        try:
            channel = self.get_channel(channel_id)
            if channel is None:
                channel = await self.fetch_channel(channel_id)
            await channel.send(content)
            self.error = None
            app_logger.info("Sent a message via %s to channel %s", self.user, channel_id)
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.error("Sending a message via %s failed: %s", self.user, exc)
            self.notify_state_change()
            return False

    async def send_dm(self, user_id: int, content: str) -> bool:
        """Send a DM to a user via ``fetch_user`` -> ``create_dm`` -> send.

        Skips (False) if the target user is the bot's own account. Never raises.
        """
        if self.user is not None and self.user.id == user_id:
            self.error = "Cannot DM yourself"
            app_logger.info("Skipping DM: %s is this bot itself", user_id)
            return False
        try:
            user = await self.fetch_user(user_id)
            create_dm = getattr(user, "create_dm", None)
            if callable(create_dm):
                dm_channel = await create_dm()
            else:
                dm_channel = await self.create_dm(user)
            await dm_channel.send(content)
            self.error = None
            app_logger.info("Sent a DM to user %s via %s", user_id, self.user)
            return True
        except Exception as exc:
            self.error = str(exc)
            app_logger.warning("Sending a DM to user %s via %s failed: %s", user_id, self.user, exc)
            self.notify_state_change()
            return False

    # ------------------------------------------------------------------
    # Audio playback into voice
    # ------------------------------------------------------------------
    @property
    def is_playing(self) -> bool:
        """Whether the bot is playing audio into the voice channel."""
        vc = self.vc
        return bool(vc is not None and vc.is_connected() and vc.is_playing())

    async def _ensure_voice_client(self) -> discord.VoiceClient:
        """Open a full voice connection (UDP) for the bot's channel to play audio.

        The bot joins voice via ``change_voice_state`` (gateway only), so it needs
        ``channel.connect()`` to get a VoiceClient (leave, then rejoin).
        """
        channel = self._current_voice_channel()
        if channel is None:
            raise RuntimeError("Bot is not in a voice channel")
        guild = channel.guild

        existing = guild.voice_client
        if isinstance(existing, discord.VoiceClient) and existing.is_connected():
            if existing.channel is None or existing.channel.id != channel.id:
                await existing.move_to(channel)
            self.vc = existing
            return existing
        if existing is not None:
            with contextlib.suppress(Exception):
                await existing.disconnect(force=True)

        my_voice = self.my_voice(guild)
        self_deaf = bool(my_voice.self_deaf) if my_voice is not None else False
        if my_voice is not None and my_voice.self_mute:
            app_logger.info("Unmuting %s to play audio.", self.user)

        # The bot is in the channel via change_voice_state (gateway only); Discord
        # doesn't send VOICE_SERVER_UPDATE when rejoining the same channel, so
        # leave first, then connect, to avoid waiting pointlessly for a timeout.
        self._self_leaving = True
        try:
            with contextlib.suppress(Exception):
                await guild.change_voice_state(channel=None)
            await asyncio.sleep(0.5)
            vc = await channel.connect(
                timeout=20.0, reconnect=True, self_deaf=self_deaf, self_mute=False
            )
        finally:
            self._self_leaving = False
        self.vc = vc
        return vc

    async def play_audio(self, path: str | Path, volume: float = 1.0) -> bool:
        """Play an audio file (any format ffmpeg can read) into the voice channel."""
        if shutil.which(FFMPEG_EXECUTABLE) is None:
            self.error = "ffmpeg is not installed (needed to play audio)"
            app_logger.error("%s", self.error)
            self.notify_state_change()
            return False
        try:
            async with self._audio_lock:
                vc = await self._ensure_voice_client()
                await self._wait_for_dave(vc)
            if vc.is_playing() or vc.is_paused():
                vc.stop()

            volume = min(max(volume, 0.0), 2.0)
            source = discord.FFmpegOpusAudio(
                str(path),
                executable=FFMPEG_EXECUTABLE,
                before_options="-nostdin",
                options=f"-vn -filter:a volume={volume:.2f}",
            )
            loop = asyncio.get_running_loop()

            def _after(exc: Exception | None) -> None:
                if exc is not None:
                    app_logger.warning("Error playing audio (%s): %s", self.user, exc)
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(self.notify_state_change)

            vc.play(source, after=_after)
            loop.create_task(self._log_voice_diagnostics(vc))
            self.error = None
            app_logger.info(
                "Playing %s | %s @ %s", Path(path).name, self.user, vc.channel
            )
            self.notify_state_change()
            return True
        except Exception as exc:
            reason = str(exc) or type(exc).__name__
            self.error = f"Playing audio failed: {reason}"
            app_logger.error("Playing audio failed for %s: %s", self.user, reason)
            self.notify_state_change()
            return False

    async def _wait_for_dave(self, vc: discord.VoiceClient, timeout: float = 15.0) -> None:
        """Wait for the E2EE (DAVE) session to be ready before sending audio.

        Discord requires E2EE for voice; frames sent before DAVE is ready are
        ignored by other clients (heard as silence). Raises past ``timeout``.
        """
        conn = getattr(vc, "_connection", None)
        if conn is None or not getattr(conn, "dave_protocol_version", 0):
            return
        loop = asyncio.get_running_loop()
        started = loop.time()
        next_log = started + 3.0
        while not conn.can_encrypt:
            now = loop.time()
            dave = getattr(conn, "dave_session", None)
            status = getattr(dave, "status", None)
            if now - started > timeout:
                raise RuntimeError(
                    f"Voice E2EE (DAVE) not ready after {timeout:.0f}s "
                    f"(status={status}, version={conn.dave_protocol_version})"
                )
            if now >= next_log:
                app_logger.info(
                    "Waiting for E2EE (DAVE) for %s... status=%s", self.user, status
                )
                next_log = now + 3.0
            await asyncio.sleep(0.1)
        app_logger.info(
            "E2EE (DAVE) ready for %s after %.1fs",
            self.user,
            loop.time() - started,
        )

    async def _log_voice_diagnostics(self, vc: discord.VoiceClient) -> None:
        """Log the voice connection status ~2s after playback to diagnose no-audio issues."""
        start_seq = getattr(vc, "sequence", 0)
        await asyncio.sleep(2.0)
        conn = getattr(vc, "_connection", None)
        dave = getattr(conn, "dave_session", None)
        app_logger.info(
            "Voice debug %s: connected=%s playing=%s mode=%s dave_version=%s "
            "dave_ready=%s can_encrypt=%s packets_2s=%s endpoint=%s",
            self.user,
            vc.is_connected(),
            vc.is_playing(),
            getattr(vc, "mode", None),
            getattr(conn, "dave_protocol_version", None),
            getattr(dave, "ready", None),
            getattr(conn, "can_encrypt", None),
            (getattr(vc, "sequence", 0) - start_seq) % 65536,
            getattr(vc, "endpoint", None),
        )

    def stop_audio(self) -> bool:
        """Stop the audio that is playing (stays in the voice channel)."""
        vc = self.vc
        if vc is None or not vc.is_connected() or not (vc.is_playing() or vc.is_paused()):
            return False
        vc.stop()
        app_logger.info("Stopped playing audio: %s", self.user)
        self.notify_state_change()
        return True

    # ------------------------------------------------------------------
    # DM inbox (read conversations, history, reply)
    # ------------------------------------------------------------------
    @staticmethod
    def _is_dm_channel(channel: Any) -> bool:
        return isinstance(channel, (discord.DMChannel, discord.GroupChannel))

    @staticmethod
    def _user_info(user: Any) -> dict[str, Any]:
        avatar = getattr(user, "display_avatar", None)
        return {
            "id": str(getattr(user, "id", "")),
            "name": getattr(user, "global_name", None) or getattr(user, "display_name", None)
            or getattr(user, "name", "?"),
            "username": getattr(user, "name", None),
            "avatar_url": str(avatar.url) if avatar else None,
        }

    def _dm_channel_info(self, channel: Any) -> dict[str, Any]:
        if isinstance(channel, discord.GroupChannel):
            recipients = [self._user_info(u) for u in getattr(channel, "recipients", [])]
            name = channel.name or ", ".join(r["name"] for r in recipients[:4]) or "Group"
            icon = getattr(channel, "icon", None)
            avatar = str(icon.url) if icon else None
            kind = "group"
        else:
            recipient = getattr(channel, "recipient", None)
            recipients = [self._user_info(recipient)] if recipient is not None else []
            name = recipients[0]["name"] if recipients else "Unknown user"
            avatar = recipients[0]["avatar_url"] if recipients else None
            kind = "dm"
        last_id = getattr(channel, "last_message_id", None)
        return {
            "channel_id": str(channel.id),
            "type": kind,
            "name": name,
            "avatar_url": avatar,
            "recipients": recipients,
            "last_message_id": str(last_id) if last_id else None,
            "last_message_at": discord.utils.snowflake_time(last_id).timestamp() if last_id else None,
        }

    def _message_info(self, message: discord.Message) -> dict[str, Any]:
        content = message.clean_content
        if message.type not in (discord.MessageType.default, discord.MessageType.reply):
            with contextlib.suppress(Exception):
                content = message.system_content or content
        return {
            "id": str(message.id),
            "channel_id": str(message.channel.id),
            "author": self._user_info(message.author),
            "is_self": self.user is not None and message.author.id == self.user.id,
            "content": content,
            "created_at": message.created_at.timestamp(),
            "edited": message.edited_at is not None,
            "attachments": [
                {"url": a.url, "filename": a.filename, "content_type": a.content_type, "size": a.size}
                for a in message.attachments
            ],
            "stickers": [getattr(s, "name", "sticker") for s in getattr(message, "stickers", [])],
            "embeds": len(message.embeds),
        }

    def list_dm_channels(self) -> list[dict[str, Any]]:
        """DM / group DM conversations, newest first."""
        channels = [c for c in self.private_channels if self._is_dm_channel(c)]
        infos = [self._dm_channel_info(c) for c in channels]
        infos.sort(key=lambda info: int(info["last_message_id"] or 0), reverse=True)
        return infos

    async def _get_dm_channel(self, channel_id: int) -> Any:
        channel = self.get_channel(channel_id)
        if channel is None:
            channel = await self.fetch_channel(channel_id)
        if not self._is_dm_channel(channel):
            raise ValueError("Not a DM channel")
        return channel

    async def dm_history(
        self, channel_id: int, before: int | None = None, limit: int = 50
    ) -> dict[str, Any]:
        """History of one DM conversation (old -> new); ``before`` loads older messages."""
        channel = await self._get_dm_channel(channel_id)
        kwargs: dict[str, Any] = {"limit": max(1, min(limit, 100))}
        if before:
            kwargs["before"] = discord.Object(id=before)
        messages = [self._message_info(m) async for m in channel.history(**kwargs)]
        messages.reverse()
        return {
            "channel": self._dm_channel_info(channel),
            "messages": messages,
            "has_more": len(messages) >= kwargs["limit"],
        }

    async def send_in_dm_channel(self, channel_id: int, content: str) -> dict[str, Any]:
        """Reply within an existing DM conversation; returns the sent message."""
        channel = await self._get_dm_channel(channel_id)
        message = await channel.send(content)
        app_logger.info("Sent a DM in conversation %s via %s", channel_id, self.user)
        return self._message_info(message)

    # ------------------------------------------------------------------
    # Soundboard (Discord plays the sound itself; the bot doesn't stream audio)
    # ------------------------------------------------------------------
    @staticmethod
    def _sound_info(sound: dict[str, Any], guild_id: int | None) -> dict[str, Any]:
        return {
            "sound_id": str(sound.get("sound_id")),
            "name": sound.get("name") or "?",
            "emoji_id": str(sound["emoji_id"]) if sound.get("emoji_id") else None,
            "emoji_name": sound.get("emoji_name"),
            "guild_id": str(guild_id) if guild_id else None,
            "available": sound.get("available", True),
        }

    async def fetch_soundboard_sounds(self) -> dict[str, Any]:
        """Discord's default sounds + the server's own sounds for the bot's guild."""
        from discord.http import Route

        defaults = await self.http.request(Route("GET", "/soundboard-default-sounds"))
        channel = self._current_voice_channel() or self.get_channel(self.target_channel_id)
        guild = getattr(channel, "guild", None)
        guild_sounds: list[dict[str, Any]] = []
        if guild is not None:
            try:
                data = await self.http.request(
                    Route("GET", "/guilds/{guild_id}/soundboard-sounds", guild_id=guild.id)
                )
                items = data.get("items", []) if isinstance(data, dict) else (data or [])
                guild_sounds = [self._sound_info(sound, guild.id) for sound in items]
            except Exception as exc:
                app_logger.warning("Could not fetch the soundboard for server %s: %s", guild, exc)
        return {
            "guild_id": str(guild.id) if guild is not None else None,
            "guild_name": getattr(guild, "name", None),
            "guild": guild_sounds,
            "default": [self._sound_info(sound, None) for sound in (defaults or [])],
        }

    async def play_soundboard(self, sound_id: int | str, source_guild_id: int | str | None) -> bool:
        """Play one soundboard sound in the bot's voice channel."""
        from discord.http import Route

        channel = self._current_voice_channel()
        if channel is None:
            self.error = "Bot is not in a voice channel"
            self.notify_state_change()
            return False
        payload: dict[str, Any] = {"sound_id": str(sound_id)}
        if source_guild_id:
            payload["source_guild_id"] = str(source_guild_id)
        route = Route("POST", "/channels/{channel_id}/send-soundboard-sound", channel_id=channel.id)
        try:
            try:
                await self.http.request(route, json=payload)
            except discord.HTTPException:
                # Discord disallows the soundboard while self-muted/deafened: clear it and retry.
                voice = self.my_voice(channel.guild)
                if voice is None or not (voice.self_mute or voice.self_deaf):
                    raise
                app_logger.info("Un-muting/deafening %s to use the soundboard.", self.user)
                await channel.guild.change_voice_state(
                    channel=channel, self_mute=False, self_deaf=False, self_video=voice.self_video
                )
                await asyncio.sleep(0.5)
                await self.http.request(route, json=payload)
            self.error = None
            return True
        except discord.HTTPException as exc:
            reason = getattr(exc, "text", "") or str(exc)
            self.error = f"Soundboard: {reason}"
            app_logger.warning("Soundboard failed for %s: %s", self.user, reason)
            self.notify_state_change()
            return False
        except Exception as exc:
            self.error = f"Soundboard: {exc}"
            app_logger.warning("Soundboard failed for %s: %s", self.user, exc)
            self.notify_state_change()
            return False


class BotManager:
    """Centralized bot management for the web dashboard."""

    def __init__(self, tokens_file: str = "tokens.txt") -> None:
        self.bots: list[Bot] = []
        self.tokens: list[str] = []
        self.channel_ids: list[int] = []  # supports multiple channels
        self.tokens_file: str = tokens_file
        self.auto_filter_tokens: bool = True
        # Health aligned with self.tokens: each token's status +
        # the time it was last checked.
        self.token_health: list[dict[str, Any]] = []
        self.tokens_last_checked_at: float | None = None
        # Invalid tokens removed in the last filter; still counted in
        # tokens_health.invalid/total until the token list changes
        # via a normal load/save (see get_tokens_health_summary).
        self._invalid_removed_last_filter: int = 0
        self._filtering: bool = False
        self._starting: bool = False  # prevent duplicate START (even during preflight filtering)
        self.state_listeners: list[StateListener] = []
        self.dm_listeners: list[Callable[[dict[str, Any]], Any]] = []
        self.active_mode: str = "idle"  # "idle" / "normal" / "auto_room" / "relay"
        # Relay mode: tokens not used yet, and one running task per channel slot.
        self._relay_queue: list[str] = []
        self._relay_tasks: list[asyncio.Task] = []
        self._relay_kicked: set[str] = set()
        # Soundboard looped N times (runs in the background, stoppable from the dashboard).
        self._soundboard_task: asyncio.Task | None = None
        # Playlist of several files: played one after another, each after the previous finishes.
        self._playlist_task: asyncio.Task | None = None
        self.playlist: dict[str, Any] | None = None
        # Music queue (songs by name/link, downloaded with yt-dlp one at a time).
        self.music_queue: list[dict[str, Any]] = []
        self.music_now: dict[str, Any] | None = None
        self._music_task: asyncio.Task | None = None
        self._music_prefetch: dict[str, asyncio.Task] = {}
        # Set by skip / "play now": ends the current song (even while it's still loading).
        self._music_skip: asyncio.Event = asyncio.Event()
        # Last song that couldn't be loaded, shown in the dashboard.
        self.music_error: dict[str, Any] | None = None
        self.soundboard_progress: dict[str, Any] = {"running": False, "done": 0, "total": 0}
        self.start_timestamp: float = time.time()

    # ------------------------------------------------------------------
    # Listeners
    # ------------------------------------------------------------------
    def add_state_listener(self, callback: StateListener) -> None:
        """Register a callback that receives a state dict whenever a bot changes."""
        if callback not in self.state_listeners:
            self.state_listeners.append(callback)

    def remove_state_listener(self, callback: StateListener) -> None:
        """Remove a registered callback."""
        if callback in self.state_listeners:
            self.state_listeners.remove(callback)

    def add_dm_listener(self, callback: Callable[[dict[str, Any]], Any]) -> None:
        if callback not in self.dm_listeners:
            self.dm_listeners.append(callback)

    def remove_dm_listener(self, callback: Callable[[dict[str, Any]], Any]) -> None:
        if callback in self.dm_listeners:
            self.dm_listeners.remove(callback)

    def _dispatch_dm(self, event: dict[str, Any]) -> None:
        for listener in list(self.dm_listeners):
            _invoke_callback(listener, event)

    def _dispatch_state(self, state: BotState) -> None:
        """Dispatch a bot's state to all listeners."""
        for listener in list(self.state_listeners):
            _invoke_callback(listener, state)

    def _create_bot(
        self, token: str, channel_id: int, is_leader: bool = False
    ) -> Bot:
        """Create a bot, attach the state callback and add it to the managed list."""
        bot = Bot(token, channel_id)
        bot.is_leader = is_leader
        bot.on_state_change = self._dispatch_state
        bot.on_dm_event = self._dispatch_dm
        self.bots.append(bot)
        return bot

    def _find_bot(self, bot_id: int | str) -> Bot | None:
        """Find a bot by unique ID (user ID/token hash), full token or masked token."""
        key = str(bot_id)
        for bot in self.bots:
            if key == bot.bot_id or key == bot.token_str or key == bot.token_masked:
                return bot
        return None

    # ------------------------------------------------------------------
    # Token
    # ------------------------------------------------------------------
    def load_tokens(self, filepath: str | None = None) -> None:
        """Load tokens from file; if missing, log an error and leave the list empty."""
        path = _resolve_tokens_path(filepath or self.tokens_file)
        if not path.exists():
            app_logger.error("Token file not found: %s", path)
            self.tokens = []
            self.token_health = []
            self.tokens_last_checked_at = None
            self._invalid_removed_last_filter = 0
            return

        lines = path.read_text(encoding="utf-8").splitlines()
        raw_tokens = [line.strip() for line in lines if line.strip()]
        # Dedupe keeping order: a duplicate token would start twice if not filtered.
        self.tokens = list(dict.fromkeys(raw_tokens))
        if len(self.tokens) != len(raw_tokens):
            app_logger.warning(
                "The token file has %d duplicate lines; deduped to %d unique tokens.",
                len(raw_tokens) - len(self.tokens),
                len(self.tokens),
            )
        self.token_health = [_unchecked_health_entry() for _ in self.tokens]
        self.tokens_last_checked_at = None
        self._invalid_removed_last_filter = 0
        app_logger.info("Loaded %d tokens from %s", len(self.tokens), path)

    def _write_tokens_file(self, cleaned: list[str]) -> None:
        """Write the (cleaned) token list atomically, keeping a ``.bak`` backup.

        Order: create ``.bak`` first, then write a temp file in the same folder and
        ``os.replace`` over the original - a partial write can't corrupt the
        current token list.
        """
        path = _resolve_tokens_path(self.tokens_file)
        path.parent.mkdir(parents=True, exist_ok=True)

        # Back up the old content before overwriting to avoid data loss
        if path.exists():
            backup = path.with_name(path.name + ".bak")
            try:
                shutil.copy2(path, backup)
            except OSError as exc:
                app_logger.warning("Could not create backup %s: %s", backup, exc)

        content = "\n".join(cleaned)
        if content:
            content += "\n"
        temp_path = path.with_name(f"{path.name}.tmp")
        try:
            with temp_path.open("w", encoding="utf-8", newline="") as handle:
                handle.write(content)
            # The token file is a secret: lock it to 0o600 before replacing.
            with contextlib.suppress(OSError):
                os.chmod(temp_path, 0o600)
            os.replace(temp_path, path)
            with contextlib.suppress(OSError):
                os.chmod(path, 0o600)
        except Exception:
            temp_path.unlink(missing_ok=True)
            raise
        self.tokens = list(cleaned)
        app_logger.info("Saved %d tokens to %s", len(cleaned), path)

    def save_tokens(self, tokens: list[str]) -> None:
        """Write the token list to file and update memory (deduped, order kept)."""
        cleaned = list(
            dict.fromkeys(token.strip() for token in tokens if token.strip())
        )

        # Keep the health of checked tokens if they remain in the new list.
        previous: dict[str, dict[str, Any]] = {}
        for old_token, entry in zip(self.tokens, self.token_health):
            previous.setdefault(old_token, dict(entry))

        self._write_tokens_file(cleaned)
        self.token_health = [
            dict(previous[token]) if token in previous else _unchecked_health_entry()
            for token in cleaned
        ]
        self._invalid_removed_last_filter = 0
        checked_times = [
            entry["last_checked_at"]
            for entry in self.token_health
            if entry.get("last_checked_at") is not None
        ]
        self.tokens_last_checked_at = max(checked_times) if checked_times else None

    def _append_dead_tokens(self, dead_tokens: list[str]) -> int:
        """Append invalid tokens to ``dead_tokens.txt`` next to the token file, deduped.

        Returns how many tokens were actually added (not already in the file).
        """
        added = self._append_to_token_list("dead_tokens.txt", dead_tokens)
        if added:
            app_logger.info("Added %d expired tokens to dead_tokens.txt", added)
        return added

    def _sibling_token_file(self, name: str) -> Path:
        """A file that sits next to the token file (e.g. dead/kicked lists)."""
        return _resolve_tokens_path(self.tokens_file).with_name(name)

    def _append_to_token_list(self, name: str, tokens: list[str]) -> int:
        """Append ``tokens`` (deduped) to the list file ``name``; returns how many were new."""
        if not tokens:
            return 0

        path = self._sibling_token_file(name)
        existing: set[str] = set()
        needs_newline = False
        if path.exists():
            content = path.read_text(encoding="utf-8")
            existing = {line.strip() for line in content.splitlines() if line.strip()}
            needs_newline = bool(content) and not content.endswith("\n")

        fresh: list[str] = []
        seen: set[str] = set(existing)
        for token in tokens:
            if token not in seen:
                fresh.append(token)
                seen.add(token)
        if not fresh:
            return 0

        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            if needs_newline:
                handle.write("\n")
            for token in fresh:
                handle.write(f"{token}\n")
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
        return len(fresh)

    # ------------------------------------------------------------------
    # Relay: tokens kicked in relay mode stay out across restarts
    # ------------------------------------------------------------------
    def load_relay_kicked(self) -> set[str]:
        """Read ``kicked_tokens.txt`` (tokens relay mode must not send in again)."""
        path = self._sibling_token_file(RELAY_KICKED_FILE)
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            lines = []
        self._relay_kicked = {line.strip() for line in lines if line.strip()}
        return self._relay_kicked

    def _remember_relay_kick(self, token: str) -> None:
        self._relay_kicked.add(token)
        try:
            self._append_to_token_list(RELAY_KICKED_FILE, [token])
        except Exception as exc:  # never let a failed save stop the relay
            app_logger.error("Could not save the kicked token to %s: %s", RELAY_KICKED_FILE, exc)

    def reset_relay_kicked(self) -> int:
        """Forget all kicked tokens so relay can use them again; returns how many were cleared."""
        count = len(self.load_relay_kicked())
        with contextlib.suppress(FileNotFoundError):
            self._sibling_token_file(RELAY_KICKED_FILE).unlink()
        self._relay_kicked = set()
        app_logger.info("Relay: cleared %d kicked token(s); they can be used again.", count)
        return count

    @property
    def is_filtering(self) -> bool:
        """True while a token-filter pass is running."""
        return self._filtering

    def get_tokens_health_summary(self) -> dict[str, Any]:
        """Aggregate health for ``/api/status`` (only adds fields, keeps old ones).

        ``invalid`` includes invalid tokens removed in the last filter pass
        (preserving "how many dead tokens were found"); so
        ``total = len(tokens) + invalid_removed_last_filter`` and the group
        sums always equal ``total``. Changing the token list via a normal
        load/save resets this part.
        """
        entries = list(self.token_health[: len(self.tokens)])
        while len(entries) < len(self.tokens):
            entries.append(_unchecked_health_entry())

        counts = {"valid": 0, "invalid": 0, "locked": 0, "unknown": 0, "unchecked": 0}
        for entry in entries:
            status = entry.get("status", "unchecked")
            if status in counts:
                counts[status] += 1
            else:
                counts["unchecked"] += 1

        removed_invalid = self._invalid_removed_last_filter
        return {
            "total": len(self.tokens) + removed_invalid,
            "valid": counts["valid"],
            "invalid": counts["invalid"] + removed_invalid,
            "locked": counts["locked"],
            "unknown": counts["unknown"],
            "unchecked": counts["unchecked"],
            "last_checked_at": self.tokens_last_checked_at,
        }

    async def _check_token_status(
        self, session: aiohttp.ClientSession, token: str, semaphore: asyncio.Semaphore
    ) -> str:
        """Check one token: 200=valid, 401=invalid, 403=locked, else=unknown.

        Locked (banned/verification) is kept in the file but excluded from
        this launch. Unknown (429/timeout/network/other HTTP) is always kept
        and still launched (fail-open); a token is never deleted for an
        uncertain reason.
        """
        async with semaphore:
            try:
                async with session.get(
                    TOKEN_CHECK_URL,
                    headers={"Authorization": token},
                    timeout=aiohttp.ClientTimeout(
                        total=TOKEN_CHECK_TIMEOUT_SECONDS
                    ),
                ) as response:
                    if response.status == 200:
                        return "valid"
                    if response.status == 401:
                        return "invalid"
                    if response.status == 403:
                        app_logger.debug(
                            "Token %s... is locked (403); kept in the file, excluded from launch",
                            token[:6],
                        )
                        return "locked"
                    app_logger.debug(
                        "Token %s... returned HTTP %d on check; kept (unknown)",
                        token[:6],
                        response.status,
                    )
                    return "unknown"
            except Exception as exc:
                app_logger.debug(
                    "Could not check token %s... (%s); kept (unknown)",
                    token[:6],
                    exc,
                )
                return "unknown"

    async def filter_tokens(self) -> dict[str, Any]:
        """Check all loaded tokens and remove invalid ones (HTTP 401).

        Valid/locked/unknown tokens keep their order in the file;
        invalid tokens are appended (deduped) to ``dead_tokens.txt``
        and removed from the token file via ``_write_tokens_file`` (``.bak``
        backup first, atomic write). Locked stays in the file but is
        excluded from launch (see ``_launchable_tokens``).
        Returns the payload per the ``POST /api/tokens/filter`` contract
        (adds a ``locked`` field).
        """
        if self._filtering:
            raise RuntimeError("Filtering tokens, please wait for it to finish")

        self._filtering = True
        try:
            snapshot = list(self.tokens)
            total = len(snapshot)
            app_logger.info("Started filtering %d tokens...", total)
            semaphore = asyncio.Semaphore(TOKEN_CHECK_CONCURRENCY)
            done = 0

            async def _run(index: int, token: str) -> tuple[int, str]:
                nonlocal done
                status = await self._check_token_status(session, token, semaphore)
                done += 1
                app_logger.info(
                    "[%d/%d] Token %s... (%d): %s",
                    done,
                    total,
                    token[:6],
                    index,
                    status,
                )
                return index, status

            statuses: list[str] = []
            if total:
                async with aiohttp.ClientSession() as session:
                    pairs = await asyncio.gather(
                        *(_run(i, token) for i, token in enumerate(snapshot))
                    )
                statuses = [status for _, status in sorted(pairs)]

            checked_at = time.time()
            valid = statuses.count("valid")
            invalid = statuses.count("invalid")
            locked = statuses.count("locked")
            unknown = statuses.count("unknown")
            invalid_tokens = [
                token
                for token, status in zip(snapshot, statuses)
                if status == "invalid"
            ]
            remaining = [
                token
                for token, status in zip(snapshot, statuses)
                if status != "invalid"
            ]

            if invalid_tokens:
                self._append_dead_tokens(invalid_tokens)
                self._write_tokens_file(remaining)

            # The remaining tokens' health is aligned with the new active list.
            self.token_health = [
                {"status": status, "last_checked_at": checked_at}
                for status in statuses
                if status != "invalid"
            ]
            self.tokens_last_checked_at = checked_at
            self._invalid_removed_last_filter = invalid

            details = [
                {"index": index, "masked": f"{token[:6]}...", "status": status}
                for index, (token, status) in enumerate(zip(snapshot, statuses))
            ]
            app_logger.info(
                "Token filtering done: %d valid, %d invalid (removed), %d locked "
                "(kept in file, excluded from launch), %d unknown, %d tokens left",
                valid,
                invalid,
                locked,
                unknown,
                len(self.tokens),
            )
            return {
                "success": True,
                "valid": valid,
                "invalid": invalid,
                "locked": locked,
                "unknown": unknown,
                "removed": invalid,
                "details": details,
            }
        finally:
            self._filtering = False

    async def _maybe_auto_filter(self) -> None:
        """Filter tokens before start if AUTO_FILTER_TOKENS is on."""
        if not self.auto_filter_tokens:
            return
        if not self.tokens:
            return
        app_logger.info(
            "AUTO_FILTER_TOKENS on: filtering expired tokens before startup..."
        )
        try:
            await self.filter_tokens()
        except Exception as exc:
            app_logger.warning(
                "Auto token filtering failed (%s); starting with the current list",
                exc,
            )

    def _launchable_tokens(self) -> list[str]:
        """Tokens allowed to launch this time: all except locked (403).

        Based on health aligned with ``self.tokens``; unchecked and unknown
        (fail-open) tokens are all launched.
        """
        launchable: list[str] = []
        locked_count = 0
        for index, token in enumerate(self.tokens):
            status = "unchecked"
            if index < len(self.token_health):
                status = str(self.token_health[index].get("status", "unchecked"))
            if status == "locked":
                locked_count += 1
                continue
            launchable.append(token)
        if locked_count:
            app_logger.info(
                "Excluding %d locked (403) tokens from this launch (still kept in the file)",
                locked_count,
            )
        return launchable

    async def _launch_tokens_round_robin(
        self,
        tokens: list[str],
        channel_ids: list[int],
        delay: float = 5.0,
        first_index: int = 0,
    ) -> int:
        """Create bots for ``tokens`` split round-robin across ``channel_ids``; returns the count."""
        launched = 0
        for offset, token in enumerate(tokens):
            if len(token) < 5:
                continue
            index = first_index + offset
            assigned_channel = channel_ids[offset % len(channel_ids)]
            bot = self._create_bot(token, assigned_channel)
            launched += 1
            app_logger.info("Bot %d → Channel %s", index + 1, assigned_channel)
            asyncio.create_task(self.safe_start_bot(bot, token))
            if offset < len(tokens) - 1 and delay > 0:
                app_logger.info(
                    "Waiting %.1fs before the next login... (%d/%d)",
                    delay,
                    index + 1,
                    first_index + len(tokens),
                )
                await asyncio.sleep(delay)
        return launched

    # ------------------------------------------------------------------
    # Startup
    # ------------------------------------------------------------------
    @staticmethod
    async def _connect_with_retry(bot: Bot, token: str) -> None:
        """``bot.connect(reconnect=True)`` that survives a failed *first* handshake.

        discord.py-self only reconnects once a gateway socket exists: if the very
        first handshake fails (e.g. a CurlError), its reconnect path reads
        ``self.ws.sequence`` while ``ws`` is still None and dies with a misleading
        AttributeError. Retry the first connection here with a backoff; after one
        success the library's own reconnect logic takes over.
        """
        for attempt in range(1, GATEWAY_CONNECT_ATTEMPTS + 1):
            try:
                await bot.connect(reconnect=True)
                return
            except AttributeError:
                if bot.ws is not None:
                    raise  # a real AttributeError, not the library's ws=None bug
                cause = "first gateway connection failed"
            except Exception as exc:
                if bot.ws is not None or bot.is_closed():
                    raise
                cause = f"first gateway connection failed: {exc}"
            if bot.is_closed():
                return
            if attempt == GATEWAY_CONNECT_ATTEMPTS:
                raise RuntimeError(
                    f"Gateway connection failed after {attempt} attempts ({cause})"
                )
            retry = 5.0 * attempt + random.uniform(0, 3)
            app_logger.warning(
                "Bot %s...: %s; retrying in %.1fs (%d/%d)",
                token[:6], cause, retry, attempt, GATEWAY_CONNECT_ATTEMPTS,
            )
            await asyncio.sleep(retry)

    async def safe_start_bot(self, bot: Bot, token: str) -> None:
        """Wrapper that runs a bot safely, catching login errors and updating state.

        The old ``bot.start()`` equals ``login() + connect()``. Here:
        ``login()`` (HTTP) times out at ``LOGIN_TIMEOUT_SECONDS``; then
        wait for the bot to be ready up to ``READY_TIMEOUT_SECONDS`` (120s) - past that
        mark it errored and close this bot, the fleet continues. Once
        ready, the ``connect()`` loop runs long-term as before.
        """
        connect_task: asyncio.Task[Any] | None = None
        ready_task: asyncio.Task[Any] | None = None
        try:
            await asyncio.wait_for(bot.login(token), timeout=LOGIN_TIMEOUT_SECONDS)
            connect_task = asyncio.create_task(self._connect_with_retry(bot, token))
            ready_task = asyncio.create_task(bot.wait_until_ready())
            done, _pending = await asyncio.wait(
                {connect_task, ready_task},
                timeout=READY_TIMEOUT_SECONDS,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if ready_task in done:
                ready_task.result()
                await connect_task
            elif connect_task in done:
                # Disconnected/dropped before ready: cancel the ready-wait task then
                # surface the connect_task's error to the handlers below.
                ready_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await ready_task
                connect_task.result()
            else:
                bot.error = (
                    f"Bot not ready after {READY_TIMEOUT_SECONDS:.0f}s, skipping this token"
                )
                app_logger.error(
                    "Ready timeout for token %s... after %.0fs; skipping this bot, fleet continues.",
                    token[:6],
                    READY_TIMEOUT_SECONDS,
                )
                connect_task.cancel()
                ready_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.gather(
                        connect_task, ready_task, return_exceptions=True
                    )
                with contextlib.suppress(Exception):
                    await bot.close()
        except discord.LoginFailure:
            bot.error = "Token is invalid or expired"
            app_logger.error(
                "Login failed: token %s... is invalid.", token[:6]
            )
        except asyncio.TimeoutError:
            bot.error = f"Login took over {LOGIN_TIMEOUT_SECONDS:.0f}s, skipping this token"
            app_logger.error(
                "Login timeout for token %s... after %.0fs; skipping this bot.",
                token[:6],
                LOGIN_TIMEOUT_SECONDS,
            )
            with contextlib.suppress(Exception):
                await bot.close()
        except asyncio.CancelledError:
            for task in (connect_task, ready_task):
                if task is not None and not task.done():
                    task.cancel()
            raise
        except Exception as exc:
            bot.error = str(exc)
            app_logger.exception("Error running bot %s...: %s", token[:6], exc)
        finally:
            bot.notify_state_change()

    async def start_normal(
        self, channel_ids: list[int] | None = None, delay: float = 5.0
    ) -> None:
        """Normal mode: split bots evenly across the voice channels (round-robin).

        Skipped if bots are already active or another START is running
        (prevents duplicate bots when START is called twice).
        """
        if self.bots or self._starting:
            app_logger.warning(
                "Skipping START: bots are already active or starting (stop before starting again)."
            )
            return
        self._starting = True
        try:
            await self._start_normal_impl(channel_ids, delay)
        finally:
            self._starting = False

    async def _start_normal_impl(
        self, channel_ids: list[int] | None = None, delay: float = 5.0
    ) -> None:
        """Body of ``start_normal`` (past the duplicate guard)."""
        if channel_ids:
            self.channel_ids = list(channel_ids)

        if not self.channel_ids:
            app_logger.error("No voice channel configured to start.")
            return
        if not self.tokens:
            app_logger.error("No tokens yet; call load_tokens() first.")
            return

        await self._maybe_auto_filter()
        launch_tokens = self._launchable_tokens()
        if not launch_tokens:
            app_logger.error(
                "No tokens left to launch after filtering/removing locked; not starting."
            )
            return

        self.active_mode = "normal"
        self.start_timestamp = time.time()
        await self._launch_tokens_round_robin(
            launch_tokens, list(self.channel_ids), delay
        )

    async def start_auto_room(
        self, lobby_id: int, leader_count: int = 5, delay: float = 5.0
    ) -> None:
        """Auto-Room: leaders join the lobby, wait to be moved, then distribute the rest.

        Skipped if bots are already active or another START is running.
        """
        if self.bots or self._starting:
            app_logger.warning(
                "Skipping START: bots are already active or starting (stop before starting again)."
            )
            return
        self._starting = True
        try:
            await self._start_auto_room_impl(lobby_id, leader_count, delay)
        finally:
            self._starting = False

    async def _start_auto_room_impl(
        self, lobby_id: int, leader_count: int = 5, delay: float = 5.0
    ) -> None:
        """Body of ``start_auto_room`` (past the duplicate guard)."""
        # Filter tokens BEFORE picking leaders; leaders/remaining are sliced from
        # the filtered, locked-removed list.
        await self._maybe_auto_filter()
        launch_tokens = self._launchable_tokens()
        total = len(launch_tokens)
        if total < leader_count:
            app_logger.error(
                "At least %d tokens are required; %d available.", leader_count, total
            )
            return

        self.active_mode = "auto_room"
        self.start_timestamp = time.time()

        # --- Step 1: Send leaders into the lobby ---
        app_logger.info("STEP 1: Sending %d leaders into lobby %s...", leader_count, lobby_id)
        leaders: list[Bot] = []
        for i, token in enumerate(launch_tokens[:leader_count]):
            if len(token) < 5:
                continue
            bot = self._create_bot(token, lobby_id, is_leader=True)
            leaders.append(bot)
            app_logger.info("Leader %d/%d → Lobby %s", i + 1, leader_count, lobby_id)
            asyncio.create_task(self.safe_start_bot(bot, token))
            if i < leader_count - 1 and delay > 0:
                app_logger.info(
                    "Waiting %.1fs... (%d/%d)", delay, i + 1, leader_count
                )
                await asyncio.sleep(delay)

        # --- Step 2: Wait for the server bot to move the leaders to a new room ---
        app_logger.info("STEP 2: Waiting for the server bot to create a room and move leaders...")
        app_logger.info("(Timeout: %.0fs)", AUTO_ROOM_LEADER_TIMEOUT_SECONDS)

        timeout_seconds = int(AUTO_ROOM_LEADER_TIMEOUT_SECONDS)
        new_channel_id: int | None = None

        for tick in range(timeout_seconds * 2):
            await asyncio.sleep(0.5)
            for leader in leaders:
                if leader.moved_to_channel:
                    new_channel_id = leader.moved_to_channel
                    break
            if new_channel_id:
                break
            if tick > 0 and tick % 20 == 0:
                app_logger.info("... waited %ds", tick // 2)

        if new_channel_id is None:
            app_logger.error(
                "TIMEOUT! No new room detected after %.0fs (leaders may all be dead).",
                AUTO_ROOM_LEADER_TIMEOUT_SECONDS,
            )
            app_logger.warning(
                "Make sure the server bot has an auto-room on lobby join; "
                "fallback: start the remaining tokens into the lobby anyway."
            )
            # Fallback: distribute the remaining tokens (after leaders) round-robin
            # across the configured channels, including the lobby at the front.
            remaining_tokens = launch_tokens[leader_count:]
            if not remaining_tokens:
                app_logger.warning("No tokens left to distribute (fallback).")
                return
            fallback_targets = list(
                dict.fromkeys([lobby_id, *self.channel_ids])
            )
            app_logger.info(
                "Fallback: distributing %d remaining tokens into %s...",
                len(remaining_tokens),
                fallback_targets,
            )
            await self._launch_tokens_round_robin(
                remaining_tokens,
                fallback_targets,
                delay,
                first_index=leader_count,
            )
            app_logger.info(
                "DONE (fallback)! Started the remaining tokens of %d.",
                total,
            )
            return

        app_logger.info("New room detected: %s", new_channel_id)

        # Wait another 5s for all leaders to be moved
        app_logger.info("Waiting another 5s to settle...")
        await asyncio.sleep(5)

        new_rooms: list[int] = list(
            {
                leader.moved_to_channel
                for leader in leaders
                if leader.moved_to_channel
            }
        )
        app_logger.info("Total new rooms detected: %d -> %s", len(new_rooms), new_rooms)

        # --- Step 3: Distribute the remaining tokens into the new rooms ---
        remaining_tokens = launch_tokens[leader_count:]
        if not remaining_tokens:
            app_logger.warning("No tokens left to distribute.")
            return

        app_logger.info(
            "STEP 3: Distributing %d remaining tokens into %d rooms...",
            len(remaining_tokens),
            len(new_rooms),
        )
        await self._launch_tokens_round_robin(
            remaining_tokens,
            new_rooms,
            delay,
            first_index=leader_count,
        )

        app_logger.info("DONE! Distributed all %d tokens.", total)

    async def start_relay(
        self, channel_ids: list[int] | None = None, delay: float = 5.0
    ) -> None:
        """Relay mode: one bot per channel; when it is kicked, the next token takes over.

        The next bot logs in ahead of time and waits as a standby (not in voice),
        so a replacement joins within seconds. Kicked bots are logged out. Stops
        when the tokens run out.
        """
        if self.bots or self._starting:
            app_logger.warning(
                "Skipping START: bots are already active or starting (stop before starting again)."
            )
            return
        self._starting = True
        try:
            if channel_ids:
                self.channel_ids = list(channel_ids)
            if not self.channel_ids:
                app_logger.error("No voice channel configured to start.")
                return
            await self._maybe_auto_filter()
            kicked = self.load_relay_kicked()
            tokens = [t for t in self._launchable_tokens() if len(t) >= 5]
            skipped = sum(1 for t in tokens if t in kicked)
            tokens = [t for t in tokens if t not in kicked]
            if skipped:
                app_logger.info(
                    "Relay: skipping %d token(s) kicked earlier (see %s).",
                    skipped,
                    RELAY_KICKED_FILE,
                )
            if not tokens:
                app_logger.error(
                    "No tokens left to launch (all kicked or filtered); "
                    "reset the kicked list to start over."
                )
                return
            self.active_mode = "relay"
            self.start_timestamp = time.time()
            self._relay_queue = tokens
            app_logger.info(
                "Relay mode: %d token(s), one bot at a time in %d channel(s).",
                len(tokens),
                len(self.channel_ids),
            )
            self._relay_tasks = [
                asyncio.create_task(self._relay_slot(channel_id, delay))
                for channel_id in self.channel_ids
            ]
        finally:
            self._starting = False

    async def _relay_next_ready_bot(self, channel_id: int) -> Bot | None:
        """Log in queued tokens until one is ready (as a standby); None when out of tokens."""
        while self._relay_queue and self.active_mode == "relay":
            token = self._relay_queue.pop(0)
            if token in self._relay_kicked:
                continue
            bot = self._create_bot(token, channel_id)
            bot.auto_join = False
            bot.relay_role = "standby"
            run_task = asyncio.create_task(self.safe_start_bot(bot, token))
            ready_task = asyncio.create_task(bot.ready_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {run_task, ready_task}, return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                if not ready_task.done():
                    ready_task.cancel()
            if ready_task in done and not run_task.done():
                bot._relay_run_task = run_task  # type: ignore[attr-defined]
                app_logger.info(
                    "Relay standby ready: %s (%d token(s) left in queue)",
                    bot.user,
                    len(self._relay_queue),
                )
                bot.notify_state_change()
                return bot
            # Login failed; safe_start_bot already set bot.error. Try the next token.
            bot.relay_role = "out"
            bot.notify_state_change()
        return None

    async def _retire_relay_bot(self, bot: Bot, reason: str) -> None:
        """Log out a relay bot that is done (kicked or failed), keeping it listed."""
        bot.watch_voice = False
        bot.relay_role = "out"
        bot.error = reason
        with contextlib.suppress(Exception):
            await bot.close()
        bot.notify_state_change()

    async def _relay_slot(self, channel_id: int, delay: float) -> None:
        """Keep one bot in ``channel_id``, replacing it each time it is removed."""
        next_task: asyncio.Task[Bot | None] | None = None
        try:
            while self.active_mode == "relay":
                if next_task is None:
                    next_task = asyncio.create_task(self._relay_next_ready_bot(channel_id))
                bot = await next_task
                next_task = None
                if bot is None:
                    app_logger.warning(
                        "Relay: out of tokens for channel %s; nobody left to send in.",
                        channel_id,
                    )
                    return

                bot.target_channel_id = channel_id
                if not await bot.join_vc():
                    await self._retire_relay_bot(bot, bot.error or "Could not join voice")
                    continue
                bot.relay_role = "active"
                bot.auto_join = True  # rejoin by itself after a gateway re-identify
                bot.watch_for_voice_loss()
                bot.notify_state_change()

                # Warm up the replacement while this one holds the channel.
                next_task = asyncio.create_task(self._relay_next_ready_bot(channel_id))

                lost = asyncio.create_task(bot.voice_lost.wait())
                run_task: asyncio.Task[Any] = bot._relay_run_task  # type: ignore[attr-defined]
                try:
                    await asyncio.wait({lost, run_task}, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    lost.cancel()
                if self.active_mode != "relay":
                    return
                reason = (
                    f"Kicked: {bot.voice_lost_reason}"
                    if bot.voice_lost.is_set()
                    else f"Dropped: {bot.error or 'connection closed'}"
                )
                if bot.voice_lost.is_set():
                    # Remembered on disk so a restart doesn't send it in again.
                    self._remember_relay_kick(bot.token_str)
                app_logger.info("Relay: %s is out (%s); sending the next one.", bot.user, reason)
                await self._retire_relay_bot(bot, reason)
                if delay > 0:
                    await asyncio.sleep(delay)
        finally:
            # A half-started standby stays in self.bots, so stop_all() closes it.
            if next_task is not None:
                next_task.cancel()

    async def stop_all(self) -> None:
        """Close all bots and return the system to idle."""
        self.stop_soundboard_loop()
        self.active_mode = "idle"
        for task in self._relay_tasks:
            task.cancel()
        if self._relay_tasks:
            await asyncio.gather(*self._relay_tasks, return_exceptions=True)
        self._relay_tasks = []
        self._relay_queue = []
        app_logger.info("Stopping %d bots...", len(self.bots))
        if self.bots:
            await asyncio.gather(
                *(bot.close() for bot in self.bots), return_exceptions=True
            )
        self.bots.clear()
        self.active_mode = "idle"
        app_logger.info("Stopped all bots.")

    # ------------------------------------------------------------------
    # Control
    # ------------------------------------------------------------------
    async def toggle_all(
        self,
        mute_toggle: bool = False,
        cam_toggle: bool = False,
        deaf_toggle: bool = False,
    ) -> int:
        """Toggle state for all ready bots; returns the number that succeeded."""
        ready_bots = [bot for bot in self.bots if bot.is_ready()]
        app_logger.info("Found %d ready bots; starting toggle...", len(ready_bots))

        if not ready_bots:
            app_logger.warning("No bots are in the ready state.")
            return 0

        results = await asyncio.gather(
            *(
                bot.toggle_state(
                    mute=mute_toggle, deaf=deaf_toggle, video=cam_toggle
                )
                for bot in ready_bots
            )
        )
        count = sum(1 for result in results if result)
        app_logger.info("Toggled %d/%d bots successfully.", count, len(ready_bots))
        return count

    async def toggle_single(
        self,
        bot_id: int | str,
        mute: bool | None = None,
        deaf: bool | None = None,
        video: bool | None = None,
    ) -> bool:
        """Toggle state for one bot by ID/token; returns the result."""
        bot = self._find_bot(bot_id)
        if bot is None:
            app_logger.warning("Bot not found: %s", bot_id)
            return False
        return await bot.toggle_state(mute=mute, deaf=deaf, video=video)

    async def stream_single(self, bot_id: int | str, enable: bool) -> bool:
        """Toggle streaming for one bot by ID; returns the result."""
        bot = self._find_bot(bot_id)
        if bot is None:
            app_logger.warning("Bot not found: %s", bot_id)
            return False
        if not bot.is_ready():
            app_logger.warning("Bot not ready: %s", bot_id)
            return False
        return await (bot.start_stream() if enable else bot.stop_stream())

    async def stream_all(self, enable: bool) -> int:
        """Toggle streaming for all ready bots in voice."""
        targets = [bot for bot in self.bots if bot.is_ready() and bot.is_in_voice]
        count = 0
        for bot in targets:
            if await (bot.start_stream() if enable else bot.stop_stream()):
                count += 1

        app_logger.info(
            "%s stream: %d/%d bots", "Enable" if enable else "Disable", count, len(targets)
        )
        return count

    async def detect_first_emoji(
        self, channel_id: int, message_id: int
    ) -> tuple[str | None, str | None]:
        """Find the first emoji in a message via the ready bots (in order).

        Try each ready bot: ``fetch_channel`` then ``fetch_message``
        (fallback ``get_channel`` if the channel is cached / fetch fails).
        The first bot that can fetch the message wins.

        Returns ``(emoji, None)`` when an emoji is found, ``(None, "no_emoji")``
        when the message is fetched but has no emoji, and
        ``(None, "fetch_failed")`` when no bot could fetch the message.
        """
        for bot in self.bots:
            is_ready = getattr(bot, "is_ready", None)
            if callable(is_ready):
                try:
                    if not is_ready():
                        continue
                except Exception:
                    continue

            message = await self._fetch_message_via_bot(bot, channel_id, message_id)
            if message is None:
                continue

            raw_content = getattr(message, "content", "") or ""
            content = raw_content if isinstance(raw_content, str) else ""
            emoji = extract_first_emoji(content)
            if emoji is None:
                return None, "no_emoji"
            return emoji, None

        return None, "fetch_failed"

    @staticmethod
    async def _fetch_message_via_bot(
        bot: Any, channel_id: int, message_id: int
    ) -> Any | None:
        """Fetch a message via one bot; returns the message or None if the bot can't see it."""

        async def _maybe_await(value: Any) -> Any:
            return await value if inspect.isawaitable(value) else value

        candidates: list[Any] = []

        # Prefer fetch_channel; on failure fall back to get_channel (cache).
        try:
            fetched = await _maybe_await(bot.fetch_channel(channel_id))
            if fetched is not None:
                candidates.append(fetched)
        except Exception as exc:
            app_logger.warning(
                "Bot %s fetch_channel %s failed: %s",
                getattr(bot, "user", bot),
                channel_id,
                exc,
            )

        try:
            cached = bot.get_channel(channel_id)
            if cached is not None and not any(c is cached for c in candidates):
                candidates.append(cached)
        except Exception:
            pass

        for channel in candidates:
            fetch_message = getattr(channel, "fetch_message", None)
            if not callable(fetch_message):
                continue
            try:
                return await _maybe_await(fetch_message(message_id))
            except Exception as exc:
                app_logger.warning(
                    "Bot %s fetch_message %s in channel %s failed: %s",
                    getattr(bot, "user", bot),
                    message_id,
                    channel_id,
                    exc,
                )
        return None

    async def spam_reaction(self, channel_id: int, message_id: int, emoji: str) -> int:
        """Have all ready bots add a reaction; returns the number of successes."""
        ready_bots = [bot for bot in self.bots if bot.is_ready()]
        app_logger.info(
            "Found %d ready bots; adding %s...", len(ready_bots), emoji
        )

        count = 0
        for bot in ready_bots:
            try:
                # Use a direct HTTP request for speed
                await bot.http.add_reaction(channel_id, message_id, emoji)
                count += 1
                await asyncio.sleep(0.1)
            except Exception as exc:
                app_logger.error("Bot %s adding a reaction failed: %s", bot.user, exc)

        app_logger.info("Added the reaction %d/%d times.", count, len(ready_bots))
        return count

    async def rename_all(
        self,
        new_name: str,
        bot_ids: list[int | str] | None = None,
        guild_id: int | None = None,
    ) -> int:
        """Rename ready bots (all, or just ``bot_ids``); returns the number that succeeded."""
        if bot_ids is None:
            candidates = list(self.bots)
        else:
            candidates = []
            for bot_id in bot_ids:
                bot = self._find_bot(bot_id)
                if bot is None:
                    app_logger.warning("Bot not found: %s", bot_id)
                elif bot not in candidates:
                    candidates.append(bot)
        ready_bots = [bot for bot in candidates if bot.is_ready()]
        label = "default" if new_name.lower() == "reset" else new_name
        app_logger.info("Renaming %d bots -> '%s'...", len(ready_bots), label)

        count = 0
        for bot in ready_bots:
            if await bot.rename(new_name, guild_id):
                count += 1
            # Safe delay
            await asyncio.sleep(1.0)

        app_logger.info("Renamed %d/%d bots successfully.", count, len(ready_bots))
        return count

    async def rename_single(
        self, bot_id: int | str, name: str, guild_id: int | None = None
    ) -> bool:
        """Rename one bot by ID/token; returns the result."""
        bot = self._find_bot(bot_id)
        if bot is None:
            app_logger.warning("Bot not found: %s", bot_id)
            return False
        return await bot.rename(name, guild_id)

    async def move_bots(
        self, channel_id: int, bot_ids: list[int | str] | None = None
    ) -> int:
        """Move ready bots to a channel; returns the number moved successfully."""
        if bot_ids is None:
            targets = list(self.bots)
        else:
            targets = [
                bot
                for bot in (self._find_bot(bot_id) for bot_id in bot_ids)
                if bot is not None
            ]

        moved = 0
        for bot in targets:
            if not bot.is_ready():
                app_logger.warning("Skipping %s: bot not ready.", bot.token_masked)
                continue
            if await bot.join_vc(channel_id):
                moved += 1

        app_logger.info(
            "Moved %d/%d bots to channel %s", moved, len(targets), channel_id
        )
        return moved

    async def broadcast_message(self, channel_id: int, content: str) -> int:
        """Send a message with all ready bots; returns the number of sends that succeeded."""
        sent = 0
        for bot in self.bots:
            if not bot.is_ready():
                continue
            try:
                channel = bot.get_channel(channel_id)
                if channel is None:
                    channel = await bot.fetch_channel(channel_id)
                await channel.send(content)
                sent += 1
                # Small delay to avoid rate limits
                await asyncio.sleep(0.1)
            except Exception as exc:
                app_logger.error(
                    "Sending a message via %s failed: %s", bot.token_masked, exc
                )

        app_logger.info(
            "Sent a message with %d bots to channel %s", sent, channel_id
        )
        return sent

    def get_available_voice_channels(self, bot_id: int | str) -> list[dict[str, Any]]:
        """List the voice/stage channels in the guilds the bot has joined."""
        bot = self._find_bot(bot_id)
        if bot is None:
            app_logger.warning("Bot not found: %s", bot_id)
            return []

        channels: list[dict[str, Any]] = []
        for guild in bot.guilds:
            try:
                for channel in list(guild.voice_channels) + list(
                    guild.stage_channels
                ):
                    channels.append(
                        {
                            "id": str(channel.id),
                            "name": channel.name,
                            "guild_name": guild.name,
                            "user_limit": channel.user_limit,
                            "member_count": len(channel.members),
                        }
                    )
            except Exception as exc:
                app_logger.warning(
                    "Could not list the channels of guild %s: %s", guild.id, exc
                )
        return channels

    async def chat_single(self, bot_id: int | str, channel_id: int, message: str) -> bool:
        """Send a message with one bot to the given text channel."""
        bot = self._find_bot(bot_id)
        if bot is None:
            app_logger.warning("Bot not found: %s", bot_id)
            return False
        return await bot.send_message(channel_id, message)

    async def chat_all(
        self, channel_id: int, message: str, delay: float = 1.0
    ) -> int:
        """Send a message with all ready bots, pausing ``delay`` seconds between each."""
        ready_bots = [bot for bot in self.bots if bot.is_ready()]
        sent = 0
        for bot in ready_bots:
            if await bot.send_message(channel_id, message):
                sent += 1
            if delay > 0:
                await asyncio.sleep(delay)

        app_logger.info(
            "Chat all: %d/%d bots sent successfully to channel %s",
            sent,
            len(ready_bots),
            channel_id,
        )
        return sent

    def _audio_targets(self, bot_id: int | str | None) -> list[Bot]:
        """Bots that should play/stop audio: one bot by ID, or all ready bots in voice."""
        if bot_id:
            bot = self._find_bot(bot_id)
            if bot is None:
                app_logger.warning("Bot not found: %s", bot_id)
                return []
            return [bot]
        return [bot for bot in self.bots if bot.is_ready() and bot.is_in_voice]

    async def play_audio(
        self, bot_id: int | str | None, path: str | Path, volume: float = 1.0,
        *, from_playlist: bool = False,
    ) -> tuple[int, int]:
        """Play an audio file with one bot or all bots in voice.

        Returns ``(bots that played successfully, target bots)``. A manual play (not
        from a playlist) cancels the running playlist.
        """
        if not from_playlist:
            self.cancel_playlist()
            self.cancel_music()
        targets = self._audio_targets(bot_id)
        if not targets:
            return 0, 0
        results = await asyncio.gather(
            *(bot.play_audio(path, volume) for bot in targets),
            return_exceptions=True,
        )
        played = sum(1 for result in results if result is True)
        app_logger.info(
            "Played audio %s: %d/%d bots", Path(path).name, played, len(targets)
        )
        cleanup_audio_cache()
        return played, len(targets)

    def start_playlist(
        self, bot_id: int | str | None, items: list[tuple[Path, str, str]], volume: float = 1.0
    ) -> int:
        """Play ``items`` = [(path, file_id, display name)] in order; returns the target bot count."""
        self.cancel_playlist()
        self.cancel_music()
        targets = self._audio_targets(bot_id)
        if not targets or not items:
            return len(targets)
        self._playlist_task = asyncio.create_task(self._run_playlist(bot_id, items, volume))
        return len(targets)

    def cancel_playlist(self) -> None:
        task = self._playlist_task
        self._playlist_task = None
        if task is not None and not task.done():
            task.cancel()
        if self.playlist is not None:
            self.playlist = None
            self._notify_summary()

    def _notify_summary(self) -> None:
        """Push a fresh summary to the dashboard (listeners only need to know something changed)."""
        if self.bots:
            self.bots[0].notify_state_change()

    async def _run_playlist(
        self, bot_id: int | str | None, items: list[tuple[Path, str, str]], volume: float
    ) -> None:
        total = len(items)
        try:
            for index, (path, file_id, name) in enumerate(items):
                if not path.is_file():
                    app_logger.warning("Playlist: skipping %s (file gone)", name)
                    continue
                with contextlib.suppress(OSError):
                    os.utime(path)  # in use: don't let cache cleanup remove it
                self.playlist = {"index": index, "total": total, "file_id": file_id, "name": name}
                played, targets = await self.play_audio(bot_id, path, volume, from_playlist=True)
                if targets == 0:
                    break
                if played == 0:
                    continue
                await asyncio.sleep(0.5)  # let voice start playing
                while any(bot.is_playing for bot in self._audio_targets(bot_id)):
                    await asyncio.sleep(0.25)
            app_logger.info("Playlist finished (%d files).", total)
        except asyncio.CancelledError:
            app_logger.info("Stopped the playlist.")
            raise
        finally:
            if self._playlist_task is asyncio.current_task():
                self._playlist_task = None
                self.playlist = None
                self._notify_summary()

    # ------------------------------------------------------------------
    # Music queue
    # ------------------------------------------------------------------
    def queue_music(
        self,
        bot_id: int | str | None,
        track: dict[str, Any],
        volume: float = 1.0,
        play_now: bool = False,
    ) -> int:
        """Add a resolved track (title/url/duration) to the music queue; returns target bots.

        ``play_now`` puts it first and skips whatever is playing; otherwise it waits its turn.
        """
        targets = self._audio_targets(bot_id)
        if not targets:
            return 0
        self.cancel_playlist()
        item = {
            "title": str(track.get("title") or track.get("url")),
            "url": str(track["url"]),
            "duration": track.get("duration"),
            "thumbnail": track.get("thumbnail"),
            "bot_id": bot_id,
            "volume": volume,
        }
        if play_now:
            self.music_queue.insert(0, item)
        else:
            self.music_queue.append(item)
        if self._music_task is None or self._music_task.done():
            self._music_task = asyncio.create_task(self._run_music())
        elif play_now:
            self._skip_current_music()
        else:
            self._prefetch_next_music()
        self._notify_summary()
        return len(targets)

    def skip_music(self) -> bool:
        """Skip to the next song in the queue; False if no song is playing."""
        if self.music_now is None:
            return False
        self._skip_current_music()
        return True

    def remove_music(self, index: int) -> bool:
        """Remove the queued song at ``index`` (0 = the next one)."""
        if not 0 <= index < len(self.music_queue):
            return False
        self.music_queue.pop(index)
        self._notify_summary()
        return True

    def cancel_music(self) -> None:
        """Stop the music queue and forget it (the current song is stopped by the caller)."""
        task = self._music_task
        self._music_task = None
        if task is not None and not task.done():
            task.cancel()
        for prefetch in self._music_prefetch.values():
            prefetch.cancel()
        self._music_prefetch.clear()
        if self.music_now is not None or self.music_queue:
            self.music_now = None
            self.music_queue = []
            self._notify_summary()

    def _skip_current_music(self) -> None:
        self._music_skip.set()
        if self.music_now is not None and self.music_now.get("status") == "playing":
            for bot in self._audio_targets(self.music_now.get("bot_id")):
                bot.stop_audio()

    async def _music_wait_skip(self, seconds: float) -> bool:
        """Sleep up to ``seconds``; True as soon as the song is skipped."""
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._music_skip.wait(), seconds)
        return self._music_skip.is_set()

    def _music_download(self, item: dict[str, Any]) -> asyncio.Task:
        from core import music  # lazy: core.music imports this module

        task = self._music_prefetch.pop(item["url"], None)
        if task is None or (task.done() and (task.cancelled() or task.exception())):
            task = asyncio.create_task(
                music.download(item["url"], item.get("title"), item.get("duration"))
            )
        return task

    def _prefetch_next_music(self) -> None:
        """Download the next song while the current one plays, for a short gap."""
        if self.music_queue:
            item = self.music_queue[0]
            if item["url"] not in self._music_prefetch:
                self._music_prefetch[item["url"]] = self._music_download(item)

    async def _run_music(self) -> None:
        try:
            while self.music_queue:
                item = self.music_queue.pop(0)
                self._music_skip.clear()
                self.music_now = {**item, "status": "downloading"}
                self._notify_summary()
                try:
                    path, info = await self._music_download(item)
                except Exception as exc:
                    app_logger.error("Music: skipping %s: %s", item["title"], exc)
                    self.music_error = {
                        "title": item["title"],
                        "message": str(exc),
                        "at": time.time(),
                    }
                    self._notify_summary()
                    continue
                if self._music_skip.is_set():
                    continue  # skipped while it was loading
                self.music_now = {
                    **item,
                    "status": "playing",
                    "started_at": time.time(),
                    "source": info.get("source"),
                }
                if info.get("source") == "SoundCloud":
                    app_logger.info(
                        "Music: playing %s from SoundCloud (%s)", item["title"], info.get("title")
                    )
                played, targets = await self.play_audio(
                    item["bot_id"], path, item["volume"], from_playlist=True
                )
                self._notify_summary()
                if targets == 0:
                    app_logger.warning("Music: no bot in voice; stopping the queue.")
                    break
                if played == 0:
                    continue
                self._prefetch_next_music()
                if await self._music_wait_skip(0.5):  # let voice start playing
                    continue
                while any(bot.is_playing for bot in self._audio_targets(item["bot_id"])):
                    if await self._music_wait_skip(0.25):
                        break
            app_logger.info("Music queue finished.")
        except asyncio.CancelledError:
            raise
        finally:
            if self._music_task is asyncio.current_task():
                self._music_task = None
                self.music_now = None
                self.music_queue = []
                self._notify_summary()

    def stop_audio(self, bot_id: int | str | None) -> int:
        """Stop audio on one bot or all bots; returns the number stopped."""
        self.cancel_playlist()
        self.cancel_music()
        if bot_id:
            targets = self._audio_targets(bot_id)
        else:
            targets = list(self.bots)
        return sum(1 for bot in targets if bot.stop_audio())

    async def soundboard_sounds(self, bot_id: int | str | None) -> dict[str, Any] | None:
        """Soundboard list, fetched via the given bot or the first bot in voice."""
        targets = self._audio_targets(bot_id)
        if not targets:
            return None
        return await targets[0].fetch_soundboard_sounds()

    async def play_soundboard(
        self, bot_id: int | str | None, sound_id: int | str, source_guild_id: int | str | None
    ) -> tuple[int, int]:
        """Play the soundboard with one bot or all bots in voice; returns ``(succeeded, targets)``."""
        targets = self._audio_targets(bot_id)
        if not targets:
            return 0, 0
        results = await asyncio.gather(
            *(bot.play_soundboard(sound_id, source_guild_id) for bot in targets),
            return_exceptions=True,
        )
        played = sum(1 for result in results if result is True)
        app_logger.info("Soundboard %s: %d/%d bot", sound_id, played, len(targets))
        return played, len(targets)

    def start_soundboard_loop(
        self,
        bot_id: int | str | None,
        sound_id: int | str,
        source_guild_id: int | str | None,
        count: int,
        interval: float,
        name: str | None = None,
    ) -> int:
        """Play the soundboard ``count`` times, ``interval`` seconds apart (runs in the background).

        Returns the target bot count (0 = no bots in voice). Any previous loop is stopped.
        """
        targets = self._audio_targets(bot_id)
        if not targets:
            return 0
        self.stop_soundboard_loop()
        progress = {
            "running": True, "done": 0, "total": count, "played": 0,
            "targets": len(targets), "sound_id": str(sound_id), "name": name, "error": None,
        }
        self.soundboard_progress = progress

        async def run() -> None:
            try:
                for index in range(count):
                    played, total = await self.play_soundboard(bot_id, sound_id, source_guild_id)
                    progress["done"] = index + 1
                    progress["played"] += played
                    progress["targets"] = total
                    if total == 0:
                        progress["error"] = "No bots left in voice"
                        break
                    if played == 0:
                        errors = {b.error for b in self._audio_targets(bot_id) if b.error}
                        progress["error"] = next(iter(errors), "Soundboard failed")
                        break
                    if index + 1 < count:
                        await asyncio.sleep(interval)
            except asyncio.CancelledError:
                progress["error"] = "Stopped"
                raise
            finally:
                progress["running"] = False
                app_logger.info(
                    "Soundboard loop done: %d/%d times (%s)",
                    progress["done"], count, progress["error"] or "ok",
                )

        self._soundboard_task = asyncio.create_task(run())
        app_logger.info(
            "Soundboard loop %d times, %.1fs apart, %d bots: %s", count, interval, len(targets), name or sound_id
        )
        return len(targets)

    def stop_soundboard_loop(self) -> bool:
        task = self._soundboard_task
        self._soundboard_task = None
        if task is not None and not task.done():
            task.cancel()
            return True
        return False

    # ------------------------------------------------------------------
    # Overview
    # ------------------------------------------------------------------
    def get_summary(self) -> dict[str, Any]:
        """Return the system overview for the dashboard API."""
        ready_bots = sum(1 for bot in self.bots if bot.is_ready())
        bots_in_voice = sum(1 for bot in self.bots if bot.is_in_voice)
        leaders = sum(1 for bot in self.bots if bot.is_leader)

        return {
            "active_mode": self.active_mode,
            "start_timestamp": self.start_timestamp,
            "uptime_seconds": round(time.time() - self.start_timestamp, 1),
            "tokens_file": self.tokens_file,
            "total_tokens": len(self.tokens),
            "total_bots": len(self.bots),
            "ready_bots": ready_bots,
            "bots_in_voice": bots_in_voice,
            "leaders": leaders,
            "channel_ids": list(self.channel_ids),
            "tokens_health": self.get_tokens_health_summary(),
            "playlist": self.playlist,
            "music": {
                "error": self.music_error,
                "now": self.music_now,
                "queue": [
                    {"title": item["title"], "duration": item.get("duration")}
                    for item in self.music_queue
                ],
            },
            "relay_kicked": len(self._relay_kicked),
            "bots": [bot.to_dict() for bot in self.bots],
        }


bot_manager = BotManager()

__all__ = ["Bot", "BotManager", "BotState", "StateListener", "bot_manager"]
