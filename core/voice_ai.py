"""Voice AI: the bot listens in voice -> AI answers per instructions -> reads the answer aloud.

Hai provider:

* ``groq`` (default, fast): Whisper turns speech -> text, then an LLM
    (Llama/Qwen...) answers. Usually ~1 s for both steps.
* ``gemini``: send audio straight to Gemini, get JSON ``{"transcript", "reply"}``.

The answer is read aloud with edge-tts (free neural voices) or the OS TTS.
Config is stored in ``voice_ai.json``.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import platform
import re
import secrets
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import aiohttp

from core.engine import (
    _DATA_DIR,
    AUDIO_CACHE_DIR,
    bot_manager,
    detect_tts_language,
    synthesize_tts,
)
from core.logger import app_logger
from core.voice_hub import receiver_hub
from core.voice_recv import VoiceReceiver

if TYPE_CHECKING:
    from core.engine import Bot

CONFIG_FILE = _DATA_DIR / "voice_ai.json"
CLIPS_DIR = _DATA_DIR / "voice_clips"

GROQ_URL = "https://api.groq.com/openai/v1"
GROQ_DEFAULT_MODEL = "openai/gpt-oss-120b"
GROQ_FALLBACK_MODEL = "qwen/qwen3.8-27b"
# Preference order when the configured model is no longer on Groq (auto-detected via /models).
GROQ_PREFERRED = ("openai/gpt-oss-120b", "qwen/", "openai/gpt-oss-20b", "llama", "moonshotai/", "meta-llama/llama-4")
GROQ_NON_CHAT = ("whisper", "guard", "orpheus", "playai", "tts", "allam", "compound")
GROQ_STT_MODEL = "whisper-large-v3-turbo"
# Local Whisper: "small" ~0.3 s/utterance on Apple M-series (CPU Windows ~0.5-1.5 s);
# "large-v3-turbo" is more accurate but much slower on CPU.
LOCAL_STT_MODEL = "small"

GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
GEMINI_DEFAULT_MODEL = "gemini-flash-latest"
GEMINI_FALLBACK_MODEL = "gemini-flash-lite-latest"

REQUEST_TIMEOUT = 20.0
HISTORY_TURNS = 10
EVENTS_KEPT = 30
MAX_CLIPS_KEPT = 50
PENDING_MAX_AGE = 8.0  # drop an utterance waiting longer than this (stale)
SKIP_TOKEN = "<skip>"
# edge-tts is usually ~1.5 s; slower than this falls back to the system TTS.
EDGE_TIMEOUT = 4.0

PIPER_DIR = _DATA_DIR / "piper_voices"
# Default Piper voice per language (offline, ~0.2 s); downloaded on first use (~60 MB).
PIPER_VOICES = {
    "ru": "ru_RU-irina-medium",
    "en": "en_US-amy-medium",
}

# Default edge-tts voice per language.
EDGE_VOICES = {
    "ru": "ru-RU-SvetlanaNeural",
    "en": "en-US-JennyNeural",
}

# Whisper tends to "hallucinate" these phrases on noise / silence.
WHISPER_HALLUCINATIONS = (
    "продолжение следует",
    "субтитры",
    "редактор субтитров",
    "спасибо за просмотр",
    "thanks for watching",
    "thank you for watching",
    "subscribe",
    "amara.org",
    "dimatorzok",
)

SPOKEN_RULES = (
    "You are a participant in a Discord voice chat. Your answer will be spoken aloud "
    "with text-to-speech, so write plain spoken sentences: no markdown, no emojis, no "
    "lists, usually one or two short sentences. Answer in the language the person "
    "spoke unless the instructions say otherwise."
)

GROQ_RULES = (
    SPOKEN_RULES
    + " Each user message is a speech-to-text transcript in the form 'Name: text'; it "
    "may contain recognition mistakes. If the message is noise, unintelligible, or the "
    f"instructions say you should not respond to it, reply with exactly {SKIP_TOKEN}"
)

GEMINI_RULES = (
    SPOKEN_RULES
    + " Each user message contains an audio clip of one person speaking (their name is "
    "given). Return JSON with 'transcript' (what the person said, verbatim) and 'reply' "
    "(what you say back). If the clip has no intelligible speech, or the instructions "
    "say you should not respond to it, set 'reply' to an empty string."
)

RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {"transcript": {"type": "STRING"}, "reply": {"type": "STRING"}},
    "required": ["transcript", "reply"],
}

SECRET_FIELDS = ("api_key", "groq_api_key")


@dataclass
class VoiceAIConfig:
    provider: str = "groq"  # "groq" | "gemini"
    groq_api_key: str = ""
    groq_model: str = GROQ_DEFAULT_MODEL
    stt_model: str = GROQ_STT_MODEL
    stt_engine: str = "local"  # "local" (mlx-whisper, free, unlimited) | "groq"
    local_stt_model: str = LOCAL_STT_MODEL
    api_key: str = ""  # Gemini
    model: str = GEMINI_DEFAULT_MODEL  # Gemini
    instructions: str = "You are a friendly, witty member of this voice chat."
    wake_words: str = ""  # e.g. "dash" - only answer when the sentence contains it (empty = always)
    # After the bot answers someone, that person may keep talking without naming it for N seconds.
    followup_seconds: float = 20.0
    allowed_user_ids: list[str] = field(default_factory=list)  # empty = everyone
    auto_reply: bool = True  # False = only listen/record (test mode)
    save_clips: bool = False
    tts_engine: str = "piper"  # "piper" | "edge" | "system"
    tts_language: str = "auto"
    tts_voice: str = ""
    volume: float = 1.0
    silence_seconds: float = 0.6

    @classmethod
    def load(cls) -> "VoiceAIConfig":
        cfg = cls()
        try:
            data = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
        except FileNotFoundError:
            data = {}
        except Exception as exc:
            app_logger.warning("Could not read %s: %s", CONFIG_FILE.name, exc)
            data = {}
        for key, value in data.items():
            if hasattr(cfg, key):
                setattr(cfg, key, value)
        cfg.api_key = cfg.api_key or os.getenv("GEMINI_API_KEY", "")
        cfg.groq_api_key = cfg.groq_api_key or os.getenv("GROQ_API_KEY", "")
        return cfg

    def save(self) -> None:
        CONFIG_FILE.write_text(json.dumps(asdict(self), ensure_ascii=False, indent=2), encoding="utf-8")
        with contextlib.suppress(Exception):
            os.chmod(CONFIG_FILE, 0o600)

    def public(self) -> dict[str, Any]:
        data = asdict(self)
        data["local_stt_model"] = _local_size(self)
        data["local_stt_backend"] = local_stt_backend()
        for name in SECRET_FIELDS:
            key = data.pop(name)
            data[f"has_{name}"] = bool(key)
            data[f"{name}_masked"] = ("••••" + key[-4:]) if key else ""
        return data

    @property
    def active_key(self) -> str:
        return self.groq_api_key if self.provider == "groq" else self.api_key

    @property
    def stt_language(self) -> str | None:
        return self.tts_language if self.tts_language in EDGE_VOICES else None


class AIError(RuntimeError):
    def __init__(self, message: str, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


def error_text(exc: BaseException) -> str:
    if isinstance(exc, asyncio.TimeoutError):
        return f"The AI did not answer within {REQUEST_TIMEOUT:.0f}s (timeout)"
    return str(exc) or type(exc).__name__


# ----------------------------------------------------------------------
# HTTP: one shared session (keeps connections alive, no TLS handshake each time)
# ----------------------------------------------------------------------
_session: aiohttp.ClientSession | None = None


def _http() -> aiohttp.ClientSession:
    global _session
    if _session is None or _session.closed:
        _session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT))
    return _session


async def _check(resp: aiohttp.ClientResponse, service: str, model: str) -> Any:
    text = await resp.text()
    if resp.status == 200:
        return json.loads(text)
    try:
        err = json.loads(text)["error"]
        message = err.get("message") if isinstance(err, dict) else str(err)
        code = err.get("code") if isinstance(err, dict) else None
    except Exception:
        message, code = text[:300], None
    hint = {
        401: "API key rejected",
        403: "API key rejected",
        404: f"model '{model}' not found — change the model name",
        413: "audio too long",
        429: "free quota / rate limit reached, wait a bit",
    }.get(resp.status, "")
    retryable = resp.status in (404, 429, 500, 502, 503, 504) or code == "model_decommissioned"
    raise AIError(f"{service} HTTP {resp.status}: {message}" + (f" ({hint})" if hint else ""), retryable)


async def _with_fallback(primary: str, fallback: str, call: Any) -> tuple[Any, str]:
    """Call ``call(model)``; on overload/timeout/broken model, try ``fallback``."""
    models = [primary] + ([fallback] if fallback and fallback != primary else [])
    last: BaseException | None = None
    for model in models:
        try:
            return await call(model), model
        except asyncio.TimeoutError as exc:
            last = exc
        except AIError as exc:
            if not exc.retryable:
                raise
            last = exc
        app_logger.warning("Model %s failed (%s), trying another model...", model, error_text(last))
    assert last is not None
    raise last


# ----------------------------------------------------------------------
# Groq: Whisper + chat
# ----------------------------------------------------------------------
async def groq_transcribe(cfg: VoiceAIConfig, wav: bytes, prompt: str = "") -> str:
    """Whisper on Groq; drops segments Whisper thinks have no speech."""
    form = aiohttp.FormData()
    form.add_field("file", wav, filename="speech.wav", content_type="audio/wav")
    form.add_field("model", cfg.stt_model.strip() or GROQ_STT_MODEL)
    form.add_field("response_format", "verbose_json")
    form.add_field("temperature", "0")
    if cfg.stt_language:
        form.add_field("language", cfg.stt_language)
    if prompt:
        form.add_field("prompt", prompt[:200])
    headers = {"Authorization": f"Bearer {cfg.groq_api_key}"}
    async with _http().post(f"{GROQ_URL}/audio/transcriptions", data=form, headers=headers) as resp:
        data = await _check(resp, "Groq STT", cfg.stt_model)

    return _clean_transcript(data)


def _clean_transcript(data: dict[str, Any]) -> str:
    """Drop segments Whisper thinks have no speech, plus the usual "hallucinated" phrases."""
    segments = data.get("segments")
    if segments:
        kept = [
            seg.get("text", "")
            for seg in segments
            if seg.get("no_speech_prob", 0) < 0.6 and seg.get("avg_logprob", 0) > -1.0
        ]
        text = "".join(kept).strip()
    else:
        text = str(data.get("text", "")).strip()
    raw = " ".join(str(seg.get("text", "")).strip() for seg in segments) if segments else text
    lowered = text.lower()
    if any(phrase in lowered for phrase in WHISPER_HALLUCINATIONS) or not re.search(r"\w", text):
        text = ""
    if not text and re.search(r"\w", raw or ""):
        app_logger.info("Whisper skipped (suspected noise / low confidence): %s", raw[:120])
    return text


# ----------------------------------------------------------------------
# Local Whisper: doesn't use Groq requests
#   * Mac Apple Silicon: mlx-whisper (GPU Metal)
#   * Windows / Linux / Intel Mac: faster-whisper (CUDA if available, else CPU int8)
# ----------------------------------------------------------------------
_local_stt_lock = asyncio.Lock()
_local_stt_failed: str | None = None  # reason it's unusable (so we log it only once)
_fw_models: dict[str, Any] = {}
_fw_cuda_broken = False  # CUDA hung/failed at runtime -> use CPU from then on
# Max time for one utterance (longer on first run, which downloads/loads the model).
LOCAL_STT_TIMEOUT = 10.0
LOCAL_STT_FIRST_TIMEOUT = 300.0
_local_loaded: set[str] = set()

USE_MLX = sys.platform == "darwin" and platform.machine() == "arm64"
LOCAL_STT_SIZES = ("small", "large-v3-turbo")
MLX_REPOS = {
    "small": "mlx-community/whisper-small-mlx",
    "large-v3-turbo": "mlx-community/whisper-large-v3-turbo",
}


def _local_size(cfg: VoiceAIConfig) -> str:
    """Generic model name ("small" / "large-v3-turbo"); also accepts old mlx repo names."""
    name = (cfg.local_stt_model or "").strip().lower()
    for size in reversed(LOCAL_STT_SIZES):
        if size in name:
            return size
    return LOCAL_STT_MODEL


def local_stt_backend() -> str:
    return "mlx-whisper" if USE_MLX else "faster-whisper"


def _wav_to_float(wav: bytes) -> Any:
    import io
    import wave

    import numpy as np

    with wave.open(io.BytesIO(wav)) as reader:
        frames = reader.readframes(reader.getnframes())
    return np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0


def _mlx_transcribe(size: str, wav: bytes, language: str | None, prompt: str) -> dict[str, Any]:
    import mlx_whisper

    return mlx_whisper.transcribe(
        _wav_to_float(wav),
        path_or_hf_repo=MLX_REPOS[size],
        language=language,
        initial_prompt=prompt or None,
        condition_on_previous_text=False,
        verbose=None,
    )


def _fw_model(size: str) -> Any:
    key = f"{size}:{'cpu' if _fw_cuda_broken else 'auto'}"
    model = _fw_models.get(key)
    if model is not None:
        return model
    from faster_whisper import WhisperModel

    try:
        import ctranslate2

        cuda = not _fw_cuda_broken and ctranslate2.get_cuda_device_count() > 0
    except Exception:
        cuda = False
    if cuda:
        try:
            model = WhisperModel(size, device="cuda", compute_type="float16")
            # Loading a model doesn't guarantee it runs (missing cuBLAS/cuDNN only
            # errors at runtime): try a short silent clip right away.
            import numpy as np

            segments, _ = model.transcribe(np.zeros(16000, dtype=np.float32), beam_size=1, language="en")
            list(segments)
            app_logger.info("Local Whisper %s running on GPU (CUDA).", size)
        except Exception as exc:  # missing cuBLAS/cuDNN... -> CPU
            app_logger.warning("Could not use CUDA for Whisper (%s), running on CPU.", error_text(exc))
            model = None
    if model is None:
        threads = max(1, min(8, (os.cpu_count() or 4)))
        model = WhisperModel(size, device="cpu", compute_type="int8", cpu_threads=threads)
        app_logger.info("Local Whisper %s running on CPU (%d threads).", size, threads)
    _fw_models[key] = model
    return model


def _fw_transcribe(size: str, wav: bytes, language: str | None, prompt: str) -> dict[str, Any]:
    model = _fw_model(size)
    segments, _info = model.transcribe(
        _wav_to_float(wav),
        language=language,
        initial_prompt=prompt or None,
        beam_size=1,
        condition_on_previous_text=False,
        vad_filter=False,
    )
    return {
        "segments": [
            {"text": seg.text, "no_speech_prob": seg.no_speech_prob, "avg_logprob": seg.avg_logprob}
            for seg in segments
        ]
    }


async def local_transcribe(cfg: VoiceAIConfig, wav: bytes, prompt: str = "") -> str:
    global _fw_cuda_broken
    size = _local_size(cfg)
    run = _mlx_transcribe if USE_MLX else _fw_transcribe
    first = size not in _local_loaded
    if first:
        app_logger.info("Loading local Whisper %s (%s; downloads the model on first run)...", size, local_stt_backend())
    timeout = LOCAL_STT_FIRST_TIMEOUT if first else LOCAL_STT_TIMEOUT
    async with _local_stt_lock:  # one model, one turn at a time
        started = time.monotonic()
        try:
            data = await asyncio.wait_for(
                asyncio.to_thread(run, size, wav, cfg.stt_language, prompt[:200]), timeout
            )
        except asyncio.TimeoutError:
            # The thread hung (usually a GPU driver) and can't be stopped: drop that model,
            # use CPU next time; let Groq handle this utterance.
            if not USE_MLX and not _fw_cuda_broken:
                _fw_cuda_broken = True
                app_logger.warning("Local Whisper hung for over %.0fs - switching to CPU.", timeout)
            _local_loaded.discard(size)
            raise
    if first:
        _local_loaded.add(size)
        app_logger.info("Local Whisper %s ready (%.1fs).", size, time.monotonic() - started)
    return _clean_transcript(data)


async def transcribe(cfg: VoiceAIConfig, wav: bytes, prompt: str = "") -> tuple[str, str]:
    """Turn speech -> text; returns ``(text, engine)``. Falls back to Groq if local fails."""
    global _local_stt_failed
    if cfg.stt_engine == "local" and _local_stt_failed is None:
        try:
            return await local_transcribe(cfg, wav, prompt), "local"
        except ImportError as exc:
            _local_stt_failed = f"{local_stt_backend()} not installed ({exc})"
            app_logger.warning("Local Whisper unavailable: %s - using Groq.", _local_stt_failed)
        except asyncio.TimeoutError:
            app_logger.warning("Local Whisper too slow, using Groq for this utterance.")
        except Exception as exc:
            app_logger.warning("Local Whisper error (%s), using Groq this time.", error_text(exc))
    if not cfg.groq_api_key:
        raise AIError("A Groq API key is required (local Whisper is unavailable)")
    return await groq_transcribe(cfg, wav, prompt), "groq"


async def groq_pick_model(cfg: VoiceAIConfig, exclude: set[str]) -> str | None:
    """Pick an available Groq chat model per ``GROQ_PREFERRED``."""
    headers = {"Authorization": f"Bearer {cfg.groq_api_key}"}
    async with _http().get(f"{GROQ_URL}/models", headers=headers) as resp:
        data = await _check(resp, "Groq", "models")
    ids = [
        m["id"] for m in data.get("data", [])
        if m.get("active", True) and m["id"] not in exclude
        and not any(tag in m["id"].lower() for tag in GROQ_NON_CHAT)
    ]
    for prefix in GROQ_PREFERRED:
        for model_id in ids:
            if model_id.startswith(prefix):
                return model_id
    return ids[0] if ids else None


def _identity(name: str | None) -> str:
    if not name:
        return ""
    return (
        f" Your name in this chat is {name}; when people address {name} they are "
        "talking to you. Don't call other people by your own name."
    )


async def groq_chat(
    cfg: VoiceAIConfig, messages: list[dict[str, str]], my_name: str | None = None
) -> tuple[str, str]:
    """Chat completion on Groq; returns ``(reply, model)`` (empty reply = no answer)."""
    system = GROQ_RULES + _identity(my_name)
    if cfg.instructions.strip():
        system += "\n\nInstructions from the owner:\n" + cfg.instructions.strip()
    headers = {"Authorization": f"Bearer {cfg.groq_api_key}"}

    async def call(model: str) -> str:
        body: dict[str, Any] = {
            "model": model,
            "messages": [{"role": "system", "content": system}] + messages,
            "max_completion_tokens": 400,
            "temperature": 0.8,
        }
        # "Reasoning" model: think as little as possible to answer fast.
        if model.startswith("openai/gpt-oss"):
            body.update(reasoning_effort="low", include_reasoning=False)
        elif model.startswith("qwen/qwen3"):
            body["reasoning_effort"] = "none"
        async with _http().post(f"{GROQ_URL}/chat/completions", json=body, headers=headers) as resp:
            data = await _check(resp, "Groq", model)
        return str(data["choices"][0]["message"].get("content") or "")

    primary = cfg.groq_model.strip() or GROQ_DEFAULT_MODEL
    try:
        reply, model = await _with_fallback(primary, GROQ_FALLBACK_MODEL, call)
    except AIError as exc:
        if "404" not in str(exc):
            raise
        # Both models were removed by Groq: auto-pick another available chat model.
        found = await groq_pick_model(cfg, exclude={primary, GROQ_FALLBACK_MODEL})
        if found is None:
            raise
        app_logger.warning("Groq model %s is gone; auto-switching to %s.", primary, found)
        reply, model = await call(found), found
        cfg.groq_model = found
        with contextlib.suppress(Exception):
            cfg.save()
    # "Thinking" models (e.g. qwen3) may include <think>...</think>.
    reply = re.sub(r"<think>.*?</think>", "", reply, flags=re.S).strip()
    if SKIP_TOKEN in reply or reply.strip(" .<>").lower() == "skip" or not re.search(r"\w", reply):
        reply = ""
    return reply, model


# ----------------------------------------------------------------------
# Gemini: audio directly
# ----------------------------------------------------------------------
async def gemini_ask(
    cfg: VoiceAIConfig, speaker: str, wav: bytes, history: list[dict[str, str]],
    my_name: str | None = None,
) -> tuple[str, str, str]:
    """Returns ``(transcript, reply, model)``."""
    system = GEMINI_RULES + _identity(my_name)
    if cfg.instructions.strip():
        system += "\n\nInstructions from the owner:\n" + cfg.instructions.strip()
    contents = [
        {"role": "model" if m["role"] == "assistant" else "user", "parts": [{"text": m["content"]}]}
        for m in history
    ]
    contents.append({
        "role": "user",
        "parts": [
            {"text": f"Speaker: {speaker}"},
            {"inline_data": {"mime_type": "audio/wav", "data": base64.b64encode(wav).decode()}},
        ],
    })
    body = {
        "system_instruction": {"parts": [{"text": system}]},
        "contents": contents,
        "generationConfig": {
            "responseMimeType": "application/json",
            "responseSchema": RESPONSE_SCHEMA,
            "temperature": 0.8,
        },
    }
    headers = {"x-goog-api-key": cfg.api_key}

    async def call(model: str) -> dict[str, Any]:
        async with _http().post(GEMINI_URL.format(model=model), json=body, headers=headers) as resp:
            return await _check(resp, "Gemini", model)

    data, model = await _with_fallback(cfg.model.strip() or GEMINI_DEFAULT_MODEL, GEMINI_FALLBACK_MODEL, call)
    try:
        parts = data["candidates"][0]["content"]["parts"]
        raw = "".join(p.get("text", "") for p in parts if not p.get("thought"))
        result = json.loads(raw)
    except Exception as exc:
        reason = (data.get("promptFeedback") or {}).get("blockReason")
        raise AIError(f"Unexpected Gemini response{f' (blocked: {reason})' if reason else ''}") from exc
    return str(result.get("transcript", "")).strip(), str(result.get("reply", "")).strip(), model


# ----------------------------------------------------------------------
# TTS
# ----------------------------------------------------------------------
_piper_cache: dict[str, Any] = {}
_piper_lock = asyncio.Lock()


def is_piper_voice(voice: str | None) -> bool:
    """Whether the name looks like a Piper voice (e.g. ``en_US-amy-medium``)."""
    return bool(re.fullmatch(r"[a-z]{2,3}_[A-Z]{2}-[\w]+-(x_low|low|medium|high)", (voice or "").strip()))


def _piper_voice_name(cfg: VoiceAIConfig, language: str) -> str:
    voice = cfg.tts_voice.strip()
    if is_piper_voice(voice):
        return voice
    return PIPER_VOICES.get(language, PIPER_VOICES["en"])


def _piper_load(name: str) -> Any:
    from piper_tts import PiperVoice
    from piper_tts.download_voices import download_voice

    model = PIPER_DIR / f"{name}.onnx"
    if not model.exists() or not model.with_suffix(".onnx.json").exists():
        app_logger.info("Downloading the Piper voice %s (~60 MB, first time only)...", name)
        PIPER_DIR.mkdir(parents=True, exist_ok=True)
        download_voice(name, PIPER_DIR)
    return PiperVoice.load(str(model))


async def _piper_voice(name: str) -> Any:
    async with _piper_lock:
        voice = _piper_cache.get(name)
        if voice is None:
            voice = await asyncio.to_thread(_piper_load, name)
            _piper_cache[name] = voice
        return voice


def _piper_synth(voice: Any, text: str, out: Path) -> None:
    import wave

    with wave.open(str(out), "wb") as wav:
        voice.synthesize_wav(text, wav)


async def piper_tts(text: str, voice_name: str | None = None, language: str | None = None) -> Path:
    """Read ``text`` with Piper to a WAV file. Raises if Piper fails."""
    if not is_piper_voice(voice_name):
        lang = (language or "auto").lower()
        if lang not in PIPER_VOICES:
            lang = detect_tts_language(text) or "en"
        voice_name = PIPER_VOICES.get(lang, PIPER_VOICES["en"])
    voice = await _piper_voice(voice_name.strip())
    AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    out = AUDIO_CACHE_DIR / f"tts-{int(time.time() * 1000)}-{secrets.token_hex(3)}.wav"
    await asyncio.to_thread(_piper_synth, voice, text, out)
    if not out.exists() or out.stat().st_size <= 44:
        out.unlink(missing_ok=True)
        raise RuntimeError("Piper returned an empty file")
    return out


async def speak_file(cfg: VoiceAIConfig, text: str) -> Path:
    """Piper (offline, fast) / edge-tts (online); falls back to the OS TTS on error."""
    text = text[:1000]
    if cfg.tts_engine == "piper":
        language = cfg.tts_language if cfg.tts_language in PIPER_VOICES else (detect_tts_language(text) or "en")
        try:
            return await piper_tts(text, _piper_voice_name(cfg, language))
        except Exception as exc:
            app_logger.warning("Piper error (%s), using the system TTS.", error_text(exc))
    if cfg.tts_engine == "edge":
        language = cfg.tts_language if cfg.tts_language in EDGE_VOICES else (detect_tts_language(text) or "en")
        voice = cfg.tts_voice.strip()
        if "Neural" not in voice:
            voice = EDGE_VOICES[language]
        try:
            import edge_tts

            AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)
            out = AUDIO_CACHE_DIR / f"ai-{int(time.time() * 1000)}-{secrets.token_hex(3)}.mp3"
            await asyncio.wait_for(edge_tts.Communicate(text, voice).save(str(out)), timeout=EDGE_TIMEOUT)
            if out.exists() and out.stat().st_size > 0:
                return out
            raise RuntimeError("edge-tts returned an empty file")
        except asyncio.TimeoutError:
            app_logger.warning("edge-tts slower than %.0fs, using the system TTS.", EDGE_TIMEOUT)
        except Exception as exc:
            app_logger.warning("edge-tts error (%s), using the system TTS.", error_text(exc))
    voice = None if ("Neural" in cfg.tts_voice or "-" in cfg.tts_voice) else (cfg.tts_voice or None)
    return await synthesize_tts(text, voice, cfg.tts_language)


async def warm_up(cfg: VoiceAIConfig) -> None:
    """Warm up connections to the AI/TTS (the first call is usually slow: DNS/TLS)."""
    async def edge() -> None:
        if cfg.tts_engine == "piper":
            # Preload the Piper model (and download it if missing) so the first sentence isn't slow.
            language = cfg.tts_language if cfg.tts_language in PIPER_VOICES else "en"
            with contextlib.suppress(Exception):
                voice = await _piper_voice(_piper_voice_name(cfg, language))
                await asyncio.to_thread(_piper_synth, voice, "ok", AUDIO_CACHE_DIR / "piper-warmup.wav")
            return
        if cfg.tts_engine != "edge":
            return
        with contextlib.suppress(Exception):
            import edge_tts

            communicate = edge_tts.Communicate("ok", EDGE_VOICES.get(cfg.tts_language, EDGE_VOICES["en"]))
            async for _ in communicate.stream():
                pass

    async def api() -> None:
        url = f"{GROQ_URL}/models" if cfg.provider == "groq" else "https://generativelanguage.googleapis.com/"
        with contextlib.suppress(Exception):
            async with _http().get(url, headers={"Authorization": f"Bearer {cfg.groq_api_key}"} if cfg.provider == "groq" else {}) as resp:
                await resp.read()

    async def stt() -> None:
        if cfg.stt_engine != "local":
            return
        import io
        import wave

        buf = io.BytesIO()
        with wave.open(buf, "wb") as writer:
            writer.setnchannels(1)
            writer.setsampwidth(2)
            writer.setframerate(16000)
            writer.writeframes(bytes(32000))
        with contextlib.suppress(Exception):
            await local_transcribe(cfg, buf.getvalue())

    await asyncio.gather(edge(), api(), stt())


def _norm(text: str) -> str:
    return text.lower().replace("ё", "е")


def _wake_words(cfg: VoiceAIConfig) -> list[str]:
    return [_norm(w.strip()) for w in re.split(r"[,;\n]", cfg.wake_words) if w.strip()]


def _wake_match(cfg: VoiceAIConfig, text: str) -> bool:
    """Whether the sentence contains a wake word (substring match: "dash" matches Dasha/Dashulya)."""
    words = _wake_words(cfg)
    if not words:
        return True
    lowered = _norm(text)
    return any(word in lowered for word in words)


ADDRESS_NOTES = {
    "name": "(your name was mentioned — check whether they talk TO you or just ABOUT you)",
    "followup": "(did not say your name; may be continuing the conversation with you, or talking to someone else)",
}


class VoiceAI:
    """Manage the listening bots and the AI question-answer loop."""

    def __init__(self) -> None:
        self.config = VoiceAIConfig.load()
        # Bots with Voice AI on; the receiver is shared via receiver_hub.
        self.listening: set[str] = set()
        self.busy: set[str] = set()
        # Newest utterance that arrived while the bot was answering (handled right after).
        self.pending: dict[str, tuple[float, int, bytes, float]] = {}
        self.history: dict[int, deque[dict[str, str]]] = {}
        self.events: deque[dict[str, Any]] = deque(maxlen=EVENTS_KEPT)
        receiver_hub.removed_listeners.append(self._on_receiver_removed)
        # channel_id -> (user_id, timestamp) the bot just answered: lets them keep talking without a name.
        self.last_reply: dict[int, tuple[int, float]] = {}

    @property
    def receivers(self) -> dict[str, VoiceReceiver]:
        """Receivers of the bots that have Voice AI on."""
        result = {}
        for bot_id in self.listening:
            receiver = receiver_hub.get(bot_id)
            if receiver is not None:
                result[bot_id] = receiver
        return result

    def _on_receiver_removed(self, bot_id: str) -> None:
        self.listening.discard(bot_id)
        self.pending.pop(bot_id, None)

    # ------------------------------------------------------------------
    # Config
    # ------------------------------------------------------------------
    def update_config(self, changes: dict[str, Any]) -> None:
        for key, value in changes.items():
            if value is None or not hasattr(self.config, key):
                continue
            if key in SECRET_FIELDS and str(value).startswith("••••"):
                continue  # masked value sent back up
            setattr(self.config, key, value)
        self.config.save()
        for receiver in self.receivers.values():
            receiver.silence_seconds = self.config.silence_seconds

    def status(self) -> dict[str, Any]:
        return {
            "config": self.config.public(),
            "listening": sorted(self.listening),
            "busy": sorted(self.busy),
            "events": list(self.events)[::-1],
        }

    def clear_history(self) -> None:
        self.history.clear()
        self.last_reply.clear()
        self.events.clear()

    # ------------------------------------------------------------------
    # Nghe
    # ------------------------------------------------------------------
    async def start(self, bot: Bot) -> None:
        if bot.bot_id in self.listening:
            return
        receiver = await receiver_hub.acquire(bot)

        async def on_utterance(user_id: int, wav: bytes, seconds: float) -> None:
            await self._handle(bot, user_id, wav, seconds)

        receiver.on_utterance = on_utterance
        receiver.silence_seconds = self.config.silence_seconds
        self.listening.add(bot.bot_id)
        bot.is_listening = True
        bot.notify_state_change()
        asyncio.create_task(warm_up(self.config))

    def stop(self, bot: Bot) -> bool:
        self.pending.pop(bot.bot_id, None)
        if bot.bot_id not in self.listening:
            return False
        self.listening.discard(bot.bot_id)
        receiver = receiver_hub.get(bot.bot_id)
        if receiver is not None:
            receiver.on_utterance = None
        receiver_hub.release(bot.bot_id)
        bot.is_listening = False
        bot.notify_state_change()
        return True

    def stop_all(self) -> None:
        for bot in list(bot_manager.bots):
            self.stop(bot)
        self.listening.clear()
        self.pending.clear()

    # ------------------------------------------------------------------
    # Question-answer
    # ------------------------------------------------------------------
    def _event(self, **data: Any) -> dict[str, Any]:
        event = {"time": time.time(), **{k: v for k, v in data.items() if v is not None}}
        self.events.append(event)
        return event

    async def _handle(self, bot: Bot, user_id: int, wav: bytes, seconds: float) -> None:
        cfg = self.config
        if cfg.allowed_user_ids and str(user_id) not in {s.strip() for s in cfg.allowed_user_ids}:
            return

        if cfg.save_clips:
            clip_path = await asyncio.to_thread(self._save_clip, user_id, wav)
        else:
            clip_path = None

        if not cfg.auto_reply or not cfg.active_key:
            why = "auto-reply off" if not cfg.auto_reply else f"no {cfg.provider} API key"
            app_logger.info("Heard %s talk %.1fs (%s)%s", self._speaker(bot, user_id), seconds, why,
                            f" → {clip_path.name}" if clip_path else "")
            self._event(bot=bot.bot_id, speaker=self._speaker(bot, user_id), seconds=round(seconds, 1),
                        note=why, clip=clip_path.name if clip_path else None)
            return

        if bot.bot_id in self.busy:
            # Keep the newest utterance, answer as soon as the current one finishes.
            self.pending[bot.bot_id] = (time.monotonic(), user_id, wav, seconds)
            return
        self.busy.add(bot.bot_id)
        try:
            await self._respond(bot, user_id, wav, seconds)
            while True:
                item = self.pending.pop(bot.bot_id, None)
                if item is None or bot.bot_id not in self.receivers:
                    break
                queued_at, user_id, wav, seconds = item
                if time.monotonic() - queued_at <= PENDING_MAX_AGE:
                    await self._respond(bot, user_id, wav, seconds)
        finally:
            self.busy.discard(bot.bot_id)

    def _address(self, cfg: VoiceAIConfig, channel_id: int, user_id: int, text: str) -> str | None:
        """Whether the sentence targets the bot: "name" / "followup" / "any" (no wake word set) / None."""
        if not _wake_words(cfg):
            return "any"
        if _wake_match(cfg, text):
            return "name"
        last = self.last_reply.get(channel_id)
        if last and last[0] == user_id and time.monotonic() - last[1] <= cfg.followup_seconds:
            return "followup"
        return None

    def _speaker(self, bot: Bot, user_id: int) -> str:
        receiver = self.receivers.get(bot.bot_id)
        guild = receiver.vc.guild if receiver else None
        member = guild.get_member(user_id) if guild else None
        return member.display_name if member else str(user_id)

    async def _respond(self, bot: Bot, user_id: int, wav: bytes, seconds: float) -> None:
        cfg = self.config
        speaker = self._speaker(bot, user_id)
        receiver = self.receivers.get(bot.bot_id)
        channel_id = receiver.vc.channel.id if receiver and receiver.vc.channel else 0
        me = receiver.vc.guild.me if receiver and receiver.vc.guild else None
        my_name = me.display_name if me is not None else None
        history = self.history.setdefault(channel_id, deque(maxlen=HISTORY_TURNS * 2))
        timings: dict[str, float] = {}
        transcript = reply = ""
        model = None
        stt_engine: str | None = None
        try:
            t0 = time.monotonic()
            if cfg.provider == "gemini":
                transcript, reply, model = await gemini_ask(cfg, speaker, wav, list(history), my_name)
                timings["ai"] = time.monotonic() - t0
                if transcript and self._address(cfg, channel_id, user_id, transcript) is None:
                    reply = ""
            else:
                hint = ", ".join(w.strip() for w in re.split(r"[,;\n]", cfg.wake_words) if w.strip())
                transcript, stt_engine = await transcribe(cfg, wav, hint)
                timings["stt"] = time.monotonic() - t0
                if not transcript:
                    return
                address = self._address(cfg, channel_id, user_id, transcript)
                if address is None:
                    app_logger.info("🎙 %s: %s (no name, skipped)", speaker, transcript)
                    history.append({"role": "user", "content": f"{speaker}: {transcript}"})
                    self._event(bot=bot.bot_id, speaker=speaker, seconds=round(seconds, 1),
                                transcript=transcript, note="no wake word", stt_engine=stt_engine)
                    return
                t1 = time.monotonic()
                note = f" {ADDRESS_NOTES[address]}" if address in ADDRESS_NOTES else ""
                messages = list(history) + [{"role": "user", "content": f"{speaker}{note}: {transcript}"}]
                reply, model = await groq_chat(cfg, messages, my_name)
                timings["ai"] = time.monotonic() - t1
        except Exception as exc:
            app_logger.error("Voice AI error: %s", error_text(exc))
            self._event(bot=bot.bot_id, speaker=speaker, seconds=round(seconds, 1), error=error_text(exc))
            return

        app_logger.info("🎙 %s: %s", speaker, transcript or "(unclear)")
        if transcript:
            history.append({"role": "user", "content": f"{speaker}: {transcript}"})
        if reply:
            history.append({"role": "assistant", "content": reply})
        primary = cfg.groq_model if cfg.provider == "groq" else cfg.model
        event = self._event(bot=bot.bot_id, speaker=speaker, seconds=round(seconds, 1),
                            transcript=transcript, reply=reply, stt_engine=stt_engine,
                            model=model if model and model != primary.strip() else None)
        if not reply:
            event["timings"] = {k: round(v, 2) for k, v in timings.items()}
            return

        try:
            t2 = time.monotonic()
            path = await speak_file(cfg, reply)
            timings["tts"] = time.monotonic() - t2
            event["timings"] = {k: round(v, 2) for k, v in timings.items()}
            app_logger.info(
                "🤖 %s → %s (%s)", bot.user, reply,
                ", ".join(f"{k} {v:.1f}s" for k, v in timings.items()),
            )
            await bot.play_audio(path, cfg.volume)
            # Wait until reading finishes so we don't answer over ourselves.
            await asyncio.sleep(0.3)
            for _ in range(600):
                if not bot.is_playing:
                    break
                await asyncio.sleep(0.1)
            self.last_reply[channel_id] = (user_id, time.monotonic())
        except Exception as exc:
            app_logger.error("Voice AI error while reading the answer: %s", error_text(exc))
            self._event(bot=bot.bot_id, speaker=speaker, error=error_text(exc))

    def _save_clip(self, user_id: int, wav: bytes) -> Path:
        CLIPS_DIR.mkdir(parents=True, exist_ok=True)
        path = CLIPS_DIR / f"{time.strftime('%Y%m%d-%H%M%S')}-{user_id}.wav"
        path.write_bytes(wav)
        clips = sorted(CLIPS_DIR.glob("*.wav"))
        for old in clips[:-MAX_CLIPS_KEPT]:
            old.unlink(missing_ok=True)
        return path


voice_ai = VoiceAI()
