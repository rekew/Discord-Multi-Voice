"""Receive audio from a voice channel (discord.py-self has no built-in support).

Processing per UDP packet:
RTP header -> transport decrypt (aead_xchacha20_poly1305_rtpsize) ->
DAVE E2EE decrypt per user -> Opus decode -> 48 kHz stereo PCM.

PCM is grouped per speaker; once that person is silent for ``silence_seconds``
the whole segment is sent to the callback as one "utterance".
"""

from __future__ import annotations

import asyncio
import io
import struct
import threading
import time
import wave
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

import discord
import discord.opus

from core.logger import app_logger

try:  # Python 3.13+ uses audioop-lts
    import audioop
except ImportError:  # pragma: no cover
    import audioop_lts as audioop  # type: ignore

try:
    import nacl.secret
except ImportError:  # pragma: no cover
    nacl = None  # type: ignore

try:
    import davey
except ImportError:  # pragma: no cover
    davey = None  # type: ignore


SAMPLE_RATE = 48000
CHANNELS = 2
SAMPLE_WIDTH = 2
FRAME_BYTES = 960 * CHANNELS * SAMPLE_WIDTH  # 20 ms
OPUS_SILENCE = b"\xf8\xff\xfe"
DAVE_MAGIC = b"\xfa\xfa"
RTP_PAYLOAD_OPUS = 120
VOICE_OP_SPEAKING = 5
VOICE_OP_CLIENT_DISCONNECT = 13

# Utterance sent to the callback: (user_id, 16 kHz mono wav, length in seconds).
UtteranceCallback = Callable[[int, bytes, float], Awaitable[None]]
# 20 ms PCM frame (48 kHz stereo s16) right after decode - called on the socket-reading thread.
FrameSink = Callable[[int, bytes], None]


def pcm_to_wav(pcm: bytes, rate: int = 16000) -> bytes:
    """PCM 48 kHz stereo s16 -> mono WAV at ``rate`` (smaller when sent to the AI)."""
    mono = audioop.tomono(pcm, SAMPLE_WIDTH, 0.5, 0.5)
    if rate != SAMPLE_RATE:
        mono, _ = audioop.ratecv(mono, SAMPLE_WIDTH, 1, SAMPLE_RATE, rate, None)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(SAMPLE_WIDTH)
        wav.setframerate(rate)
        wav.writeframes(mono)
    return buf.getvalue()


@dataclass
class _Speaker:
    decoder: Any
    pcm: bytearray = field(default_factory=bytearray)
    started_at: float = 0.0
    last_packet_at: float = 0.0
    last_seq: int | None = None


class VoiceReceiver:
    """Attach to a connected ``VoiceClient`` and decode each person's voice.

        Two kinds of consumer (can run at once):
        * ``on_utterance``: group utterances (Voice AI).
        * ``frame_sinks``: receive every 20 ms frame of each speaker (live listening).

        People in ``ignore_user_ids`` (our own bots) are dropped for both, before
        any decrypt/decode work.
    """

    def __init__(
        self,
        vc: discord.VoiceClient,
        on_utterance: UtteranceCallback | None = None,
        *,
        ignore_user_ids: Callable[[], set[int]] | None = None,
        silence_seconds: float = 0.8,
        min_seconds: float = 0.6,
        max_seconds: float = 20.0,
    ) -> None:
        self.vc = vc
        self.on_utterance = on_utterance
        self.ignore_user_ids = ignore_user_ids or (lambda: set())
        # Cached copy, refreshed about once a second: _on_packet runs ~50x/s per speaker.
        self._ignored: frozenset[int] = frozenset()
        self.silence_seconds = silence_seconds
        self.min_seconds = min_seconds
        self.max_seconds = max_seconds
        self.frame_sinks: list[FrameSink] = []

        self._loop = asyncio.get_running_loop()
        self._lock = threading.Lock()
        self._ssrc_users: dict[int, int] = {}
        self._speakers: dict[int, _Speaker] = {}
        self._task: asyncio.Task | None = None
        self._prev_hook: Any = None
        self._warned: set[str] = set()
        self._candidates: list[int] = []
        self._unknown_ssrcs: set[int] = set()
        # SSRC → monotonic time of the next identification attempt. Trying
        # DAVE decrypt against every member on every packet starves the
        # socket thread when several unknown people talk at once.
        self._identify_after: dict[int, float] = {}
        self.stats = {
            "packets": 0, "decoded": 0, "unknown_ssrc": 0, "ignored": 0,
            "dropped": 0, "dave_errors": 0, "opus_errors": 0, "identified": 0, "padded": 0,
        }

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        if not discord.opus.is_loaded():
            discord.opus._load_default()
        if not discord.opus.is_loaded():
            raise RuntimeError("Could not load the Opus library (needed to decode voice)")
        if nacl is None:
            raise RuntimeError("PyNaCl is missing (needed to decode voice)")

        conn = self.vc._connection
        self._prev_hook = conn.hook
        conn.hook = self._ws_hook
        ws = getattr(self.vc, "ws", None)
        if ws:
            ws._hook = self._ws_hook
        self._refresh_candidates()
        conn.add_socket_listener(self._on_packet)
        self._task = self._loop.create_task(self._flush_loop())
        app_logger.info("Started listening to voice: %s @ %s", self.vc.user, self.vc.channel)

    def stop(self) -> None:
        conn = self.vc._connection
        conn.remove_socket_listener(self._on_packet)
        if conn.hook == self._ws_hook:
            conn.hook = self._prev_hook
        ws = getattr(self.vc, "ws", None)
        if ws and getattr(ws, "_hook", None) == self._ws_hook:
            if self._prev_hook:
                ws._hook = self._prev_hook
            else:
                ws.__dict__.pop("_hook", None)  # restore the class's default method
        if self._task:
            self._task.cancel()
            self._task = None
        with self._lock:
            self._speakers.clear()
        app_logger.info("Stopped listening to voice: %s (%s)", self.vc.user, self.stats)

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    # ------------------------------------------------------------------
    # Voice websocket: map SSRC → user
    # ------------------------------------------------------------------
    async def _ws_hook(self, ws: Any, msg: dict[str, Any]) -> None:
        op = msg.get("op")
        data = msg.get("d") or {}
        if op == VOICE_OP_SPEAKING and "ssrc" in data and "user_id" in data:
            with self._lock:
                ssrc, uid = int(data["ssrc"]), int(data["user_id"])
                if self._ssrc_users.get(ssrc) != uid:
                    app_logger.info("SPEAKING: SSRC %s → user %s", ssrc, uid)
                self._ssrc_users[ssrc] = uid
        elif op == VOICE_OP_CLIENT_DISCONNECT and "user_id" in data:
            uid = int(data["user_id"])
            with self._lock:
                for ssrc in [s for s, u in self._ssrc_users.items() if u == uid]:
                    self._ssrc_users.pop(ssrc, None)
                    self._speakers.pop(ssrc, None)
        if self._prev_hook:
            await self._prev_hook(ws, msg)

    # ------------------------------------------------------------------
    # UDP (runs on discord.py's socket-reading thread)
    # ------------------------------------------------------------------
    def _warn_once(self, key: str, message: str, *args: Any) -> None:
        if key not in self._warned:
            self._warned.add(key)
            app_logger.warning(message, *args)

    def _on_packet(self, data: bytes) -> None:
        if len(data) < 16 or data[0] >> 6 != 2:
            return
        if (data[1] & 0x7F) != RTP_PAYLOAD_OPUS:
            return  # RTCP / other packet
        self.stats["packets"] += 1

        seq, _timestamp, ssrc = struct.unpack_from(">HII", data, 2)
        sinks = list(self.frame_sinks)
        with self._lock:
            user_id = self._ssrc_users.get(ssrc)
        if user_id is not None and user_id in self._ignored:
            self.stats["ignored"] += 1
            return

        try:
            payload = self._decrypt_transport(data)
        except Exception as exc:
            self.stats["dropped"] += 1
            self._warn_once("transport", "Decrypting a voice packet failed: %s", exc)
            return
        if payload is None:
            return

        if user_id is None:
            # No SPEAKING received for this SSRC yet (someone talking before the bot
            # started listening): guess the user by trying to DAVE-decrypt.
            if time.monotonic() < self._identify_after.get(ssrc, 0.0):
                self.stats["unknown_ssrc"] += 1
                return
            found = self._identify(ssrc, payload)
            if found is None:
                self.stats["unknown_ssrc"] += 1
                return
            user_id, opus = found
            if user_id in self._ignored:
                self.stats["ignored"] += 1
                return
        else:
            opus = self._decrypt_dave(user_id, payload)
        if opus is None or opus == OPUS_SILENCE:
            return

        collect = self.on_utterance is not None
        frames: list[bytes] = []
        with self._lock:
            speaker = self._speakers.get(ssrc)
            if speaker is None:
                speaker = _Speaker(decoder=discord.opus.Decoder())
                self._speakers[ssrc] = speaker
            if speaker.last_seq is not None:
                diff = (seq - speaker.last_seq) & 0xFFFF
                if diff == 0 or diff > 0x8000:
                    return  # duplicate or arrived late
                # Conceal lost packets (up to 5 frames) with packet loss concealment.
                for _ in range(min(diff - 1, 5)):
                    frames.append(speaker.decoder.decode(None, fec=False))
            speaker.last_seq = seq
            try:
                frames.append(speaker.decoder.decode(opus, fec=False))
            except Exception as exc:
                self.stats["opus_errors"] += 1
                self._warn_once(
                    "opus", "Opus decode error: %s (rtp %s, payload %d B, tail %s)",
                    exc, bytes(data[:2]).hex(), len(opus), bytes(opus[-4:]).hex(),
                )
                # Conceal the broken frame instead of leaving a 20 ms hole.
                frames.append(speaker.decoder.decode(None, fec=False))
            now = time.monotonic()
            if collect:
                if not speaker.pcm:
                    speaker.started_at = now
                for frame in frames:
                    speaker.pcm.extend(frame)
            speaker.last_packet_at = now
            self.stats["decoded"] += 1
        for sink in sinks:
            for frame in frames:
                try:
                    sink(user_id, frame)
                except Exception as exc:
                    self._warn_once("sink", "Frame sink error: %s", exc)

    def _decrypt_transport(self, data: bytes) -> bytes | None:
        mode = self.vc._connection.mode
        if mode != "aead_xchacha20_poly1305_rtpsize":
            self._warn_once("mode", "Voice encryption mode %s is not supported for receiving", mode)
            return None
        cc = data[0] & 0x0F
        has_ext = bool(data[0] & 0x10)
        header_len = 12 + cc * 4 + (4 if has_ext else 0)
        nonce = data[-4:] + bytes(20)
        box = nacl.secret.Aead(bytes(self.vc._connection.secret_key))
        plain = box.decrypt(bytes(data[header_len:-4]), bytes(data[:header_len]), nonce)
        if has_ext:
            ext_words = struct.unpack_from(">H", data, header_len - 2)[0]
            plain = plain[ext_words * 4 :]
        if data[0] & 0x20 and plain:
            # RTP padding (WebRTC adds it, e.g. while probing bandwidth): the last
            # byte is the padding length. Left in, the payload no longer ends with
            # the DAVE marker, so it was fed to Opus still encrypted -> dropout.
            self.stats["padded"] += 1
            plain = plain[: -plain[-1]] if plain[-1] <= len(plain) else b""
            if not plain:
                return None  # padding-only packet: no audio
        return plain

    def _identify(self, ssrc: int, payload: bytes) -> tuple[int, bytes | None] | None:
        """Find the user of an unknown SSRC: try DAVE-decrypting with each person in the channel."""
        with self._lock:
            mapped = set(self._ssrc_users.values())
        candidates = [uid for uid in self._candidates if uid not in mapped]
        conn = self.vc._connection
        session = conn.dave_session
        encrypted = (
            bool(conn.dave_protocol_version) and session is not None
            and davey is not None and payload[-2:] == DAVE_MAGIC
        )
        user_id: int | None = None
        opus: bytes | None = None
        if encrypted:
            if not session.ready:
                return None
            for uid in candidates:
                try:
                    opus = session.decrypt(uid, davey.MediaType.audio, payload)
                except Exception:
                    continue
                user_id = uid
                break
        elif len(candidates) == 1:
            user_id, opus = candidates[0], payload
        if user_id is None:
            self._identify_after[ssrc] = time.monotonic() + 0.25
            if ssrc not in self._unknown_ssrcs:
                self._unknown_ssrcs.add(ssrc)
                app_logger.info(
                    "Could not identify the speaker of SSRC %s (%d candidates)",
                    ssrc, len(candidates),
                )
            return None
        with self._lock:
            self._ssrc_users[ssrc] = user_id
        self._identify_after.pop(ssrc, None)
        self.stats["identified"] += 1
        app_logger.info("Identified speaker: SSRC %s -> user %s", ssrc, user_id)
        return user_id, opus

    def _refresh_candidates(self) -> None:
        channel = getattr(self.vc, "channel", None)
        members = getattr(channel, "members", None) or []
        me = getattr(getattr(self.vc, "user", None), "id", None)
        # Everyone in the channel, our own bots included: identifying a bot's SSRC
        # once lets its packets be dropped cheaply instead of retried forever.
        self._candidates = [m.id for m in members if m.id != me]
        try:
            self._ignored = frozenset(self.ignore_user_ids())
        except Exception:  # keep the previous set
            pass

    def _decrypt_dave(self, user_id: int, payload: bytes) -> bytes | None:
        conn = self.vc._connection
        session = conn.dave_session
        if not conn.dave_protocol_version or session is None or davey is None:
            return payload
        if payload[-2:] != DAVE_MAGIC:
            return payload  # passthrough (silence / not encrypted)
        if not session.ready:
            self.stats["dave_errors"] += 1
            return None
        try:
            return session.decrypt(user_id, davey.MediaType.audio, payload)
        except Exception as exc:
            self.stats["dave_errors"] += 1
            self._warn_once("dave", "E2EE (DAVE) decrypt failed: %s", exc)
            return None

    # ------------------------------------------------------------------
    # Group utterances
    # ------------------------------------------------------------------
    async def _flush_loop(self) -> None:
        ticks = 0
        while True:
            await asyncio.sleep(0.1)
            ticks += 1
            if ticks % 10 == 1:
                self._refresh_candidates()
            if ticks % 150 == 0:  # ~15s
                app_logger.info("Voice nghe %s: %s", self.vc.user, self.stats)
            now = time.monotonic()
            ready: list[tuple[int, bytes]] = []
            with self._lock:
                for ssrc, speaker in self._speakers.items():
                    if not speaker.pcm:
                        continue
                    idle = now - speaker.last_packet_at
                    length = len(speaker.pcm) / (SAMPLE_RATE * CHANNELS * SAMPLE_WIDTH)
                    if idle >= self.silence_seconds or length >= self.max_seconds:
                        user_id = self._ssrc_users.get(ssrc)
                        pcm = bytes(speaker.pcm)
                        speaker.pcm.clear()
                        speaker.last_seq = None
                        if user_id is not None and length >= self.min_seconds:
                            ready.append((user_id, pcm))
            for user_id, pcm in ready:
                seconds = len(pcm) / (SAMPLE_RATE * CHANNELS * SAMPLE_WIDTH)
                wav = await asyncio.to_thread(pcm_to_wav, pcm)
                self._loop.create_task(self._emit(user_id, wav, seconds))

    async def _emit(self, user_id: int, wav: bytes, seconds: float) -> None:
        handler = self.on_utterance
        if handler is None:
            return
        try:
            await handler(user_id, wav, seconds)
        except Exception:
            app_logger.exception("Error handling utterance from %s", user_id)
