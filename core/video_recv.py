"""Receive camera / Go Live video over a voice connection and turn it into JPEGs.

discord.py-self only handles audio, so this module adds what video needs:

* :func:`patch_voice_gateway` makes every voice connection announce video
  support (IDENTIFY ``video``/``streams``, SELECT_PROTOCOL ``codecs``) and
  records the video SSRCs Discord announces per user (voice opcode 12).
* :class:`VideoReceiver` listens on a connection's UDP socket, rebuilds encoded
  frames from RTP (H264 / VP8), removes DAVE end-to-end encryption, and hands
  frames to a decoder thread that emits JPEG snapshots at a capped frame rate.

Flow per UDP packet (socket thread):
RTP header → transport decrypt (aead_xchacha20_poly1305_rtpsize) →
frame assembly by timestamp / marker → depacketize → DAVE decrypt → decoder.
"""

from __future__ import annotations

import fractions
import queue
import random
import struct
import threading
import time
import warnings
from typing import Any, Callable

from discord.gateway import DiscordVoiceWebSocket

from core.logger import app_logger

try:
    import nacl.secret
except ImportError:  # pragma: no cover
    nacl = None  # type: ignore

try:
    import davey
except ImportError:  # pragma: no cover
    davey = None  # type: ignore

try:
    import av
except ImportError:  # pragma: no cover
    av = None  # type: ignore


# Payload types we offer in SELECT_PROTOCOL; Discord sends video with these.
PT_OPUS = 120
PT_H264, PT_H264_RTX = 101, 102
PT_VP8, PT_VP8_RTX = 105, 106
VIDEO_PAYLOAD_TYPES = {PT_H264: "h264", PT_VP8: "vp8"}
CODECS = [
    {"name": "opus", "type": "audio", "priority": 1000, "payload_type": PT_OPUS},
    {"name": "H264", "type": "video", "priority": 1000, "payload_type": PT_H264,
     "rtx_payload_type": PT_H264_RTX, "encode": True, "decode": True},
    {"name": "VP8", "type": "video", "priority": 2000, "payload_type": PT_VP8,
     "rtx_payload_type": PT_VP8_RTX, "encode": True, "decode": True},
]

VOICE_OP_VIDEO = 12
VOICE_OP_CLIENT_DISCONNECT = 13
VOICE_OP_MEDIA_SINK_WANTS = 15
DAVE_MAGIC = b"\xfa\xfa"
START_CODE = b"\x00\x00\x00\x01"
SUPPORTED_MODE = "aead_xchacha20_poly1305_rtpsize"

JpegSink = Callable[[bytes, int, int], None]


# ----------------------------------------------------------------------
# Voice gateway patch
# ----------------------------------------------------------------------
def video_users(conn: Any) -> dict[int, set[int]]:
    """user_id → video SSRCs Discord announced on this voice connection."""
    users = getattr(conn, "_mgl_video_users", None)
    if users is None:
        users = {}
        conn._mgl_video_users = users
    return users


def _record_video_op(conn: Any, data: dict[str, Any]) -> None:
    try:
        user_id = int(data["user_id"])
    except (KeyError, TypeError, ValueError):
        return
    ssrcs: set[int] = set()
    if data.get("video_ssrc"):
        ssrcs.add(int(data["video_ssrc"]))
    for stream in data.get("streams") or []:
        if stream.get("ssrc"):
            ssrcs.add(int(stream["ssrc"]))
    users = video_users(conn)
    if ssrcs:
        users[user_id] = users.get(user_id, set()) | ssrcs


def patch_voice_gateway() -> None:
    """Make discord.py-self voice connections negotiate (and receive) video."""
    cls = DiscordVoiceWebSocket
    if getattr(cls, "_mgl_video_patched", False):
        return
    original_received = cls.received_message

    async def identify(self: DiscordVoiceWebSocket) -> None:
        state = self._connection
        state._mgl_video_ready = True
        await self.send_as_json({
            "op": self.IDENTIFY,
            "d": {
                "server_id": str(state.server_id),
                "user_id": str(state.user.id),
                "session_id": state.session_id,
                "token": state.token,
                "max_dave_protocol_version": state.max_dave_protocol_version,
                "video": True,
                "streams": [{"type": "video", "rid": "100", "quality": 100}],
            },
        })

    async def select_protocol(self: DiscordVoiceWebSocket, ip: str, port: int, mode: str) -> None:
        await self.send_as_json({
            "op": self.SELECT_PROTOCOL,
            "d": {
                "protocol": "udp",
                "data": {"address": ip, "port": port, "mode": mode},
                "codecs": CODECS,
            },
        })

    async def received_message(self: DiscordVoiceWebSocket, msg: dict[str, Any]) -> None:
        op = msg.get("op")
        data = msg.get("d") or {}
        if op == VOICE_OP_VIDEO:
            _record_video_op(self._connection, data)
        elif op == VOICE_OP_CLIENT_DISCONNECT and "user_id" in data:
            video_users(self._connection).pop(int(data["user_id"]), None)
        await original_received(self, msg)

    cls.identify = identify  # type: ignore[method-assign]
    cls.select_protocol = select_protocol  # type: ignore[method-assign]
    cls.received_message = received_message  # type: ignore[method-assign]
    cls._mgl_video_patched = True  # type: ignore[attr-defined]


async def request_video(conn: Any) -> None:
    """Ask the SFU to forward video at full quality (voice opcode 15)."""
    ws = getattr(conn, "ws", None)
    if ws:
        await ws.send_as_json({"op": VOICE_OP_MEDIA_SINK_WANTS, "d": {"any": 100}})


# ----------------------------------------------------------------------
# RTP helpers
# ----------------------------------------------------------------------
def decrypt_rtp(conn: Any, data: bytes) -> bytes | None:
    """Transport-decrypt an RTP packet; returns the payload (no extension, no padding)."""
    if conn.mode != SUPPORTED_MODE:
        raise RuntimeError(f"Voice encryption mode {conn.mode} is not supported")
    cc = data[0] & 0x0F
    has_ext = bool(data[0] & 0x10)
    header_len = 12 + cc * 4 + (4 if has_ext else 0)
    if len(data) < header_len + 4 + 16:
        return None
    nonce = data[-4:] + bytes(20)
    box = nacl.secret.Aead(bytes(conn.secret_key))
    plain = box.decrypt(bytes(data[header_len:-4]), bytes(data[:header_len]), nonce)
    if has_ext:
        ext_words = struct.unpack_from(">H", data, header_len - 2)[0]
        plain = plain[ext_words * 4:]
    if data[0] & 0x20 and plain:  # padding
        pad = plain[-1]
        plain = plain[:-pad] if pad <= len(plain) else b""
    return plain or None


def depacketize_h264(payloads: list[bytes]) -> bytes | None:
    """RFC 6184 (single NAL, STAP-A, FU-A) → Annex B with 4-byte start codes."""
    out = bytearray()
    for index, p in enumerate(payloads):
        if not p:
            continue
        nal_type = p[0] & 0x1F
        if 1 <= nal_type <= 23:
            out += START_CODE + p
        elif nal_type == 24:  # STAP-A
            off = 1
            while off + 2 <= len(p):
                size = struct.unpack_from(">H", p, off)[0]
                off += 2
                if size == 0 or off + size > len(p):
                    break
                out += START_CODE + p[off:off + size]
                off += size
        elif nal_type == 28:  # FU-A
            if len(p) < 2:
                return None
            fu_header = p[1]
            if fu_header & 0x80:
                out += START_CODE + bytes([(p[0] & 0xE0) | (fu_header & 0x1F)])
            elif index == 0:
                return None  # frame starts mid-fragment: its beginning was lost
            out += p[2:]
    return bytes(out) or None


def depacketize_vp8(payloads: list[bytes]) -> bytes | None:
    """RFC 7741 payload descriptors stripped → one VP8 frame."""
    out = bytearray()
    for index, p in enumerate(payloads):
        if not p:
            continue
        b0 = p[0]
        off = 1
        if b0 & 0x80:  # X: extended control bits
            if len(p) < 2:
                return None
            x = p[1]
            off = 2
            if x & 0x80:  # I: picture ID (7 or 15 bits)
                off += 2 if p[off] & 0x80 else 1
            if x & 0x40:  # L: TL0PICIDX
                off += 1
            if x & 0x30:  # T/K: TID/KEYIDX
                off += 1
        if index == 0 and not (b0 & 0x10 and (b0 & 0x07) == 0):
            return None  # first packet isn't the start of a partition 0
        out += p[off:]
    return bytes(out) or None


def is_keyframe(codec: str, frame: bytes) -> bool:
    if codec == "vp8":
        return bool(frame) and (frame[0] & 0x01) == 0
    # H264: look for an IDR slice or SPS after any start code.
    i = frame.find(b"\x00\x00\x01")
    while i != -1 and i + 3 < len(frame):
        if (frame[i + 3] & 0x1F) in (5, 7):
            return True
        i = frame.find(b"\x00\x00\x01", i + 3)
    return False


class FrameAssembler:
    """Collects RTP packets of one SSRC and returns complete encoded frames.

    A frame is the run of packets sharing a timestamp, ending with the marker
    bit. Packets may arrive out of order; a frame is released once every
    sequence number from the previous frame's end to its marker is present,
    and declared lost when a newer timestamp shows up first.
    """

    def __init__(self, codec: str) -> None:
        self.codec = codec
        self._ts: int | None = None
        self._done_ts: int | None = None
        self._packets: dict[int, bytes] = {}
        self._marker: int | None = None
        self._last_seq: int | None = None  # last seq of the previous frame

    def skip(self, seq: int) -> None:
        """A payload-less packet (padding/probe) used up a sequence number."""
        if not self._packets and self._last_seq is not None and ((seq - self._last_seq) & 0xFFFF) == 1:
            self._last_seq = seq

    def push(self, seq: int, ts: int, marker: bool, payload: bytes) -> tuple[bytes | None, bool]:
        """Returns ``(frame or None, lost)``; ``lost`` means data went missing."""
        if ts == self._done_ts:
            return None, False  # late duplicate of a frame we already finished
        lost = False
        if self._ts is not None and ts != self._ts and self._packets:
            lost = True  # previous frame never completed
            self._reset(None)
            self._last_seq = None
        self._ts = ts
        self._packets[seq] = payload
        if marker:
            self._marker = seq
        if self._marker is None:
            if len(self._packets) > 3000:  # runaway frame, give up
                self._reset(None)
                self._last_seq = None
                return None, True
            return None, lost
        payloads = self._complete()
        if payloads is None:
            return None, lost
        frame = depacketize_h264(payloads) if self.codec == "h264" else depacketize_vp8(payloads)
        return frame, lost or frame is None

    def _complete(self) -> list[bytes] | None:
        end = self._marker
        assert end is not None
        start: int | None = None
        if self._last_seq is not None:
            start = (self._last_seq + 1) & 0xFFFF
            if ((end - start) & 0xFFFF) >= 3000:
                start = None
        if start is None:  # unknown frame start: use the earliest packet we have
            start = max(self._packets, key=lambda s: (end - s) & 0xFFFF)
        count = ((end - start) & 0xFFFF) + 1
        if len(self._packets) < count:
            return None
        seqs = [(start + i) & 0xFFFF for i in range(count)]
        if any(s not in self._packets for s in seqs):
            return None
        payloads = [self._packets[s] for s in seqs]
        self._done_ts = self._ts
        self._reset(end)
        return payloads

    def _reset(self, last_seq: int | None) -> None:
        self._packets = {}
        self._marker = None
        self._ts = None
        if last_seq is not None:
            self._last_seq = last_seq


# ----------------------------------------------------------------------
# Decoder thread
# ----------------------------------------------------------------------
class VideoDecoder(threading.Thread):
    """Decodes every frame (needed for inter frames) and emits capped-rate JPEGs."""

    def __init__(
        self,
        on_jpeg: JpegSink,
        on_error: Callable[[], None],
        *,
        max_fps: float = 24.0,
        max_width: int = 1280,
        jpeg_quality: int = 5,
    ) -> None:
        super().__init__(daemon=True, name="video-decoder")
        self.on_jpeg = on_jpeg
        self.on_error = on_error
        self.min_interval = 0.8 / max_fps  # slack so jittery 15-30 fps input isn't halved
        self.max_width = max_width
        self.jpeg_quality = jpeg_quality  # MJPEG qscale: 2 (best) … 31
        self._queue: queue.Queue[tuple[str, bytes] | None] = queue.Queue(maxsize=30)
        self._codec: str | None = None
        self._ctx: Any = None
        self._enc: Any = None
        self._last_emit = 0.0
        self.decoded = 0
        self.errors = 0

    def submit(self, codec: str, frame: bytes) -> bool:
        try:
            self._queue.put_nowait((codec, frame))
            return True
        except queue.Full:
            return False

    def close(self) -> None:
        with _suppress():
            self._queue.put_nowait(None)

    def run(self) -> None:
        warnings.simplefilter("ignore")
        while True:
            item = self._queue.get()
            if item is None:
                return
            codec, frame = item
            try:
                if codec != self._codec:
                    self._ctx = av.CodecContext.create(codec, "r")
                    self._codec = codec
                frames = self._ctx.decode(av.Packet(frame))
            except Exception as exc:
                self.errors += 1
                if self.errors <= 3:
                    app_logger.debug("Video decode error (%s): %s", codec, exc)
                self._ctx = None
                self._codec = None
                self.on_error()
                continue
            for decoded in frames:
                self.decoded += 1
                now = time.monotonic()
                if now - self._last_emit < self.min_interval:
                    continue
                self._last_emit = now
                try:
                    jpeg, width, height = self._to_jpeg(decoded)
                except Exception as exc:
                    app_logger.debug("JPEG encode error: %s", exc)
                    continue
                self.on_jpeg(jpeg, width, height)

    def _to_jpeg(self, frame: Any) -> tuple[bytes, int, int]:
        width, height = frame.width, frame.height
        if width > self.max_width:
            height = max(2, int(height * self.max_width / width) // 2 * 2)
            width = self.max_width
        width -= width % 2
        height -= height % 2
        enc = self._enc
        if enc is None or enc.width != width or enc.height != height:
            enc = av.CodecContext.create("mjpeg", "w")
            enc.width, enc.height = width, height
            enc.pix_fmt = "yuvj420p"
            enc.time_base = fractions.Fraction(1, 30)
            enc.qmin = enc.qmax = self.jpeg_quality
            self._enc = enc
        image = frame.reformat(width=width, height=height, format="yuvj420p")
        image.pts = None
        packets = enc.encode(image)
        return bytes(packets[0]), width, height


class _suppress:
    def __enter__(self) -> None:
        return None

    def __exit__(self, *exc: Any) -> bool:
        return True


# ----------------------------------------------------------------------
# Receiver
# ----------------------------------------------------------------------
class VideoReceiver:
    """Watches one user's video on a voice connection (camera or Go Live).

    ``user_id`` is whose video to show (also the DAVE sender). With
    ``any_ssrc`` (Go Live connections carry one sender) every video SSRC is
    accepted; otherwise only SSRCs announced for that user via opcode 12.
    """

    def __init__(self, conn: Any, user_id: int, on_jpeg: JpegSink, *, any_ssrc: bool = False) -> None:
        if av is None:
            raise RuntimeError("PyAV (package 'av') is required to decode video")
        if nacl is None:
            raise RuntimeError("PyNaCl is required to decrypt voice/video")
        self.conn = conn
        self.user_id = user_id
        self.any_ssrc = any_ssrc
        self.decoder = VideoDecoder(on_jpeg, self._on_decode_error)
        self._assemblers: dict[int, FrameAssembler] = {}
        self._locked_ssrc: int | None = None
        self._locked_seen = 0.0
        self._need_keyframe = True
        self._last_pli = 0.0
        self._rtcp_nonce = random.randint(0x40000000, 0x7FFFFFFF)
        self._ssrc_cache: set[int] = set()
        self._ssrc_cache_at = 0.0
        self._warned: set[str] = set()
        self.last_frame_at = 0.0
        self.stats = {"packets": 0, "frames": 0, "lost": 0, "dave_errors": 0,
                      "dropped": 0, "keyframes": 0, "pli": 0}

    # lifecycle
    def start(self) -> None:
        self.decoder.start()
        self.conn.add_socket_listener(self._on_packet)

    def stop(self) -> None:
        with _suppress():
            self.conn.remove_socket_listener(self._on_packet)
        self.decoder.close()

    # helpers
    def _warn_once(self, key: str, message: str, *args: Any) -> None:
        if key not in self._warned:
            self._warned.add(key)
            app_logger.warning(message, *args)

    def _target_ssrcs(self) -> set[int]:
        now = time.monotonic()
        if now - self._ssrc_cache_at > 0.5:
            self._ssrc_cache = set(video_users(self.conn).get(self.user_id, ()))
            self._ssrc_cache_at = now
        return self._ssrc_cache

    def _on_decode_error(self) -> None:
        self._need_keyframe = True
        if self._locked_ssrc is not None:
            self.request_keyframe(self._locked_ssrc)

    def request_keyframe(self, media_ssrc: int, *, force: bool = False) -> None:
        """Send an RTCP PLI so the sender produces a keyframe (rate-limited)."""
        now = time.monotonic()
        if not force and now - self._last_pli < 1.0:
            return
        self._last_pli = now
        conn = self.conn
        try:
            if conn.mode != SUPPORTED_MODE or not conn.secret_key:
                return
            header = struct.pack(">BBHI", 0x81, 206, 2, conn.ssrc)  # PSFB, FMT=1 (PLI)
            body = struct.pack(">I", media_ssrc)
            nonce4 = struct.pack(">I", self._rtcp_nonce)
            self._rtcp_nonce = (self._rtcp_nonce + 1) & 0xFFFFFFFF
            box = nacl.secret.Aead(bytes(conn.secret_key))
            sealed = box.encrypt(body, header, nonce4 + bytes(20)).ciphertext
            conn.socket.send(header + sealed + nonce4)
            self.stats["pli"] += 1
        except Exception as exc:
            self._warn_once("pli", "Could not request a video keyframe: %s", exc)

    def _dave_decrypt(self, frame: bytes) -> bytes | None:
        conn = self.conn
        session = conn.dave_session
        if not conn.dave_protocol_version or session is None or davey is None:
            return frame
        if frame[-2:] != DAVE_MAGIC:
            return frame  # passthrough
        if not session.ready:
            self.stats["dave_errors"] += 1
            return None
        try:
            return session.decrypt(self.user_id, davey.MediaType.video, frame)
        except Exception as exc:
            self.stats["dave_errors"] += 1
            self._warn_once("dave", "Video E2EE (DAVE) decrypt failed: %s", exc)
            return None

    # socket thread
    def _on_packet(self, data: bytes) -> None:
        if len(data) < 12 or data[0] >> 6 != 2:
            return
        codec = VIDEO_PAYLOAD_TYPES.get(data[1] & 0x7F)
        if codec is None:
            return
        seq, ts, ssrc = struct.unpack_from(">HII", data, 2)
        if not self.any_ssrc and ssrc not in self._target_ssrcs():
            return
        now = time.monotonic()
        # Simulcast can deliver several layers; stick to one SSRC.
        if self._locked_ssrc is None or (ssrc != self._locked_ssrc and now - self._locked_seen > 2.0):
            if self._locked_ssrc != ssrc:
                self._locked_ssrc = ssrc
                self._need_keyframe = True
                self._assemblers.pop(ssrc, None)
                self.request_keyframe(ssrc, force=True)
        if ssrc != self._locked_ssrc:
            return
        self._locked_seen = now
        self.stats["packets"] += 1

        try:
            payload = decrypt_rtp(self.conn, data)
        except Exception as exc:
            self._warn_once("transport", "Video packet decrypt failed: %s", exc)
            return
        assembler = self._assemblers.get(ssrc)
        if assembler is None or assembler.codec != codec:
            assembler = self._assemblers[ssrc] = FrameAssembler(codec)
        if payload is None:
            assembler.skip(seq)
            return
        frame, lost = assembler.push(seq, ts, bool(data[1] & 0x80), payload)
        if lost:
            self.stats["lost"] += 1
            self._need_keyframe = True
        if frame is None:
            if self._need_keyframe:
                self.request_keyframe(ssrc)
            return

        frame = self._dave_decrypt(frame)
        if frame is None:
            self._need_keyframe = True
            self.request_keyframe(ssrc)
            return
        key = is_keyframe(codec, frame)
        if key:
            self.stats["keyframes"] += 1
            self._need_keyframe = False
        elif self._need_keyframe:
            self.request_keyframe(ssrc)
            return  # inter frame without its reference would decode to garbage
        if not self.decoder.submit(codec, frame):
            self.stats["dropped"] += 1
            self._need_keyframe = True
            return
        self.stats["frames"] += 1
        self.last_frame_at = now
