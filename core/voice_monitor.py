"""Live listening: stream what a bot hears in voice to the dashboard.

The browser opens ``/ws/listen``, authenticates like ``/ws``, then sends
``{"type": "listen", "bot_id": ...}``. The server answers with JSON control
messages and binary audio frames:

* binary: one or more records, each ``0x01`` + user_id (uint64, big-endian)
  + byte length (uint16, big-endian) + ~20 ms of 24 kHz mono signed 16-bit
  little-endian PCM. Frames are batched so many speakers don't mean
  hundreds of tiny websocket messages per second;
* ``{"type": "ready", "bot_id", "channel"}`` once listening starts;
* ``{"type": "speaker", "user_id", "name", "avatar_url"}`` the first time a
  person is heard;
* ``{"type": "error", "message"}`` when listening can't start.

Each speaker is sent separately; the browser schedules and mixes them.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import struct
from typing import Any

from fastapi import WebSocket

from core.engine import bot_manager
from core.logger import app_logger
from core.voice_hub import receiver_hub
from core.voice_recv import audioop

OUT_RATE = 24000
FRAME_TYPE_AUDIO = 1
QUEUE_FRAMES = 400  # ~8 s of audio for one speaker; older frames are dropped
BATCH_DELAY = 0.02  # gather frames for up to 20 ms before sending one message


async def stream_bot_audio(websocket: WebSocket, bot_id: str) -> None:
    bot = bot_manager._find_bot(bot_id)
    if bot is None or not bot.is_ready():
        await websocket.send_json({"type": "error", "message": "Bot not found or not ready"})
        return
    if not bot.is_in_voice:
        await websocket.send_json({"type": "error", "message": "Bot is not in a voice channel"})
        return
    try:
        receiver = await receiver_hub.acquire(bot)
    except Exception as exc:
        reason = str(exc) or type(exc).__name__
        app_logger.warning("Live listening through %s failed: %s", bot.user, reason)
        await websocket.send_json({"type": "error", "message": reason})
        return

    loop = asyncio.get_running_loop()
    # deque(maxlen) is thread-safe for append/popleft and drops the oldest
    # frames by itself when the browser falls behind.
    pending: collections.deque[tuple[int, bytes]] = collections.deque(maxlen=QUEUE_FRAMES)
    wake = asyncio.Event()
    wake_scheduled = False
    resample_state: dict[int, Any] = {}

    def _wake() -> None:
        nonlocal wake_scheduled
        wake_scheduled = False
        wake.set()

    def sink(user_id: int, pcm: bytes) -> None:
        # Runs on discord.py's socket thread: 48 kHz stereo -> 24 kHz mono.
        nonlocal wake_scheduled
        mono = audioop.tomono(pcm, 2, 0.5, 0.5)
        out, resample_state[user_id] = audioop.ratecv(mono, 2, 1, 48000, OUT_RATE, resample_state.get(user_id))
        pending.append((user_id, out))
        # Wake the event loop once per batch, not once per frame per speaker.
        if not wake_scheduled:
            wake_scheduled = True
            loop.call_soon_threadsafe(_wake)

    receiver_hub.add_sink(bot.bot_id, sink)
    channel = getattr(receiver.vc, "channel", None)
    app_logger.info("Live listening started through %s @ %s", bot.user, channel)
    await websocket.send_json({"type": "ready", "bot_id": bot.bot_id, "channel": getattr(channel, "name", None)})

    known: set[int] = set()

    async def writer() -> None:
        while True:
            await wake.wait()
            wake.clear()
            await asyncio.sleep(BATCH_DELAY)  # let other speakers' frames arrive
            chunks: list[bytes] = []
            while pending:
                user_id, pcm = pending.popleft()
                if user_id not in known:
                    known.add(user_id)
                    await websocket.send_json(_speaker_info(bot, user_id))
                chunks.append(struct.pack(">BQH", FRAME_TYPE_AUDIO, user_id, len(pcm)))
                chunks.append(pcm)
            if chunks:
                await websocket.send_bytes(b"".join(chunks))

    writer_task = asyncio.create_task(writer())
    try:
        while True:
            message = await websocket.receive()
            if message.get("type") == "websocket.disconnect":
                break
            text = message.get("text") or ""
            if '"stop"' in text:
                break
    except Exception:
        pass
    finally:
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await writer_task
        # The receiver may have been re-attached meanwhile; remove from the current one.
        receiver_hub.remove_sink(bot.bot_id, sink)
        app_logger.info("Live listening stopped through %s", bot.user)


def _speaker_info(bot: Any, user_id: int) -> dict[str, Any]:
    receiver = receiver_hub.get(bot.bot_id)
    guild = getattr(getattr(receiver, "vc", None), "guild", None)
    member = guild.get_member(user_id) if guild else None
    user = member or bot.get_user(user_id)
    avatar = getattr(user, "display_avatar", None)
    return {
        "type": "speaker",
        "user_id": str(user_id),
        "name": getattr(user, "display_name", None) or str(user_id),
        "avatar_url": str(avatar.url) if avatar else None,
        "is_bot": any(b.user is not None and b.user.id == user_id for b in bot_manager.bots),
    }
