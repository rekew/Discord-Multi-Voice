"""Live listening: stream what a bot hears in voice to the dashboard.

The browser opens ``/ws/listen``, authenticates like ``/ws``, then sends
``{"type": "listen", "bot_id": ...}``. The server answers with JSON control
messages and binary audio frames:

* binary: ``0x01`` + user_id (uint64, big-endian) + 20 ms of 24 kHz mono
  signed 16-bit little-endian PCM (480 samples);
* ``{"type": "ready", "bot_id", "channel"}`` once listening starts;
* ``{"type": "speaker", "user_id", "name", "avatar_url"}`` the first time a
  person is heard;
* ``{"type": "error", "message"}`` when listening can't start.

Each speaker is sent separately; the browser schedules and mixes them.
"""

from __future__ import annotations

import asyncio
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


async def stream_bot_audio(websocket: WebSocket, bot_id: str) -> None:
    bot = bot_manager._find_bot(bot_id)
    if bot is None or not bot.is_ready():
        await websocket.send_json({"type": "error", "message": "Bot không tồn tại hoặc chưa ready"})
        return
    if not bot.is_in_voice:
        await websocket.send_json({"type": "error", "message": "Bot chưa ở trong voice channel"})
        return
    try:
        receiver = await receiver_hub.acquire(bot)
    except Exception as exc:
        reason = str(exc) or type(exc).__name__
        app_logger.warning("Không nghe trực tiếp được qua %s: %s", bot.user, reason)
        await websocket.send_json({"type": "error", "message": reason})
        return

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[tuple[int, bytes]] = asyncio.Queue(maxsize=QUEUE_FRAMES)
    resample_state: dict[int, Any] = {}

    def put(item: tuple[int, bytes]) -> None:
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()  # client is behind: drop the oldest frame
        queue.put_nowait(item)

    def sink(user_id: int, pcm: bytes) -> None:
        # Runs on discord.py's socket thread: 48 kHz stereo -> 24 kHz mono.
        mono = audioop.tomono(pcm, 2, 0.5, 0.5)
        out, resample_state[user_id] = audioop.ratecv(mono, 2, 1, 48000, OUT_RATE, resample_state.get(user_id))
        loop.call_soon_threadsafe(put, (user_id, out))

    receiver_hub.add_sink(bot.bot_id, sink)
    channel = getattr(receiver.vc, "channel", None)
    app_logger.info("Bắt đầu nghe trực tiếp qua %s @ %s", bot.user, channel)
    await websocket.send_json({"type": "ready", "bot_id": bot.bot_id, "channel": getattr(channel, "name", None)})

    known: set[int] = set()

    async def writer() -> None:
        while True:
            user_id, pcm = await queue.get()
            if user_id not in known:
                known.add(user_id)
                await websocket.send_json(_speaker_info(bot, user_id))
            await websocket.send_bytes(struct.pack(">BQ", FRAME_TYPE_AUDIO, user_id) + pcm)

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
        app_logger.info("Dừng nghe trực tiếp qua %s", bot.user)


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
