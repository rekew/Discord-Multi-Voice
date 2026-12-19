"""One shared voice receiver per bot, used by Voice AI and live listening.

Each bot gets at most one :class:`VoiceReceiver` (one socket listener and one
voice-websocket hook). Consumers attach to it:

* Voice AI sets ``receiver.on_utterance``.
* Live listening adds functions to ``receiver.frame_sinks``.

The hub keeps the receiver alive while anyone uses it, re-attaches it when the
bot's voice connection changes (consumers carry over), and stops it once the
last consumer is gone.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any, Callable

from core.engine import bot_manager
from core.logger import app_logger
from core.voice_recv import FrameSink, VoiceReceiver

if TYPE_CHECKING:
    from core.engine import Bot


def our_user_ids() -> set[int]:
    """User IDs of every bot we run (Voice AI must not answer them)."""
    return {bot.user.id for bot in bot_manager.bots if bot.user is not None}


async def ensure_voice(bot: Bot) -> Any:
    """Full voice connection for ``bot`` (DAVE ready, undeafened) to receive media."""
    async with bot._audio_lock:
        vc = await bot._ensure_voice_client()
        await bot._wait_for_dave(vc)
    my_voice = bot.my_voice(vc.guild)
    if my_voice is not None and my_voice.self_deaf:
        # Discord sends no audio to a deafened account.
        app_logger.info("Undeafening %s so it can hear voice.", bot.user)
        await vc.guild.change_voice_state(
            channel=vc.channel, self_mute=my_voice.self_mute, self_deaf=False
        )
    return vc


class ReceiverHub:
    def __init__(self) -> None:
        self._receivers: dict[str, VoiceReceiver] = {}
        self._supervisor: asyncio.Task | None = None
        self._lock = asyncio.Lock()
        # Called with bot_id when a bot's receiver is dropped (bot closed).
        self.removed_listeners: list[Callable[[str], Any]] = []

    def get(self, bot_id: str) -> VoiceReceiver | None:
        return self._receivers.get(bot_id)

    async def acquire(self, bot: Bot) -> VoiceReceiver:
        """Receiver for ``bot``, connecting full voice (and undeafening) if needed."""
        async with self._lock:
            receiver = self._receivers.get(bot.bot_id)
            if receiver is not None and receiver.running and receiver.vc.is_connected():
                return receiver
            vc = await ensure_voice(bot)
            receiver = self._attach(bot.bot_id, vc, previous=receiver)
            if self._supervisor is None or self._supervisor.done():
                self._supervisor = asyncio.create_task(self._supervise())
            return receiver

    def _attach(self, bot_id: str, vc: Any, previous: VoiceReceiver | None) -> VoiceReceiver:
        receiver = VoiceReceiver(vc, None, ignore_user_ids=our_user_ids)
        if previous is not None:
            receiver.on_utterance = previous.on_utterance
            receiver.frame_sinks = list(previous.frame_sinks)
            receiver.silence_seconds = previous.silence_seconds
            with contextlib.suppress(Exception):
                previous.stop()
        receiver.start()
        self._receivers[bot_id] = receiver
        return receiver

    def add_sink(self, bot_id: str, sink: FrameSink) -> None:
        receiver = self._receivers.get(bot_id)
        if receiver is not None and sink not in receiver.frame_sinks:
            receiver.frame_sinks.append(sink)

    def remove_sink(self, bot_id: str, sink: FrameSink) -> None:
        receiver = self._receivers.get(bot_id)
        if receiver is not None and sink in receiver.frame_sinks:
            receiver.frame_sinks.remove(sink)
        self.release(bot_id)

    def release(self, bot_id: str) -> None:
        """Stop the bot's receiver if nobody uses it anymore."""
        receiver = self._receivers.get(bot_id)
        if receiver is None or receiver.on_utterance is not None or receiver.frame_sinks:
            return
        self._receivers.pop(bot_id, None)
        with contextlib.suppress(Exception):
            receiver.stop()

    def _drop(self, bot_id: str) -> None:
        receiver = self._receivers.pop(bot_id, None)
        if receiver is not None:
            with contextlib.suppress(Exception):
                receiver.stop()
        for listener in list(self.removed_listeners):
            with contextlib.suppress(Exception):
                listener(bot_id)

    async def _supervise(self) -> None:
        """Re-attach receivers when a bot reconnects voice; drop closed bots."""
        while self._receivers:
            await asyncio.sleep(3.0)
            bots = {bot.bot_id: bot for bot in bot_manager.bots}
            for bot_id, receiver in list(self._receivers.items()):
                bot = bots.get(bot_id)
                if bot is None or bot.is_closed():
                    self._drop(bot_id)
                    continue
                vc = bot.vc
                if vc is not None and vc is not receiver.vc and vc.is_connected():
                    app_logger.info("Voice connection of %s changed, re-attaching the receiver.", bot.user)
                    self._attach(bot_id, vc, previous=receiver)

    def stop_all(self) -> None:
        for bot_id in list(self._receivers):
            self._drop(bot_id)


receiver_hub = ReceiverHub()
