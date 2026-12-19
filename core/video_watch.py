"""Watch someone's camera or Go Live stream through a bot, in the dashboard.

The browser opens ``/ws/watch``, authenticates like ``/ws``, then sends
``{"type": "watch", "bot_id", "user_id", "kind": "camera" | "stream"}``.
The server answers with:

* binary: one JPEG per message (latest frame only, at most ~24 fps);
* ``{"type": "ready", "kind", "name"}`` once the video connection is up;
* ``{"type": "waiting"}`` if no picture arrived yet after a few seconds;
* ``{"type": "ended", "reason"}`` when the person turns it off or leaves;
* ``{"type": "error", "message"}`` when watching can't start.

Cameras ride on the bot's own voice connection. A Go Live stream has its own
media server: the bot sends gateway opcode 20 (STREAM_WATCH), Discord answers
with STREAM_CREATE (``rtc_server_id``) and STREAM_SERVER_UPDATE (endpoint and
token), and we open a second voice connection there just for that stream.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any, Callable

import discord
from discord.gateway import DiscordVoiceWebSocket
from discord.utils import MISSING
from discord.voice_state import ConnectionFlowState, VoiceConnectionState
from fastapi import WebSocket

from core.engine import bot_manager
from core.logger import app_logger
from core.video_recv import VideoReceiver, request_video
from core.voice_hub import ensure_voice

try:
    import davey
except ImportError:  # pragma: no cover
    davey = None  # type: ignore

GATEWAY_OP_STREAM_DELETE = 19
GATEWAY_OP_STREAM_WATCH = 20
STREAM_EVENTS = ("STREAM_CREATE", "STREAM_SERVER_UPDATE", "STREAM_DELETE", "STREAM_UPDATE")
WAITING_AFTER = 6.0


# ----------------------------------------------------------------------
# Go Live: gateway events and the stream's own voice connection
# ----------------------------------------------------------------------
def _stream_watchers(bot: Any) -> dict[str, "StreamConnection"]:
    """stream_key → connection; installs STREAM_* gateway parsers once per bot."""
    state = bot._connection
    watchers = getattr(state, "_mgl_stream_watchers", None)
    if watchers is None:
        watchers = {}
        state._mgl_stream_watchers = watchers

        def make(event: str) -> Callable[[dict[str, Any]], None]:
            def parse(data: dict[str, Any]) -> None:
                conn = watchers.get(str(data.get("stream_key")))
                if conn is not None:
                    conn.on_gateway_event(event, data)
            return parse

        for event in STREAM_EVENTS:
            state.parsers[event] = make(event)
    return watchers


class _StreamClient:
    """The bits of ``VoiceClient`` that ``VoiceConnectionState`` relies on."""

    supported_modes = discord.VoiceClient.supported_modes

    def __init__(self, bot: Any, channel: Any) -> None:
        self.loop = bot.loop
        self._state = bot._connection
        self._bot = bot
        self.channel = channel
        self.connection: StreamConnection | None = None

    @property
    def guild(self) -> Any:
        return self.channel.guild

    @property
    def user(self) -> Any:
        return self._bot.user

    @property
    def ws(self) -> Any:
        return self.connection.ws if self.connection else MISSING

    def stop(self) -> None:  # no audio player on a stream connection
        pass

    def cleanup(self) -> None:
        pass


class StreamConnection(VoiceConnectionState):
    """A receive-only voice connection to a Go Live stream's media server."""

    def __init__(self, bot: Any, channel: Any, streamer_id: int, session_id: str) -> None:
        client = _StreamClient(bot, channel)
        super().__init__(client)  # type: ignore[arg-type]
        client.connection = self
        self.bot = bot
        self.streamer_id = streamer_id
        self.stream_key = f"guild:{channel.guild.id}:{channel.id}:{streamer_id}"
        self.session_id = session_id
        self.ended = asyncio.Event()
        self.end_reason: str | None = None
        self.paused = False
        self._dave_group = channel.id
        self._dave_group_tried: set[int] = set()
        self._early_external_sender: bytes | None = None
        self._dave_log_left = 40

    def _dave_log(self, text: str, *args: Any) -> None:
        """Log the stream's E2EE handshake (first few steps only)."""
        if self._dave_log_left > 0:
            self._dave_log_left -= 1
            app_logger.info("Stream E2EE: " + text, *args)

    def dave_status(self) -> str:
        session = self.dave_session
        if session is None:
            return f"version={self.dave_protocol_version} session=None"
        return (
            f"version={self.dave_protocol_version} status={getattr(session, 'status', '?')} "
            f"ready={session.ready} epoch={getattr(session, 'epoch', '?')} group={self._dave_group}"
        )

    # Discord doesn't send VOICE_STATE/SERVER_UPDATE for streams; STREAM_*
    # gateway events carry the equivalent data instead.
    @property
    def self_voice_state(self) -> Any:  # type: ignore[override]
        return None

    def on_gateway_event(self, event: str, data: dict[str, Any]) -> None:
        if event == "STREAM_CREATE":
            if data.get("rtc_server_id"):
                self.server_id = int(data["rtc_server_id"])
                # Observed: joining straight away with the channel ID gets stale
                # proposals rejected ("WrongGroupId") and no welcome ever comes.
                # Starting with the server ID and, on that error, re-sending a
                # key package under the channel ID gets a welcome every time.
                if self.server_id not in self._dave_group_tried:
                    self._dave_group = self.server_id
            self.paused = bool(data.get("paused"))
        elif event == "STREAM_SERVER_UPDATE":
            self.token = data.get("token")
            endpoint = data.get("endpoint")
            if endpoint:
                self.endpoint = endpoint[6:] if endpoint.startswith("wss://") else endpoint
        elif event == "STREAM_UPDATE":
            self.paused = bool(data.get("paused"))
        elif event == "STREAM_DELETE":
            self.end_reason = data.get("reason") or "stream_ended"
            self.ended.set()
            return
        if (
            self.state is ConnectionFlowState.set_guild_voice_state
            and self.server_id and self.token and self.endpoint
        ):
            self.endpoint_ip = MISSING
            self._create_socket()
            self.state = ConnectionFlowState.got_both_voice_updates

    async def _voice_connect(self, *, self_deaf: bool = False, self_mute: bool = False, self_video: bool = False) -> None:
        self.server_id = None
        self.token = None
        self.endpoint = None
        # Set before sending so a fast reply can't race the state machine.
        self.state = ConnectionFlowState.set_guild_voice_state
        _stream_watchers(self.bot)[self.stream_key] = self
        await self.bot.ws.send_as_json({"op": GATEWAY_OP_STREAM_WATCH, "d": {"stream_key": self.stream_key}})

    async def _voice_disconnect(self) -> None:
        # Never fall back to the base class here: it would leave voice entirely.
        self.state = ConnectionFlowState.disconnected
        self._expecting_disconnect = True
        self._forget()
        with contextlib.suppress(Exception):
            await self.bot.ws.send_as_json({"op": GATEWAY_OP_STREAM_DELETE, "d": {"stream_key": self.stream_key}})

    async def _connect_websocket(self, resume: bool) -> DiscordVoiceWebSocket:
        async def hook(_ws: Any, msg: dict[str, Any]) -> None:
            op = msg.get("op")
            data = msg.get("d") or {}
            if op == DiscordVoiceWebSocket.SESSION_DESCRIPTION:
                self._dave_log("session description: dave_protocol_version=%s mode=%s",
                               data.get("dave_protocol_version"), data.get("mode"))
            elif isinstance(op, int) and 21 <= op <= 31:
                self._dave_log("json op %s %s", op, data)

        ws = await DiscordVoiceWebSocket.from_connection_state(self, resume=resume, hook=hook, seq_ack=-1)
        original_binary = ws.received_binary_message

        async def received_binary_message(msg: bytes) -> None:
            op = msg[2] if len(msg) > 2 else None
            self._dave_log("binary op %s (%d bytes, session=%s)", op, len(msg), self.dave_session is not None)
            if op == DiscordVoiceWebSocket.MLS_EXTERNAL_SENDER and self.dave_session is None:
                # Arrived before SESSION_DESCRIPTION created the session; the
                # library would drop it, so keep it for reinit_dave_session.
                self._early_external_sender = bytes(msg[3:])
            try:
                await original_binary(msg)
            except Exception as exc:
                self._dave_log("binary op %s failed: %r", op, exc)
                if "WrongGroupId" in str(exc) and self._switch_dave_group():
                    await self.reinit_dave_session()  # rejoin with the other group ID
                    return
                raise
            if op in (DiscordVoiceWebSocket.MLS_WELCOME, DiscordVoiceWebSocket.MLS_ANNOUNCE_COMMIT_TRANSITION):
                self._dave_log("after op %s: %s", op, self.dave_status())

        ws.received_binary_message = received_binary_message  # type: ignore[method-assign]
        self.state = ConnectionFlowState.websocket_connected
        return ws

    async def reinit_dave_session(self) -> None:
        if self.dave_protocol_version > 0:
            if davey is None:
                raise RuntimeError("davey library needed in order to use E2EE voice")
            if self.dave_session is not None:
                self.dave_session.reinit(self.dave_protocol_version, self.user.id, self._dave_group)
            else:
                self.dave_session = davey.DaveSession(self.dave_protocol_version, self.user.id, self._dave_group)
            if self._early_external_sender is not None:
                self._dave_log("applying external sender that arrived early")
                self.dave_session.set_external_sender(self._early_external_sender)
                self._early_external_sender = None
            await self.ws.send_binary(
                DiscordVoiceWebSocket.MLS_KEY_PACKAGE, self.dave_session.get_serialized_key_package()
            )
            self._dave_log("sent key package (group %s)", self._dave_group)
        elif self.dave_session:
            self.dave_session.reset()
            self.dave_session.set_passthrough_mode(True, 10)

    def _switch_dave_group(self) -> bool:
        """Try the other candidate MLS group ID (stream server / voice channel)."""
        self._dave_group_tried.add(self._dave_group)
        for candidate in (self.server_id, self.voice_client.channel.id):
            if candidate and candidate not in self._dave_group_tried:
                app_logger.info("Stream E2EE: retrying with MLS group %s", candidate)
                self._dave_group = candidate
                return True
        return False

    async def _recover_from_invalid_commit(self, transition_id: int) -> None:
        self._switch_dave_group()
        await super()._recover_from_invalid_commit(transition_id)

    async def open(self, timeout: float = 20.0) -> None:
        """Connect; fails fast if Discord answers with STREAM_DELETE instead."""
        connecting = asyncio.ensure_future(self.connect(
            reconnect=False, timeout=timeout, self_deaf=False, self_mute=True,
            self_video=False, resume=False, wait=True,
        ))
        refused = asyncio.ensure_future(self.ended.wait())
        try:
            await asyncio.wait({connecting, refused}, timeout=timeout + 2, return_when=asyncio.FIRST_COMPLETED)
        finally:
            refused.cancel()
        if connecting.done():
            connecting.result()  # re-raise connection errors
            return
        connecting.cancel()
        with contextlib.suppress(BaseException):
            await connecting
        if self.ended.is_set():
            raise RuntimeError(f"Discord refused to let us watch the stream: {self.end_reason}")
        raise asyncio.TimeoutError

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self.disconnect(cleanup=True)
        self._forget()

    def _forget(self) -> None:
        watchers = _stream_watchers(self.bot)
        if watchers.get(self.stream_key) is self:
            watchers.pop(self.stream_key, None)


async def _wait_dave(conn: Any, timeout: float = 10.0) -> None:
    """Wait until E2EE keys are ready (if the call uses DAVE at all)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        session = conn.dave_session
        if not conn.dave_protocol_version or (session is not None and session.ready):
            return
        await asyncio.sleep(0.2)


# ----------------------------------------------------------------------
# Dashboard websocket session
# ----------------------------------------------------------------------
def _is_live(bot: Any, user_id: int, kind: str) -> tuple[bool, Any]:
    """(still live?, bot's voice channel)."""
    channel = bot._current_voice_channel()
    if channel is None:
        return False, None
    state = channel.guild._voice_states.get(user_id)
    if state is None or state.channel is None or state.channel.id != channel.id:
        return False, channel
    return bool(state.self_stream if kind == "stream" else state.self_video), channel


def _display_name(bot: Any, channel: Any, user_id: int) -> str:
    user = (channel.guild.get_member(user_id) if channel else None) or bot.get_user(user_id)
    return getattr(user, "display_name", None) or str(user_id)


FeedKey = tuple[str, int, str]  # (bot_id, user_id, kind)


class VideoFeed:
    """One receiver (and, for Go Live, one stream connection) per watched video.

    Every dashboard viewer of the same camera/stream shares it: DAVE refuses to
    decrypt a frame twice (replay protection), so two receivers on the same
    video would starve each other.
    """

    def __init__(self, key: FeedKey, bot: Any, user_id: int, kind: str) -> None:
        self.key = key
        self.bot = bot
        self.user_id = user_id
        self.kind = kind
        self.viewers = 0
        self.sinks: set[Callable[[bytes], None]] = set()
        self.last_jpeg: bytes | None = None
        self.receiver: VideoReceiver | None = None
        self.stream_conn: StreamConnection | None = None
        self.conn: Any = None
        self.started_at = time.monotonic()

    def _on_jpeg(self, jpeg: bytes, _width: int, _height: int) -> None:
        # Decoder thread; each sink hands the frame to its own event loop.
        self.last_jpeg = jpeg
        for sink in list(self.sinks):
            with contextlib.suppress(Exception):
                sink(jpeg)

    async def start(self, channel: Any) -> None:
        bot = self.bot
        try:
            vc = await ensure_voice(bot)  # Discord only lets channel members watch
            if self.kind == "stream":
                conn = StreamConnection(bot, channel, self.user_id, vc._connection.session_id)
                self.stream_conn = conn
                try:
                    await conn.open()
                except asyncio.TimeoutError:
                    raise RuntimeError("Could not connect to the stream (timed out)") from None
                await _wait_dave(conn)
                self.conn = conn
                self.receiver = VideoReceiver(conn, self.user_id, self._on_jpeg, any_ssrc=True)
            else:
                conn = vc._connection
                if not getattr(conn, "_mgl_video_ready", False):
                    raise RuntimeError("The bot's voice connection predates video support — make the bot rejoin voice")
                self.conn = conn
                self.receiver = VideoReceiver(conn, self.user_id, self._on_jpeg)
            self.receiver.start()
            await request_video(self.conn)
        except BaseException:
            await self.stop()
            raise

    def alive(self) -> bool:
        if self.receiver is None:
            return False
        if self.stream_conn is not None:
            return not self.stream_conn.ended.is_set() and self.stream_conn.is_connected()
        vc = self.bot.vc
        return vc is not None and vc._connection is self.conn and vc.is_connected()

    def end_reason(self) -> str | None:
        if self.stream_conn is not None:
            if self.stream_conn.ended.is_set():
                return self.stream_conn.end_reason or "stream_ended"
            if self.stream_conn.state is ConnectionFlowState.disconnected:
                return "disconnected"
        elif not self.alive():
            return "disconnected"
        return None

    async def stop(self) -> None:
        if self.receiver is not None:
            self.receiver.stop()
            app_logger.info("Stopped receiving video (%s of %s): %s", self.kind, self.user_id, self.receiver.stats)
            self.receiver = None
        if self.stream_conn is not None:
            await self.stream_conn.close()
            self.stream_conn = None


_feeds: dict[FeedKey, VideoFeed] = {}
_feed_locks: dict[FeedKey, asyncio.Lock] = {}


async def _acquire_feed(bot: Any, user_id: int, kind: str, channel: Any) -> VideoFeed:
    key = (bot.bot_id, user_id, kind)
    async with _feed_locks.setdefault(key, asyncio.Lock()):
        feed = _feeds.get(key)
        if feed is not None and not feed.alive():
            _feeds.pop(key, None)
            await feed.stop()
            feed = None
        if feed is None:
            feed = VideoFeed(key, bot, user_id, kind)
            await feed.start(channel)
            _feeds[key] = feed
        feed.viewers += 1
        return feed


async def _release_feed(feed: VideoFeed) -> None:
    async with _feed_locks.setdefault(feed.key, asyncio.Lock()):
        feed.viewers -= 1
        if feed.viewers > 0:
            return
        if _feeds.get(feed.key) is feed:
            _feeds.pop(feed.key, None)
        await feed.stop()


async def watch_video(websocket: WebSocket, bot_id: str, user_id: int, kind: str) -> None:
    bot = bot_manager._find_bot(bot_id)
    if bot is None or not bot.is_ready():
        await websocket.send_json({"type": "error", "message": "Bot not found or not ready"})
        return
    live, channel = _is_live(bot, user_id, kind)
    if channel is None:
        await websocket.send_json({"type": "error", "message": "Bot is not in a voice channel"})
        return
    if not live:
        await websocket.send_json({"type": "ended", "reason": "not_live"})
        return

    name = _display_name(bot, channel, user_id)
    label = "stream" if kind == "stream" else "camera"
    try:
        feed = await _acquire_feed(bot, user_id, kind, channel)
    except Exception as exc:
        reason = str(exc) or type(exc).__name__
        app_logger.warning("Could not watch video of %s through %s: %s", user_id, bot.user, reason)
        with contextlib.suppress(Exception):
            await websocket.send_json({"type": "error", "message": reason})
        return

    loop = asyncio.get_running_loop()
    latest: dict[str, Any] = {"jpeg": None}
    have_frame = asyncio.Event()

    def _deliver(jpeg: bytes) -> None:
        latest["jpeg"] = jpeg
        have_frame.set()

    def sink(jpeg: bytes) -> None:
        # Decoder thread → this viewer's event loop; only the newest frame is kept.
        loop.call_soon_threadsafe(_deliver, jpeg)

    # Everything after acquiring the feed is inside try/finally, so a viewer
    # that disconnects at any moment always releases it.
    try:
        feed.sinks.add(sink)
        if feed.last_jpeg:
            _deliver(feed.last_jpeg)  # show the current picture right away
        app_logger.info("Watching %s of %s through %s (%d viewer(s))", label, name, bot.user, feed.viewers)
        await websocket.send_json({"type": "ready", "kind": kind, "name": name})

        async def writer() -> None:
            while True:
                await have_frame.wait()
                have_frame.clear()
                jpeg, latest["jpeg"] = latest["jpeg"], None
                if jpeg:
                    await websocket.send_bytes(jpeg)

        async def watchdog() -> str:
            joined = time.monotonic()
            warned = False
            while True:
                await asyncio.sleep(1.0)
                reason = feed.end_reason()
                if reason:
                    return reason
                still_live, _ = _is_live(bot, user_id, kind)
                if not still_live:
                    return "turned_off"
                receiver = feed.receiver
                if (not warned and receiver is not None and feed.last_jpeg is None
                        and time.monotonic() - joined > WAITING_AFTER):
                    warned = True
                    app_logger.info("No picture yet (%s of %s): %s", label, name, receiver.stats)
                    if feed.stream_conn is not None:
                        app_logger.info("Stream E2EE status: %s", feed.stream_conn.dave_status())
                    await websocket.send_json({"type": "waiting"})

        async def reader() -> None:
            while True:
                message = await websocket.receive()
                if message.get("type") == "websocket.disconnect":
                    return
                if '"stop"' in (message.get("text") or ""):
                    return

        watchdog_task = asyncio.create_task(watchdog())
        tasks = {asyncio.create_task(writer()), watchdog_task, asyncio.create_task(reader())}
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if watchdog_task in done and not watchdog_task.cancelled() and watchdog_task.exception() is None:
                with contextlib.suppress(Exception):
                    await websocket.send_json({"type": "ended", "reason": watchdog_task.result()})
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
    finally:
        feed.sinks.discard(sink)
        await _release_feed(feed)
        app_logger.info("Stopped watching %s of %s", label, name)
