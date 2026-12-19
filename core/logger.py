"""WebSocket log handler that buffers and streams application logs.

Besides the in-memory buffer for the WebSocket, logs are also written to
``logs/dashboard.log`` (rotating) so history survives restarts,
especially when running under systemd on a VPS.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import os
from collections import deque
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Awaitable, Callable

LogEntry = dict[str, str]
LogListener = Callable[[LogEntry], Awaitable[None]]


logger = logging.getLogger(__name__)

# Internal logger used for handler errors. Propagation is disabled to avoid a
# feedback loop through the websocket handler when a listener fails.
_internal_logger = logging.getLogger("DiscordVoice.internal")
_internal_logger.propagate = False


class WebSocketLogHandler(logging.Handler):
    """Buffer log records and forward them to async listeners in realtime."""

    def __init__(self) -> None:
        """Initialize the buffer, listener list and event loop reference."""
        super().__init__()
        self.logs_buffer: deque[LogEntry] = deque(maxlen=500)
        self.listeners: list[LogListener] = []
        self._loop: asyncio.AbstractEventLoop | None = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Store the event loop used for threadsafe listener dispatch."""
        self._loop = loop

    def add_listener(self, callback: LogListener) -> None:
        """Register an async callback that receives every new log entry."""
        if callback not in self.listeners:
            self.listeners.append(callback)

    def remove_listener(self, callback: LogListener) -> None:
        """Unregister a previously added async callback."""
        if callback in self.listeners:
            self.listeners.remove(callback)

    def get_recent_logs(self) -> list[LogEntry]:
        """Return a snapshot of the buffered log entries."""
        return list(self.logs_buffer)

    def clear_logs(self) -> None:
        """Remove every buffered log entry."""
        self.logs_buffer.clear()

    def emit(self, record: logging.LogRecord) -> None:
        """Format the record, buffer it and dispatch it to all listeners."""
        try:
            entry: LogEntry = {
                "timestamp": datetime.fromtimestamp(record.created).strftime(
                    "%H:%M:%S"
                ),
                "level": record.levelname,
                "message": self.format(record),
            }
            self.logs_buffer.append(entry)
            self._dispatch(entry)
        except Exception:
            self.handleError(record)

    def _dispatch(self, entry: LogEntry) -> None:
        """Schedule listener coroutines on the stored event loop."""
        loop = self._loop
        if loop is None or loop.is_closed() or not self.listeners:
            return

        for listener in list(self.listeners):
            try:
                future = asyncio.run_coroutine_threadsafe(listener(entry), loop)
            except RuntimeError:
                continue
            future.add_done_callback(self._on_dispatch_done)

    def _on_dispatch_done(self, future: concurrent.futures.Future[None]) -> None:
        """Log listener failures without interrupting the logging thread."""
        try:
            future.result()
        except Exception as exc:
            _internal_logger.error("WebSocket log listener failed: %s", exc)


log_handler = WebSocketLogHandler()
log_handler.setFormatter(logging.Formatter("%(message)s"))
app_logger = logging.getLogger("DiscordVoice")


LOG_DIR = Path(os.getenv("DATA_DIR") or Path(__file__).resolve().parent.parent) / "logs"
LOG_FILE = LOG_DIR / "dashboard.log"
MAX_LOG_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 3

file_log_handler: RotatingFileHandler | None = None


def _configure_file_handler() -> RotatingFileHandler | None:
    """Attach a RotatingFileHandler to ``logs/dashboard.log`` (best-effort)."""
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            LOG_FILE,
            maxBytes=MAX_LOG_BYTES,
            backupCount=LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        handler.setLevel(logging.INFO)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s: %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        return handler
    except Exception as exc:  # without a log file we still run with the WS buffer
        _internal_logger.warning("Could not open log file %s: %s", LOG_FILE, exc)
        return None


def _configure_root_logger() -> None:
    """Attach the websocket + file handlers and silence noisy third-party loggers."""
    global file_log_handler
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if log_handler not in root.handlers:
        root.addHandler(log_handler)

    if not any(
        isinstance(h, RotatingFileHandler)
        and getattr(h, "baseFilename", "") == str(LOG_FILE.resolve())
        for h in root.handlers
    ):
        file_log_handler = _configure_file_handler()
        if file_log_handler is not None:
            root.addHandler(file_log_handler)

    for name in ("discord", "discord.client", "discord.http", "aiohttp", "websockets"):
        logging.getLogger(name).setLevel(logging.ERROR)
    logging.getLogger("discord.gateway").setLevel(logging.WARNING)
    for name in ("discord.voice_state", "discord.voice_client", "discord.player"):
        logging.getLogger(name).setLevel(logging.WARNING)
    # Voice AI: model downloads (Hugging Face) and Whisper log every request at INFO.
    for name in ("httpx", "httpx2", "httpcore", "huggingface_hub", "faster_whisper", "filelock"):
        logging.getLogger(name).setLevel(logging.WARNING)


_configure_root_logger()

__all__ = [
    "LOG_DIR",
    "LOG_FILE",
    "LogEntry",
    "LogListener",
    "WebSocketLogHandler",
    "app_logger",
    "file_log_handler",
    "log_handler",
]
