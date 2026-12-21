"""Discord Rich Presence: show the dashboard on your own Discord profile.

Talks to the Discord desktop app over its local IPC socket (the same thing
games use for "Playing ..."), so it only works when the dashboard runs on the
same computer as the Discord app — not in Docker or on a VPS.

The text shown after "Playing" is the name of the Discord application whose
Client ID is configured (create one at https://discord.com/developers/applications).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import struct
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from core.logger import app_logger

OP_HANDSHAKE = 0
OP_FRAME = 1
OP_CLOSE = 2
OP_PING = 3
OP_PONG = 4

IO_TIMEOUT_SECONDS = 5.0
UPDATE_INTERVAL_SECONDS = 15.0
RETRY_INTERVAL_SECONDS = 30.0

MODE_LABELS = {
    "normal": "Normal",
    "auto_room": "Auto-Room",
    "relay": "Relay",
}


class DiscordNotFound(Exception):
    """No running Discord desktop app was found on this computer."""


class _IpcConnection:
    """Blocking connection to the Discord app's local IPC socket / named pipe."""

    def __init__(self, client_id: str) -> None:
        self.client_id = client_id
        self._sock: socket.socket | None = None
        self._pipe: Any = None

    # -- transport -------------------------------------------------------
    @staticmethod
    def _unix_candidates() -> list[Path]:
        bases: list[str] = []
        for name in ("XDG_RUNTIME_DIR", "TMPDIR", "TMP", "TEMP"):
            value = os.environ.get(name)
            if value:
                bases.append(value)
        bases += [tempfile.gettempdir(), "/tmp"]
        subdirs = ("", "app/com.discordapp.Discord", "snap.discord", ".flatpak/com.discordapp.Discord/xdg-run")
        seen: set[Path] = set()
        paths: list[Path] = []
        for base in bases:
            for sub in subdirs:
                for i in range(10):
                    path = Path(base) / sub / f"discord-ipc-{i}"
                    if path not in seen:
                        seen.add(path)
                        paths.append(path)
        return paths

    def _open(self) -> None:
        if sys.platform == "win32":
            for i in range(10):
                try:
                    self._pipe = open(rf"\\?\pipe\discord-ipc-{i}", "r+b", buffering=0)
                    return
                except OSError:
                    continue
            raise DiscordNotFound()
        for path in self._unix_candidates():
            if not path.exists():
                continue
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(IO_TIMEOUT_SECONDS)
            try:
                sock.connect(str(path))
            except OSError:
                sock.close()
                continue
            self._sock = sock
            return
        raise DiscordNotFound()

    def _write(self, data: bytes) -> None:
        if self._sock is not None:
            self._sock.sendall(data)
        elif self._pipe is not None:
            self._pipe.write(data)
            self._pipe.flush()
        else:
            raise ConnectionError("not connected")

    def _read_exact(self, size: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < size:
            if self._sock is not None:
                chunk = self._sock.recv(size - len(chunks))
            elif self._pipe is not None:
                chunk = self._pipe.read(size - len(chunks))
            else:
                raise ConnectionError("not connected")
            if not chunk:
                raise ConnectionError("Discord closed the connection")
            chunks += chunk
        return bytes(chunks)

    def _send(self, op: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self._write(struct.pack("<II", op, len(body)) + body)

    def _recv(self) -> tuple[int, dict[str, Any]]:
        op, length = struct.unpack("<II", self._read_exact(8))
        data = json.loads(self._read_exact(length).decode("utf-8")) if length else {}
        return op, data

    # -- protocol --------------------------------------------------------
    def connect(self) -> None:
        """Open the socket and do the handshake; raises on failure."""
        self._open()
        try:
            self._send(OP_HANDSHAKE, {"v": 1, "client_id": self.client_id})
            op, data = self._recv()
            if op == OP_CLOSE:
                raise ConnectionError(str(data.get("message") or "Discord refused the connection"))
            if data.get("evt") != "READY":
                raise ConnectionError(f"Unexpected handshake reply: {data.get('evt')}")
        except Exception:
            self.close()
            raise

    def request(self, cmd: str, args: dict[str, Any]) -> dict[str, Any]:
        """Send a command and wait for its reply (answering pings meanwhile)."""
        nonce = uuid.uuid4().hex
        self._send(OP_FRAME, {"cmd": cmd, "args": args, "nonce": nonce})
        while True:
            op, data = self._recv()
            if op == OP_PING:
                self._send(OP_PONG, data)
                continue
            if op == OP_CLOSE:
                raise ConnectionError(str(data.get("message") or "Discord closed the connection"))
            if data.get("nonce") != nonce:
                continue
            if data.get("evt") == "ERROR":
                raise RuntimeError(str((data.get("data") or {}).get("message") or "Discord returned an error"))
            return data

    def close(self) -> None:
        if self._sock is not None:
            with contextlib.suppress(OSError):
                self._send(OP_CLOSE, {})
            with contextlib.suppress(OSError):
                self._sock.close()
        if self._pipe is not None:
            with contextlib.suppress(OSError):
                self._pipe.close()
        self._sock = None
        self._pipe = None


class RichPresence:
    """Background task that keeps your Discord activity in sync with the bots."""

    def __init__(self) -> None:
        self.enabled = False
        self.client_id = ""
        self.large_image = ""
        self.status = "off"
        self._get_summary: Callable[[], dict[str, Any]] | None = None
        self._conn: _IpcConnection | None = None
        self._task: asyncio.Task[None] | None = None
        self._wake = asyncio.Event()
        self._last_activity: dict[str, Any] | None = None
        self._started_at = int(time.time())
        self._logged_status = ""

    # -- public API ------------------------------------------------------
    def configure(self, enabled: bool, client_id: str, large_image: str = "") -> None:
        """Apply new settings; takes effect right away if the task is running."""
        client_id = (client_id or "").strip()
        changed_client = client_id != self.client_id
        self.enabled = bool(enabled)
        self.client_id = client_id
        self.large_image = (large_image or "").strip()
        if changed_client:
            self._last_activity = None
        self._wake.set()

    def start(self, get_summary: Callable[[], dict[str, Any]]) -> None:
        """Start the background loop (call once from the running event loop)."""
        self._get_summary = get_summary
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="rich-presence")

    async def stop(self) -> None:
        """Clear the activity and disconnect."""
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None
        await self._disconnect(clear=True)

    # -- internals -------------------------------------------------------
    def _set_status(self, status: str) -> None:
        self.status = status
        if status != self._logged_status:
            self._logged_status = status
            if status == "connected":
                app_logger.info("Discord Rich Presence connected.")
            elif status == "discord_not_found":
                app_logger.info(
                    "Discord Rich Presence: Discord desktop app not found on this "
                    "computer (it only works when the dashboard runs next to Discord)."
                )
            elif status.startswith("error:"):
                app_logger.warning("Discord Rich Presence: %s", status[6:].strip())

    def _build_activity(self) -> dict[str, Any]:
        summary = self._get_summary() if self._get_summary else {}
        total = int(summary.get("total_bots") or 0)
        ready = int(summary.get("ready_bots") or 0)
        in_voice = int(summary.get("bots_in_voice") or 0)
        mode = MODE_LABELS.get(str(summary.get("active_mode") or ""), "")
        if total:
            details = f"{ready}/{total} bots online"
            state = f"{in_voice} in voice" + (f" · {mode}" if mode else "")
        else:
            details = "Managing a voice fleet"
            state = "Idle"
        activity: dict[str, Any] = {
            "details": details,
            "state": state,
            "timestamps": {"start": self._started_at},
        }
        if self.large_image:
            activity["assets"] = {"large_image": self.large_image, "large_text": "Chorus"}
        return activity

    async def _disconnect(self, clear: bool) -> None:
        conn, self._conn = self._conn, None
        self._last_activity = None
        if conn is None:
            return
        if clear:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.to_thread(conn.request, "SET_ACTIVITY", {"pid": os.getpid()}),
                    IO_TIMEOUT_SECONDS,
                )
        await asyncio.to_thread(conn.close)

    async def _tick(self) -> float:
        """One update; returns seconds to wait before the next one."""
        if not self.enabled:
            await self._disconnect(clear=True)
            self._set_status("off")
            return 3600.0
        if not self.client_id:
            await self._disconnect(clear=False)
            self._set_status("no_client_id")
            return 3600.0

        if self._conn is not None and self._conn.client_id != self.client_id:
            await self._disconnect(clear=True)
        if self._conn is None:
            conn = _IpcConnection(self.client_id)
            try:
                await asyncio.wait_for(asyncio.to_thread(conn.connect), IO_TIMEOUT_SECONDS * 2)
            except DiscordNotFound:
                self._set_status("discord_not_found")
                return RETRY_INTERVAL_SECONDS
            except Exception as exc:  # handshake refused, bad client id, timeout...
                await asyncio.to_thread(conn.close)
                self._set_status(f"error: {exc or type(exc).__name__}")
                return RETRY_INTERVAL_SECONDS
            self._conn = conn

        activity = self._build_activity()
        if activity != self._last_activity:
            try:
                await asyncio.wait_for(
                    asyncio.to_thread(
                        self._conn.request,
                        "SET_ACTIVITY",
                        {"pid": os.getpid(), "activity": activity},
                    ),
                    IO_TIMEOUT_SECONDS * 2,
                )
            except Exception as exc:
                await self._disconnect(clear=False)
                self._set_status(f"error: {exc or type(exc).__name__}")
                return RETRY_INTERVAL_SECONDS
            self._last_activity = activity
        self._set_status("connected")
        return UPDATE_INTERVAL_SECONDS

    async def _run(self) -> None:
        while True:
            self._wake.clear()
            try:
                delay = await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # never let presence take the dashboard down
                app_logger.debug("Rich Presence tick failed: %r", exc)
                delay = RETRY_INTERVAL_SECONDS
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._wake.wait(), delay)


rich_presence = RichPresence()
