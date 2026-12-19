"""Manage the Cloudflare Quick Tunnel for the dashboard."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import re
import shutil
import signal
from pathlib import Path
from typing import Any, Callable

from core.logger import app_logger

DEFAULT_BINARY_PATH = "/usr/local/bin/cloudflared"
URL_TIMEOUT_SECONDS = 25.0
TERMINATE_TIMEOUT_SECONDS = 5.0
URL_PATTERN = re.compile(r"https://[a-zA-Z0-9-]+\.trycloudflare\.com")

UrlCallback = Callable[[str], Any]


class CloudflareTunnelManager:
    """Run cloudflared quick tunnel and track its status for the API."""

    def __init__(self, binary_path: str = DEFAULT_BINARY_PATH) -> None:
        self.binary_path: str = binary_path
        self.process: asyncio.subprocess.Process | None = None
        self.public_url: str | None = None
        self.is_running: bool = False
        self._drain_task: asyncio.Task[None] | None = None
        self._unavailable_warned: bool = False
        self._url_callbacks: list[UrlCallback] = []
        # Each public URL is announced only once per process
        # (even if a restarted tunnel happens to get the same URL back).
        self._announced_urls: set[str] = set()

    def add_url_callback(self, callback: UrlCallback) -> None:
        """Register a callback that receives the public URL each time start() gets a new one."""
        if callback not in self._url_callbacks:
            self._url_callbacks.append(callback)

    def remove_url_callback(self, callback: UrlCallback) -> None:
        """Remove a registered URL callback."""
        if callback in self._url_callbacks:
            self._url_callbacks.remove(callback)

    def _notify_url_callbacks(self, url: str) -> None:
        """Call URL callbacks (sync/async) safely, without breaking tunnel start."""
        for callback in list(self._url_callbacks):
            try:
                result = callback(url)
            except Exception:
                app_logger.exception(
                    "URL callback %s raised an error",
                    getattr(callback, "__qualname__", callback),
                )
                continue
            if not inspect.isawaitable(result):
                continue
            try:
                task = asyncio.get_running_loop().create_task(result)  # type: ignore[arg-type]
            except RuntimeError:
                if inspect.iscoroutine(result):
                    result.close()
                app_logger.warning("No running event loop for the async URL callback.")
                continue
            task.add_done_callback(self._on_url_callback_done)

    @staticmethod
    def _on_url_callback_done(task: "asyncio.Task[Any]") -> None:
        """Record an error from an async URL callback without raising a warning."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            app_logger.error("Async URL callback raised an error: %s", exc)

    def is_available(self) -> bool:
        """Check that the cloudflared binary exists and is executable."""
        path = Path(self.binary_path)
        if path.is_file() and os.access(path, os.X_OK):
            self._unavailable_warned = False
            return True

        # Fallback: look for cloudflared on PATH
        found = shutil.which("cloudflared")
        if found is not None:
            if found != self.binary_path:
                app_logger.info("Using cloudflared from PATH: %s", found)
            self.binary_path = found
            self._unavailable_warned = False
            return True

        if not self._unavailable_warned:
            app_logger.error(
                "cloudflared not found (checked %s and PATH).",
                self.binary_path,
            )
            self._unavailable_warned = True
        return False

    async def start(self, local_port: int) -> str | None:
        """Run a quick tunnel to ``127.0.0.1:{local_port}``; returns the public URL."""
        if self.is_running:
            app_logger.info("Tunnel already running; stopping the old one before starting a new one.")
            await self.stop()

        if not self.is_available():
            return None

        command = [
            self.binary_path,
            "tunnel",
            "--url",
            f"http://127.0.0.1:{local_port}",
        ]
        app_logger.info("Starting cloudflared: %s", " ".join(command))

        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
            )
        except Exception as exc:
            app_logger.error("Could not run cloudflared: %s", exc)
            return None

        self.process = process
        self.is_running = True

        url = await self._wait_for_url(process)
        if url is None:
            await self.stop()
            return None

        self.public_url = url
        # Keep draining the remaining output so the pipe buffer doesn't fill up
        self._drain_task = asyncio.create_task(
            self._drain_output(process), name="cloudflared-output-drain"
        )
        app_logger.info("Public tunnel: %s", url)
        # Dedupe at the tunnel layer: on a new URL, fire the callback as a
        # fire-and-forget task (async callbacks get their own task; the
        # webhook/DM is off the critical path and doesn't block startup).
        if url not in self._announced_urls:
            self._announced_urls.add(url)
            self._notify_url_callbacks(url)
        return url

    async def _wait_for_url(self, process: asyncio.subprocess.Process) -> str | None:
        """Read cloudflared output until a URL is found or it times out."""
        stream = process.stdout
        if stream is None:
            return None

        loop = asyncio.get_running_loop()
        deadline = loop.time() + URL_TIMEOUT_SECONDS

        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                app_logger.error(
                    "Timed out after %.0fs waiting for cloudflared to create the tunnel.",
                    URL_TIMEOUT_SECONDS,
                )
                return None

            try:
                line = await asyncio.wait_for(stream.readline(), timeout=remaining)
            except asyncio.TimeoutError:
                app_logger.error(
                    "Timed out after %.0fs waiting for cloudflared to create the tunnel.",
                    URL_TIMEOUT_SECONDS,
                )
                return None

            if not line:
                app_logger.error("cloudflared exited before the tunnel was ready.")
                return None

            text = line.decode("utf-8", errors="replace")
            app_logger.debug("cloudflared: %s", text.rstrip())
            match = URL_PATTERN.search(text)
            if match is not None:
                return match.group(0)

    async def _drain_output(self, process: asyncio.subprocess.Process) -> None:
        """Keep draining the remaining output so the pipe buffer doesn't fill up."""
        stream = process.stdout
        if stream is None:
            return

        try:
            while True:
                line = await stream.readline()
                if not line:
                    return
                app_logger.debug(
                    "cloudflared: %s",
                    line.decode("utf-8", errors="replace").rstrip(),
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            app_logger.debug("Stopped reading cloudflared output: %s", exc)

    def _signal_process(self, process: asyncio.subprocess.Process, force: bool) -> None:
        """Signal the whole process group to clean up child processes too."""
        sig = signal.SIGKILL if force else signal.SIGTERM
        try:
            os.killpg(os.getpgid(process.pid), sig)
        except (ProcessLookupError, PermissionError):
            with contextlib.suppress(ProcessLookupError):
                if force:
                    process.kill()
                else:
                    process.terminate()

    async def stop(self) -> None:
        """Stop cloudflared and clear all state."""
        if self._drain_task is not None:
            self._drain_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._drain_task
            self._drain_task = None

        process = self.process
        if process is not None:
            if process.returncode is None:
                self._signal_process(process, force=False)
                try:
                    await asyncio.wait_for(
                        process.wait(), timeout=TERMINATE_TIMEOUT_SECONDS
                    )
                except asyncio.TimeoutError:
                    app_logger.warning(
                        "cloudflared did not exit after %.0fs; force-killing.",
                        TERMINATE_TIMEOUT_SECONDS,
                    )
                    self._signal_process(process, force=True)
                    await process.wait()

            # Drain the rest of the output to close the pipe and avoid a transport leak
            stream = process.stdout
            if stream is not None:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(stream.read(), timeout=1.0)

        self.process = None
        self.public_url = None
        self.is_running = False
        app_logger.info("Stopped the cloudflared tunnel.")

    def get_status(self) -> dict[str, Any]:
        """Return the tunnel status for the dashboard API."""
        return {
            "available": self.is_available(),
            "running": self.is_running,
            "public_url": self.public_url,
            "binary_path": self.binary_path,
        }


tunnel_manager = CloudflareTunnelManager()

__all__ = ["CloudflareTunnelManager", "tunnel_manager"]
