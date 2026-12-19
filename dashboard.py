"""Dashboard startup entrypoint (replaces self-bot.py)."""

from __future__ import annotations

import asyncio
import os
import socket
import sys
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from config import config, first_run_setup, load_start_state
from core.api import router as api_router
from core.auth import auth_middleware
from core.engine import bot_manager, raise_open_file_limit
from core.logger import app_logger, log_handler
from core.notify import notify_new_url
from core.tunnel import tunnel_manager
from core.web import dashboard_route, listen_endpoint, watch_endpoint, websocket_endpoint

BANNER = """
 ███╗   ███╗ ██████╗ ██╗
 ████╗ ████║██╔════╝ ██║
 ██╔████╔██║██║  ███╗██║
 ██║╚██╔╝██║██║   ██║██║
 ██║ ╚═╝ ██║╚██████╔╝███████╗
 ╚═╝     ╚═╝ ╚═════╝ ╚══════╝ 
"""


def get_local_ip() -> str:
    """Return the machine's LAN IP (not loopback)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Don't send any real data; this just makes the OS pick an interface and source IP
        sock.connect(("8.8.8.8", 80))
        return str(sock.getsockname()[0])
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


_shutdown_done = False


async def shutdown() -> None:
    """Stop the bots and the tunnel; run cleanup only once."""
    global _shutdown_done
    if _shutdown_done:
        return
    _shutdown_done = True

    await bot_manager.stop_all()
    await tunnel_manager.stop()
    print("System stopped.")
    sys.stdout.flush()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Cleanup on uvicorn shutdown (Ctrl+C or SIGTERM)."""
    yield
    await shutdown()


def create_app() -> FastAPI:
    """Create the FastAPI app with middleware and all routes."""
    app = FastAPI(title="kwishtt", lifespan=lifespan)
    app.middleware("http")(auth_middleware)
    app.include_router(api_router)
    app.add_api_websocket_route("/ws", websocket_endpoint)
    app.add_api_websocket_route("/ws/listen", listen_endpoint)
    app.add_api_websocket_route("/ws/watch", watch_endpoint)
    app.add_api_route(
        "/", dashboard_route, methods=["GET"], response_class=HTMLResponse
    )
    return app


def _schedule_auto_start() -> None:
    """Auto-start the bots from the saved START payload if AUTO_START_BOTS is on.

        Runs as a background task (token filtering + login still happen inside
        ``start_normal``/``start_auto_room``) so the server isn't blocked waiting.
    """
    if not config.auto_start_bots:
        return

    payload = load_start_state()
    if payload is None:
        app_logger.info(
            "AUTO_START_BOTS is on but no START payload has been saved; skipping."
        )
        return

    try:
        mode = str(payload.get("mode", ""))
        channel_ids = [int(cid) for cid in (payload.get("channel_ids") or [])]
        delay = float(payload.get("delay", 5.0))
        leader_count = int(payload.get("leader_count", 5))
    except (TypeError, ValueError):
        app_logger.warning("Saved START payload is invalid; skipping auto-start.")
        return

    if mode not in ("normal", "auto_room", "relay") or not channel_ids:
        app_logger.warning("Saved START payload is invalid; skipping auto-start.")
        return
    if not bot_manager.tokens:
        app_logger.warning(
            "AUTO_START_BOTS is on but there are no tokens; skipping auto-start."
        )
        return

    app_logger.info(
        "AUTO_START_BOTS on: auto-starting the bots (mode=%s, channels=%s, delay=%s)...",
        mode,
        channel_ids,
        delay,
    )
    if mode == "normal":
        asyncio.create_task(bot_manager.start_normal(channel_ids, delay))
    elif mode == "relay":
        asyncio.create_task(bot_manager.start_relay(channel_ids, delay))
    else:
        asyncio.create_task(
            bot_manager.start_auto_room(channel_ids[0], leader_count, delay)
        )


def print_banner(lan_ip: str, tunnel_url: str | None) -> None:
    """Print the banner and access links to the terminal."""
    os.system("cls" if os.name == "nt" else "clear")
    print(BANNER)
    print()
    print(" Dashboard is running!")
    print()
    print(f" LAN access   : http://{lan_ip}:{config.port}")
    if tunnel_url:
        print(f" Remote access: {tunnel_url}")
    else:
        print(" Cloudflare Tunnel unavailable")
    print()
    print(" Press Ctrl+C to stop the system.")
    # Make sure the banner shows even when stdout is redirected
    sys.stdout.flush()


async def main() -> None:
    """Start the dashboard: config, tunnel, web server, and cleanup on exit."""
    raise_open_file_limit()
    first_run_setup()
    config.reload()

    # Load tokens from file to keep data between sessions
    bot_manager.tokens_file = config.tokens_file
    bot_manager.load_tokens()
    bot_manager.load_relay_kicked()

    # Inject live config into the engine (the engine doesn't import config).
    bot_manager.auto_filter_tokens = config.auto_filter_tokens

    loop = asyncio.get_running_loop()
    log_handler.set_loop(loop)

    # Wire up the new-tunnel-link notification (webhook) before the tunnel starts
    tunnel_manager.add_url_callback(notify_new_url)
    tunnel_manager.binary_path = config.cloudflared_path

    app = create_app()
    lan_ip = get_local_ip()

    try:
        tunnel_url: str | None = None
        if config.enable_tunnel:
            tunnel_url = await tunnel_manager.start(config.port)
            if tunnel_url is None:
                app_logger.warning("Could not start the Cloudflare Tunnel.")
        else:
            app_logger.info("Cloudflare Tunnel is disabled in the config.")

        # Once the tunnel is ready: auto-start the bots if enabled in the config
        _schedule_auto_start()

        print_banner(lan_ip, tunnel_url)

        # uvicorn.run() creates a new event loop, which we can't use inside async main;
        # use Server.serve() to run on the same loop as bot_manager/tunnel.
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                host=config.host,
                port=config.port,
                log_level="warning",
            )
        )
        await server.serve()
    finally:
        # Safety net if uvicorn exits without running the lifespan shutdown
        await shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # Ctrl+C escaping main (e.g. right at startup) -> exit quietly
        pass
