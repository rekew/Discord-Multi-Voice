"""Serve the dashboard HTML and the realtime WebSocket."""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from core.auth import verify_token
from core.engine import bot_manager
from core.logger import app_logger, log_handler

router: APIRouter = APIRouter()

AUTH_TIMEOUT_SECONDS = 10.0
MESSAGE_QUEUE_SIZE = 1000


# -----------------------------------------------------------------------------
# WebSocket
# -----------------------------------------------------------------------------
async def _reject(websocket: WebSocket) -> None:
    """Send an Unauthorized error then close the connection."""
    with contextlib.suppress(Exception):
        await websocket.send_json({"type": "error", "message": "Unauthorized"})
    with contextlib.suppress(Exception):
        await websocket.close(code=1008)


def _enqueue(queue: asyncio.Queue[dict[str, Any]], message: dict[str, Any]) -> None:
    """Add a message to the queue, dropping it if the queue is full."""
    try:
        queue.put_nowait(message)
    except asyncio.QueueFull:
        app_logger.debug("WebSocket queue full; dropping %s", message.get("type"))


async def _writer_loop(
    websocket: WebSocket, queue: asyncio.Queue[dict[str, Any]]
) -> None:
    """Send queued messages to the client in order."""
    while True:
        message = await queue.get()
        try:
            await websocket.send_json(message)
        except Exception:
            return


async def _stream_events(websocket: WebSocket) -> None:
    """Register listeners and push realtime state/log until the client disconnects."""
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=MESSAGE_QUEUE_SIZE)

    async def on_state(_state: dict[str, Any]) -> None:
        _enqueue(queue, {"type": "state_update", "data": bot_manager.get_summary()})

    async def on_log(entry: dict[str, str]) -> None:
        _enqueue(queue, {"type": "log", "data": entry})

    async def on_dm(event: dict[str, Any]) -> None:
        _enqueue(queue, {"type": "dm_message", "data": event})

    bot_manager.add_state_listener(on_state)
    bot_manager.add_dm_listener(on_dm)
    log_handler.add_listener(on_log)
    writer_task = asyncio.create_task(_writer_loop(websocket, queue))

    try:
        await websocket.send_json(
            {"type": "state_update", "data": bot_manager.get_summary()}
        )
        await websocket.send_json(
            {"type": "logs_history", "data": log_handler.get_recent_logs()}
        )

        while True:
            await websocket.receive()
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        app_logger.warning("WebSocket session ended: %s", exc)
    finally:
        writer_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer_task
        bot_manager.remove_state_listener(on_state)
        bot_manager.remove_dm_listener(on_dm)
        log_handler.remove_listener(on_log)


async def _authenticate(websocket: WebSocket) -> bool:
    """Accept the connection and authenticate the JWT via the first ``{"type": "auth"}`` message."""
    await websocket.accept()

    try:
        raw = await asyncio.wait_for(
            websocket.receive_json(), timeout=AUTH_TIMEOUT_SECONDS
        )
    except WebSocketDisconnect:
        return False
    except (asyncio.TimeoutError, ValueError, json.JSONDecodeError):
        await _reject(websocket)
        return False

    token = (
        raw.get("token")
        if isinstance(raw, dict) and raw.get("type") == "auth"
        else None
    )
    if not isinstance(token, str) or verify_token(token) is None:
        await _reject(websocket)
        return False
    return True


@router.websocket("/ws/listen")
async def listen_endpoint(websocket: WebSocket) -> None:
    """Live listening: stream the audio the bot hears in voice to the browser."""
    if not await _authenticate(websocket):
        return
    try:
        raw = await asyncio.wait_for(websocket.receive_json(), timeout=AUTH_TIMEOUT_SECONDS)
    except Exception:
        with contextlib.suppress(Exception):
            await websocket.close()
        return
    bot_id = raw.get("bot_id") if isinstance(raw, dict) and raw.get("type") == "listen" else None
    if not isinstance(bot_id, str) or not bot_id:
        with contextlib.suppress(Exception):
            await websocket.send_json({"type": "error", "message": "Missing bot_id"})
            await websocket.close()
        return
    from core.voice_monitor import stream_bot_audio

    try:
        await stream_bot_audio(websocket, bot_id)
    finally:
        with contextlib.suppress(Exception):
            await websocket.close()


@router.websocket("/ws/watch")
async def watch_endpoint(websocket: WebSocket) -> None:
    """Watch someone's camera / stream (Go Live) through a bot, as a stream of JPEG images."""
    if not await _authenticate(websocket):
        return
    try:
        raw = await asyncio.wait_for(websocket.receive_json(), timeout=AUTH_TIMEOUT_SECONDS)
    except Exception:
        with contextlib.suppress(Exception):
            await websocket.close()
        return
    ok = isinstance(raw, dict) and raw.get("type") == "watch"
    bot_id = raw.get("bot_id") if ok else None
    kind = raw.get("kind") if ok else None
    try:
        user_id = int(raw.get("user_id")) if ok else 0
    except (TypeError, ValueError):
        user_id = 0
    if not isinstance(bot_id, str) or not bot_id or not user_id or kind not in ("camera", "stream"):
        with contextlib.suppress(Exception):
            await websocket.send_json({"type": "error", "message": "Missing bot_id / user_id / kind"})
            await websocket.close()
        return
    from core.video_watch import watch_video

    try:
        await watch_video(websocket, bot_id, user_id, kind)
    finally:
        with contextlib.suppress(Exception):
            await websocket.close()


@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    """Authenticate the JWT via the first message, then open the realtime stream."""
    if not await _authenticate(websocket):
        return

    # The log handler needs the event loop to push logs from every thread to the dashboard
    log_handler.set_loop(asyncio.get_running_loop())
    app_logger.info("Dashboard connected via WebSocket.")
    await _stream_events(websocket)


# -----------------------------------------------------------------------------
# Dashboard HTML
# -----------------------------------------------------------------------------
@router.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    """Return the whole dashboard HTML as a single-page app."""
    return HTMLResponse(content=get_dashboard_html())


# Alias so dashboard.py can register the route directly
dashboard_route = dashboard


def get_dashboard_html() -> str:
    """Return the dashboard's inline HTML/CSS/JS (no external dependencies)."""
    return _DASHBOARD_HTML


_DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Chorus</title>
<style>
:root{
  --bg:#0b0a16; --bg-2:#100e20; --surface:#14122a; --surface-2:#1a1733; --surface-3:#231f42;
  --border:#262244; --border-strong:#363060;
  --text:#eeecff; --text-muted:#a9a5c9; --text-faint:#7d79a0;
  --accent:#7c5cff; --accent-2:#b26bff; --accent-hover:#6a49f5; --accent-soft:rgba(124,92,255,.16);
  --green:#22c55e; --yellow:#f5b544; --red:#f2545b; --gray:#7d79a0;
  --radius:12px; --radius-lg:18px;
  --shadow:0 18px 40px rgba(4,2,20,.55);
  --glow:0 0 0 1px rgba(124,92,255,.35),0 10px 30px rgba(124,92,255,.18);
  --console:#08070f;
  --mono:"JetBrains Mono","Cascadia Code","Fira Code",Consolas,monospace;
  color-scheme:dark;
}
:root[data-theme="light"]{
  --bg:#f4f3fb; --bg-2:#eceafa; --surface:#ffffff; --surface-2:#f6f5fd; --surface-3:#ebe8fb;
  --border:#e1def3; --border-strong:#cbc6ea;
  --text:#1b1838; --text-muted:#555079; --text-faint:#8581a6;
  --accent:#6a49f5; --accent-2:#9b4dff; --accent-hover:#5a39e0; --accent-soft:rgba(106,73,245,.12);
  --green:#16a34a; --yellow:#d68a00; --red:#e03e46; --gray:#8581a6;
  --shadow:0 14px 34px rgba(40,30,110,.12);
  --glow:0 0 0 1px rgba(106,73,245,.35),0 10px 26px rgba(106,73,245,.14);
  --console:#16142b;
  color-scheme:light;
}
*{box-sizing:border-box;}
html,body{margin:0;padding:0;}
body{background:var(--bg);color:var(--text);font-family:Inter,"SF Pro Text",-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;font-size:14px;line-height:1.5;-webkit-font-smoothing:antialiased;}
.hidden{display:none !important;}
.mono{font-family:var(--mono);}
h2{margin:0;font-size:15px;font-weight:600;}
h3{margin:0 0 8px;font-size:16px;}
a{color:var(--accent);}
:focus-visible{outline:2px solid var(--accent);outline-offset:2px;border-radius:4px;}
::selection{background:var(--accent-soft);}
@media (prefers-reduced-motion:reduce){
  *{transition:none !important;animation:none !important;}
}

/* ---------- Icons ---------- */
.ico{display:inline-flex;width:16px;height:16px;flex:0 0 auto;}
.ico svg{width:100%;height:100%;display:block;}

/* ---------- Login ---------- */
.login-screen{position:fixed;inset:0;z-index:100;background:var(--bg);display:flex;align-items:center;justify-content:center;padding:20px;}
.login-card{position:relative;width:100%;max-width:400px;background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg);padding:32px 28px;text-align:center;box-shadow:var(--shadow);}
.login-logo{width:56px;height:56px;margin:0 auto 14px;border-radius:16px;background:var(--accent-soft);border:1px solid var(--accent);display:flex;align-items:center;justify-content:center;color:var(--accent);}
.login-logo .ico{width:28px;height:28px;}
.login-card h1{font-size:20px;margin-bottom:6px;}
.login-sub{color:var(--text-muted);font-size:13px;margin:0 0 22px;}
.password-field{position:relative;margin-bottom:6px;}
.password-field input{width:100%;padding-right:44px !important;}
.password-field .icon-btn{position:absolute;right:4px;top:50%;transform:translateY(-50%);}
.login-error{color:var(--red);min-height:18px;font-size:12px;margin:8px 0;}

/* ---------- Buttons & inputs ---------- */
.btn{display:inline-flex;align-items:center;justify-content:center;gap:8px;min-height:38px;padding:8px 14px;border-radius:8px;border:1px solid var(--border);background:var(--surface-2);color:var(--text);font:inherit;font-size:13px;font-weight:600;cursor:pointer;transition:background .15s,border-color .15s,color .15s,transform .05s;}
.btn:hover{border-color:var(--border-strong);background:var(--surface-3);}
.btn:active{transform:translateY(1px);}
.btn:disabled{opacity:.5;cursor:not-allowed;}
.btn-block{width:100%;}
.btn-sm{min-height:32px;padding:5px 10px;font-size:12px;}
.btn-primary{background:var(--accent);border-color:var(--accent);color:#fff;}
.btn-primary:hover{background:var(--accent-hover);border-color:var(--accent-hover);}
.btn-success{background:var(--green);border-color:var(--green);color:#fff;}
.btn-success:hover{filter:brightness(1.08);background:var(--green);}
.btn-danger{background:var(--red);border-color:var(--red);color:#fff;}
.btn-danger:hover{filter:brightness(1.08);background:var(--red);}
.btn-ghost{background:transparent;border-color:transparent;color:var(--text-muted);}
.btn-ghost:hover{background:var(--surface-3);border-color:transparent;color:var(--text);}
.icon-btn{display:inline-flex;align-items:center;justify-content:center;width:34px;height:34px;border-radius:8px;border:1px solid transparent;background:transparent;color:var(--text-muted);cursor:pointer;transition:background .15s,color .15s;}
.icon-btn:hover:not(:disabled){background:var(--surface-3);color:var(--text);}
.icon-btn:disabled{opacity:.45;cursor:not-allowed;}
input[type="text"],input[type="password"],input[type="number"],select,textarea{background:var(--bg);border:1px solid var(--border);color:var(--text);border-radius:8px;padding:9px 11px;font:inherit;font-size:13px;outline:none;transition:border-color .15s;}
input:focus,select:focus,textarea:focus{border-color:var(--accent);}
input::placeholder,textarea::placeholder{color:var(--text-faint);}
label{display:flex;flex-direction:column;gap:5px;color:var(--text-muted);font-size:12px;font-weight:600;}

/* ---------- Layout ---------- */
.container{max-width:1440px;margin:0 auto;padding:16px;display:grid;gap:16px;}
.panel{background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg);padding:16px;}
.panel-head{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:12px;}
.count{color:var(--text-faint);font-size:12px;font-weight:600;background:var(--bg);border:1px solid var(--border);border-radius:999px;padding:2px 10px;}

/* ---------- Header ---------- */
.logo-mark{width:30px;height:30px;border-radius:9px;background:var(--accent-soft);border:1px solid var(--accent);color:var(--accent);display:flex;align-items:center;justify-content:center;}
.logo-mark .ico{width:17px;height:17px;}
.header-right{margin-left:auto;display:flex;align-items:center;gap:10px;flex-wrap:wrap;}

/* ---------- Tabs ---------- */
.tab-btn{display:inline-flex;align-items:center;justify-content:center;gap:7px;flex:0 0 auto;min-height:38px;padding:8px 18px;border-radius:8px;border:1px solid transparent;background:transparent;color:var(--text-muted);font:inherit;font-size:13px;font-weight:600;cursor:pointer;white-space:nowrap;transition:background .15s,color .15s,border-color .15s;}
.tab-btn:hover{color:var(--text);background:var(--surface-3);}
.tab-btn[aria-selected="true"]{background:var(--accent-soft);border-color:var(--accent);color:var(--accent);}
.tab-btn .ico{width:15px;height:15px;}
.tab-panel{display:grid;gap:16px;}
.tab-panel[hidden]{display:none !important;}
#panel-log .log-console{height:min(540px,62vh);}

/* ---------- Stat cards ---------- */
.stats-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;}
.stat-card{display:flex;align-items:center;gap:12px;background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg);padding:14px 16px;}
.stat-ico{width:38px;height:38px;border-radius:10px;background:var(--bg);border:1px solid var(--border);display:flex;align-items:center;justify-content:center;color:var(--text-muted);}
.stat-ico .ico{width:18px;height:18px;}
.stat-value{font-size:22px;font-weight:700;line-height:1.2;font-variant-numeric:tabular-nums;}
.stat-label{color:var(--text-muted);font-size:12px;font-weight:600;}
.stat-card.online .stat-ico{color:var(--green);border-color:var(--green);background:rgba(35,165,90,.12);}
.stat-card.voice .stat-ico{color:var(--accent);border-color:var(--accent);background:var(--accent-soft);}
.stat-card.errors .stat-ico{color:var(--red);border-color:var(--red);background:rgba(242,63,67,.12);}
.stat-card.errors.has-errors .stat-value{color:var(--red);}

/* ---------- Main grid ---------- */
/* Tool dock: tabs + one tool visible at a time, scrolls on its own. */
.tool-tabs{display:flex;gap:4px;background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg);padding:5px;flex:0 0 auto;}
.tool-tab{flex:1 1 auto;min-width:0;overflow:hidden;text-overflow:ellipsis;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;min-height:52px;padding:6px 2px;border-radius:8px;border:1px solid transparent;background:transparent;color:var(--text-muted);font:inherit;font-size:11px;letter-spacing:-.01em;font-weight:600;cursor:pointer;white-space:nowrap;transition:background .15s,color .15s,border-color .15s;}
.tool-tab .ico{width:18px;height:18px;}
.tool-tab:hover{color:var(--text);background:var(--surface-3);}
.tool-tab[aria-selected="true"]{background:var(--accent-soft);border-color:var(--accent);color:var(--accent);}
.tool-pane{display:grid;grid-template-columns:minmax(0,1fr);gap:16px;}
.tool-pane>*{min-width:0;}
.tool-pane[hidden]{display:none;}
.bots-panel{min-height:200px;}
/* ---------- Bot cards ---------- */
.bots-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:12px;}
.bot-card{background:var(--surface-2);border:1px solid var(--border);border-radius:var(--radius);padding:12px;display:flex;flex-direction:column;gap:10px;transition:border-color .15s;}
.bot-card:hover{border-color:var(--border-strong);}
.avatar{width:40px;height:40px;border-radius:50%;object-fit:cover;flex:0 0 auto;}
.avatar-fallback{display:inline-flex;align-items:center;justify-content:center;background:var(--surface-3);color:var(--text-muted);border:1px solid var(--border);}
.avatar-fallback .ico{width:18px;height:18px;}
.bot-name{font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.bot-token{color:var(--text-faint);font-size:11px;font-family:var(--mono);}
.badge{display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:999px;font-size:10.5px;font-weight:700;letter-spacing:.4px;border:1px solid;white-space:nowrap;}
.badge .dot{flex:0 0 auto;}
.badge-voice{color:var(--green);border-color:var(--green);background:rgba(35,165,90,.12);}
.badge-ready{color:var(--yellow);border-color:var(--yellow);background:rgba(240,178,50,.12);}
.badge-error{color:var(--red);border-color:var(--red);background:rgba(242,63,67,.12);}
.badge-connecting{color:var(--gray);border-color:var(--gray);background:rgba(128,132,142,.12);}
.bot-details{display:flex;flex-wrap:wrap;gap:10px;color:var(--text-muted);font-size:12px;}
.bot-details span{display:inline-flex;align-items:center;gap:5px;font-variant-numeric:tabular-nums;}
.bot-details .ico{width:13px;height:13px;}
.bot-error{color:var(--red);font-size:11.5px;background:rgba(242,63,67,.08);border:1px solid rgba(242,63,67,.35);border-radius:8px;padding:6px 8px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.toggle-btn{display:inline-flex;align-items:center;justify-content:center;gap:6px;flex:1;min-height:36px;padding:6px 8px;border-radius:8px;border:1px solid var(--border);background:var(--surface);color:var(--text-muted);font:inherit;font-size:12px;font-weight:600;cursor:pointer;transition:background .15s,border-color .15s,color .15s;}
.toggle-btn:hover{border-color:var(--accent);color:var(--text);}
.toggle-btn.on{background:var(--accent-soft);border-color:var(--accent);color:var(--accent);}
.empty{color:var(--text-muted);text-align:center;padding:26px 12px;font-size:13px;display:flex;flex-direction:column;align-items:center;gap:8px;}
.empty .ico{width:26px;height:26px;color:var(--text-faint);}

/* ---------- Controls ---------- */
.control-row{display:flex;flex-wrap:wrap;gap:10px;align-items:flex-end;margin-bottom:10px;}
.control-row:last-child{margin-bottom:0;}
.control-row .grow{flex:1;min-width:150px;}
.control-row input,.control-row select{width:100%;}
.mode-row{display:grid;grid-template-columns:1fr 1fr;gap:10px;}
.bulk-grid{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;}
.bulk-grid .btn{min-height:36px;font-size:12px;}
.rename-pick-head{display:flex;align-items:center;gap:10px;margin:4px 0 6px;font-size:12px;color:var(--text-muted);}
.rename-pick-head .spacer{flex:1;}
.link-btn{background:none;border:none;padding:0;color:var(--accent);font:inherit;font-size:12px;cursor:pointer;}
.link-btn:hover{text-decoration:underline;}
.rename-pick{display:flex;flex-wrap:wrap;gap:6px;max-height:140px;overflow-y:auto;margin-bottom:10px;}
.rename-pick:empty{display:none;}
.pick-chip{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border:1px solid var(--border);border-radius:999px;background:var(--surface);font-size:12px;cursor:pointer;max-width:100%;user-select:none;}
.pick-chip span{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:180px;}
.pick-chip input{margin:0;width:auto;}
.pick-chip.on{border-color:var(--accent);background:var(--accent-soft);color:var(--accent);}

/* ---------- Log console ---------- */
.log-console{height:300px;overflow-y:auto;background:var(--console);border:1px solid var(--border);border-radius:var(--radius);padding:10px;font-family:var(--mono);font-size:12px;line-height:1.55;}
.log-line{white-space:pre-wrap;word-break:break-word;}
.log-info{color:var(--text);}
.log-warning{color:var(--yellow);}
.log-error{color:var(--red);}
.log-debug{color:var(--text-faint);}

/* ---------- Token manager ---------- */
.token-head{display:flex;align-items:center;gap:10px;width:100%;background:none;border:none;color:var(--text);font:inherit;cursor:pointer;padding:2px;text-align:left;}
.token-count{color:var(--text-faint);font-size:12px;margin-left:auto;}
.chevron{display:inline-flex;color:var(--text-muted);transition:transform .18s;}
.token-head.open .chevron{transform:rotate(180deg);}
#token-textarea{width:100%;height:180px;resize:vertical;font-family:var(--mono);font-size:12px;margin:14px 0 10px;}
.token-actions{display:flex;justify-content:flex-end;flex-wrap:wrap;gap:10px;}

/* ---------- Token health & rows ---------- */
.health-short{font-size:11.5px;}
.health-short .h-valid{color:var(--green);font-weight:700;}
.health-short .h-invalid{color:var(--red);font-weight:700;}
.health-short .h-unknown{color:var(--yellow);font-weight:700;}
.bottom-grid{display:grid;grid-template-columns:minmax(0,1.35fr) minmax(0,1fr);gap:16px;align-items:start;}
.health-bar{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:14px 0 12px;}
.health-bar:empty{display:none;}
.health-chip{display:inline-flex;gap:6px;align-items:center;background:var(--bg);border:1px solid var(--border);border-radius:999px;padding:4px 11px;font-size:12px;color:var(--text-muted);}
.health-chip b{color:var(--text);font-variant-numeric:tabular-nums;}
.health-dot{width:8px;height:8px;border-radius:50%;background:var(--gray);flex:0 0 auto;}
.health-chip.valid .health-dot{background:var(--green);}
.health-chip.invalid .health-dot{background:var(--red);}
.health-chip.unknown .health-dot{background:var(--yellow);}
.health-checked{color:var(--text-faint);font-size:11.5px;margin-left:auto;}
.token-rows{max-height:240px;overflow-y:auto;border:1px solid var(--border);border-radius:var(--radius);background:var(--surface-2);}
.token-row{display:flex;align-items:center;gap:10px;padding:7px 12px;border-bottom:1px solid var(--border);font-size:12px;}
.token-row:last-child{border-bottom:none;}
.token-index{color:var(--text-faint);min-width:36px;font-variant-numeric:tabular-nums;flex:0 0 auto;}
.token-masked{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--text-muted);}
.token-empty{padding:16px 12px;text-align:center;color:var(--text-faint);font-size:12.5px;}
.token-badge-valid{color:var(--green);border-color:var(--green);background:rgba(35,165,90,.12);}
.token-badge-invalid{color:var(--red);border-color:var(--red);background:rgba(242,63,67,.12);}
.token-badge-unknown{color:var(--yellow);border-color:var(--yellow);background:rgba(240,178,50,.12);}
.token-badge-unchecked{color:var(--gray);border-color:var(--gray);background:rgba(128,132,142,.12);}
.token-badge-locked{color:#c084fc;border-color:#a855f7;background:rgba(168,85,247,.14);}
.health-chip.locked .health-dot{background:#a855f7;}
.health-short .h-locked{color:#c084fc;font-weight:700;}
.dead-group{margin-top:12px;border:1px dashed rgba(242,63,67,.45);border-radius:var(--radius);background:rgba(242,63,67,.06);}
.dead-head{display:flex;align-items:center;gap:8px;width:100%;padding:10px 12px;background:none;border:none;color:var(--text);font:inherit;font-size:13px;font-weight:600;cursor:pointer;text-align:left;}
.dead-head .chevron{transition:transform .18s;}
.dead-head.open .chevron{transform:rotate(180deg);}
#dead-body{padding:0 12px 12px;}
.dead-rows{background:var(--surface);margin-bottom:2px;}
.dead-hint{color:var(--text-faint);font-size:11.5px;margin:8px 0 0;}
.token-edit-label{margin-top:16px;}
#token-textarea{margin:6px 0 10px;}

/* ---------- Settings ---------- */
.panel-sub{color:var(--text-faint);font-size:12px;margin-top:2px;}
.hotkeys-list{display:flex;flex-direction:column;gap:8px;margin:6px 0 12px;}
.hotkey-row{display:flex;align-items:center;gap:12px;padding:10px 12px;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);flex-wrap:wrap;}
.hotkey-row .hk-text{flex:1;min-width:180px;display:flex;flex-direction:column;gap:2px;}
.hotkey-row .hk-name{font-weight:600;font-size:13.5px;}
.hotkey-row .hk-desc{font-size:12px;color:var(--text-muted);}
.hotkey-row kbd{font:600 12.5px/1 ui-monospace,SFMono-Regular,Menlo,monospace;padding:6px 9px;border-radius:6px;border:1px solid var(--border);border-bottom-width:2px;background:var(--surface);min-width:34px;text-align:center;white-space:nowrap;}
.hotkey-row kbd.none{color:var(--text-faint);font-weight:500;}
.hotkey-row.capturing kbd{border-color:var(--accent);color:var(--accent);}
.hotkey-row .btn{min-height:30px;padding:4px 12px;font-size:12.5px;}
.settings-group{padding:14px 0;border-top:1px solid var(--border);}
.settings-group:first-of-type{border-top:none;padding-top:2px;}
.settings-group-title{font-size:11px;font-weight:700;letter-spacing:.8px;text-transform:uppercase;color:var(--text-faint);margin-bottom:12px;}
.settings-field{display:flex;flex-direction:column;gap:5px;margin-bottom:14px;}
.settings-field:last-child{margin-bottom:0;}
.field-label{display:block;color:var(--text-muted);font-size:12px;font-weight:600;margin-bottom:5px;}
.hint{display:block;color:var(--text-faint);font-size:11.5px;font-weight:400;line-height:1.45;}
.panel>.hint{margin:-4px 0 12px;}
.switch-row{flex-direction:row;align-items:flex-start;gap:12px;padding:10px 0;cursor:pointer;position:relative;}
.settings-group .switch-row:not(:last-child){border-bottom:1px solid var(--border);}
.switch-input{position:absolute;opacity:0;width:40px;height:22px;margin:0;cursor:pointer;}
.switch-track{width:40px;height:22px;border-radius:999px;background:var(--surface-3);border:1px solid var(--border-strong);flex:0 0 auto;position:relative;transition:background .15s,border-color .15s;margin-top:1px;}
.switch-track::after{content:"";position:absolute;top:2px;left:2px;width:16px;height:16px;border-radius:50%;background:var(--text-muted);transition:transform .15s,background .15s;}
.switch-input:checked + .switch-track{background:var(--accent);border-color:var(--accent);}
.switch-input:checked + .switch-track::after{transform:translateX(18px);background:#fff;}
.switch-input:focus-visible + .switch-track{outline:2px solid var(--accent);outline-offset:2px;}
.switch-input:disabled + .switch-track{opacity:.5;}
.switch-text{display:flex;flex-direction:column;gap:2px;min-width:0;}
.switch-label{color:var(--text);font-size:13px;font-weight:600;}
.switch-hint{color:var(--text-faint);font-size:11.5px;font-weight:400;line-height:1.45;}
.settings-actions{display:flex;justify-content:flex-end;margin-top:16px;}
.settings-actions .btn{min-width:160px;}

/* ---------- Restart banner, danger zone, system, quick-add ---------- */
.restart-banner{position:fixed;top:16px;left:50%;transform:translateX(-50%);z-index:400;display:flex;align-items:center;gap:10px;background:var(--surface);border:1px solid var(--accent);border-radius:999px;padding:10px 18px;box-shadow:var(--shadow);font-size:13px;font-weight:600;max-width:calc(100vw - 32px);}
.danger-zone{border-top:1px solid rgba(242,63,67,.35);}
.settings-group-title.danger-title{color:var(--red);}
.danger-actions{display:grid;gap:10px;margin-top:14px;}
.danger-actions .btn{width:100%;}
.danger-sub{margin-top:16px;padding-top:14px;border-top:1px dashed var(--border);}
.panel-head-actions{display:flex;gap:4px;align-items:center;}
.system-status{display:grid;}
.sys-row{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:8px 0;border-bottom:1px solid var(--border);font-size:12.5px;}
.sys-row:last-child{border-bottom:none;}
.sys-label{color:var(--text-muted);font-weight:600;}
.sys-value{font-family:var(--mono);font-variant-numeric:tabular-nums;text-align:right;min-width:0;}
.quickadd-block{margin-top:14px;}
#token-quickadd{width:100%;height:84px;resize:vertical;font-family:var(--mono);font-size:12px;margin:6px 0;}
.token-actions .btn-add-quick{margin-right:auto;}

/* ---------- Channel picker & chat ---------- */
.channel-list{display:grid;gap:6px;max-height:320px;overflow-y:auto;margin:4px 0 16px;}
.channel-item{display:flex;flex-direction:column;gap:2px;width:100%;text-align:left;background:var(--surface-2);border:1px solid var(--border);border-radius:8px;padding:10px 12px;color:var(--text);font:inherit;font-size:13px;cursor:pointer;transition:border-color .15s,background .15s;}
.channel-item:hover{border-color:var(--accent);background:var(--surface-3);}
.channel-meta{color:var(--text-faint);font-size:11.5px;}
.muted{color:var(--text-muted);font-size:13px;}
.modal label{margin-bottom:12px;}
.modal label textarea,.modal label input{width:100%;}
#chatall-message{width:100%;height:70px;resize:vertical;font-size:13px;}
#chat-message{width:100%;height:80px;resize:vertical;}
#dm-message{width:100%;height:80px;resize:vertical;}
#dm-bot{width:100%;}

/* ---------- Voice playback ---------- */
.bot-details .playing { color: var(--green); font-weight: 600; }
#audio-target { width: 100%; }
#listen-bot { width: 100%; }
#listen-volume { width: 100%; accent-color: var(--accent); }
.listen-speakers{display:flex;flex-direction:column;gap:4px;}
.listen-speaker{display:flex;align-items:center;gap:10px;padding:6px 8px;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);}
.listen-speaker .av{width:28px;height:28px;border-radius:50%;flex:0 0 auto;object-fit:cover;background:var(--surface-3);display:inline-flex;align-items:center;justify-content:center;font-size:12px;font-weight:700;color:var(--text-muted);box-shadow:0 0 0 2px transparent;transition:box-shadow .12s;}
.listen-speaker.talking .av{box-shadow:0 0 0 2px var(--green);}
.listen-speaker .name{flex:1;min-width:0;font-size:13px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.listen-speaker .tag{font-size:10.5px;color:var(--text-faint);font-weight:600;}
.listen-speaker .mute{min-height:28px;padding:3px 10px;font-size:12px;}
.listen-speaker.muted .name{color:var(--text-faint);text-decoration:line-through;}
.audio-files{display:flex;flex-direction:column;gap:4px;margin:-4px 0 12px;max-height:260px;overflow-y:auto;}
.audio-file-row{display:flex;align-items:center;gap:8px;padding:5px 6px 5px 10px;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);min-width:0;}
.audio-file-row .num{font-size:11.5px;color:var(--text-faint);font-weight:700;min-width:18px;text-align:right;}
.audio-file-row .name{flex:1;min-width:0;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.audio-file-row .size{font-size:11.5px;color:var(--text-faint);white-space:nowrap;}
.audio-file-row .btn{min-height:28px;padding:3px 8px;font-size:12px;}
.audio-file-row .btn .ico{width:13px;height:13px;}
.audio-file-row.playing{border-color:var(--accent);background:var(--accent-soft);}
.audio-file-row.playing .name{color:var(--accent);font-weight:600;}
.music-list-title{font-size:11.5px;font-weight:700;color:var(--text-faint);text-transform:uppercase;letter-spacing:.04em;margin:4px 0 6px;}
.music-row .thumb{width:44px;height:28px;border-radius:5px;object-fit:cover;flex:none;background:var(--surface-3);}
.music-row .meta{flex:1;min-width:0;display:flex;flex-direction:column;}
.music-row .meta .name{flex:none;}
.music-row .sub{font-size:11.5px;color:var(--text-faint);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
#tts-mic.recording{background:var(--red);border-color:var(--red);color:#fff;}
.listen-video{display:flex;flex-direction:column;gap:6px;margin-top:14px;}
.listen-video h3{font-size:13px;margin:0;color:var(--text-muted);font-weight:700;}
.listen-video .listen-speaker .btns{display:flex;gap:6px;flex:0 0 auto;}
.listen-video .listen-speaker .btn{min-height:28px;padding:3px 10px;font-size:12px;}
.listen-video .live-dot{width:8px;height:8px;border-radius:50%;background:var(--red,#e5484d);flex:0 0 auto;}
.watch-modal{max-width:min(1100px,100%);padding:14px;}
.watch-head{display:flex;align-items:center;gap:10px;margin-bottom:10px;min-width:0;}
.watch-head h3{margin:0;flex:1;min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.watch-stage{position:relative;background:#000;border-radius:8px;overflow:hidden;aspect-ratio:16/9;display:flex;align-items:center;justify-content:center;margin-bottom:12px;}
.watch-stage img{width:100%;height:100%;object-fit:contain;display:block;}
.watch-stage .watch-msg{position:absolute;inset:auto 0 0 0;padding:10px;text-align:center;color:#ddd;font-size:13px;background:linear-gradient(transparent,rgba(0,0,0,.7));}
.watch-stage:fullscreen{border-radius:0;aspect-ratio:auto;}

/* ---------- Messages (DM inbox) ---------- */
.inbox{display:grid;grid-template-columns:230px 320px minmax(0,1fr);gap:16px;height:calc(100vh - 300px);min-height:520px;}
.inbox-col{display:flex;flex-direction:column;min-height:0;}
.inbox-col > input{width:100%;margin-bottom:10px;}
.inbox-list{flex:1;min-height:0;overflow-y:auto;display:flex;flex-direction:column;gap:4px;scrollbar-width:thin;}
.inbox-item{display:flex;align-items:center;gap:10px;width:100%;padding:8px;border-radius:8px;border:1px solid transparent;background:transparent;color:var(--text);font:inherit;text-align:left;cursor:pointer;}
.inbox-item:hover{background:var(--surface-3);}
.inbox-item.active{background:var(--accent-soft);border-color:var(--accent);}
.inbox-item .av{width:34px;height:34px;border-radius:50%;flex:0 0 auto;object-fit:cover;background:var(--surface-3);display:flex;align-items:center;justify-content:center;font-size:13px;font-weight:700;color:var(--text-muted);}
.inbox-item .meta{flex:1;min-width:0;}
.inbox-item .title{display:block;font-weight:600;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.inbox-item .sub{display:block;font-size:11.5px;color:var(--text-faint);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.inbox-badge{display:inline-flex;align-items:center;justify-content:center;min-width:18px;height:18px;padding:0 5px;border-radius:999px;background:var(--red);color:#fff;font-size:11px;font-weight:700;}
.tab-btn .inbox-badge{margin-left:2px;}
.inbox-thread-head{gap:10px;justify-content:flex-start;}
.inbox .av{display:inline-flex;align-items:center;justify-content:center;flex:0 0 auto;border-radius:50%;object-fit:cover;background:var(--surface-3);color:var(--text-muted);font-size:13px;font-weight:700;overflow:hidden;}
.inbox-thread-head .av{width:32px;height:32px;}
.inbox-messages{flex:1;min-height:0;overflow-y:auto;display:flex;flex-direction:column;gap:2px;padding-right:4px;scrollbar-width:thin;}
.inbox-older{align-self:center;margin:4px 0 8px;}
.msg{display:flex;gap:10px;padding:2px 6px;border-radius:6px;}
.msg:hover{background:var(--surface-2);}
.msg .av{width:34px;height:34px;border-radius:50%;flex:0 0 auto;object-fit:cover;background:var(--surface-3);}
.msg .av-gap{width:34px;flex:0 0 auto;}
.msg.first{margin-top:10px;}
.msg .body{min-width:0;flex:1;}
.msg .who{font-weight:600;font-size:13px;}
.msg .who.self{color:var(--accent);}
.msg .when{color:var(--text-faint);font-size:11px;font-weight:400;margin-left:6px;}
.msg .text{white-space:pre-wrap;word-wrap:break-word;overflow-wrap:anywhere;font-size:13.5px;}
.msg .text a{word-break:break-all;}
.msg .att img{max-width:min(320px,100%);max-height:240px;border-radius:8px;margin-top:4px;display:block;}
.msg .att a.file{display:inline-block;margin-top:4px;font-size:12.5px;}
.msg .extra{color:var(--text-faint);font-size:11.5px;}
.inbox-day{align-self:center;color:var(--text-faint);font-size:11.5px;margin:12px 0 2px;}
.inbox-composer{display:flex;gap:8px;align-items:flex-end;margin-top:10px;}
.inbox-composer textarea{flex:1;resize:none;max-height:140px;}
.inbox-composer .btn{min-height:42px;}
@media (max-width:1180px){
  .inbox{grid-template-columns:minmax(0,1fr);height:auto;}
  .inbox-col{max-height:none;}
  .inbox-list{max-height:260px;}
  .inbox-messages{height:60vh;}
}

/* ---------- Soundboard ---------- */
#sb-target { width: 100%; }
#sb-search { width: 100%; }
.sb-group-title{margin:12px 0 6px;font-size:12px;color:var(--text-muted);font-weight:600;}
.sb-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(140px,1fr));gap:6px;}
.sb-sound{display:flex;align-items:center;gap:6px;min-width:0;padding:7px 8px;border:1px solid var(--border);border-radius:8px;background:var(--surface);color:var(--text);font:inherit;font-size:12.5px;cursor:pointer;text-align:left;}
.sb-sound:hover{border-color:var(--accent);}
.sb-sound:disabled{opacity:.45;cursor:not-allowed;}
.sb-sound .sb-emoji{flex:0 0 auto;width:20px;text-align:center;font-size:15px;line-height:1;}
.sb-sound .sb-emoji img{width:18px;height:18px;vertical-align:middle;}
.sb-sound .sb-name{flex:1;min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.sb-sound .sb-preview{flex:0 0 auto;opacity:.55;padding:0 2px;}
.sb-sound .sb-preview:hover{opacity:1;}
.sb-sound.sb-flash{border-color:var(--green);}
/* ---------- Voice AI ---------- */
#vai-bot { width: 100%; }
#vai-instructions{width:100%;height:110px;resize:vertical;}
.vai-switches{display:flex;flex-wrap:wrap;gap:8px 20px;margin:4px 0 10px;}
.vai-events{display:flex;flex-direction:column;gap:6px;max-height:280px;overflow-y:auto;margin-top:6px;}
.vai-event{border:1px solid var(--border);border-radius:8px;padding:8px 10px;font-size:12.5px;line-height:1.45;}
.vai-event .who{color:var(--text-muted);font-size:11.5px;}
.vai-event .said{color:var(--text);}
.vai-event .reply{color:var(--accent);}
.vai-event .err{color:var(--red);}
.bot-details .listening { color: var(--accent); font-weight: 600; }

/* ---------- Message reaction ---------- */
.spinner{width:14px;height:14px;border-radius:50%;border:2px solid rgba(255,255,255,.35);border-top-color:#fff;animation:spin .7s linear infinite;display:inline-block;flex:0 0 auto;}
@keyframes spin{to{transform:rotate(360deg);}}
input.invalid{border-color:var(--red) !important;}

/* ---------- Toasts ---------- */
.toast-container{position:fixed;top:16px;right:16px;z-index:300;display:flex;flex-direction:column;gap:8px;width:min(360px,calc(100vw - 32px));}
.toast{display:flex;align-items:flex-start;gap:10px;background:var(--surface);border:1px solid var(--border);border-left:3px solid var(--accent);border-radius:10px;padding:12px 14px;box-shadow:var(--shadow);font-size:13px;cursor:pointer;animation:toast-in .18s ease-out;}
.toast.success{border-left-color:var(--green);}
.toast.error{border-left-color:var(--red);}
.toast .ico{width:16px;height:16px;margin-top:1px;}
.toast.success .ico{color:var(--green);}
.toast.error .ico{color:var(--red);}
.toast.info .ico{color:var(--accent);}
@keyframes toast-in{from{opacity:0;transform:translateY(-8px);}to{opacity:1;transform:none;}}

/* ---------- Modal ---------- */
.modal-backdrop{position:fixed;inset:0;z-index:200;background:rgba(0,0,0,.65);display:flex;align-items:center;justify-content:center;padding:20px;}
.modal{width:100%;max-width:420px;background:var(--surface);border:1px solid var(--border);border-radius:var(--radius-lg);padding:20px;box-shadow:var(--shadow);}
.modal p{color:var(--text-muted);font-size:13px;margin:0 0 18px;}
.modal-actions{display:flex;justify-content:flex-end;gap:10px;}

/* ---------- Responsive ---------- */
@media (max-width:860px){
  .container{padding:10px;gap:12px;}
  .header-right{margin-left:0;width:100%;}
  .stats-grid{grid-template-columns:repeat(2,1fr);}
  .bots-grid{grid-template-columns:1fr;}
  .toggle-btn{min-height:44px;}
  .btn{min-height:44px;}
  .bulk-grid{grid-template-columns:repeat(2,1fr);}
  .toast-container{top:auto;bottom:16px;right:10px;left:10px;width:auto;}
}

/* =====================================================================
   Chorus theme: sidebar shell, top bar, stat sparklines, bot rows
   ===================================================================== */
body{background:radial-gradient(1200px 600px at 85% -10%,rgba(124,92,255,.10),transparent 60%),radial-gradient(900px 500px at -10% 110%,rgba(178,107,255,.08),transparent 60%),var(--bg);background-attachment:fixed;min-height:100vh;}
.app{display:grid;grid-template-columns:240px minmax(0,1fr);min-height:100vh;}
.container{max-width:1560px;width:100%;margin:0;padding:20px 24px 28px;gap:18px;}

/* Panels & controls */
.panel{background:linear-gradient(180deg,var(--surface),var(--surface) 60%,var(--bg-2));border:1px solid var(--border);border-radius:var(--radius-lg);padding:18px;box-shadow:0 1px 0 rgba(255,255,255,.02) inset;}
:root[data-theme="light"] .panel{background:var(--surface);box-shadow:0 1px 2px rgba(40,30,110,.05);}
.panel-head h2{font-size:16px;font-weight:700;letter-spacing:-.01em;display:flex;align-items:center;gap:8px;}
.btn{border-radius:10px;}
.btn-primary{background:linear-gradient(135deg,var(--accent),var(--accent-2));border-color:transparent;box-shadow:0 6px 18px rgba(124,92,255,.28);}
.btn-primary:hover{background:linear-gradient(135deg,var(--accent-hover),var(--accent));border-color:transparent;}
input[type="text"],input[type="password"],input[type="number"],input[type="search"],select,textarea{background:var(--bg-2);border:1px solid var(--border);color:var(--text);border-radius:10px;padding:9px 11px;font:inherit;font-size:13px;outline:none;transition:border-color .15s,box-shadow .15s;}
input:focus,select:focus,textarea:focus{border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-soft);}
.count{background:var(--accent-soft);border-color:transparent;color:var(--accent);}

/* Sidebar */
.sidebar{position:sticky;top:0;height:100vh;display:flex;flex-direction:column;gap:6px;padding:22px 14px 16px;background:linear-gradient(180deg,var(--bg-2),var(--bg));border-right:1px solid var(--border);overflow:hidden auto;scrollbar-width:none;z-index:50;}
.brand{display:flex;align-items:center;gap:12px;padding:0 8px 18px;}
.brand-mark{width:42px;height:42px;border-radius:13px;display:flex;align-items:center;justify-content:center;color:#fff;background:linear-gradient(135deg,var(--accent),var(--accent-2));box-shadow:0 8px 22px rgba(124,92,255,.4);flex:0 0 auto;}
.brand-mark .ico{width:22px;height:22px;}
.brand-text{display:flex;flex-direction:column;line-height:1.15;min-width:0;}
.brand-text b{font-size:19px;font-weight:800;letter-spacing:-.02em;}
.brand-text small{color:var(--text-faint);font-size:11.5px;font-weight:600;}
.sidebar .tab-bar{display:flex;flex-direction:column;gap:3px;background:none;border:none;padding:0;overflow:visible;}
.sidebar .tab-btn,.nav-tool{flex:0 0 auto;display:flex;align-items:center;justify-content:flex-start;gap:12px;width:100%;min-height:42px;padding:9px 14px;border-radius:12px;border:1px solid transparent;background:transparent;color:var(--text-muted);font:inherit;font-size:13.5px;font-weight:600;cursor:pointer;text-align:left;transition:background .15s,color .15s,box-shadow .15s;}
.sidebar .tab-btn .ico,.nav-tool .ico{width:18px;height:18px;}
.sidebar .tab-btn:hover,.nav-tool:hover{background:var(--surface-2);color:var(--text);}
.sidebar .tab-btn[aria-selected="true"]{background:linear-gradient(135deg,rgba(124,92,255,.32),rgba(124,92,255,.12));border-color:rgba(124,92,255,.45);color:var(--text);box-shadow:var(--glow);}
:root[data-theme="light"] .sidebar .tab-btn[aria-selected="true"]{background:var(--accent-soft);color:var(--accent);}
.sidebar .tab-btn[aria-selected="true"] .ico{color:var(--accent-2);}
.sidebar .tab-btn .inbox-badge{margin-left:auto;}
.nav-group-title{margin:16px 14px 4px;font-size:10.5px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--text-faint);}
.nav-tools{display:flex;flex-direction:column;gap:2px;}
.nav-tool{min-height:38px;font-size:13px;}
.nav-tool.on{color:var(--accent);}
.sys-card{margin-top:auto;display:flex;align-items:center;gap:12px;padding:12px 14px;border:1px solid var(--border);border-radius:14px;background:var(--surface);position:relative;z-index:1;}
.sys-card b{display:block;font-size:13px;}
.sys-card small{color:var(--text-faint);font-size:11.5px;}
.pulse{width:10px;height:10px;border-radius:50%;background:var(--green);box-shadow:0 0 0 0 rgba(34,197,94,.6);animation:pulse 2s infinite;flex:0 0 auto;}
.sys-card.offline .pulse{background:var(--red);animation:none;}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(34,197,94,.55);}70%{box-shadow:0 0 0 8px rgba(34,197,94,0);}100%{box-shadow:0 0 0 0 rgba(34,197,94,0);}}
.sidebar-wave{position:absolute;left:0;bottom:0;width:100%;height:150px;pointer-events:none;opacity:.9;}
.nav-toggle,.nav-scrim{display:none;}

/* Top bar */
.topbar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;}
.chip{display:inline-flex;align-items:center;gap:0;white-space:nowrap;height:40px;padding:0 16px;border-radius:999px;background:var(--surface);border:1px solid var(--border);color:var(--text-muted);font-size:13px;}
.chip b{color:var(--text);font-weight:700;font-variant-numeric:tabular-nums;margin-left:5px;}
.chip>.ico,.chip>.chip-dot{margin-right:8px;}
.chip .health-short{margin-left:6px;}
.chip .ico{width:16px;height:16px;}
.chip-dot{width:9px;height:9px;border-radius:50%;flex:0 0 auto;}
.chip-dot.accent{background:var(--accent);box-shadow:0 0 0 3px var(--accent-soft);}
.chip-dot.green{background:var(--green);box-shadow:0 0 0 3px rgba(34,197,94,.15);}
.topbar .header-right{margin-left:auto;display:flex;align-items:center;gap:8px;flex-wrap:wrap;}
.icon-btn.round{width:40px;height:40px;border-radius:50%;background:var(--surface);border:1px solid var(--border);}
.btn.round{border-radius:999px;height:40px;min-height:40px;background:var(--surface);border:1px solid var(--border);color:var(--text);}

/* Stat cards with sparklines */
.stats-grid{grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:14px;}
.stat-card{position:relative;overflow:hidden;gap:14px;padding:18px 20px;min-height:96px;border-radius:var(--radius-lg);background:linear-gradient(135deg,var(--surface-2),var(--surface));}
.stat-card>div{position:relative;z-index:1;}
.stat-ico{width:50px;height:50px;border-radius:14px;position:relative;z-index:1;color:var(--accent);border-color:transparent;background:var(--accent-soft);}
.stat-ico .ico{width:24px;height:24px;}
.stat-value{font-size:26px;font-weight:800;letter-spacing:-.02em;}
.stat-card.online .stat-ico{border-color:transparent;background:rgba(34,197,94,.14);}
.stat-card.voice .stat-ico{border-color:transparent;background:rgba(178,107,255,.16);color:var(--accent-2);}
.stat-card.errors .stat-ico{border-color:transparent;background:rgba(242,84,91,.14);}
.spark{position:absolute;right:0;bottom:0;width:52%;height:48%;opacity:.95;color:var(--accent);pointer-events:none;}
.stat-card.online .spark{color:var(--green);}
.stat-card.voice .spark{color:var(--accent-2);}
.stat-card.errors .spark{color:var(--red);}

/* Tool dock */
.tool-tabs{padding:6px;gap:6px;border-radius:var(--radius-lg);background:var(--surface);}
.tool-tab{min-height:62px;border-radius:12px;font-size:11.5px;gap:5px;}
.tool-tab .ico{width:20px;height:20px;}
.tool-tab[aria-selected="true"]{background:linear-gradient(160deg,rgba(124,92,255,.30),rgba(124,92,255,.10));border-color:rgba(124,92,255,.5);color:var(--text);box-shadow:var(--glow);}
:root[data-theme="light"] .tool-tab[aria-selected="true"]{background:var(--accent-soft);color:var(--accent);}
.tool-tab[aria-selected="true"] .ico{color:var(--accent-2);}

/* Bots */
.bots-head{flex-wrap:wrap;}
.bots-tools{display:flex;gap:8px;flex-wrap:wrap;}
.search-field{position:relative;flex-direction:row;align-items:center;}
.search-field .ico{position:absolute;left:12px;color:var(--text-faint);pointer-events:none;}
.search-field input{padding-left:36px;width:220px;border-radius:999px;}
#bots-filter{border-radius:999px;padding-right:28px;}
.bots-grid{grid-template-columns:1fr;gap:10px;}
.bot-card{flex-direction:row;flex-wrap:wrap;align-items:center;gap:14px 18px;padding:14px 16px;border-radius:16px;background:var(--surface-2);}
.bot-card:hover{border-color:rgba(124,92,255,.45);}
.bot-card.in-voice{border-color:rgba(124,92,255,.38);background:linear-gradient(135deg,rgba(124,92,255,.10),var(--surface-2) 55%);}
.bot-main{display:flex;align-items:center;gap:14px;flex:1 1 220px;min-width:0;}
.avatar-wrap{position:relative;flex:0 0 auto;}
.avatar-wrap .avatar{width:54px;height:54px;box-shadow:0 0 0 2px var(--surface-2),0 0 0 4px rgba(124,92,255,.35);}
.presence{position:absolute;right:-1px;bottom:-1px;width:15px;height:15px;border-radius:50%;background:var(--gray);border:3px solid var(--surface-2);}
.presence.voice,.presence.ready{background:var(--green);}
.presence.error{background:var(--red);}
.bot-info{min-width:0;flex:1;display:flex;flex-direction:column;gap:4px;}
.bot-title{display:flex;align-items:center;gap:10px;min-width:0;}
.bot-name{font-size:15px;font-weight:700;}
.bot-details{gap:6px;}
.bot-details > span{background:var(--bg-2);border:1px solid var(--border);border-radius:999px;padding:2px 9px;}
.bot-card .bot-error{flex:1 1 100%;}
.bot-actions{display:flex;flex-wrap:wrap;gap:6px;flex:0 1 auto;}
.bot-actions .toggle-btn{flex:0 0 auto;width:56px;min-height:58px;flex-direction:column;gap:4px;padding:6px 2px;font-size:11px;border-radius:12px;background:var(--surface);}
.bot-actions .toggle-btn .ico{width:18px;height:18px;}
.bot-actions .toggle-btn > span:last-child{max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.bot-actions .sep{width:1px;align-self:stretch;background:var(--border);margin:4px 1px;}
.badge{padding:3px 10px;font-size:10.5px;}
.badge-voice{background:rgba(34,197,94,.12);}

/* Misc */
.toast{border-radius:14px;}
.modal{border-radius:20px;}
.login-screen{background:radial-gradient(700px 400px at 50% 0%,rgba(124,92,255,.22),transparent 70%),var(--bg);}
.login-card{border-radius:24px;padding:40px 32px;background:linear-gradient(180deg,var(--surface-2),var(--surface));}
.login-logo{width:64px;height:64px;border-radius:20px;border:none;color:#fff;background:linear-gradient(135deg,var(--accent),var(--accent-2));box-shadow:0 12px 30px rgba(124,92,255,.45);}
.login-logo .ico{width:32px;height:32px;}
.login-card h1{font-size:26px;font-weight:800;letter-spacing:-.02em;}

/* Responsive shell */
@media (max-width:960px){
  .app{grid-template-columns:minmax(0,1fr);}
  .sidebar{position:fixed;left:0;top:0;bottom:0;width:260px;transform:translateX(-100%);transition:transform .2s ease;box-shadow:var(--shadow);}
  .app.nav-open .sidebar{transform:none;}
  .app.nav-open .nav-scrim{display:block;position:fixed;inset:0;background:rgba(0,0,0,.5);z-index:40;}
  .nav-toggle{display:inline-flex;width:40px;height:40px;border-radius:50%;background:var(--surface);border:1px solid var(--border);}
  .container{padding:12px 16px 20px;}
}
@media (max-width:860px){
  .topbar .header-right{margin-left:0;width:100%;}
  .stats-grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px;}
  .stat-card{padding:14px;gap:10px;min-height:84px;}
  .stat-ico{width:40px;height:40px;border-radius:12px;}
  .stat-value{font-size:22px;}
  .spark{width:42%;height:28%;opacity:.75;}
  .chip{height:36px;padding:0 12px;font-size:12px;}
}

/* ---------- Responsive hardening ---------- */
html{-webkit-text-size-adjust:100%;text-size-adjust:100%;}
input,select,textarea{max-width:100%;min-width:0;}
.container{min-width:0;container-type:inline-size;grid-template-columns:minmax(0,1fr);}
.tab-panel{grid-template-columns:minmax(0,1fr);}
.inbox-col{min-width:0;}
.sidebar{height:100dvh;}
.modal{max-height:calc(100dvh - 40px);overflow-y:auto;}
/* Stats: 4 across, 2 across when the content column gets narrow (no orphaned card). */
.stats-grid{grid-template-columns:repeat(4,minmax(0,1fr));}
@container (max-width:700px){ .stats-grid{grid-template-columns:repeat(2,minmax(0,1fr));} }
.stat-card>div{min-width:0;}
/* Two-column panels (Settings + System) stack when the content column is narrow. */
@container (max-width:820px){ .bottom-grid{grid-template-columns:minmax(0,1fr);} }
.stat-label{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
/* Bot cards: never wider than their column; long names/channels truncate. */
.bots-grid{grid-template-columns:minmax(0,1fr);}
.bot-card{min-width:0;container-type:inline-size;}
/* Card too narrow for info + actions side by side: actions get their own evenly split row. */
@container (max-width:640px){
  .bot-actions{flex:1 1 100%;display:grid;grid-template-columns:repeat(7,minmax(0,1fr));}
  .bot-actions .toggle-btn{width:auto;min-width:0;}
  .bot-actions .sep{display:none;}
}
@container (max-width:400px){
  .bot-actions{grid-template-columns:repeat(4,minmax(0,1fr));}
}
.bot-title{min-width:0;}
.bot-name{min-width:0;flex:0 1 auto;}
.bot-title .badge{flex:0 0 auto;}
.bot-token{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.bot-details > span{max-width:100%;min-width:0;}
.bot-details .t{min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.bot-details .ico{flex:0 0 auto;}
.panel-head{flex-wrap:wrap;}
.panel-head>h2{min-width:0;}
.chip{max-width:100%;min-width:0;}
.sys-value{overflow-wrap:anywhere;}
@media (max-width:860px){
  /* Status chips on the left, theme/logout pinned right. */
  .topbar .header-right{order:3;margin-left:auto;width:auto;}
  .chip{white-space:normal;flex-wrap:wrap;height:auto;min-height:36px;padding:6px 12px;}
  .search-field input{width:100%;}
  .bots-tools{width:100%;}
  .search-field{flex:1;min-width:0;}
}
@media (max-width:560px){
  .container{padding:10px 12px 16px;gap:12px;}
  .panel{padding:14px;}
  #logout-btn{width:40px;padding:0;}
  #logout-btn [data-i18n]{display:none;}
  .stat-card{padding:12px;gap:10px;}
  .stat-ico{width:36px;height:36px;}
  .stat-ico .ico{width:20px;height:20px;}
  .stat-value{font-size:20px;}
  .bot-card{padding:12px;gap:12px;}
  .avatar-wrap .avatar{width:44px;height:44px;}
  .control-row>label{flex:1 1 100%;}
  .control-row>.btn{flex:1 1 auto;}
  .session-fields .f-mode{flex:1 1 0;}
  .session-fields .f-channels{flex:1 1 100%;}
  .bulk-pair .btn{min-height:40px;}
  .control-row input[style*="width"]{width:100% !important;}
  .mode-row{grid-template-columns:minmax(0,1fr);}
  .settings-actions .btn{width:100%;min-width:0;}
  .modal-backdrop{padding:12px;}
  .modal{padding:16px;}
  .inbox-messages{height:55vh;height:55dvh;}
}

/* =====================================================================
   Layout: Dashboard (stats + bots) and Tools are separate pages
   ===================================================================== */
.bots-tools{align-items:center;}
.quick-session{display:flex;gap:6px;flex:0 0 auto;}
.quick-session .btn{min-height:40px;border-radius:999px;padding:6px 14px;}
.quick-session .btn:last-child{width:40px;padding:0;}
.bots-panel{container-type:inline-size;}
@container (min-width:1040px){ .bots-grid{grid-template-columns:repeat(2,minmax(0,1fr));} }

/* Tools page: sticky tool switcher, panels side by side when there is room. */
#panel-tools{max-width:1280px;}
.tool-tabs{position:sticky;top:12px;z-index:20;box-shadow:0 10px 24px rgba(4,2,20,.35);}
:root[data-theme="light"] .tool-tabs{box-shadow:0 8px 20px rgba(40,30,110,.10);}
.tool-tab{flex:1 1 0;}
.container{align-content:start;}
/* Multi-panel tools flow into balanced columns; a single panel spans the full width. */
.tool-pane:not([hidden]){display:block;columns:2 440px;column-gap:16px;}
.tool-pane:has(> :only-child){columns:auto;}
.tool-pane>*{break-inside:avoid;margin-bottom:16px;}
.tool-pane>.panel{container-type:inline-size;}
@container (min-width:720px){ .bulk-grid{grid-template-columns:repeat(4,minmax(0,1fr));} }
.nav-tool.on{background:var(--accent-soft);color:var(--accent);}
#settings-rpc-client{margin-top:2px;}
.switch-row + .settings-field{margin-top:12px;}
.rpc-status{display:flex;align-items:center;gap:8px;margin-top:4px;font-size:12.5px;color:var(--text-muted);}
.rpc-status[hidden]{display:none;}
.rpc-status.valid .health-dot{background:var(--green);}
.rpc-status.invalid .health-dot{background:var(--red);}
.rpc-status.unknown .health-dot{background:var(--yellow);}

/* Session: compact, one-line fields; START/STOP in the header; toggles as paired segments. */
.session-panel{max-width:980px;}
.session-run{display:flex;gap:8px;}
.session-run .btn{min-height:38px;min-width:112px;border-radius:999px;}
.session-fields{display:flex;flex-wrap:wrap;gap:10px 12px;align-items:flex-end;}
.session-fields label{min-width:0;}
.session-fields input,.session-fields select{width:100%;height:40px;}
.session-fields .f-mode{flex:0 1 210px;}
.session-fields .f-delay{flex:0 0 110px;}
.session-fields .f-channels{flex:1 1 260px;}
.session-fields .f-small{flex:0 0 auto;}
.session-fields .f-small input{width:90px;}
.bulk-title{margin:16px 0 8px;font-size:11px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:var(--text-faint);}
.bulk-pairs{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:8px;}
.bulk-pair{display:flex;min-width:0;}
.bulk-pair .btn{flex:1 1 0;min-width:0;min-height:34px;padding:5px 8px;gap:6px;font-size:12px;white-space:nowrap;}
.bulk-pair .btn>span:last-child{overflow:hidden;text-overflow:ellipsis;}
.bulk-pair .btn .ico{width:14px;height:14px;}
.bulk-pair .btn:first-child{border-radius:10px 0 0 10px;}
.bulk-pair .btn:last-child{border-radius:0 10px 10px 0;margin-left:-1px;}

/* Mobile: bottom tab bar replaces the hamburger. */
.bottom-nav{display:none;}
@media (max-width:960px){
  .nav-toggle{display:none !important;}
  .bottom-nav{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:4px;position:fixed;left:0;right:0;bottom:0;z-index:45;padding:6px 8px calc(6px + env(safe-area-inset-bottom));background:var(--surface);border-top:1px solid var(--border);box-shadow:0 -8px 24px rgba(4,2,20,.35);}
  .bottom-nav button{position:relative;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:3px;min-width:0;min-height:52px;padding:4px 2px;border:none;border-radius:12px;background:none;color:var(--text-muted);font:inherit;font-size:11px;font-weight:600;cursor:pointer;}
  .bottom-nav button>span:not(.ico):not(.inbox-badge){max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
  .bottom-nav .ico{width:21px;height:21px;}
  .bottom-nav button[aria-current="page"]{color:var(--accent);background:var(--accent-soft);}
  .bottom-nav .inbox-badge{position:absolute;top:3px;left:calc(50% + 4px);}
  .container{padding-bottom:calc(88px + env(safe-area-inset-bottom));}
  .toast-container{top:auto;bottom:calc(80px + env(safe-area-inset-bottom));right:10px;left:10px;width:auto;}
  .tool-tabs{top:8px;}
}
@media (max-width:860px){
  .quick-session{flex:1 1 100%;}
  .session-run{flex:1 1 100%;}
  .session-run .btn{flex:1;min-width:0;}
  .quick-session .btn:not(:last-child){flex:1;}
}
@media (max-width:560px){
  /* Compact status: stats as one 4-up row, fewer chips. */
  .chip-uptime,.topbar .health-short{display:none !important;}
  .chip{white-space:nowrap;flex-wrap:nowrap;}
  .stats-grid{grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;}
  .stat-card{flex-direction:column;align-items:flex-start;justify-content:center;gap:0;min-height:0;padding:10px 10px 12px;}
  .stat-ico{display:none;}
  .spark{width:100%;height:30%;opacity:.5;}
  .stat-value{font-size:20px;}
  .stat-label{font-size:11px;}
  /* Tool switcher: one swipeable row instead of a two-row grid. */
  .tool-tabs{overflow-x:auto;scrollbar-width:none;scroll-snap-type:x proximity;}
  .tool-tabs::-webkit-scrollbar{display:none;}
  .tool-tab{flex:0 0 auto;min-width:74px;min-height:54px;padding:6px 10px;scroll-snap-align:center;}
}
</style>
</head>
<body>

<div id="toast-container" class="toast-container" aria-live="polite" aria-atomic="false"></div>

<div id="restart-banner" class="restart-banner hidden" role="alert">
  <span class="spinner"></span>
  <span data-i18n="msg_server_restarting">Server is restarting…</span>
</div>

<div id="confirm-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="confirm-title" aria-describedby="confirm-message">
  <div class="modal">
    <h3 id="confirm-title">Confirm action</h3>
    <p id="confirm-message"></p>
    <div class="modal-actions">
      <button id="confirm-cancel" class="btn" type="button">Cancel</button>
      <button id="confirm-ok" class="btn btn-danger" type="button">Confirm</button>
    </div>
  </div>
</div>

<div id="watch-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="watch-title">
  <div class="modal watch-modal">
    <div class="watch-head"><h3 id="watch-title"></h3><span id="watch-status" class="badge badge-connecting"></span></div>
    <div id="watch-stage" class="watch-stage">
      <img id="watch-img" alt="">
      <div id="watch-msg" class="watch-msg"></div>
    </div>
    <div class="modal-actions">
      <button id="watch-full" class="btn" type="button" data-i18n="btn_fullscreen">Fullscreen</button>
      <button id="watch-close" class="btn btn-danger" type="button" data-i18n="btn_close_video">Close</button>
    </div>
  </div>
</div>

<div id="move-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="move-title">
  <div class="modal">
    <h3 id="move-title" data-i18n="move_title">Move to voice channel</h3>
    <div id="move-channels" class="channel-list"></div>
    <div class="modal-actions">
      <button id="move-cancel" class="btn" type="button" data-i18n="btn_cancel">Cancel</button>
    </div>
  </div>
</div>

<div id="chat-modal" class="modal-backdrop hidden" role="dialog" aria-modal="true" aria-labelledby="chat-title">
  <div class="modal">
    <h3 id="chat-title" data-i18n="chat_title">Send message</h3>
    <label><span data-i18n="lbl_channel_id">Channel ID</span>
      <input id="chat-channel" type="text" data-i18n-ph="ph_text_channel" placeholder="Text channel ID">
    </label>
    <label><span data-i18n="lbl_message">Message</span>
      <textarea id="chat-message" data-i18n-ph="ph_message" placeholder="Message content..."></textarea>
    </label>
    <div class="modal-actions">
      <button id="chat-cancel" class="btn" type="button" data-i18n="btn_cancel">Cancel</button>
      <button id="chat-send" class="btn btn-primary" type="button" data-i18n="btn_send">Send</button>
    </div>
  </div>
</div>

<div id="login-screen" class="login-screen">
  <div class="login-card">
    <div class="login-logo"><span class="ico" data-icon="waves"></span></div>
    <h1>Chorus</h1>
    <p class="login-sub" data-i18n="login_sub">Sign in to manage your voice system</p>
    <div class="password-field">
      <input id="password-input" type="password" data-i18n-ph="ph_password" placeholder="Dashboard password" autocomplete="current-password" aria-label="Password">
      <button id="password-toggle" class="icon-btn" type="button" data-i18n-title="title_show_password" aria-label="Show password">
        <span class="ico" data-icon="eye"></span>
      </button>
    </div>
    <div class="login-error" id="login-error" role="alert"></div>
    <button id="login-btn" class="btn btn-primary btn-block" type="button" data-i18n="btn_login">Login</button>
  </div>
</div>

<div id="dashboard" class="hidden app">
  <aside class="sidebar" id="sidebar">
    <div class="brand">
      <span class="brand-mark"><span class="ico" data-icon="waves"></span></span>
      <span class="brand-text"><b>Chorus</b><small>Voice fleet manager</small></span>
    </div>
      <nav class="tab-bar" role="tablist" aria-orientation="vertical" aria-label="Dashboard sections">
        <button type="button" class="tab-btn" id="tab-control" role="tab" aria-selected="true" aria-controls="panel-control" data-tab="control" tabindex="0">
          <span class="ico" data-icon="grid"></span><span data-i18n="tab_control">Dashboard</span>
        </button>
        <button type="button" class="tab-btn" id="tab-messages" role="tab" aria-selected="false" aria-controls="panel-messages" data-tab="messages" tabindex="-1">
          <span class="ico" data-icon="message"></span><span data-i18n="tab_messages">Messages</span><span id="inbox-tab-badge" class="inbox-badge hidden">0</span>
        </button>
        <button type="button" class="tab-btn" id="tab-tokens" role="tab" aria-selected="false" aria-controls="panel-tokens" data-tab="tokens" tabindex="-1">
          <span class="ico" data-icon="key"></span><span data-i18n="tab_tokens">Tokens</span>
        </button>
        <button type="button" class="tab-btn" id="tab-log" role="tab" aria-selected="false" aria-controls="panel-log" data-tab="log" tabindex="-1">
          <span class="ico" data-icon="activity"></span><span data-i18n="tab_log">Log</span>
        </button>
        <button type="button" class="tab-btn" id="tab-hotkeys" role="tab" aria-selected="false" aria-controls="panel-hotkeys" data-tab="hotkeys" tabindex="-1">
          <span class="ico" data-icon="keyboard"></span><span data-i18n="tab_hotkeys">Hotkeys</span>
        </button>
        <button type="button" class="tab-btn" id="tab-settings" role="tab" aria-selected="false" aria-controls="panel-settings" data-tab="settings" tabindex="-1">
          <span class="ico" data-icon="settings"></span><span data-i18n="tab_settings">Settings</span>
        </button>
      </nav>
    <div class="nav-group-title">Tools</div>
    <nav class="nav-tools" aria-label="Tools">
      <button type="button" class="nav-tool" data-goto-tool="session"><span class="ico" data-icon="play"></span><span data-i18n="tool_session">Session</span></button>
      <button type="button" class="nav-tool" data-goto-tool="rename"><span class="ico" data-icon="user"></span><span data-i18n="tool_rename">Rename</span></button>
      <button type="button" class="nav-tool" data-goto-tool="chat"><span class="ico" data-icon="message"></span><span data-i18n="tool_chat">Chat</span></button>
      <button type="button" class="nav-tool" data-goto-tool="sound"><span class="ico" data-icon="volume"></span><span data-i18n="tool_sound">Playback</span></button>
      <button type="button" class="nav-tool" data-goto-tool="music"><span class="ico" data-icon="music"></span><span data-i18n="tool_music">Music</span></button>
      <button type="button" class="nav-tool" data-goto-tool="soundboard"><span class="ico" data-icon="smile"></span><span data-i18n="tool_soundboard">Soundboard</span></button>
      <button type="button" class="nav-tool" data-goto-tool="ai"><span class="ico" data-icon="mic"></span><span data-i18n="tool_ai">Voice AI</span></button>
    </nav>
    <div class="sys-card">
      <span class="pulse"></span>
      <div><b id="sys-card-state">System online</b><small><span data-i18n="stats_uptime">Uptime</span> <span id="sys-card-uptime" class="mono">00:00:00</span></small></div>
    </div>
    <svg class="sidebar-wave" viewBox="0 0 240 120" preserveAspectRatio="none" aria-hidden="true">
      <path d="M0 90 C60 40 110 120 170 70 S230 40 240 50 V120 H0Z" fill="url(#wv1)"/>
      <path d="M0 105 C50 80 120 115 180 92 S230 80 240 84" fill="none" stroke="url(#wv2)" stroke-width="1.5"/>
      <defs>
        <linearGradient id="wv1" x1="0" x2="1" y1="0" y2="1"><stop offset="0" stop-color="var(--accent)" stop-opacity=".28"/><stop offset="1" stop-color="var(--accent-2)" stop-opacity="0"/></linearGradient>
        <linearGradient id="wv2" x1="0" x2="1"><stop offset="0" stop-color="var(--accent)" stop-opacity=".1"/><stop offset=".5" stop-color="var(--accent-2)" stop-opacity=".8"/><stop offset="1" stop-color="var(--accent)" stop-opacity=".1"/></linearGradient>
      </defs>
    </svg>
  </aside>
  <div class="nav-scrim" id="nav-scrim"></div>
  <nav class="bottom-nav" aria-label="Sections">
    <button type="button" data-tab-link="control"><span class="ico" data-icon="grid"></span><span data-i18n="bots_title">Bots</span></button>
    <button type="button" data-tab-link="tools"><span class="ico" data-icon="tools"></span><span data-i18n="tab_tools">Tools</span></button>
    <button type="button" data-tab-link="messages"><span class="ico" data-icon="message"></span><span data-i18n="tab_messages">Messages</span><span id="bottom-inbox-badge" class="inbox-badge hidden">0</span></button>
    <button type="button" data-tab-link="tokens"><span class="ico" data-icon="key"></span><span data-i18n="tab_tokens">Tokens</span></button>
    <button type="button" data-open-nav><span class="ico" data-icon="menu"></span><span data-i18n="tab_more">More</span></button>
  </nav>
  <div class="container">

    <header class="topbar">
      <button id="nav-toggle" class="icon-btn nav-toggle" type="button" aria-label="Menu" aria-expanded="false"><span class="ico" data-icon="menu"></span></button>
      <span class="chip"><span class="chip-dot accent"></span><span data-i18n="stats_mode">Mode</span>: <b id="stat-mode">—</b></span>
      <span class="chip chip-uptime"><span class="ico" data-icon="clock"></span><span data-i18n="stats_uptime">Uptime</span>: <b id="stat-uptime">00:00:00</b></span>
      <span class="chip"><span class="chip-dot green"></span><span data-i18n="stats_tokens">Tokens</span>: <b id="stat-tokens">0</b><span id="tokens-health-short" class="health-short hidden"></span></span>
      <div class="header-right">
        <button id="theme-toggle" class="icon-btn round" type="button" title="Light / dark theme" aria-label="Toggle light or dark theme"><span class="ico" data-icon="sun"></span></button>
        <button id="logout-btn" class="btn btn-ghost round" type="button">
          <span class="ico" data-icon="logout"></span><span data-i18n="btn_logout">Logout</span>
        </button>
      </div>
    </header>


    <div class="tab-panel" id="panel-control" role="tabpanel" aria-labelledby="tab-control" tabindex="0">
    <section class="stats-grid">
      <div class="stat-card">
        <span class="stat-ico"><span class="ico" data-icon="server"></span></span>
        <div><div class="stat-value" id="stat-total">0</div><div class="stat-label" data-i18n="stat_total">Total Bots</div></div>
        <svg class="spark" data-spark="total" viewBox="0 0 120 40" preserveAspectRatio="none" aria-hidden="true"></svg>
      </div>
      <div class="stat-card online">
        <span class="stat-ico"><span class="ico" data-icon="wifi"></span></span>
        <div><div class="stat-value" id="stat-online">0</div><div class="stat-label" data-i18n="stat_online">Online</div></div>
        <svg class="spark" data-spark="online" viewBox="0 0 120 40" preserveAspectRatio="none" aria-hidden="true"></svg>
      </div>
      <div class="stat-card voice">
        <span class="stat-ico"><span class="ico" data-icon="volume"></span></span>
        <div><div class="stat-value" id="stat-voice">0</div><div class="stat-label" data-i18n="stat_in_voice">In Voice</div></div>
        <svg class="spark" data-spark="voice" viewBox="0 0 120 40" preserveAspectRatio="none" aria-hidden="true"></svg>
      </div>
      <div class="stat-card errors" id="stat-errors-card">
        <span class="stat-ico"><span class="ico" data-icon="alert"></span></span>
        <div><div class="stat-value" id="stat-errors">0</div><div class="stat-label" data-i18n="stat_errors">Errors</div></div>
        <svg class="spark" data-spark="errors" viewBox="0 0 120 40" preserveAspectRatio="none" aria-hidden="true"></svg>
      </div>
    </section>
      <section class="panel bots-panel">
        <div class="panel-head bots-head">
          <h2><span data-i18n="bots_title">Bots</span> <span class="count" id="bots-count">0</span></h2>
          <div class="bots-tools">
            <div class="quick-session">
              <button class="btn btn-success btn-sm" type="button" data-proxy-click="start-btn" title="Start with the Session settings"><span class="ico" data-icon="play"></span><span data-i18n="btn_start">START</span></button>
              <button class="btn btn-danger btn-sm" type="button" data-proxy-click="stop-btn"><span class="ico" data-icon="stop"></span><span data-i18n="btn_stop">STOP</span></button>
              <button class="btn btn-sm" type="button" data-goto-tool="session" title="Session settings"><span class="ico" data-icon="settings"></span></button>
            </div>
            <label class="search-field"><span class="ico" data-icon="search"></span><input id="bots-search" type="search" placeholder="Search bots…" aria-label="Search bots" autocomplete="off" spellcheck="false"></label>
            <select id="bots-filter" aria-label="Filter bots">
              <option value="all">All</option>
              <option value="voice">In voice</option>
              <option value="ready">Online</option>
              <option value="error">Errors</option>
              <option value="offline">Connecting</option>
            </select>
          </div>
        </div>
        <div id="bots-grid" class="bots-grid"></div>
        <div id="bot-empty" class="empty">
          <span class="ico" data-icon="server"></span>
          <span data-i18n="no_bots">No bots yet</span>
        </div>
      </section>
    </div>

    <div class="tab-panel" id="panel-tools" role="tabpanel" aria-label="Tools" tabindex="0" hidden>
        <nav class="tool-tabs" role="tablist" aria-label="Tools">
          <button type="button" class="tool-tab" role="tab" data-tool="session" aria-selected="true"><span class="ico" data-icon="play"></span><span data-i18n="tool_session">Session</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="rename" aria-selected="false"><span class="ico" data-icon="user"></span><span data-i18n="tool_rename">Rename</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="chat" aria-selected="false"><span class="ico" data-icon="message"></span><span data-i18n="tool_chat">Chat</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="sound" aria-selected="false"><span class="ico" data-icon="volume"></span><span data-i18n="tool_sound">Sound</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="music" aria-selected="false"><span class="ico" data-icon="music"></span><span data-i18n="tool_music">Music</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="soundboard" aria-selected="false"><span class="ico" data-icon="smile"></span><span data-i18n="tool_soundboard">Soundboard</span></button>
          <button type="button" class="tool-tab" role="tab" data-tool="ai" aria-selected="false"><span class="ico" data-icon="mic"></span><span data-i18n="tool_ai">Voice AI</span></button>
        </nav>
        <div class="tool-panes">
          <div class="tool-pane" data-tool-pane="session">
        <section class="panel session-panel">
          <div class="panel-head">
            <h2 data-i18n="controls_title">Controls</h2>
            <div class="session-run">
              <button id="start-btn" class="btn btn-success" type="button">
                <span class="ico" data-icon="play"></span><span data-i18n="btn_start">START</span>
              </button>
              <button id="stop-btn" class="btn btn-danger" type="button">
                <span class="ico" data-icon="stop"></span><span data-i18n="btn_stop">STOP</span>
              </button>
            </div>
          </div>
          <div class="session-fields">
            <label class="f-mode"><span data-i18n="lbl_mode">Mode</span>
              <select id="mode-select">
                <option value="normal" data-i18n="opt_normal">Normal</option>
                <option value="auto_room" data-i18n="opt_auto_room">Auto-Room</option>
                <option value="relay" data-i18n="opt_relay">Relay (one at a time)</option>
              </select>
            </label>
            <label class="f-delay"><span data-i18n="lbl_delay">Delay (seconds)</span>
              <input id="delay-input" type="number" value="0" min="0" step="0.5">
            </label>
            <label class="f-channels"><span data-i18n="lbl_channel_ids">Channel IDs</span>
              <input id="channel-ids" type="text" data-i18n-ph="ph_channel_ids" placeholder="e.g. 123456789 987654321">
            </label>
            <label id="leader-wrap" class="f-small hidden"><span data-i18n="lbl_leader">Leaders</span>
              <input id="leader-count" type="number" value="5" min="1">
            </label>
            <label id="relay-wrap" class="f-small hidden"><span data-i18n="lbl_relay_kicked">Kicked</span>
              <button id="relay-reset-btn" class="btn" type="button" data-i18n-title="title_relay_reset" title="Let kicked tokens join again"><span id="relay-kicked-count">0</span> · <span data-i18n="btn_relay_reset">Reset</span></button>
            </label>
          </div>
          <div class="bulk-title">All bots</div>
          <div class="bulk-pairs">
            <div class="bulk-pair" role="group" aria-label="Microphone">
              <button class="btn btn-sm" type="button" data-toggle-field="mute" data-toggle-value="true"><span class="ico" data-icon="mic"></span><span data-i18n="btn_mute_all">Mute All</span></button>
              <button class="btn btn-sm" type="button" data-toggle-field="mute" data-toggle-value="false"><span class="ico" data-icon="micOff"></span><span data-i18n="btn_unmute_all">Unmute All</span></button>
            </div>
            <div class="bulk-pair" role="group" aria-label="Deafen">
              <button class="btn btn-sm" type="button" data-toggle-field="deaf" data-toggle-value="true"><span class="ico" data-icon="deaf"></span><span data-i18n="btn_deaf_all">Deaf All</span></button>
              <button class="btn btn-sm" type="button" data-toggle-field="deaf" data-toggle-value="false"><span class="ico" data-icon="deafOff"></span><span data-i18n="btn_undeaf_all">Undeaf All</span></button>
            </div>
            <div class="bulk-pair" role="group" aria-label="Camera">
              <button class="btn btn-sm" type="button" data-toggle-field="video" data-toggle-value="true"><span class="ico" data-icon="cam"></span><span data-i18n="btn_cam_on">Cam On</span></button>
              <button class="btn btn-sm" type="button" data-toggle-field="video" data-toggle-value="false"><span class="ico" data-icon="camOff"></span><span data-i18n="btn_cam_off">Cam Off</span></button>
            </div>
            <div class="bulk-pair" role="group" aria-label="Stream">
              <button class="btn btn-sm" type="button" data-toggle-field="stream" data-toggle-value="true"><span class="ico" data-icon="screen"></span><span data-i18n="btn_stream_on">Stream On</span></button>
              <button class="btn btn-sm" type="button" data-toggle-field="stream" data-toggle-value="false"><span class="ico" data-icon="screenOff"></span><span data-i18n="btn_stream_off">Stream Off</span></button>
            </div>
          </div>
        </section>

          </div>
          <div class="tool-pane" data-tool-pane="rename" hidden>
        <section class="panel">
          <div class="panel-head"><h2 data-i18n="rename_title">Rename bots</h2></div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_rename">New nickname</span>
              <input id="rename-input" type="text" data-i18n-ph="ph_rename" placeholder="Enter nickname (reset = default)">
            </label>
            <label><span data-i18n="lbl_rename_guild">Server ID (optional)</span>
              <input id="rename-guild" type="text" inputmode="numeric" data-i18n-ph="ph_rename_guild" placeholder="Needed if bot is not in voice" style="width:200px">
            </label>
            <button id="rename-selected-btn" class="btn" type="button">
              <span class="ico" data-icon="user"></span><span data-i18n="btn_rename_selected">Rename Selected</span>
              (<span id="rename-selected-count">0</span>)
            </button>
            <button id="rename-all-btn" class="btn" type="button">
              <span class="ico" data-icon="user"></span><span data-i18n="btn_rename_all">Rename All</span>
            </button>
          </div>
          <div class="rename-pick-head">
            <span data-i18n="lbl_rename_pick">Choose bots to rename</span>
            <span class="spacer"></span>
            <button id="rename-pick-all" class="link-btn" type="button" data-i18n="btn_select_all">Select all</button>
            <button id="rename-pick-none" class="link-btn" type="button" data-i18n="btn_select_none">Clear</button>
          </div>
          <div id="rename-pick" class="rename-pick"></div>
        </section>
          </div>
          <div class="tool-pane" data-tool-pane="chat" hidden>
        <section class="panel">
          <div class="panel-head"><h2 data-i18n="chat_all_title">Chat All</h2></div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_channel_id">Channel ID</span>
              <input id="chatall-channel" type="text" data-i18n-ph="ph_text_channel" placeholder="Text channel ID">
            </label>
            <label><span data-i18n="lbl_delay">Delay (seconds)</span>
              <input id="chatall-delay" type="number" value="0" min="0" step="0.1" style="width:110px">
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_message">Message</span>
              <textarea id="chatall-message" data-i18n-ph="ph_message" placeholder="Message content..."></textarea>
            </label>
          </div>
          <div class="control-row">
            <button id="chatall-send" class="btn btn-primary btn-block" type="button">
              <span class="ico" data-icon="send"></span><span data-i18n="btn_send_all">Send to All</span>
            </button>
          </div>
        </section>

        <section class="panel" id="dm-panel">
          <div class="panel-head"><h2 data-i18n="dm_title">Direct message</h2></div>
          <span class="hint" data-i18n="dm_hint">Sends a private message from one bot. The bot must share a server with the person (or they must allow DMs from anyone).</span>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_dm_bot">Send from</span>
              <select id="dm-bot"></select>
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_dm_user">User ID</span>
              <input id="dm-user" type="text" inputmode="numeric" autocomplete="off" spellcheck="false" data-i18n-ph="ph_dm_user" placeholder="Discord user ID, e.g. 123456789012345678">
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_message">Message</span>
              <textarea id="dm-message" maxlength="2000" data-i18n-ph="ph_message" placeholder="Message content..."></textarea>
            </label>
          </div>
          <div class="control-row">
            <button id="dm-send" class="btn btn-primary btn-block" type="button">
              <span class="spinner hidden" id="dm-spinner"></span>
              <span class="ico" data-icon="send"></span><span data-i18n="btn_dm_send">Send DM</span>
            </button>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><h2 data-i18n="reaction_title">Discord Message Reaction</h2></div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_message_link">Discord message link</span>
              <input id="reaction-link" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_reaction_link" placeholder="https://discord.com/channels/.../.../...">
            </label>
          </div>
          <div class="control-row">
            <button id="reaction-send" class="btn btn-primary btn-block" type="button">
              <span class="spinner hidden" id="reaction-spinner"></span>
              <span class="ico" data-icon="send"></span>
              <span data-i18n="btn_send_reaction">React with first emoji in message</span>
            </button>
          </div>
        </section>

          </div>
          <div class="tool-pane" data-tool-pane="sound" hidden>
        <section class="panel" id="listen-panel">
          <div class="panel-head"><h2 data-i18n="listen_title">Listen in</h2><span id="listen-status" class="badge badge-connecting hidden"></span></div>
          <span class="hint" data-i18n="listen_hint">Hear the voice channel through a bot, live in this browser (about 0.2 s delay). The bot is undeafened while listening.</span>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_listen_bot">Listen through</span>
              <select id="listen-bot"></select>
            </label>
            <button id="listen-btn" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="listen-spinner"></span>
              <span class="ico" data-icon="volume"></span><span id="listen-btn-label" data-i18n="btn_listen_start">Listen</span>
            </button>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_listen_volume">Volume</span>
              <input id="listen-volume" type="range" min="0" max="200" value="100" step="5">
            </label>
          </div>
          <div id="listen-speakers" class="listen-speakers"></div>
          <div id="listen-video" class="listen-video hidden">
            <h3 data-i18n="video_title">Live video</h3>
            <div id="listen-video-list" class="listen-speakers"></div>
          </div>
        </section>

        <section class="panel" id="audio-panel">
          <div class="panel-head"><h2 data-i18n="audio_title">Voice Playback</h2></div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_audio_target">Play from</span>
              <select id="audio-target"><option value="" data-i18n="opt_audio_all">All bots in voice</option></select>
            </label>
            <label><span data-i18n="lbl_volume">Volume</span>
              <input id="audio-volume" type="number" value="100" min="0" max="200" step="10" style="width:90px">
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_tts_text">Text to speak</span>
              <textarea id="tts-text" maxlength="1000" data-i18n-ph="ph_tts_text" placeholder="Type what the bot should say..."></textarea>
            </label>
          </div>
          <div class="control-row">
            <label><span data-i18n="lbl_tts_lang">Language</span>
              <select id="tts-lang">
                <option value="auto" data-i18n="opt_lang_auto">Auto-detect</option>
                <option value="en">English</option>
                <option value="ru">Русский</option>
              </select>
            </label>
            <label class="grow"><span data-i18n="lbl_tts_voice">Voice (optional)</span>
              <input id="tts-voice" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_tts_voice" placeholder="e.g. Samantha, Linh, Milena">
            </label>
            <button id="tts-mic" class="btn" type="button" data-i18n-title="hint_tts_mic" title="Click to talk, click again to send — or hold while talking">
              <span class="spinner hidden" id="tts-mic-spinner"></span>
              <span class="ico" data-icon="mic"></span><span id="tts-mic-label" data-i18n="btn_tts_mic">Talk</span>
            </button>
            <button id="tts-speak" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="tts-spinner"></span>
              <span class="ico" data-icon="volume"></span><span data-i18n="btn_speak">Speak</span>
            </button>
          </div>
          <div class="control-row">
            <label class="switch-row">
              <input id="tts-mic-auto" class="switch-input" type="checkbox" checked>
              <span class="switch-track"></span>
              <span class="switch-text"><span class="switch-label" data-i18n="lbl_tts_mic_auto">Play right after talking</span>
                <span class="switch-hint" data-i18n="hint_tts_mic_auto">Off = put the words in the box so you can check them first</span></span>
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_audio_file">Audio file (mp3, wav, ogg, m4a...)</span>
              <input id="audio-file" type="file" multiple accept=".mp3,.wav,.ogg,.opus,.m4a,.aac,.flac,.webm,.aiff,audio/*">
            </label>
          </div>
          <div id="audio-files" class="audio-files hidden"></div>
          <div class="control-row">
            <button id="audio-play" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="audio-spinner"></span>
              <span class="ico" data-icon="play"></span><span id="audio-play-label" data-i18n="btn_play_file">Play file</span>
            </button>
            <button id="audio-clear" class="btn hidden" type="button">
              <span class="ico" data-icon="trash"></span><span data-i18n="btn_clear_files">Clear list</span>
            </button>
            <button id="audio-stop" class="btn" type="button">
              <span class="ico" data-icon="stop"></span><span data-i18n="btn_stop_audio">Stop audio</span>
            </button>
          </div>
        </section>


          </div>
          <div class="tool-pane" data-tool-pane="music" hidden>
        <section class="panel" id="music-panel">
          <div class="panel-head"><h2 data-i18n="music_title">Music</h2></div>
          <span class="hint" data-i18n="music_hint">Search by song name, or paste a YouTube, SoundCloud or Spotify track link.</span>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_audio_target">Play from</span>
              <select id="music-target"><option value="" data-i18n="opt_audio_all">All bots in voice</option></select>
            </label>
            <label><span data-i18n="lbl_volume">Volume</span>
              <input id="music-volume" type="number" value="100" min="0" max="200" step="10" style="width:90px">
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_music_query">Song or link</span>
              <input id="music-query" type="text" autocomplete="off" spellcheck="false" maxlength="500" data-i18n-ph="ph_music_query" placeholder="e.g. Daft Punk Get Lucky, or a link">
            </label>
            <button id="music-search" class="btn" type="button">
              <span class="spinner hidden" id="music-search-spinner"></span>
              <span class="ico" data-icon="search"></span><span data-i18n="btn_music_search">Search</span>
            </button>
            <button id="music-play" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="music-play-spinner"></span>
              <span class="ico" data-icon="play"></span><span data-i18n="btn_music_play">Play</span>
            </button>
          </div>
          <div id="music-player" class="hidden">
            <div class="music-list-title" data-i18n="music_now">Now playing</div>
            <div id="music-now" class="audio-files"></div>
            <div id="music-queue-wrap" class="hidden">
              <div class="music-list-title" data-i18n="music_up_next">Up next</div>
              <div id="music-queue" class="audio-files"></div>
            </div>
          </div>
          <div id="music-results-wrap" class="hidden">
            <div class="music-list-title" data-i18n="music_results">Results</div>
            <div id="music-results" class="audio-files"></div>
          </div>
        </section>
          </div>
          <div class="tool-pane" data-tool-pane="soundboard" hidden>
        <section class="panel" id="soundboard-panel">
          <div class="panel-head"><h2 data-i18n="sb_title">Soundboard</h2></div>
          <span class="hint" data-i18n="sb_hint">Discord plays the sound for everyone in the channel. Click a sound to play it, 👂 to preview it here.</span>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_audio_target">Play from</span>
              <select id="sb-target"><option value="" data-i18n="opt_audio_all">All bots in voice</option></select>
            </label>
            <button id="sb-load" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="sb-spinner"></span>
              <span class="ico" data-icon="refresh"></span><span data-i18n="btn_sb_load">Refresh</span>
            </button>
          </div>
          <div class="control-row">
            <label><span data-i18n="lbl_sb_count">Repeat (times)</span>
              <input id="sb-count" type="number" value="1" min="1" max="500" step="1" style="width:110px">
            </label>
            <label><span data-i18n="lbl_sb_interval">Every (s)</span>
              <input id="sb-interval" type="number" value="2" min="0.3" max="300" step="0.5" style="width:110px">
            </label>
            <button id="sb-stop" class="btn" type="button" disabled>
              <span class="ico" data-icon="stop"></span><span data-i18n="btn_sb_stop">Stop</span>
            </button>
            <span id="sb-progress" class="muted"></span>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_sb_search">Search</span>
              <input id="sb-search" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_sb_search" placeholder="Filter sounds by name">
            </label>
          </div>
          <div id="sb-list"><span class="muted" data-i18n="sb_empty">Sounds load automatically when a bot is in voice.</span></div>
        </section>
          </div>
          <div class="tool-pane" data-tool-pane="ai" hidden>
        <section class="panel" id="voice-ai-panel">
          <div class="panel-head"><h2 data-i18n="vai_title">Voice AI</h2></div>
          <span class="hint" data-i18n="vai_hint">The bot listens in voice, sends what people say to Gemini with your instructions, and speaks the answer.</span>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_vai_bot">Listening bot</span>
              <select id="vai-bot"></select>
            </label>
            <button id="vai-listen" class="btn btn-primary" type="button">
              <span class="spinner hidden" id="vai-spinner"></span>
              <span class="ico" data-icon="mic"></span><span id="vai-listen-label" data-i18n="btn_vai_start">Start listening</span>
            </button>
          </div>
          <div class="control-row">
            <label><span data-i18n="lbl_vai_provider">AI provider</span>
              <select id="vai-provider">
                <option value="groq" data-i18n="opt_vai_groq">Groq (fast)</option>
                <option value="gemini" data-i18n="opt_vai_gemini">Gemini (audio directly)</option>
              </select>
            </label>
            <label class="grow"><span data-i18n="lbl_vai_wake">Wake words (empty = answer everything)</span>
              <input id="vai-wake" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_vai_wake" placeholder="e.g. даш (matches Даша, Дашуля, Дашенька)">
            </label>
            <label><span data-i18n="lbl_vai_followup">Follow-up (s)</span>
              <input id="vai-followup" type="number" value="20" min="0" max="120" step="5" style="width:90px">
            </label>
          </div>
          <div class="control-row">
            <label><span data-i18n="lbl_vai_stt">Speech-to-text</span>
              <select id="vai-stt-engine">
                <option value="local" data-i18n="opt_vai_stt_local">On this computer (free, unlimited)</option>
                <option value="groq" data-i18n="opt_vai_stt_groq">Groq (100/day free)</option>
              </select>
            </label>
            <label class="grow"><span data-i18n="lbl_vai_stt_model">Local model</span>
              <select id="vai-stt-model">
                <option value="small" data-i18n="opt_vai_stt_small">small — fast</option>
                <option value="large-v3-turbo" data-i18n="opt_vai_stt_large">large-v3-turbo — more accurate, slower (GPU recommended)</option>
              </select>
            </label>
          </div>
          <div class="control-row" id="vai-groq-row">
            <label class="grow"><span data-i18n="lbl_vai_groq_key">Groq API key</span>
              <input id="vai-groq-key" type="password" autocomplete="off" spellcheck="false" data-i18n-ph="ph_vai_groq_key" placeholder="Free key from console.groq.com">
            </label>
            <label><span data-i18n="lbl_vai_model">Model</span>
              <input id="vai-groq-model" type="text" autocomplete="off" spellcheck="false" placeholder="openai/gpt-oss-120b" style="width:220px">
            </label>
          </div>
          <div class="control-row hidden" id="vai-gemini-row">
            <label class="grow"><span data-i18n="lbl_vai_key">Gemini API key</span>
              <input id="vai-key" type="password" autocomplete="off" spellcheck="false" data-i18n-ph="ph_vai_key" placeholder="Free key from aistudio.google.com">
            </label>
            <label><span data-i18n="lbl_vai_model">Model</span>
              <input id="vai-model" type="text" autocomplete="off" spellcheck="false" placeholder="gemini-flash-latest" style="width:220px">
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_vai_instructions">Instructions (how the AI should behave)</span>
              <textarea id="vai-instructions" maxlength="8000" data-i18n-ph="ph_vai_instructions" placeholder="e.g. You are Max, a sarcastic gamer. Only answer when someone says your name."></textarea>
            </label>
          </div>
          <div class="control-row">
            <label class="grow"><span data-i18n="lbl_vai_users">Only answer these user IDs (comma separated, empty = everyone)</span>
              <input id="vai-users" type="text" autocomplete="off" spellcheck="false" placeholder="123456789012345678, ...">
            </label>
            <label><span data-i18n="lbl_vai_silence">Pause (s)</span>
              <input id="vai-silence" type="number" value="0.6" min="0.3" max="5" step="0.1" style="width:90px">
            </label>
          </div>
          <div class="control-row">
            <label><span data-i18n="lbl_vai_tts_engine">Voice engine</span>
              <select id="vai-tts-engine">
                <option value="piper" data-i18n="opt_vai_piper">Piper (offline, fastest)</option>
                <option value="edge" data-i18n="opt_vai_edge">Edge neural (online)</option>
                <option value="system" data-i18n="opt_vai_system">System voice</option>
              </select>
            </label>
            <label><span data-i18n="lbl_tts_lang">Language</span>
              <select id="vai-lang">
                <option value="auto" data-i18n="opt_lang_auto">Auto-detect</option>
                <option value="en">English</option>
                <option value="ru">Русский</option>
              </select>
            </label>
            <label class="grow"><span data-i18n="lbl_tts_voice">Voice (optional)</span>
              <input id="vai-voice" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_vai_voice" placeholder="empty = default (Piper: ru_RU-denis-medium, Edge: ru-RU-DmitryNeural)">
            </label>
          </div>
          <div class="vai-switches">
            <label class="switch-row">
              <input id="vai-auto-reply" class="switch-input" type="checkbox">
              <span class="switch-track"></span>
              <span class="switch-text"><span class="switch-label" data-i18n="lbl_vai_auto_reply">Answer with AI</span>
                <span class="switch-hint" data-i18n="hint_vai_auto_reply">Off = only listen (test mode)</span></span>
            </label>
            <label class="switch-row">
              <input id="vai-save-clips" class="switch-input" type="checkbox">
              <span class="switch-track"></span>
              <span class="switch-text"><span class="switch-label" data-i18n="lbl_vai_save_clips">Save recordings</span>
                <span class="switch-hint" data-i18n="hint_vai_save_clips">WAV files in voice_clips/ (last 50)</span></span>
            </label>
          </div>
          <div class="control-row">
            <button id="vai-save" class="btn btn-primary" type="button">
              <span class="ico" data-icon="save"></span><span data-i18n="btn_vai_save">Save settings</span>
            </button>
            <button id="vai-clear" class="btn" type="button">
              <span class="ico" data-icon="trash"></span><span data-i18n="btn_vai_clear">Clear conversation</span>
            </button>
          </div>
          <div id="vai-events" class="vai-events"></div>
        </section>

          </div>
        </div>
    </div>

    <div class="tab-panel" id="panel-messages" role="tabpanel" aria-labelledby="tab-messages" tabindex="0" hidden>
      <div class="inbox">
        <section class="panel inbox-col">
          <div class="panel-head"><h2 data-i18n="inbox_bots">Bots</h2></div>
          <div id="inbox-bots" class="inbox-list"></div>
        </section>
        <section class="panel inbox-col">
          <div class="panel-head">
            <h2 data-i18n="inbox_conversations">Conversations</h2>
            <button id="inbox-refresh" class="icon-btn" type="button" title="Refresh"><span class="ico" data-icon="refresh"></span></button>
          </div>
          <input id="inbox-search" type="text" autocomplete="off" spellcheck="false" data-i18n-ph="ph_inbox_search" placeholder="Search conversations">
          <div id="inbox-convos" class="inbox-list"><span class="muted" data-i18n="inbox_pick_bot">Pick a bot.</span></div>
        </section>
        <section class="panel inbox-col inbox-thread">
          <div class="panel-head inbox-thread-head" id="inbox-thread-head"><h2 data-i18n="inbox_no_chat">No conversation selected</h2></div>
          <div id="inbox-messages" class="inbox-messages"></div>
          <div class="inbox-composer">
            <textarea id="inbox-input" maxlength="2000" rows="2" data-i18n-ph="ph_inbox_input" placeholder="Write a message… (Enter to send, Shift+Enter for a new line)" disabled></textarea>
            <button id="inbox-send" class="btn btn-primary" type="button" disabled>
              <span class="spinner hidden" id="inbox-spinner"></span>
              <span class="ico" data-icon="send"></span>
            </button>
          </div>
        </section>
      </div>
    </div>

    <div class="tab-panel" id="panel-tokens" role="tabpanel" aria-labelledby="tab-tokens" tabindex="0" hidden>
      <section class="panel">
        <button class="token-head" id="token-head" type="button" aria-expanded="false" aria-controls="token-body">
          <span class="chevron"><span class="ico" data-icon="chevron"></span></span>
          <h2 data-i18n="token_title">Token Manager</h2>
          <span class="token-count" id="token-count">Managing 0 tokens</span>
        </button>
        <div id="token-body" class="hidden">
          <div id="tokens-health-bar" class="health-bar" aria-live="polite"></div>
          <div id="token-rows" class="token-rows"></div>
          <div id="dead-group" class="dead-group hidden">
            <button class="dead-head" id="dead-head" type="button" aria-expanded="false" aria-controls="dead-body">
              <span class="chevron"><span class="ico" data-icon="chevron"></span></span>
              <span id="dead-title">Non-valid tokens</span>
            </button>
            <div id="dead-body" class="hidden">
              <div id="dead-rows" class="token-rows dead-rows"></div>
              <p class="dead-hint" data-i18n="invalid_tokens_hint">Invalid tokens are kept in dead_tokens.txt for review. Locked tokens stay in the token list but are excluded from launch.</p>
            </div>
          </div>
          <label class="token-edit-label"><span data-i18n="token_edit_hint">Full tokens — one per line</span></label>
          <textarea id="token-textarea" spellcheck="false" data-i18n-ph="ph_tokens" placeholder="One token per line..."></textarea>
          <div class="quickadd-block">
            <span class="field-label" data-i18n="token_quickadd_title">Quick-add tokens</span>
            <textarea id="token-quickadd" spellcheck="false" data-i18n-ph="ph_tokens" placeholder="One token per line..."></textarea>
            <span class="hint" data-i18n="token_quickadd_hint">Paste tokens here (one per line). They are merged into the current list when you add or save.</span>
          </div>
          <div class="token-actions">
            <button id="add-quick-tokens" class="btn btn-add-quick" type="button">
              <span class="ico" data-icon="plus"></span>
              <span data-i18n="btn_add_quick_tokens">Add to list</span>
            </button>
            <button id="filter-tokens" class="btn" type="button">
              <span class="spinner hidden" id="filter-spinner"></span>
              <span class="ico" data-icon="filter"></span>
              <span id="filter-label" data-i18n="btn_filter_tokens">Filter invalid / expired tokens</span>
            </button>
            <button id="save-tokens" class="btn btn-primary" type="button">
              <span class="ico" data-icon="save"></span><span data-i18n="btn_save_tokens">Save Tokens</span>
            </button>
          </div>
        </div>
      </section>

    </div>

    <div class="tab-panel" id="panel-log" role="tabpanel" aria-labelledby="tab-log" tabindex="0" hidden>
        <section class="panel">
          <div class="panel-head">
            <h2 data-i18n="log_title">Log Console</h2>
            <span class="panel-head-actions">
              <button id="download-logs" class="btn btn-ghost btn-sm" type="button" data-i18n-title="title_download_logs" title="Download logs (.txt)">
                <span class="ico" data-icon="download"></span><span data-i18n="btn_download_logs">Download</span>
              </button>
              <button id="clear-logs" class="btn btn-ghost btn-sm" type="button">
                <span class="ico" data-icon="trash"></span><span data-i18n="btn_clear_logs">Clear</span>
              </button>
            </span>
          </div>
          <div id="log-console" class="log-console" role="log" aria-live="polite"></div>
        </section>

    </div>

    <div class="tab-panel" id="panel-hotkeys" role="tabpanel" aria-labelledby="tab-hotkeys" tabindex="0" hidden>
      <div class="bottom-grid">
      <section class="panel" id="hotkeys-panel">
        <div class="panel-head">
          <div>
            <h2 data-i18n="hotkeys_title">Hotkeys</h2>
            <div class="panel-sub" data-i18n="hotkeys_subtitle">Work while this dashboard tab is focused. Saved in this browser.</div>
          </div>
          <span class="logo-mark"><span class="ico" data-icon="keyboard"></span></span>
        </div>
        <div id="hotkeys-list" class="hotkeys-list"></div>
        <span class="hint" data-i18n="hotkeys_hint">Click Change, then press the new key (with Ctrl / Alt / Shift / Cmd if you like). Esc cancels, Backspace removes the hotkey. Keys without Ctrl, Alt or Cmd are ignored while you type in a text box.</span>
        <div class="modal-actions" style="margin-top:14px">
          <button id="hotkeys-reset" class="btn" type="button" data-i18n="btn_hotkeys_reset">Reset to defaults</button>
        </div>
      </section>
      </div>
    </div>

    <div class="tab-panel" id="panel-settings" role="tabpanel" aria-labelledby="tab-settings" tabindex="0" hidden>
      <div class="bottom-grid">
      <section class="panel" id="settings-panel">
        <div class="panel-head">
          <div>
            <h2 data-i18n="settings_title">Settings</h2>
            <div class="panel-sub" data-i18n="settings_subtitle">Tokens and startup</div>
          </div>
          <span class="logo-mark"><span class="ico" data-icon="settings"></span></span>
        </div>
        <div class="settings-group">
          <div class="settings-group-title" data-i18n="settings_group_notify">Automation</div>
          <label class="switch-row">
            <input id="settings-auto-filter" class="switch-input" type="checkbox">
            <span class="switch-track"></span>
            <span class="switch-text">
              <span class="switch-label" data-i18n="settings_auto_filter">Auto-filter bad tokens on START</span>
              <span class="switch-hint" data-i18n="settings_auto_filter_hint">Remove invalid or expired tokens before starting the bots.</span>
            </span>
          </label>
          <label class="switch-row">
            <input id="settings-auto-start" class="switch-input" type="checkbox">
            <span class="switch-track"></span>
            <span class="switch-text">
              <span class="switch-label" data-i18n="settings_auto_start">Auto-start bots on boot</span>
              <span class="switch-hint" data-i18n="settings_auto_start_hint">Start the bots automatically when the server starts, using the saved settings.</span>
            </span>
          </label>
        </div>
        <div class="settings-group">
          <div class="settings-group-title" data-i18n="settings_group_rpc">Discord profile</div>
          <label class="switch-row">
            <input id="settings-rpc" class="switch-input" type="checkbox">
            <span class="switch-track"></span>
            <span class="switch-text">
              <span class="switch-label" data-i18n="settings_rpc">Show on my Discord profile</span>
              <span class="switch-hint" data-i18n="settings_rpc_hint">Rich Presence: "Playing …" with live bot counts. Works only when the dashboard runs on the same computer as the Discord app.</span>
            </span>
          </label>
          <div class="settings-field">
            <label class="field-label" for="settings-rpc-client" data-i18n="settings_rpc_client">Application ID</label>
            <input id="settings-rpc-client" type="text" inputmode="numeric" autocomplete="off" spellcheck="false" placeholder="e.g. 1234567890123456789">
            <span class="hint"><span data-i18n="settings_rpc_client_hint">Create an application at</span> <a href="https://discord.com/developers/applications" target="_blank" rel="noopener noreferrer">discord.com/developers</a> <span data-i18n="settings_rpc_client_hint2">and paste its Application ID. Its name is what shows after "Playing".</span></span>
          </div>
          <div class="rpc-status" id="settings-rpc-status" hidden><span class="health-dot"></span><span id="settings-rpc-status-text"></span></div>
        </div>
        <div class="settings-actions">
          <button id="save-settings" class="btn btn-primary" type="button">
            <span class="spinner hidden" id="settings-spinner"></span>
            <span class="ico" data-icon="save"></span>
            <span data-i18n="btn_save_settings">Save Settings</span>
          </button>
        </div>
        <div class="settings-group danger-zone">
          <div class="settings-group-title danger-title" data-i18n="settings_group_danger">Danger zone</div>
          <label class="settings-field"><span data-i18n="lbl_current_password">Current password</span>
            <input id="settings-current-password" type="password" autocomplete="current-password" data-i18n-ph="ph_current_password" placeholder="Current password">
          </label>
          <label class="settings-field"><span data-i18n="lbl_new_password">New password</span>
            <input id="settings-new-password" type="password" autocomplete="new-password" data-i18n-ph="ph_new_password" placeholder="New password">
          </label>
          <div class="danger-actions">
            <button id="change-password" class="btn" type="button">
              <span class="spinner hidden" id="password-spinner"></span>
              <span class="ico" data-icon="key"></span>
              <span data-i18n="btn_change_password">Change password</span>
            </button>
          </div>
          <div class="danger-sub">
            <span class="hint" data-i18n="settings_restart_hint" style="margin-bottom:10px">Restarting the dashboard briefly disconnects the bots. This page reconnects automatically.</span>
            <div class="danger-actions" style="margin-top:0">
              <button id="restart-dashboard" class="btn btn-danger" type="button">
                <span class="ico" data-icon="power"></span>
                <span data-i18n="btn_restart_dashboard">Restart dashboard</span>
              </button>
            </div>
          </div>
        </div>
      </section>

        <section class="panel">
          <div class="panel-head">
            <h2 data-i18n="sys_title">System</h2>
            <span class="logo-mark"><span class="ico" data-icon="activity"></span></span>
          </div>
          <div class="system-status">
            <div class="sys-row"><span class="sys-label" data-i18n="sys_uptime">Process uptime</span><span class="sys-value" id="sys-uptime-val">—</span></div>
            <div class="sys-row"><span class="sys-label" data-i18n="sys_load">Load / CPU</span><span class="sys-value" id="sys-load-val">—</span></div>
            <div class="sys-row"><span class="sys-label" data-i18n="sys_ram">RAM used</span><span class="sys-value" id="sys-ram-val">—</span></div>
            <div class="sys-row"><span class="sys-label" data-i18n="sys_disk_free">Disk free</span><span class="sys-value" id="sys-disk-val">—</span></div>
            <div class="sys-row"><span class="sys-label" data-i18n="sys_python">Python version</span><span class="sys-value" id="sys-python-val">—</span></div>
          </div>
        </section>
      </div>
    </div>

  </div>
</div>

<script>
(function(){
  'use strict';

  /* ---------- SVG icons (no emoji) ---------- */
  var SVG_OPEN = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">';
  function svg(inner){ return SVG_OPEN + inner + '</svg>'; }
  var ICONS = {
    tools: svg('<line x1="21" x2="14" y1="4" y2="4"/><line x1="10" x2="3" y1="4" y2="4"/><line x1="21" x2="12" y1="12" y2="12"/><line x1="8" x2="3" y1="12" y2="12"/><line x1="21" x2="16" y1="20" y2="20"/><line x1="12" x2="3" y1="20" y2="20"/><line x1="14" x2="14" y1="2" y2="6"/><line x1="8" x2="8" y1="10" y2="14"/><line x1="16" x2="16" y1="18" y2="22"/>'),
    search: svg('<circle cx="11" cy="11" r="7"/><line x1="21" x2="16.65" y1="21" y2="16.65"/>'),
    skip: svg('<polygon points="5 4 15 12 5 20 5 4"/><line x1="19" x2="19" y1="5" y2="19"/>'),
    music: svg('<path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/>'),
    bot: svg('<rect x="4" y="8" width="16" height="12" rx="3"/><path d="M12 8V4"/><circle cx="12" cy="3" r="1"/><line x1="9" x2="9.01" y1="13" y2="13"/><line x1="15" x2="15.01" y1="13" y2="13"/>'),
    server: svg('<rect x="2" y="2" width="20" height="8" rx="2"/><rect x="2" y="14" width="20" height="8" rx="2"/><line x1="6" x2="6.01" y1="6" y2="6"/><line x1="6" x2="6.01" y1="18" y2="18"/>'),
    wifi: svg('<path d="M5 12.55a11 11 0 0 1 14.08 0"/><path d="M1.42 9a16 16 0 0 1 21.16 0"/><path d="M8.53 16.11a6 6 0 0 1 6.95 0"/><line x1="12" x2="12.01" y1="20" y2="20"/>'),
    volume: svg('<polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/>'),
    alert: svg('<path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z"/><line x1="12" x2="12" y1="9" y2="13"/><line x1="12" x2="12.01" y1="17" y2="17"/>'),
    play: svg('<polygon points="6 3 20 12 6 21 6 3"/>'),
    stop: svg('<rect x="5" y="5" width="14" height="14" rx="2"/>'),
    mic: svg('<rect x="9" y="2" width="6" height="12" rx="3"/><path d="M5 10a7 7 0 0 0 14 0"/><line x1="12" y1="19" x2="12" y2="22"/>'),
    micOff: svg('<line x1="2" y1="2" x2="22" y2="22"/><path d="M9 9v3a3 3 0 0 0 4.5 2.6"/><path d="M15 9.3V5a3 3 0 0 0-5.7-1.3"/><path d="M5 10a7 7 0 0 0 10.7 6"/><path d="M19 10v2a7 7 0 0 1-.6 2.8"/><line x1="12" y1="19" x2="12" y2="22"/>'),
    deaf: svg('<path d="M3 14v-3a9 9 0 0 1 18 0v3"/><path d="M21 14v3a2 2 0 0 1-2 2h-1v-7h1a2 2 0 0 1 2 2Z"/><path d="M3 14v3a2 2 0 0 0 2 2h1v-7H5a2 2 0 0 0-2 2Z"/>'),
    deafOff: svg('<line x1="2" y1="2" x2="22" y2="22"/><path d="M3 14v-3a9 9 0 0 1 13.6-7.6"/><path d="M21 11v0"/><path d="M21 14v3a2 2 0 0 1-1.2 1.8"/><path d="M3 14v3a2 2 0 0 0 2 2h1v-7H5a2 2 0 0 0-2 2Z"/>'),
    cam: svg('<path d="M14.5 4h-5L7 7H4a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2V9a2 2 0 0 0-2-2h-3l-2.5-3z"/><circle cx="12" cy="13" r="3"/>'),
    camOff: svg('<line x1="2" y1="2" x2="22" y2="22"/><path d="M9.5 4h5L17 7h3a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H7"/><path d="M4 7h-.5A1.5 1.5 0 0 0 2 8.5V18a2 2 0 0 0 2 2h11"/><circle cx="12" cy="13" r="3"/>'),
    logout: svg('<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4"/><polyline points="16 17 21 12 16 7"/><line x1="21" x2="9" y1="12" y2="12"/>'),
    trash: svg('<path d="M3 6h18"/><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6"/><path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2"/>'),
    chevron: svg('<path d="m6 9 6 6 6-6"/>'),
    user: svg('<path d="M19 21v-2a4 4 0 0 0-4-4H9a4 4 0 0 0-4 4v2"/><circle cx="12" cy="7" r="4"/>'),
    activity: svg('<path d="M22 12h-4l-3 9L9 3l-3 9H2"/>'),
    hash: svg('<line x1="4" x2="20" y1="9" y2="9"/><line x1="4" x2="20" y1="15" y2="15"/><line x1="10" x2="8" y1="3" y2="21"/><line x1="16" x2="14" y1="3" y2="21"/>'),
    eye: svg('<path d="M2 12s3-7 10-7 10 7 10 7-3 7-10 7-10-7-10-7Z"/><circle cx="12" cy="12" r="3"/>'),
    eyeOff: svg('<path d="M9.88 9.88a3 3 0 1 0 4.24 4.24"/><path d="M10.73 5.08A10.4 10.4 0 0 1 12 5c7 0 10 7 10 7a13.2 13.2 0 0 1-1.67 2.68"/><path d="M6.61 6.61A13.5 13.5 0 0 0 2 12s3 7 10 7a9.7 9.7 0 0 0 5.39-1.61"/><line x1="2" y1="2" x2="22" y2="22"/>'),
    save: svg('<path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z"/><polyline points="17 21 17 13 7 13 7 21"/><polyline points="7 3 7 8 15 8"/>'),
    check: svg('<path d="M22 11.08V12a10 10 0 1 1-5.93-9.14"/><polyline points="22 4 12 14.01 9 11.01"/>'),
    info: svg('<circle cx="12" cy="12" r="10"/><line x1="12" x2="12" y1="16" y2="12"/><line x1="12" x2="12.01" y1="8" y2="8"/>'),
    keyboard: svg('<rect x="2" y="5" width="20" height="14" rx="2"/><path d="M6 9h.01M10 9h.01M14 9h.01M18 9h.01M6 13h.01M18 13h.01M8 16h8"/>'),
    key: svg('<circle cx="7.5" cy="15.5" r="5.5"/><path d="m21 2-9.6 9.6"/><path d="m15.5 7.5 3 3L22 7l-3-3"/>'),
    move: svg('<path d="M3 5v14"/><path d="M21 12H7"/><path d="m15 18 6-6-6-6"/>'),
    message: svg('<path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/>'),
    send: svg('<line x1="22" x2="11" y1="2" y2="13"/><polygon points="22 2 15 22 11 13 2 9 22 2"/>'),
    smile: svg('<circle cx="12" cy="12" r="10"/><path d="M8 14s1.5 2 4 2 4-2 4-2"/><line x1="9" x2="9.01" y1="9" y2="9"/><line x1="15" x2="15.01" y1="9" y2="9"/>'),
    screen: svg('<rect x="2" y="3" width="20" height="14" rx="2"/><line x1="8" x2="16" y1="21" y2="21"/><line x1="12" x2="12" y1="17" y2="21"/><path d="m10 8 4 2.5-4 2.5z"/>'),
    screenOff: svg('<line x1="2" y1="2" x2="22" y2="22"/><rect x="2" y="3" width="20" height="14" rx="2"/><line x1="8" x2="16" y1="21" y2="21"/><line x1="12" x2="12" y1="17" y2="21"/>'),
    filter: svg('<polygon points="22 3 2 3 10 12.46 10 19 14 21 14 12.46 22 3"/>'),
    settings: svg('<circle cx="12" cy="12" r="3"/><path d="M12.22 2h-.44a2 2 0 0 0-2 2v.18a2 2 0 0 1-1 1.73l-.43.25a2 2 0 0 1-2 0l-.15-.08a2 2 0 0 0-2.73.73l-.22.38a2 2 0 0 0 .73 2.73l.15.1a2 2 0 0 1 1 1.72v.51a2 2 0 0 1-1 1.74l-.15.09a2 2 0 0 0-.73 2.73l.22.38a2 2 0 0 0 2.73.73l.15-.08a2 2 0 0 1 2 0l.43.25a2 2 0 0 1 1 1.73V20a2 2 0 0 0 2 2h.44a2 2 0 0 0 2-2v-.18a2 2 0 0 1 1-1.73l.43-.25a2 2 0 0 1 2 0l.15.08a2 2 0 0 0 2.73-.73l.22-.39a2 2 0 0 0-.73-2.73l-.15-.08a2 2 0 0 1-1-1.74v-.5a2 2 0 0 1 1-1.74l.15-.09a2 2 0 0 0 .73-2.73l-.22-.38a2 2 0 0 0-2.73-.73l-.15.08a2 2 0 0 1-2 0l-.43-.25a2 2 0 0 1-1-1.73V4a2 2 0 0 0-2-2z"/>'),
    refresh: svg('<path d="M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/>'),
    download: svg('<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>'),
    plus: svg('<path d="M5 12h14"/><path d="M12 5v14"/>'),
    grid: svg('<rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/>'),
    clock: svg('<circle cx="12" cy="12" r="9"/><polyline points="12 7 12 12 15 14"/>'),
    sun: svg('<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41"/>'),
    moon: svg('<path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z"/>'),
    waves: svg('<path d="M4 10v4"/><path d="M8 6v12"/><path d="M12 3v18"/><path d="M16 7v10"/><path d="M20 10v4"/>'),
    menu: svg('<line x1="4" x2="20" y1="6" y2="6"/><line x1="4" x2="20" y1="12" y2="12"/><line x1="4" x2="20" y1="18" y2="18"/>'),
    power: svg('<path d="M12 2v10"/><path d="M18.4 6.6a9 9 0 1 1-12.77.04"/>')
  };
  function icon(name){
    return '<span class="ico">' + (ICONS[name] || '') + '</span>';
  }
  function injectAssets(root){
    (root || document).querySelectorAll('[data-icon]').forEach(function(el){
      el.innerHTML = ICONS[el.getAttribute('data-icon')] || '';
    });
  }

  /* ---------- i18n ---------- */
  var I18N = {
    en: {
      login_sub: 'Sign in to manage your voice system',
      ph_password: 'Dashboard password',
      btn_login: 'Login',
      title_show_password: 'Show password',
      title_hide_password: 'Hide password',
      lang_english: 'English',
      err_wrong_password: 'Incorrect password.',
      err_enter_password: 'Please enter a password.',
      err_connect: 'Cannot connect to the server.',
      err_session_expired: 'Session expired, please log in again.',
      stats_mode: 'Mode', stats_uptime: 'Uptime', stats_tokens: 'Tokens',
      title_logout: 'Logout', btn_logout: 'Logout',
      stat_total: 'Total Bots', stat_online: 'Online', stat_in_voice: 'In Voice', stat_errors: 'Errors',
      bots_title: 'Bots', tool_session: 'Session', tool_rename: 'Rename', tool_chat: 'Chat', tool_sound: 'Playback', tool_music: 'Music', tool_soundboard: 'Soundboard', tool_ai: 'Voice AI', rename_title: 'Rename bots', no_bots: 'No bots yet',
      tab_messages: 'Messages', inbox_bots: 'Bots', inbox_conversations: 'Conversations', ph_inbox_search: 'Search conversations',
      inbox_pick_bot: 'Pick a bot.', inbox_no_chat: 'No conversation selected', inbox_no_convos: 'No conversations yet.',
      inbox_no_bots: 'No ready bots.', inbox_load_older: 'Load older messages', inbox_empty_chat: 'No messages yet.',
      ph_inbox_input: 'Write a message… (Enter to send, Shift+Enter for a new line)', inbox_group: 'Group', inbox_you: 'You',
      inbox_new_dm: 'New DM for {bot} from {who}', inbox_attachment: 'attachment', inbox_sticker: 'sticker', inbox_embed: 'embed',
      tab_control: 'Dashboard', tab_tools: 'Tools', tab_more: 'More', tab_tokens: 'Tokens', tab_log: 'Log', tab_settings: 'Settings', tab_hotkeys: 'Hotkeys',
      hotkeys_title: 'Hotkeys', hotkeys_subtitle: 'Work while this dashboard tab is focused. Saved in this browser.',
      hotkeys_hint: 'Click Change, then press the new key (with Ctrl / Alt / Shift / Cmd if you like). Esc cancels, Backspace removes the hotkey. Keys without Ctrl, Alt or Cmd are ignored while you type in a text box.',
      btn_hotkeys_reset: 'Reset to defaults', btn_hotkey_change: 'Change', btn_hotkey_cancel: 'Cancel', hotkey_none: 'Not set', hotkey_press: 'Press a key…',
      hk_ptt: 'Push to talk', hk_ptt_desc: 'Hold to talk; release to send it to the bots (same as the Talk button).',
      hk_stop: 'Stop audio', hk_stop_desc: 'Stop whatever the bots are playing.',
      hk_listen: 'Listen in on / off', hk_listen_desc: 'Start or stop hearing the voice channel in this browser.',
      msg_hotkey_moved: 'That key was used by “{name}” — moved it here.', msg_hotkeys_reset: 'Hotkeys reset to defaults.',
      msg_listen_starting: 'Listen in: starting…',
      controls_title: 'Controls',
      lbl_mode: 'Mode', opt_normal: 'Normal', opt_auto_room: 'Auto-Room', opt_relay: 'Relay (one at a time)', lbl_relay_kicked: 'Kicked', btn_relay_reset: 'Reset', title_relay_reset: 'Let kicked tokens join again',
      lbl_channel_ids: 'Channel IDs', ph_channel_ids: 'e.g. 123456789 987654321',
      lbl_delay: 'Delay (seconds)', lbl_leader: 'Leaders',
      btn_start: 'START', btn_stop: 'STOP',
      btn_mute_all: 'Mute All', btn_unmute_all: 'Unmute All', btn_deaf_all: 'Deaf All',
      btn_undeaf_all: 'Undeaf All', btn_cam_on: 'Cam On', btn_cam_off: 'Cam Off',
      btn_stream_on: 'Stream On', btn_stream_off: 'Stream Off',
      lbl_stream: 'Stream', title_toggle_stream: 'Toggle stream',
      lbl_rename: 'New nickname', ph_rename: 'Enter nickname (reset = default)', btn_rename_all: 'Rename All',
      lbl_rename_guild: 'Server ID (optional)', ph_rename_guild: 'Needed if bot is not in voice',
      btn_rename_selected: 'Rename Selected', lbl_rename_pick: 'Choose bots to rename',
      btn_select_all: 'Select all', btn_select_none: 'Clear',
      err_select_bots: 'Select at least one bot.', confirm_rename_selected_msg: 'Rename the selected bots?',
      btn_move: 'Move', btn_chat: 'Chat',
      move_title: 'Move to voice channel', move_loading: 'Loading channels...', move_empty: 'No voice channels available.',
      chat_title: 'Send message', lbl_channel_id: 'Channel ID', ph_text_channel: 'Text channel ID',
      lbl_message: 'Message', ph_message: 'Message content...', btn_send: 'Send',
      chat_all_title: 'Chat All', btn_send_all: 'Send to All',
      listen_title: 'Listen in', listen_hint: 'Hear the voice channel through a bot, live in this browser (about 0.2 s delay). The bot is undeafened while listening.',
      lbl_listen_bot: 'Listen through', btn_listen_start: 'Listen', btn_listen_stop: 'Stop listening', lbl_listen_volume: 'Volume',
      listen_connecting: 'Connecting…', listen_live: 'Live', listen_waiting: 'Listening — nobody has spoken yet.', listen_no_bots: 'No bots in voice',
      listen_mute: 'Mute', listen_unmute: 'Unmute', listen_bot_tag: 'bot', listen_ended: 'Listening stopped.',
      video_title: 'Live video', btn_watch_camera: 'Camera', btn_watch_stream: 'Stream', btn_fullscreen: 'Fullscreen', btn_close_video: 'Close',
      watch_connecting: 'Connecting…', watch_live: 'Live', watch_waiting: 'Connected — waiting for the picture…',
      watch_no_picture: 'No picture yet. The video may take a few seconds to start.', watch_ended: 'The video was turned off.',
      watch_camera_of: 'Camera — ', watch_stream_of: 'Stream — ',
      dm_title: 'Direct message', dm_hint: 'Sends a private message from one bot. The bot must share a server with the person (or they must allow DMs from anyone).',
      lbl_dm_bot: 'Send from', lbl_dm_user: 'User ID', ph_dm_user: 'Discord user ID, e.g. 123456789012345678', btn_dm_send: 'Send DM',
      dm_no_bots: 'No ready bots', err_dm_user: 'User ID must be 17–20 digits.', msg_dm_sent: 'DM sent.',
      sb_title: 'Soundboard', sb_hint: 'Discord plays the sound for everyone in the channel. Click a sound to play it, 👂 to preview it here.',
      btn_sb_load: 'Refresh', lbl_sb_search: 'Search', ph_sb_search: 'Filter sounds by name',
      sb_empty: 'Sounds load automatically when a bot is in voice.',
      lbl_sb_count: 'Repeat (times)', lbl_sb_interval: 'Every (s)', btn_sb_stop: 'Stop',
      sb_progress: '{name}: {done}/{total}', sb_progress_done: '{name}: done {done}/{total}', msg_sb_started: 'Playing {total} times on {n} bots.', sb_server: 'Server sounds — {name}', sb_default: 'Discord default sounds',
      sb_no_server: 'This server has no custom sounds.', sb_no_match: 'No sounds match.', msg_sb_played: 'Played on {n}/{total} bots.',
      vai_title: 'Voice AI', vai_hint: 'The bot listens in voice, sends what people say to Gemini with your instructions, and speaks the answer.',
      lbl_vai_bot: 'Listening bot', btn_vai_start: 'Start listening', btn_vai_stop: 'Stop listening',
      lbl_vai_key: 'Gemini API key', ph_vai_key: 'Free key from aistudio.google.com', ph_vai_key_set: 'Saved ({key}) — type to replace',
      lbl_vai_model: 'Model', lbl_vai_instructions: 'Instructions (how the AI should behave)',
      ph_vai_instructions: 'e.g. You are Max, a sarcastic gamer. Only answer when someone says your name.',
      lbl_vai_users: 'Only answer these user IDs (comma separated, empty = everyone)', lbl_vai_silence: 'Pause (s)',
      lbl_vai_auto_reply: 'Answer with AI', hint_vai_auto_reply: 'Off = only listen (test mode)',
      lbl_vai_save_clips: 'Save recordings', hint_vai_save_clips: 'WAV files in voice_clips/ (last 50)',
      btn_vai_save: 'Save settings', btn_vai_clear: 'Clear conversation', vai_no_bots: 'No bots in voice',
      vai_empty: 'Nothing heard yet.', msg_vai_saved: 'Voice AI settings saved.', msg_vai_on: 'Listening started.', msg_vai_off: 'Listening stopped.',
      vai_listening_badge: 'Listening',
      lbl_vai_stt: 'Speech-to-text', opt_vai_stt_local: 'On this computer (free, unlimited)', opt_vai_stt_groq: 'Groq (100/day free)',
      lbl_vai_stt_model: 'Local model', opt_vai_stt_small: 'small — fast', opt_vai_stt_large: 'large-v3-turbo — more accurate, slower (GPU recommended)',
      lbl_vai_provider: 'AI provider', opt_vai_groq: 'Groq (fast)', opt_vai_gemini: 'Gemini (audio directly)',
      lbl_vai_wake: 'Wake words (empty = answer everything)', ph_vai_wake: 'e.g. даш (matches Даша, Дашуля, Дашенька)', lbl_vai_followup: 'Follow-up (s)',
      lbl_vai_groq_key: 'Groq API key', ph_vai_groq_key: 'Free key from console.groq.com',
      lbl_vai_tts_engine: 'Voice engine', opt_vai_piper: 'Piper (offline, fastest)', opt_vai_edge: 'Edge neural (online)', opt_vai_system: 'System voice',
      ph_vai_voice: 'empty = default (Piper: ru_RU-denis-medium, Edge: ru-RU-DmitryNeural)',
      audio_title: 'Voice Playback', lbl_audio_target: 'Play from', opt_audio_all: 'All bots in voice',
      lbl_volume: 'Volume (%)', lbl_tts_text: 'Text to speak', ph_tts_text: 'Type what the bot should say...',
      lbl_tts_voice: 'Voice (optional)', ph_tts_voice: 'e.g. Samantha, Linh, Milena',
      lbl_tts_lang: 'Language', opt_lang_auto: 'Auto-detect',
      btn_tts_mic: 'Talk', btn_tts_mic_stop: 'Send', hint_tts_mic: 'Click to talk, click again to send — or hold while talking',
      lbl_tts_mic_auto: 'Play right after talking', hint_tts_mic_auto: 'Off = put the words in the box so you can check them first',
      err_mic_insecure: 'The browser only allows the microphone on https:// or localhost. Open the dashboard through localhost or over https.',
      err_mic_denied: 'Microphone access was blocked. Allow it in the browser and try again.', err_mic_nothing: 'Didn’t catch any words — try again.',
      msg_mic_heard: 'Heard: ',
      btn_speak: 'Speak', lbl_audio_file: 'Audio file (mp3, wav, ogg, m4a...)',
      btn_play_file: 'Play file', btn_play_all: 'Play all ({n})', btn_clear_files: 'Clear list', btn_play_one: 'Play', btn_remove_file: 'Remove',
      msg_playlist_started: 'Playing {total} files in order on {targets} bot(s).', msg_playlist_now: 'Now playing {i}/{n}',
      err_files_skipped: '{n} file(s) skipped: over 25 MB or not audio.', msg_uploading: 'Uploading {i}/{n}…',
      btn_stop_audio: 'Stop audio', btn_audio_bot: 'Audio',
      msg_audio_playing: 'Playing on {n}/{total} bot(s).', msg_audio_stopped: 'Stopped audio on {n} bot(s).',
      err_audio_failed: 'No bot could play the audio. Check the log console.',
      err_enter_tts: 'Enter text to speak.', err_choose_file: 'Choose an audio file.',
      err_file_too_big: 'Audio file must be 25 MB or smaller.', lbl_playing: 'Playing',
      reaction_title: 'Discord Message Reaction',
      lbl_message_link: 'Discord message link', ph_snowflake: 'e.g. 123456789012345678',
      ph_reaction_link: 'https://discord.com/channels/.../.../...',
      btn_send_reaction: 'React with first emoji in message',
      err_reaction_link_invalid: 'Paste a valid Discord message link.',
      err_reaction_no_emoji: 'That message has no emoji to react with.',
      err_reaction_fetch_failed: 'Could not fetch that message. Check the link and bot permissions.',
      msg_reaction_sent: 'Reacted with {emoji} by {n} bot(s).',
      msg_reaction_none: 'No bots reacted. Check the link and bot permissions.',
      log_title: 'Log Console', btn_clear_logs: 'Clear',
      token_title: 'Token Manager', token_count: 'Managing {n} tokens',
      btn_save_tokens: 'Save Tokens', ph_tokens: 'One token per line...',
      lbl_mic: 'Mic', lbl_deaf: 'Deaf', lbl_cam: 'Cam',
      title_toggle_mute: 'Toggle microphone', title_toggle_deaf: 'Toggle deafen', title_toggle_cam: 'Toggle camera',
      status_voice: 'VOICE', status_ready: 'READY', status_error: 'ERROR', status_connecting: 'CONNECTING', status_standby: 'STANDBY', status_out: 'OUT',
      mode_idle: 'Idle', mode_normal: 'Normal', mode_auto_room: 'Auto-Room', mode_relay: 'Relay',
      msg_enter_channel: 'Enter at least one channel ID.',
      err_enter_nickname: 'Enter a new nickname.',
      err_request_failed: 'Request failed. Please try again.',
      err_server_error: 'Internal Server Error. Please try again.',
      msg_started_normal: 'Started normal mode with {n} channel(s).',
      msg_started_auto: 'Started auto-room mode at lobby {id} with {n} leader(s).',
      msg_started_relay: 'Started relay mode: one bot at a time in {n} channel(s); the next joins when one is kicked.',
      msg_stopped: 'All bots stopped.',
      msg_sent_command: '{action}: {n} bot(s).',
      msg_renamed: 'Renamed {n} bot(s).',
      msg_no_bots: 'No bots affected.',
      msg_moved: 'Moved {n} bot(s).',
      msg_chat_sent: 'Message sent.',
      msg_chat_all_sent: 'Sent by {n} bot(s).',
      err_enter_message: 'Enter a message.',
      err_enter_channel_id: 'Enter a text channel ID.',
      msg_not_logged_in: 'Not logged in',
      msg_tokens_saved: 'Saved {n} tokens.', msg_logs_cleared: 'Logs cleared.',
      msg_saved: 'Saved successfully.',
      confirm_title: 'Confirm action',
      music_title: 'Music', music_hint: 'Search by song name, or paste a YouTube, SoundCloud or Spotify track link.',
      lbl_music_query: 'Song or link', ph_music_query: 'e.g. Daft Punk Get Lucky, or a link',
      btn_music_search: 'Search', btn_music_play: 'Play', music_now: 'Now playing', music_up_next: 'Up next', music_results: 'Results',
      music_downloading: 'Loading…', btn_music_play_now: 'Play now', btn_music_queue: 'Add to queue', btn_music_skip: 'Skip', btn_music_remove: 'Remove',
      err_music_query: 'Enter a song name or a link.', msg_music_playing: 'Playing: {title}', msg_music_queued: 'Added to queue (#{n}): {title}',
      msg_music_skipped: 'Skipped.', music_from: 'from {source}', err_music_failed: 'Couldn’t play “{title}”: {message}',
      confirm_relay_reset_msg: 'Forget the kicked tokens? Relay will send them in again, starting from the top of the list.',
      msg_relay_reset: 'Cleared {n} kicked token(s).',
      confirm_stop_msg: 'Stop all bots and disconnect them from voice channels?',
      confirm_save_tokens_msg: 'Save tokens to the file? The old content will be backed up to tokens.txt.bak.',
      confirm_rename_all_msg: 'Rename all online bots?',
      btn_confirm: 'Confirm', btn_cancel: 'Cancel',
      title_clear_logs: 'Clear logs',
      settings_title: 'Settings',
      settings_subtitle: 'Tokens and startup',
      settings_group_notify: 'Automation',
      settings_auto_filter: 'Auto-filter bad tokens on START',
      settings_auto_filter_hint: 'Remove invalid or expired tokens before starting the bots.',
      btn_save_settings: 'Save Settings',
      msg_settings_saved: 'Settings saved.',
      err_settings_save: 'Could not save settings. Please try again.',
      btn_filter_tokens: 'Filter invalid / expired tokens',
      filter_running: 'Filtering tokens…',
      confirm_filter_msg: 'Check all tokens now? Invalid or expired tokens will be removed from the list and moved to dead_tokens.txt. Locked tokens are kept in the list but excluded from launch. Tokens that could not be checked due to network errors will be kept.',
      msg_filter_done: 'Filter done: {valid} valid, {invalid} invalid removed, {locked} locked kept, {unknown} unknown kept.',
      health_total: 'Total', health_valid: 'Valid', health_invalid: 'Invalid',
      health_unknown: 'Unknown', health_unchecked: 'Unchecked', health_locked: 'Locked',
      health_last_checked: 'Last checked',
      invalid_tokens_title: 'Invalid tokens ({n})',
      nonvalid_tokens_title: 'Non-valid tokens ({n})',
      invalid_tokens_hint: 'Invalid tokens are kept in dead_tokens.txt for review. Locked tokens stay in the token list but are excluded from launch.',
      token_empty: 'No tokens yet.',
      token_edit_hint: 'Full tokens — one per line',
      settings_auto_start: 'Auto-start bots on boot',
      settings_group_rpc: 'Discord profile', settings_rpc: 'Show on my Discord profile',
      settings_rpc_hint: 'Rich Presence: "Playing …" with live bot counts. Works only when the dashboard runs on the same computer as the Discord app.',
      settings_rpc_client: 'Application ID', settings_rpc_client_hint: 'Create an application at',
      settings_rpc_client_hint2: 'and paste its Application ID. Its name is what shows after "Playing".',
      rpc_status_connected: 'Connected — visible on your profile', rpc_status_discord_not_found: 'Discord app not found on this computer',
      rpc_status_no_client_id: 'Enter an Application ID to turn it on', rpc_status_error: 'Error',
      settings_auto_start_hint: 'Start the bots automatically when the server starts, using the saved settings.',
      settings_group_danger: 'Danger zone',
      lbl_current_password: 'Current password',
      lbl_new_password: 'New password',
      ph_current_password: 'Current password',
      ph_new_password: 'New password',
      btn_change_password: 'Change password',
      msg_password_changed: 'Password changed successfully.',
      err_current_password_wrong: 'Current password is incorrect.',
      err_password_change_failed: 'Could not change the password. Please try again.',
      err_enter_current_password: 'Enter the current password.',
      err_enter_new_password: 'Enter a new password.',
      settings_restart_hint: 'Restarting the dashboard briefly disconnects the bots. This page reconnects automatically.',
      btn_restart_dashboard: 'Restart dashboard',
      confirm_restart_msg: 'Restart the dashboard server? Bots will disconnect briefly, and this page will reconnect automatically.',
      msg_server_restarting: 'Server is restarting…',
      msg_restart_started: 'Dashboard restart requested. Reconnecting…',
      err_restart_failed: 'Could not restart the dashboard. Please try again.',
      sys_title: 'System',
      sys_uptime: 'Process uptime',
      sys_load: 'Load / CPU',
      sys_ram: 'RAM used',
      sys_disk_free: 'Disk free',
      sys_python: 'Python version',
      btn_download_logs: 'Download',
      title_download_logs: 'Download logs (.txt)',
      msg_logs_downloaded: 'Log file downloaded.',
      err_logs_empty: 'No logs to download yet.',
      token_quickadd_title: 'Quick-add tokens',
      token_quickadd_hint: 'Paste tokens here (one per line). They are merged into the current list when you add or save.',
      btn_add_quick_tokens: 'Add to list',
      msg_tokens_added: 'Added {n} token(s) to the list.',
      err_quickadd_empty: 'Paste at least one token into the quick-add box.'
    }
  };
  var lang = 'en';
  function t(key){
    var table = I18N[lang] || I18N.en;
    return table[key] || I18N.en[key] || key;
  }
  function tOr(key, fallback){
    var table = I18N[lang] || I18N.en;
    return table[key] || I18N.en[key] || fallback;
  }

  function $(id){ return document.getElementById(id); }
  function esc(value){
    return String(value === null || value === undefined ? '' : value).replace(/[&<>"']/g, function(ch){
      return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch];
    });
  }

  /* ---------- Elements ---------- */
  var loginScreen = $('login-screen'), dashboard = $('dashboard');
  var passwordInput = $('password-input'), loginBtn = $('login-btn'), loginError = $('login-error');
  var passwordToggle = $('password-toggle');
  var statTotal = $('stat-total'), statOnline = $('stat-online'), statVoice = $('stat-voice');
  var statErrors = $('stat-errors'), statErrorsCard = $('stat-errors-card');
  var statMode = $('stat-mode'), statUptime = $('stat-uptime'), statTokens = $('stat-tokens');
  var logoutBtn = $('logout-btn');
  var modeSelect = $('mode-select'), channelIdsInput = $('channel-ids'), delayInput = $('delay-input');
  var leaderWrap = $('leader-wrap'), leaderCountInput = $('leader-count');
  var relayWrap = $('relay-wrap'), relayResetBtn = $('relay-reset-btn'), relayKickedCount = $('relay-kicked-count');
  var startBtn = $('start-btn'), stopBtn = $('stop-btn');
  var renameInput = $('rename-input'), renameAllBtn = $('rename-all-btn');
  var renameSelectedBtn = $('rename-selected-btn'), renamePick = $('rename-pick');
  var renameSelectedCount = $('rename-selected-count');
  var renameSelection = {};
  var renameGuild = $('rename-guild');
  var RENAME_GUILD_KEY = 'mgl_rename_guild';
  try { renameGuild.value = localStorage.getItem(RENAME_GUILD_KEY) || ''; } catch (e) {}
  function renamePayload(name, extra){
    var guild = renameGuild.value.trim();
    try { localStorage.setItem(RENAME_GUILD_KEY, guild); } catch (e) {}
    var payload = {name: name};
    if (guild) { payload.guild_id = guild; }
    for (var k in extra) { payload[k] = extra[k]; }
    return payload;
  }
  var renamePickIds = [];
  var botsGrid = $('bots-grid'), botsCount = $('bots-count'), botEmpty = $('bot-empty');
  var logConsole = $('log-console'), clearLogsBtn = $('clear-logs');
  var tokenHead = $('token-head'), tokenBody = $('token-body'), tokenTextarea = $('token-textarea');
  var saveTokensBtn = $('save-tokens'), tokenCount = $('token-count');
  var tokensHealthBar = $('tokens-health-bar'), tokensHealthShort = $('tokens-health-short');
  var tokenRowsEl = $('token-rows');
  var deadGroup = $('dead-group'), deadHead = $('dead-head'), deadBody = $('dead-body');
  var deadTitle = $('dead-title'), deadRowsEl = $('dead-rows');
  var filterTokensBtn = $('filter-tokens'), filterSpinner = $('filter-spinner'), filterLabel = $('filter-label');
  var autoFilterToggle = $('settings-auto-filter');
  var saveSettingsBtn = $('save-settings'), settingsSpinner = $('settings-spinner');
  var rpcToggle = $('settings-rpc'), rpcClientInput = $('settings-rpc-client');
  var rpcStatusBox = $('settings-rpc-status'), rpcStatusText = $('settings-rpc-status-text');
  var autoStartToggle = $('settings-auto-start');
  var currentPwInput = $('settings-current-password'), newPwInput = $('settings-new-password');
  var changePwBtn = $('change-password'), pwSpinner = $('password-spinner');
  var restartDashboardBtn = $('restart-dashboard'), restartBanner = $('restart-banner');
  var downloadLogsBtn = $('download-logs');
  var quickAddTextarea = $('token-quickadd'), addQuickBtn = $('add-quick-tokens');
  var sysUptimeVal = $('sys-uptime-val'), sysLoadVal = $('sys-load-val'), sysRamVal = $('sys-ram-val');
  var sysDiskVal = $('sys-disk-val'), sysPythonVal = $('sys-python-val');
  var toastContainer = $('toast-container');
  var confirmModal = $('confirm-modal'), confirmTitle = $('confirm-title'), confirmMessage = $('confirm-message');
  var confirmOk = $('confirm-ok'), confirmCancel = $('confirm-cancel');
  var moveModal = $('move-modal'), moveChannels = $('move-channels'), moveCancel = $('move-cancel');
  var chatModal = $('chat-modal'), chatChannel = $('chat-channel'), chatMessage = $('chat-message');
  var chatCancel = $('chat-cancel'), chatSend = $('chat-send');
  var chatAllChannel = $('chatall-channel'), chatAllMessage = $('chatall-message');
  var chatAllDelay = $('chatall-delay'), chatAllSend = $('chatall-send');
  var reactionLink = $('reaction-link');
  var reactionSend = $('reaction-send'), reactionSpinner = $('reaction-spinner');
  var audioTarget = $('audio-target'), audioVolume = $('audio-volume');
  var ttsLang = $('tts-lang');
  var ttsText = $('tts-text'), ttsVoice = $('tts-voice'), ttsSpeak = $('tts-speak'), ttsSpinner = $('tts-spinner');
  var audioFile = $('audio-file'), audioPlay = $('audio-play'), audioSpinner = $('audio-spinner');
  var audioStop = $('audio-stop');

  var TOKEN_KEY = 'mgl_dashboard_token';
  var CHAT_CHANNEL_KEY = 'mgl_chat_channel';
  var token = localStorage.getItem(TOKEN_KEY) || '';
  var ws = null, wsRetryTimer = null, authFailed = false;
  var baseUptime = 0, baseUptimeStamp = Date.now();
  var lastSummary = null, lastTokenCount = 0, loginErrorKey = '';
  var moveBotId = '', chatBotId = '';
  var lastHealth = null;
  var lastTokenItems = [];
  var tokenStatusByMasked = {};
  var DEAD_TOKENS_KEY = 'mgl_dead_tokens';
  var LOCKED_TOKENS_KEY = 'mgl_locked_tokens';
  var deadTokens = loadDeadTokens();
  var lockedTokens = loadLockedTokens();
  var lastSystemStatus = null;
  var restarting = false, restartBannerTimer = null;

  /* ---------- Toast ---------- */
  function toast(message, type){
    var el = document.createElement('div');
    el.className = 'toast ' + (type || 'info');
    el.setAttribute('role', 'status');
    el.innerHTML = icon(type === 'success' ? 'check' : (type === 'error' ? 'alert' : 'info'))
      + '<span>' + esc(message) + '</span>';
    el.addEventListener('click', function(){ el.remove(); });
    toastContainer.appendChild(el);
    setTimeout(function(){ el.remove(); }, 4000);
  }

  /* ---------- Confirm dialog ---------- */
  var confirmResolve = null, lastFocused = null;
  function askConfirm(messageKey){
    return new Promise(function(resolve){
      confirmResolve = resolve;
      lastFocused = document.activeElement;
      confirmTitle.textContent = t('confirm_title');
      confirmMessage.textContent = t(messageKey);
      confirmOk.textContent = t('btn_confirm');
      confirmCancel.textContent = t('btn_cancel');
      confirmModal.classList.remove('hidden');
      confirmOk.focus();
    });
  }
  function closeConfirm(result){
    if (confirmModal.classList.contains('hidden')) { return; }
    confirmModal.classList.add('hidden');
    if (lastFocused && lastFocused.focus) { lastFocused.focus(); }
    if (confirmResolve) { confirmResolve(result); confirmResolve = null; }
  }
  confirmOk.addEventListener('click', function(){ closeConfirm(true); });
  confirmCancel.addEventListener('click', function(){ closeConfirm(false); });
  confirmModal.addEventListener('click', function(event){
    if (event.target === confirmModal) { closeConfirm(false); }
  });
  document.addEventListener('keydown', function(event){
    if (event.key !== 'Escape') { return; }
    closeConfirm(false);
    closeModal(moveModal);
    closeModal(chatModal);
    if (watch && watch.ws) { watchStop(); }
  });

  /* ---------- i18n apply ---------- */
  function setLoginError(key){
    loginErrorKey = key || '';
    loginError.textContent = loginErrorKey ? t(loginErrorKey) : '';
  }
  function setTokenCount(count){
    lastTokenCount = count || 0;
    tokenCount.textContent = t('token_count').replace('{n}', lastTokenCount);
  }
  function applyLanguage(){
    document.documentElement.lang = lang;
    document.querySelectorAll('[data-i18n]').forEach(function(el){
      el.textContent = t(el.getAttribute('data-i18n'));
    });
    document.querySelectorAll('[data-i18n-ph]').forEach(function(el){
      el.setAttribute('placeholder', t(el.getAttribute('data-i18n-ph')));
    });
    document.querySelectorAll('[data-i18n-title]').forEach(function(el){
      el.setAttribute('title', t(el.getAttribute('data-i18n-title')));
    });
    updatePasswordToggle();
    if (loginErrorKey) { loginError.textContent = t(loginErrorKey); }
    setTokenCount(lastTokenCount);
    if (lastSummary) { renderSummary(lastSummary); }
    if (lastHealth) { renderTokensHealth(lastHealth); }
    renderTokenRows();
    renderNonValidGroup();
    if (hotkeysReady) { renderHotkeys(); }
    if (typeof audioItems !== 'undefined' && audioItems) { renderAudioFiles(); }
  }
  /* ---------- Password toggle ---------- */
  function updatePasswordToggle(){
    var visible = passwordInput.type === 'text';
    passwordToggle.setAttribute('title', t(visible ? 'title_hide_password' : 'title_show_password'));
    passwordToggle.setAttribute('aria-label', t(visible ? 'title_hide_password' : 'title_show_password'));
    passwordToggle.querySelector('.ico').innerHTML = visible ? ICONS.eyeOff : ICONS.eye;
  }
  passwordToggle.addEventListener('click', function(){
    passwordInput.type = passwordInput.type === 'password' ? 'text' : 'password';
    updatePasswordToggle();
    passwordInput.focus();
  });

  /* ---------- API ---------- */
  function api(path, method, body){
    var headers = {};
    if (body !== null && body !== undefined) { headers['Content-Type'] = 'application/json'; }
    if (token) { headers['Authorization'] = 'Bearer ' + token; }
    return fetch(path, {
      method: method || 'POST',
      headers: headers,
      body: (body !== null && body !== undefined) ? JSON.stringify(body) : undefined
    }).then(function(res){
      if (res.status === 401) { doLogout(); return null; }
      return res.json().catch(function(){ return null; });
    }).catch(function(){ return null; });
  }
  function apiWithStatus(path, method, body){
    var headers = {};
    if (body !== null && body !== undefined) { headers['Content-Type'] = 'application/json'; }
    if (token) { headers['Authorization'] = 'Bearer ' + token; }
    return fetch(path, {
      method: method || 'POST',
      headers: headers,
      body: (body !== null && body !== undefined) ? JSON.stringify(body) : undefined
    }).then(function(res){
      if (res.status === 401) { doLogout(); return {status: 401, data: null}; }
      return res.json().then(function(data){
        return {status: res.status, data: data};
      }).catch(function(){
        return {status: res.status, data: null};
      });
    }).catch(function(){
      return {status: 0, data: null};
    });
  }

  /* ---------- Login / logout ---------- */
  function doLogin(){
    setLoginError('');
    var password = passwordInput.value;
    if (!password) { setLoginError('err_enter_password'); return; }
    loginBtn.disabled = true;
    fetch('/api/login', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({password: password})
    }).then(function(res){
      if (!res.ok) { setLoginError('err_wrong_password'); return null; }
      return res.json();
    }).then(function(data){
      if (!data) { return; }
      token = data.token;
      localStorage.setItem(TOKEN_KEY, token);
      authFailed = false;
      showDashboard();
      connectWS();
      refreshStatus();
    }).catch(function(){
      setLoginError('err_connect');
    }).then(function(){
      loginBtn.disabled = false;
    });
  }
  function doLogout(){
    token = '';
    localStorage.removeItem(TOKEN_KEY);
    authFailed = true;
    hideRestartBanner();
    if (ws) { try { ws.close(); } catch (err) {} ws = null; }
    if (wsRetryTimer) { clearTimeout(wsRetryTimer); wsRetryTimer = null; }
    passwordInput.value = '';
    setLoginError('');
    showLogin();
  }
  loginBtn.addEventListener('click', doLogin);
  passwordInput.addEventListener('keydown', function(event){
    if (event.key === 'Enter') { doLogin(); }
  });
  logoutBtn.addEventListener('click', doLogout);

  function showLogin(){
    loginScreen.classList.remove('hidden');
    dashboard.classList.add('hidden');
  }
  function showDashboard(){
    loginScreen.classList.add('hidden');
    dashboard.classList.remove('hidden');
    loadSettings();
    if (typeof tabPanels !== 'undefined' && tabPanels.tokens && !tabPanels.tokens.hidden) { loadTokens(); }
  }
  function isTokenExpired(jwt){
    try {
      var payload = JSON.parse(atob(jwt.split('.')[1].replace(/-/g, '+').replace(/_/g, '/')));
      return payload.exp ? payload.exp * 1000 <= Date.now() : false;
    } catch (err) {
      return true;
    }
  }

  /* ---------- WebSocket ---------- */
  function connectWS(){
    if (!token) { return; }
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) { return; }
    authFailed = false;
    var proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
    ws = new WebSocket(proto + location.host + '/ws');
    ws.onopen = function(){
      try { ws.send(JSON.stringify({type: 'auth', token: token})); } catch (err) {}
      if (restarting) { hideRestartBanner(); }
    };
    ws.onmessage = function(event){
      var msg;
      try { msg = JSON.parse(event.data); } catch (err) { return; }
      handleMessage(msg);
    };
    ws.onclose = function(){
      ws = null;
      if (!token || authFailed) { return; }
      if (wsRetryTimer) { clearTimeout(wsRetryTimer); }
      wsRetryTimer = setTimeout(connectWS, 3000);
    };
  }
  function handleMessage(msg){
    if (msg.type === 'state_update') {
      renderSummary(msg.data || {});
      if (restarting) { hideRestartBanner(); }
    }
    else if (msg.type === 'logs_history') { renderLogs(msg.data || []); }
    else if (msg.type === 'log') { appendLog(msg.data || {}); }
    else if (msg.type === 'dm_message') { inboxOnEvent(msg.data || {}); }
    else if (msg.type === 'error' && msg.message === 'Unauthorized') {
      authFailed = true;
      token = '';
      localStorage.removeItem(TOKEN_KEY);
      setLoginError('err_session_expired');
      showLogin();
    }
  }

  /* ---------- Render ---------- */
  function fmtUptime(seconds){
    seconds = Math.max(0, Math.floor(seconds));
    var h = String(Math.floor(seconds / 3600)).padStart(2, '0');
    var m = String(Math.floor((seconds % 3600) / 60)).padStart(2, '0');
    var s = String(seconds % 60).padStart(2, '0');
    return h + ':' + m + ':' + s;
  }
  function normalizeTokenStatus(value){
    var s = String(value === null || value === undefined ? '' : value).toLowerCase();
    if (s === 'valid' || s === 'ok' || s === 'alive' || s === 'healthy') { return 'valid'; }
    if (s === 'invalid' || s === 'dead' || s === 'expired' || s === 'error_invalid') { return 'invalid'; }
    if (s === 'locked' || s === 'lock' || s === 'forbidden' || s === '403') { return 'locked'; }
    if (s === 'unknown' || s === 'unchecked' || s === 'unverified' || s === '') {
      return s === 'unknown' ? 'unknown' : 'unchecked';
    }
    if (s.indexOf('invalid') !== -1 || s.indexOf('dead') !== -1 || s.indexOf('expired') !== -1) { return 'invalid'; }
    if (s.indexOf('lock') !== -1) { return 'locked'; }
    if (s.indexOf('valid') !== -1) { return 'valid'; }
    return 'unknown';
  }
  function isDeadBot(bot){
    var s = String(bot.token_status || bot.tokenStatus || bot.health_status || bot.health || '').toLowerCase();
    if (s === 'invalid' || s === 'dead' || s === 'expired' || s === 'locked') { return true; }
    if (bot.token_valid === false || bot.valid === false) { return true; }
    return false;
  }
  /* Sparklines: last samples of each stat card (one per state update, max one per 2 s). */
  var SPARK_LEN = 40, sparkData = {}, sparkLast = {};
  function pushSpark(name, value){
    var now = Date.now(), list = sparkData[name] || (sparkData[name] = []);
    if (list.length && now - (sparkLast[name] || 0) < 2000) { list[list.length - 1] = value; }
    else { list.push(value); sparkLast[name] = now; }
    if (list.length > SPARK_LEN) { list.shift(); }
    drawSpark(name);
  }
  function drawSpark(name){
    var el = document.querySelector('[data-spark="' + name + '"]');
    var list = sparkData[name] || [];
    if (!el || !list.length) { return; }
    var pts = list.length === 1 ? [list[0], list[0]] : list;
    var max = Math.max.apply(null, pts), min = Math.min.apply(null, pts);
    var span = max - min || 1, W = 120, H = 40, step = W / (pts.length - 1);
    var coords = pts.map(function(v, i){
      var y = max === min ? H * 0.7 : H - 4 - ((v - min) / span) * (H - 10);
      return [i * step, y];
    });
    var line = coords.map(function(c, i){ return (i ? 'L' : 'M') + c[0].toFixed(1) + ' ' + c[1].toFixed(1); }).join(' ');
    var id = 'sg-' + name;
    el.innerHTML = '<defs><linearGradient id="' + id + '" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="currentColor" stop-opacity=".35"/><stop offset="1" stop-color="currentColor" stop-opacity="0"/></linearGradient></defs>'
      + '<path d="' + line + ' L' + W + ' ' + H + ' L0 ' + H + 'Z" fill="url(#' + id + ')"/>'
      + '<path d="' + line + '" fill="none" stroke="currentColor" stroke-width="2" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"/>';
  }
  function renderSummary(summary){
    lastSummary = summary;
    var allBots = summary.bots || [];
    var bots = allBots.filter(function(bot){ return !isDeadBot(bot); });
    var errors = bots.filter(function(bot){ return !!bot.error; }).length;
    if (summary.tokens_health) { renderTokensHealth(summary.tokens_health); }

    statTotal.textContent = summary.total_bots || 0;
    statTokens.textContent = summary.total_tokens || 0;
    statOnline.textContent = summary.ready_bots || 0;
    statVoice.textContent = summary.bots_in_voice || 0;
    statErrors.textContent = errors;
    statErrorsCard.classList.toggle('has-errors', errors > 0);
    pushSpark('total', summary.total_bots || 0);
    pushSpark('online', summary.ready_bots || 0);
    pushSpark('voice', summary.bots_in_voice || 0);
    pushSpark('errors', errors);

    relayKickedCount.textContent = summary.relay_kicked || 0;
    var mode = summary.active_mode || 'idle';
    statMode.textContent = tOr('mode_' + mode, mode);
    baseUptime = summary.uptime_seconds || 0;
    baseUptimeStamp = Date.now();

    renderBots(bots);
    renderAudioTargets(bots);
    renderSoundboardTargets(bots);
    renderListenBots(bots);
    renderPlaylistStatus(summary.playlist);
    renderMusic(summary.music);
    renderInboxBots(bots);
    renderDmBots(bots);
    renderVoiceAiBots(bots);
    if (!vaiLoaded) { loadVoiceAi(true); }
    renderRenamePick(bots);
  }
  function updateRenameCount(){
    var n = renamePickIds.filter(function(id){ return renameSelection[id]; }).length;
    renameSelectedCount.textContent = n;
    renameSelectedBtn.disabled = n === 0;
  }
  function renderRenamePick(bots){
    var ids = [];
    var html = bots.filter(function(bot){ return bot.id && bot.ready; }).map(function(bot){
      var id = String(bot.id);
      ids.push(id);
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var on = !!renameSelection[id];
      return '<label class="pick-chip' + (on ? ' on' : '') + '" title="' + esc(name) + '">'
        + '<input type="checkbox" data-pick-id="' + esc(id) + '"' + (on ? ' checked' : '') + '>'
        + '<span>' + esc(name) + '</span></label>';
    }).join('');
    renamePickIds = ids;
    if (renamePick.getAttribute('data-html') !== html) {
      renamePick.innerHTML = html;
      renamePick.setAttribute('data-html', html);
    }
    updateRenameCount();
  }
  function setRenamePick(on){
    renamePickIds.forEach(function(id){ renameSelection[id] = on; });
    if (lastSummary) { renderRenamePick((lastSummary.bots || []).filter(function(bot){ return !isDeadBot(bot); })); }
  }
  renamePick.addEventListener('change', function(event){
    var box = event.target.closest('[data-pick-id]');
    if (!box) { return; }
    renameSelection[box.getAttribute('data-pick-id')] = box.checked;
    box.parentNode.classList.toggle('on', box.checked);
    renamePick.removeAttribute('data-html');
    updateRenameCount();
  });
  $('rename-pick-all').addEventListener('click', function(){ setRenamePick(true); });
  $('rename-pick-none').addEventListener('click', function(){ setRenamePick(false); });
  renameSelectedBtn.addEventListener('click', function(){
    var name = renameInput.value.trim();
    if (!name) { toast(t('err_enter_nickname'), 'error'); return; }
    var ids = renamePickIds.filter(function(id){ return renameSelection[id]; });
    if (!ids.length) { toast(t('err_select_bots'), 'error'); return; }
    askConfirm('confirm_rename_selected_msg').then(function(ok){
      if (!ok) { return; }
      api('/api/rename', 'POST', renamePayload(name, {bot_ids: ids})).then(function(data){
        if (!data) { toast(t('err_request_failed'), 'error'); return; }
        toast(t('msg_renamed').replace('{n}', data.affected), 'success');
      });
    });
  });
  function statusOf(bot){
    if (bot.relay_role === 'out') { return {label: t('status_out'), cls: 'badge-error'}; }
    if (bot.error) { return {label: t('status_error'), cls: 'badge-error'}; }
    if (bot.relay_role === 'standby' && bot.ready && !bot.is_in_voice) { return {label: t('status_standby'), cls: 'badge-ready'}; }
    if (bot.is_in_voice) { return {label: t('status_voice'), cls: 'badge-voice'}; }
    if (bot.ready) { return {label: t('status_ready'), cls: 'badge-ready'}; }
    return {label: t('status_connecting'), cls: 'badge-connecting'};
  }
  function toggleButton(bot, field, active, iconName, labelKey){
    return '<button class="toggle-btn' + (active ? ' on' : '') + '" type="button"'
      + ' data-bot-id="' + esc(bot.id || bot.token_masked) + '"'
      + ' data-field="' + field + '"'
      + ' data-value="' + (active ? 'false' : 'true') + '"'
      + ' title="' + esc(t('title_toggle_' + field)) + '"'
      + ' aria-pressed="' + (active ? 'true' : 'false') + '">'
      + icon(iconName) + '<span>' + esc(t(labelKey)) + '</span></button>';
  }
  function actionButton(bot, action, iconName, labelKey){
    return '<button class="toggle-btn" type="button"'
      + ' data-action="' + action + '"'
      + ' data-bot-id="' + esc(bot.id || bot.token_masked) + '"'
      + ' title="' + esc(t(labelKey)) + '">'
      + icon(iconName) + '<span>' + esc(t(labelKey)) + '</span></button>';
  }
  function botCard(bot){
    var st = statusOf(bot);
    var user = bot.user || {};
    var name = user.display_name || user.username || t('msg_not_logged_in');
    var avatar = user.avatar_url
      ? '<img class="avatar" src="' + esc(user.avatar_url) + '" alt="">'
      : '<span class="avatar avatar-fallback">' + icon('user') + '</span>';
    var ping = (typeof bot.latency_ms === 'number' && bot.latency_ms >= 0) ? bot.latency_ms + ' ms' : '—';
    var error = bot.error
      ? '<div class="bot-error" title="' + esc(bot.error) + '">' + esc(bot.error) + '</div>'
      : '';
    var presence = bot.error || bot.relay_role === 'out' ? 'error' : (bot.is_in_voice ? 'voice' : (bot.ready ? 'ready' : ''));
    return '<article class="bot-card' + (bot.is_in_voice ? ' in-voice' : '') + '" data-bot-id="' + esc(bot.id || bot.token_masked) + '">'
      + '<div class="bot-main"><span class="avatar-wrap">' + avatar + '<span class="presence ' + presence + '"></span></span>'
      + '<div class="bot-info"><div class="bot-title"><span class="bot-name">' + esc(name) + '</span>'
      + '<span class="badge ' + st.cls + '"><span class="dot"><svg viewBox="0 0 10 10" width="8" height="8"><circle cx="5" cy="5" r="4" fill="currentColor"/></svg></span>' + esc(st.label) + '</span></div>'
      + '<div class="bot-token">' + esc(bot.token_masked) + '</div>'
      + '<div class="bot-details">'
      + '<span title="Ping">' + icon('activity') + esc(ping) + '</span>'
      + '<span title="' + esc(bot.channel_name || '') + '">' + icon('hash') + '<span class="t">' + esc(bot.channel_name || '—') + '</span></span>'
      + '<span title="' + esc(bot.guild_name || '') + '">' + icon('server') + '<span class="t">' + esc(bot.guild_name || '—') + '</span></span>'
      + (bot.is_playing ? '<span class="playing">' + icon('volume') + esc(t('lbl_playing')) + '</span>' : '')
      + '</div></div></div>'
      + '<div class="bot-actions">'
      + toggleButton(bot, 'mute', !!bot.is_mute, bot.is_mute ? 'mic' : 'micOff', 'lbl_mic')
      + toggleButton(bot, 'deaf', !!bot.is_deaf, bot.is_deaf ? 'deaf' : 'deafOff', 'lbl_deaf')
      + toggleButton(bot, 'video', !!bot.is_video, bot.is_video ? 'cam' : 'camOff', 'lbl_cam')
      + toggleButton(bot, 'stream', !!bot.is_streaming, bot.is_streaming ? 'screen' : 'screenOff', 'lbl_stream')
      + '<span class="sep"></span>'
      + actionButton(bot, 'move', 'move', 'btn_move')
      + actionButton(bot, 'chat', 'message', 'btn_chat')
      + (bot.is_playing
          ? actionButton(bot, 'audiostop', 'stop', 'btn_stop_audio')
          : actionButton(bot, 'audio', 'volume', 'btn_audio_bot'))
      + '</div>' + error + '</article>';
  }
  var botsSearch = $('bots-search'), botsFilter = $('bots-filter'), lastBots = [];
  function botMatches(bot, query, filter){
    if (filter === 'voice' && !bot.is_in_voice) { return false; }
    if (filter === 'ready' && !bot.ready) { return false; }
    if (filter === 'error' && !bot.error) { return false; }
    if (filter === 'offline' && bot.ready) { return false; }
    if (!query) { return true; }
    var user = bot.user || {};
    var hay = [user.display_name, user.username, bot.token_masked, bot.channel_name, bot.guild_name].join(' ').toLowerCase();
    return hay.indexOf(query) !== -1;
  }
  function renderBots(bots){
    lastBots = bots;
    botsCount.textContent = bots.length;
    var query = (botsSearch.value || '').trim().toLowerCase(), filter = botsFilter.value || 'all';
    var shown = bots.filter(function(bot){ return botMatches(bot, query, filter); });
    if (!shown.length) {
      botsGrid.innerHTML = '';
      botEmpty.classList.remove('hidden');
      return;
    }
    botEmpty.classList.add('hidden');
    var html = shown.map(botCard).join('');
    if (botsGrid.getAttribute('data-html') !== html) {
      botsGrid.innerHTML = html;
      botsGrid.setAttribute('data-html', html);
    }
  }
  botsSearch.addEventListener('input', function(){ renderBots(lastBots); });
  botsFilter.addEventListener('change', function(){ renderBots(lastBots); });
  function refreshStatus(){
    if (!token) { return; }
    api('/api/status', 'GET').then(function(data){
      if (data) {
        if (data.tokens_health) { renderTokensHealth(data.tokens_health); }
      }
    });
    refreshSystemStatus();
  }
  function fmtNum(value, digits){
    var n = Number(value);
    return isNaN(n) ? null : n.toFixed(digits);
  }
  function renderSystemStatus(status){
    var s = status || {};
    lastSystemStatus = s;
    sysUptimeVal.textContent = (typeof s.process_uptime_s === 'number' && !isNaN(s.process_uptime_s))
      ? fmtUptime(s.process_uptime_s) : '—';
    var loadText = '—';
    if (Array.isArray(s.load_avg) && s.load_avg.length) {
      var parts = s.load_avg.map(function(v){ var f = fmtNum(v, 2); return f === null ? '—' : f; });
      loadText = parts.join(' / ');
    }
    if (typeof s.cpu_count === 'number' && s.cpu_count) {
      loadText += (loadText === '—' ? '' : ' · ') + s.cpu_count + ' CPU';
    }
    sysLoadVal.textContent = loadText;
    var ram = fmtNum(s.mem_used_percent, 0);
    sysRamVal.textContent = ram === null ? '—' : ram + '%';
    if (typeof s.disk_free_mb === 'number' && !isNaN(s.disk_free_mb)) {
      sysDiskVal.textContent = s.disk_free_mb >= 1024
        ? (s.disk_free_mb / 1024).toFixed(1) + ' GB'
        : Math.round(s.disk_free_mb) + ' MB';
    } else {
      sysDiskVal.textContent = '—';
    }
    sysPythonVal.textContent = s.python_version ? String(s.python_version) : '—';
  }
  function refreshSystemStatus(){
    if (!token) { return; }
    api('/api/system/status', 'GET').then(function(data){
      if (data) { renderSystemStatus(data.system_status || data.system || data); }
    });
  }
  function appendLog(entry){
    var line = document.createElement('div');
    var level = (entry.level || 'INFO').toLowerCase();
    line.className = 'log-line log-' + level;
    line.textContent = '[' + (entry.timestamp || '') + '] [' + (entry.level || 'INFO') + '] ' + (entry.message || '');
    logConsole.appendChild(line);
    while (logConsole.childElementCount > 500) { logConsole.removeChild(logConsole.firstChild); }
    logConsole.scrollTop = logConsole.scrollHeight;
  }
  function renderLogs(entries){
    logConsole.innerHTML = '';
    entries.forEach(appendLog);
  }

  /* ---------- Actions ---------- */
  function runToggle(payload, label){
    api('/api/toggle', 'POST', payload).then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      if (data.affected === 0) { toast(t('msg_no_bots'), 'error'); }
      else { toast(t('msg_sent_command').replace('{action}', label).replace('{n}', data.affected), 'success'); }
    });
  }
  document.querySelectorAll('[data-toggle-field]').forEach(function(button){
    button.addEventListener('click', function(){
      var field = button.getAttribute('data-toggle-field');
      var value = button.getAttribute('data-toggle-value') === 'true';
      var payload = {};
      payload[field] = value;
      runToggle(payload, button.textContent.trim());
    });
  });
  botsGrid.addEventListener('click', function(event){
    var actionBtn = event.target.closest('[data-action]');
    if (actionBtn) {
      var action = actionBtn.getAttribute('data-action');
      var actionBotId = actionBtn.getAttribute('data-bot-id');
      if (action === 'move') { openMoveModal(actionBotId); }
      else if (action === 'chat') { openChatModal(actionBotId); }
      else if (action === 'audio') { focusAudioPanel(actionBotId); }
      else if (action === 'audiostop') { stopAudio(actionBotId); }
      return;
    }
    var button = event.target.closest('.toggle-btn');
    if (!button) { return; }
    var field = button.getAttribute('data-field');
    var labelKeys = {mute: 'lbl_mic', deaf: 'lbl_deaf', video: 'lbl_cam', stream: 'lbl_stream'};
    var fieldLabel = t(labelKeys[field] || 'lbl_cam');
    var payload = {bot_id: button.getAttribute('data-bot-id')};
    payload[field] = button.getAttribute('data-value') === 'true';
    api('/api/toggle', 'POST', payload).then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      if (data.affected === 0) { toast(t('msg_no_bots'), 'error'); }
      else { toast(t('msg_sent_command').replace('{action}', fieldLabel).replace('{n}', data.affected), 'success'); }
    });
  });
  startBtn.addEventListener('click', function(){
    var ids = channelIdsInput.value.split(/[\s,]+/).filter(Boolean);
    if (!ids.length) { toast(t('msg_enter_channel'), 'error'); return; }
    var payload = {
      mode: modeSelect.value,
      channel_ids: ids,
      delay: parseFloat(delayInput.value) || 0,
      leader_count: parseInt(leaderCountInput.value, 10) || 5
    };
    api('/api/start', 'POST', payload).then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      if (payload.mode === 'auto_room') {
        toast(t('msg_started_auto').replace('{id}', ids[0]).replace('{n}', payload.leader_count), 'success');
      } else if (payload.mode === 'relay') {
        toast(t('msg_started_relay').replace('{n}', ids.length), 'success');
      } else {
        toast(t('msg_started_normal').replace('{n}', ids.length), 'success');
      }
    });
  });
  stopBtn.addEventListener('click', function(){
    askConfirm('confirm_stop_msg').then(function(ok){
      if (!ok) { return; }
      api('/api/stop', 'POST').then(function(data){
        if (!data) { toast(t('err_request_failed'), 'error'); return; }
        toast(t('msg_stopped'), 'success');
      });
    });
  });
  renameAllBtn.addEventListener('click', function(){
    var name = renameInput.value.trim();
    if (!name) { toast(t('err_enter_nickname'), 'error'); return; }
    askConfirm('confirm_rename_all_msg').then(function(ok){
      if (!ok) { return; }
      api('/api/rename', 'POST', renamePayload(name, {})).then(function(data){
        if (!data) { toast(t('err_request_failed'), 'error'); return; }
        toast(t('msg_renamed').replace('{n}', data.affected), 'success');
      });
    });
  });
  clearLogsBtn.addEventListener('click', function(){
    api('/api/logs', 'DELETE').then(function(){
      logConsole.innerHTML = '';
      toast(t('msg_logs_cleared'), 'info');
    });
  });
  downloadLogsBtn.addEventListener('click', function(){
    var lines = Array.prototype.map.call(logConsole.children, function(el){ return el.textContent; });
    if (!lines.length) {
      var text = (logConsole.textContent || '').trim();
      if (!text) { toast(t('err_logs_empty'), 'error'); return; }
      lines = text.split('\n');
    }
    var stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
    var blob = new Blob([lines.join('\n') + '\n'], {type: 'text/plain;charset=utf-8'});
    var url = URL.createObjectURL(blob);
    var a = document.createElement('a');
    a.href = url;
    a.download = 'chorus-logs-' + stamp + '.txt';
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    setTimeout(function(){ URL.revokeObjectURL(url); }, 1000);
    toast(t('msg_logs_downloaded'), 'success');
  });

  /* ---------- Token health ---------- */
  function healthChip(cls, labelKey, n){
    return '<span class="health-chip ' + cls + '"><span class="health-dot"></span>'
      + '<span>' + esc(t(labelKey)) + '</span><b>' + esc(n) + '</b></span>';
  }
  function formatCheckedAt(value){
    if (!value) { return ''; }
    var d = new Date(value);
    if (isNaN(d.getTime())) { return String(value); }
    try { return d.toLocaleString('en-US'); }
    catch (err) { return String(value); }
  }
  function renderTokensHealth(health){
    if (!health || typeof health !== 'object') {
      tokensHealthBar.innerHTML = '';
      tokensHealthShort.innerHTML = '';
      tokensHealthShort.classList.add('hidden');
      return;
    }
    lastHealth = health;
    var total = health.total || 0;
    var valid = health.valid || 0;
    var invalid = health.invalid || 0;
    var unknown = health.unknown || 0;
    var unchecked = health.unchecked || 0;
    var locked = health.locked || 0;
    var html = healthChip('', 'health_total', total)
      + healthChip('valid', 'health_valid', valid)
      + healthChip('invalid', 'health_invalid', invalid)
      + (typeof health.locked === 'number' ? healthChip('locked', 'health_locked', locked) : '')
      + healthChip('unknown', 'health_unknown', unknown)
      + healthChip('', 'health_unchecked', unchecked);
    if (health.last_checked_at) {
      html += '<span class="health-checked">' + esc(t('health_last_checked')) + ': ' + esc(formatCheckedAt(health.last_checked_at)) + '</span>';
    }
    tokensHealthBar.innerHTML = html;
    tokensHealthShort.innerHTML = ' · <span class="h-valid">' + esc(valid) + ' ' + esc(t('health_valid')) + '</span>'
      + ' · <span class="h-invalid">' + esc(invalid) + ' ' + esc(t('health_invalid')) + '</span>'
      + (locked ? ' · <span class="h-locked">' + esc(locked) + ' ' + esc(t('health_locked')) + '</span>' : '')
      + (unknown ? ' · <span class="h-unknown">' + esc(unknown) + ' ' + esc(t('health_unknown')) + '</span>' : '');
    tokensHealthShort.classList.remove('hidden');
  }

  /* ---------- Token manager ---------- */
  function loadDeadTokens(){
    try {
      var raw = localStorage.getItem(DEAD_TOKENS_KEY);
      if (!raw) { return []; }
      var parsed = JSON.parse(raw);
      if (!Array.isArray(parsed)) { return []; }
      return parsed.filter(function(item){ return item && item.masked; })
        .map(function(item){ return {masked: String(item.masked), status: 'invalid'}; });
    } catch (err) { return []; }
  }
  function persistDeadTokens(){
    try { localStorage.setItem(DEAD_TOKENS_KEY, JSON.stringify(deadTokens.slice(0, 500))); }
    catch (err) {}
  }
  function addDeadToken(masked){
    if (!masked) { return; }
    var exists = deadTokens.some(function(item){ return item.masked === masked; });
    if (!exists) { deadTokens.push({masked: String(masked), status: 'invalid'}); }
  }
  function loadLockedTokens(){
    try {
      var raw = localStorage.getItem(LOCKED_TOKENS_KEY);
      if (!raw) { return []; }
      var parsed = JSON.parse(raw);
      if (!Array.isArray(parsed)) { return []; }
      return parsed.filter(function(item){ return item && item.masked; })
        .map(function(item){ return {masked: String(item.masked), status: 'locked'}; });
    } catch (err) { return []; }
  }
  function persistLockedTokens(){
    try { localStorage.setItem(LOCKED_TOKENS_KEY, JSON.stringify(lockedTokens.slice(0, 500))); }
    catch (err) {}
  }
  function addLockedToken(masked){
    if (!masked) { return; }
    var exists = lockedTokens.some(function(item){ return item.masked === masked; });
    if (!exists) { lockedTokens.push({masked: String(masked), status: 'locked'}); }
  }
  function removeLockedToken(masked){
    if (!masked) { return; }
    lockedTokens = lockedTokens.filter(function(item){ return item.masked !== masked; });
  }
  function maskToken(full){
    var value = String(full || '');
    if (value.length <= 8) { return '••••'; }
    return value.slice(0, 4) + '••••' + value.slice(-4);
  }
  function tokenStatusBadge(status){
    var s = normalizeTokenStatus(status);
    var labelKey = s === 'valid' ? 'health_valid' : (s === 'invalid' ? 'health_invalid' : (s === 'locked' ? 'health_locked' : (s === 'unknown' ? 'health_unknown' : 'health_unchecked')));
    return '<span class="badge token-badge-' + s + '">' + esc(t(labelKey)) + '</span>';
  }
  function renderTokenRows(){
    if (!tokenRowsEl) { return; }
    if (!lastTokenItems.length) {
      tokenRowsEl.innerHTML = '<div class="token-empty">' + esc(t('token_empty')) + '</div>';
      return;
    }
    tokenRowsEl.innerHTML = lastTokenItems.map(function(item, i){
      var status = item.status ? normalizeTokenStatus(item.status) : (tokenStatusByMasked[item.masked] || 'unchecked');
      return '<div class="token-row"><span class="token-index">#' + esc(i + 1) + '</span>'
        + '<span class="token-masked mono">' + esc(item.masked) + '</span>'
        + tokenStatusBadge(status) + '</div>';
    }).join('');
  }
  function renderNonValidGroup(){
    if (!deadGroup) { return; }
    var nonValid = deadTokens.concat(lockedTokens);
    deadTitle.textContent = t('nonvalid_tokens_title').replace('{n}', nonValid.length);
    if (!nonValid.length) {
      deadGroup.classList.add('hidden');
      deadRowsEl.innerHTML = '';
      return;
    }
    deadGroup.classList.remove('hidden');
    deadRowsEl.innerHTML = nonValid.map(function(item, i){
      var status = item.status === 'locked' ? 'locked' : 'invalid';
      return '<div class="token-row"><span class="token-index">#' + esc(i + 1) + '</span>'
        + '<span class="token-masked mono">' + esc(item.masked) + '</span>'
        + tokenStatusBadge(status) + '</div>';
    }).join('');
  }
  deadHead.addEventListener('click', function(){
    var opening = deadBody.classList.contains('hidden');
    deadBody.classList.toggle('hidden', !opening);
    deadHead.classList.toggle('open', opening);
    deadHead.setAttribute('aria-expanded', opening ? 'true' : 'false');
  });
  /* Server-sourced token lists first; localStorage is only a fallback
     (see syncTokenGroupsFromServer in loadTokens). */
  function maskedFromList(list){
    if (!Array.isArray(list)) { return null; }
    var seen = {}, out = [];
    list.forEach(function(item){
      var masked = typeof item === 'string' ? item : (item && item.masked);
      if (masked && !seen[masked]) { seen[masked] = true; out.push(String(masked)); }
    });
    return out;
  }
  function serverTokenList(data, keys, healthKeys){
    if (!data || typeof data !== 'object') { return null; }
    for (var i = 0; i < keys.length; i++) {
      if (Array.isArray(data[keys[i]])) { return data[keys[i]]; }
    }
    if (data.tokens_health && typeof data.tokens_health === 'object') {
      for (var j = 0; j < healthKeys.length; j++) {
        if (Array.isArray(data.tokens_health[healthKeys[j]])) { return data.tokens_health[healthKeys[j]]; }
      }
    }
    return null;
  }
  function mergeDeadFrom(data){
    var deadList = maskedFromList(serverTokenList(data, ['dead_tokens', 'invalid_tokens'], ['dead_tokens', 'invalid_tokens']));
    if (deadList) {
      deadList.forEach(function(masked){ addDeadToken(masked); });
      persistDeadTokens();
    }
    var lockedList = maskedFromList(serverTokenList(data, ['locked_tokens'], ['locked_tokens']));
    if (lockedList) {
      lockedList.forEach(function(masked){ addLockedToken(masked); });
      persistLockedTokens();
    }
  }
  tokenHead.addEventListener('click', function(){
    var opening = tokenBody.classList.contains('hidden');
    tokenBody.classList.toggle('hidden');
    tokenHead.classList.toggle('open', opening);
    tokenHead.setAttribute('aria-expanded', opening ? 'true' : 'false');
    if (opening) { loadTokens(); }
  });
  function loadTokens(){
    api('/api/tokens', 'GET').then(function(data){
      if (!data) { return; }
      mergeDeadFrom(data);
      var sawAnyStatus = false;
      var items = (data.tokens || []).map(function(item){
        if (typeof item === 'string') { return {full: item, masked: maskToken(item)}; }
        var entry = item || {};
        var masked = entry.masked || maskToken(entry.full || '');
        var status = entry.status || entry.health || entry.token_status || null;
        if (masked && status) {
          sawAnyStatus = true;
          tokenStatusByMasked[masked] = normalizeTokenStatus(status);
        }
        return {index: entry.index, full: entry.full || '', masked: masked, status: status};
      });
      lastTokenItems = items;
      var activeMasked = {};
      var itemStatusByMasked = {};
      items.forEach(function(item){
        if (!item.masked) { return; }
        activeMasked[item.masked] = true;
        if (item.status) { itemStatusByMasked[item.masked] = normalizeTokenStatus(item.status); }
      });
      /* Server first: an explicit dead/invalid list from GET /api/tokens is
         authoritative (even when empty); otherwise invalid-status items are
         merged in and local dead entries are pruned only when the server now
         reports that token with a non-invalid status. The localStorage cache
         remains only as a fallback when the server sends no dead-token info,
         so the group still renders on a fresh browser/device. */
      var explicitDead = maskedFromList(serverTokenList(data, ['dead_tokens', 'invalid_tokens'], ['dead_tokens', 'invalid_tokens']));
      if (explicitDead !== null) {
        deadTokens = explicitDead.map(function(masked){ return {masked: masked, status: 'invalid'}; });
      } else {
        items.forEach(function(item){
          if (item.status && normalizeTokenStatus(item.status) === 'invalid' && item.masked) {
            addDeadToken(item.masked);
          }
        });
        deadTokens = deadTokens.filter(function(item){
          if (!activeMasked[item.masked]) { return true; }
          return itemStatusByMasked[item.masked] === 'invalid';
        });
      }
      persistDeadTokens();
      var lockedFromItems = [];
      items.forEach(function(item){
        if (item.status && normalizeTokenStatus(item.status) === 'locked' && item.masked) {
          var seenLocked = lockedFromItems.some(function(entry){ return entry.masked === item.masked; });
          if (!seenLocked) { lockedFromItems.push({masked: item.masked, status: 'locked'}); }
        }
      });
      var explicitLocked = maskedFromList(serverTokenList(data, ['locked_tokens'], ['locked_tokens']));
      if (explicitLocked !== null) {
        lockedTokens = explicitLocked.map(function(masked){ return {masked: masked, status: 'locked'}; });
      } else if (lockedFromItems.length || sawAnyStatus) {
        lockedTokens = lockedFromItems;
      } else {
        lockedTokens = lockedTokens.filter(function(item){ return !!activeMasked[item.masked]; });
      }
      persistLockedTokens();
      if (items.some(function(item){ return item.full; })) {
        tokenTextarea.value = items.map(function(item){ return item.full; }).filter(Boolean).join('\n');
      }
      setTokenCount(typeof data.count === 'number' ? data.count : items.length);
      if (data.tokens_health) { renderTokensHealth(data.tokens_health); }
      renderTokenRows();
      renderNonValidGroup();
    });
  }
  function tokenLinesFrom(text){
    return String(text || '').split('\n').map(function(item){ return item.trim(); }).filter(Boolean);
  }
  function appendTokenLines(existing, additions){
    var seen = {};
    existing.forEach(function(item){ seen[item] = true; });
    var merged = existing.slice();
    additions.forEach(function(item){
      if (!seen[item]) { seen[item] = true; merged.push(item); }
    });
    return merged;
  }
  addQuickBtn.addEventListener('click', function(){
    var additions = tokenLinesFrom(quickAddTextarea.value);
    if (!additions.length) { toast(t('err_quickadd_empty'), 'error'); quickAddTextarea.focus(); return; }
    var existing = tokenLinesFrom(tokenTextarea.value);
    var merged = appendTokenLines(existing, additions);
    var added = merged.length - existing.length;
    tokenTextarea.value = merged.join('\n');
    quickAddTextarea.value = '';
    toast(t('msg_tokens_added').replace('{n}', added), 'success');
  });
  saveTokensBtn.addEventListener('click', function(){
    var lines = appendTokenLines(tokenLinesFrom(tokenTextarea.value), tokenLinesFrom(quickAddTextarea.value));
    askConfirm('confirm_save_tokens_msg').then(function(ok){
      if (!ok) { return; }
      api('/api/tokens', 'PUT', {tokens: lines}).then(function(data){
        if (!data) { toast(t('err_request_failed'), 'error'); return; }
        quickAddTextarea.value = '';
        setTokenCount(data.count);
        toast(t('msg_tokens_saved').replace('{n}', data.count), 'success');
        loadTokens();
      });
    });
  });
  filterTokensBtn.addEventListener('click', function(){
    askConfirm('confirm_filter_msg').then(function(ok){
      if (!ok) { return; }
      filterTokensBtn.disabled = true;
      filterSpinner.classList.remove('hidden');
      filterLabel.textContent = t('filter_running');
      apiWithStatus('/api/tokens/filter', 'POST', {}).then(function(result){
        filterTokensBtn.disabled = false;
        filterSpinner.classList.add('hidden');
        filterLabel.textContent = t('btn_filter_tokens');
        var data = result.data;
        if (result.status === 401) { return; }
        if (result.status === 400) {
          toast(data && (data.error || data.detail || data.message) ? String(data.error || data.detail || data.message) : t('err_request_failed'), 'error');
          return;
        }
        if (result.status !== 200 || !data || data.success === false) {
          toast(data && (data.error || data.detail || data.message) ? String(data.error || data.detail || data.message) : t('err_request_failed'), 'error');
          return;
        }
        var details = Array.isArray(data.details) ? data.details : [];
        details.forEach(function(detail){
          if (!detail || !detail.masked) { return; }
          var status = normalizeTokenStatus(detail.status);
          if (status === 'invalid') {
            delete tokenStatusByMasked[detail.masked];
            addDeadToken(detail.masked);
            removeLockedToken(detail.masked);
          } else if (status === 'locked') {
            tokenStatusByMasked[detail.masked] = 'locked';
            addLockedToken(detail.masked);
          } else {
            tokenStatusByMasked[detail.masked] = status;
            removeLockedToken(detail.masked);
          }
        });
        persistDeadTokens();
        persistLockedTokens();
        var valid = data.valid || 0;
        var invalid = data.invalid || 0;
        var unknown = data.unknown || 0;
        var lockedCount = typeof data.locked === 'number' ? data.locked
          : details.filter(function(detail){ return detail && normalizeTokenStatus(detail.status) === 'locked'; }).length;
        var removed = typeof data.removed === 'number' ? data.removed : invalid;
        renderTokensHealth({
          total: valid + lockedCount + unknown,
          valid: valid,
          invalid: invalid,
          locked: lockedCount,
          unknown: unknown,
          unchecked: 0,
          last_checked_at: new Date().toISOString()
        });
        toast(t('msg_filter_done')
          .replace('{valid}', valid)
          .replace('{invalid}', removed)
          .replace('{locked}', lockedCount)
          .replace('{unknown}', unknown), 'success');
        loadTokens();
        refreshStatus();
      });
    });
  });

  /* ---------- Settings ---------- */
  function applySettings(settings){
    if (!settings || typeof settings !== 'object') { return; }
    autoFilterToggle.checked = !!settings.auto_filter_tokens;
    autoStartToggle.checked = !!settings.auto_start_bots;
    rpcToggle.checked = !!settings.discord_rpc;
    if (document.activeElement !== rpcClientInput) { rpcClientInput.value = settings.discord_rpc_client_id || ''; }
    renderRpcStatus(String(settings.discord_rpc_status || 'off'));
  }
  function renderRpcStatus(status){
    var cls = '', text = '';
    if (status === 'connected') { cls = 'valid'; text = t('rpc_status_connected'); }
    else if (status === 'discord_not_found') { cls = 'unknown'; text = t('rpc_status_discord_not_found'); }
    else if (status === 'no_client_id') { cls = 'unknown'; text = t('rpc_status_no_client_id'); }
    else if (status.indexOf('error:') === 0) { cls = 'invalid'; text = t('rpc_status_error') + ': ' + status.slice(6).trim(); }
    rpcStatusBox.hidden = !text;
    rpcStatusBox.className = 'rpc-status ' + cls;
    rpcStatusText.textContent = text;
  }
  function loadSettings(){
    if (!token) { return; }
    api('/api/settings', 'GET').then(function(data){
      if (!data) { return; }
      applySettings(data.settings || data);
    });
  }
  saveSettingsBtn.addEventListener('click', function(){
    var payload = {
      auto_filter_tokens: autoFilterToggle.checked,
      auto_start_bots: autoStartToggle.checked,
      discord_rpc: rpcToggle.checked,
      discord_rpc_client_id: rpcClientInput.value.trim()
    };
    saveSettingsBtn.disabled = true;
    settingsSpinner.classList.remove('hidden');
    apiWithStatus('/api/settings', 'PUT', payload).then(function(result){
      saveSettingsBtn.disabled = false;
      settingsSpinner.classList.add('hidden');
      var data = result.data;
      if (result.status === 401) { return; }
      if (result.status === 200 && data && data.success !== false) {
        applySettings(data.settings || data);
        toast(t('msg_settings_saved'), 'success');
        // Rich Presence connects in the background; refresh its status shortly after.
        setTimeout(loadSettings, 2500);
        return;
      }
      toast(data && (data.error || data.detail || data.message) ? String(data.error || data.detail || data.message) : t('err_settings_save'), 'error');
    });
  });
  [currentPwInput, newPwInput].forEach(function(input){
    input.addEventListener('input', function(){ input.classList.remove('invalid'); });
  });
  changePwBtn.addEventListener('click', function(){
    var current = currentPwInput.value;
    var next = newPwInput.value;
    if (!current) {
      currentPwInput.classList.add('invalid'); currentPwInput.focus();
      toast(t('err_enter_current_password'), 'error'); return;
    }
    if (!next) {
      newPwInput.classList.add('invalid'); newPwInput.focus();
      toast(t('err_enter_new_password'), 'error'); return;
    }
    changePwBtn.disabled = true;
    pwSpinner.classList.remove('hidden');
    var headers = {'Content-Type': 'application/json'};
    if (token) { headers['Authorization'] = 'Bearer ' + token; }
    fetch('/api/settings/password', {
      method: 'POST',
      headers: headers,
      body: JSON.stringify({current_password: current, new_password: next})
    }).then(function(res){
      return res.json().catch(function(){ return null; }).then(function(data){
        return {status: res.status, data: data};
      });
    }).then(function(result){
      changePwBtn.disabled = false;
      pwSpinner.classList.add('hidden');
      var data = result.data;
      if (result.status === 200 && data && data.success !== false) {
        currentPwInput.value = '';
        newPwInput.value = '';
        toast(t('msg_password_changed'), 'success');
        return;
      }
      if (result.status === 401) {
        currentPwInput.classList.add('invalid'); currentPwInput.focus();
        toast(t('err_current_password_wrong'), 'error');
        return;
      }
      toast(data && (data.error || data.detail || data.message) ? String(data.error || data.detail || data.message) : t('err_password_change_failed'), 'error');
    }).catch(function(){
      changePwBtn.disabled = false;
      pwSpinner.classList.add('hidden');
      if (token) { toast(t('err_password_change_failed'), 'error'); }
    });
  });
  function showRestartBanner(){
    restarting = true;
    restartBanner.classList.remove('hidden');
    restartDashboardBtn.disabled = true;
    if (restartBannerTimer) { clearTimeout(restartBannerTimer); }
    restartBannerTimer = setTimeout(function(){ hideRestartBanner(); }, 90000);
  }
  function hideRestartBanner(){
    restarting = false;
    if (restartBanner) { restartBanner.classList.add('hidden'); }
    if (restartDashboardBtn) { restartDashboardBtn.disabled = false; }
    if (restartBannerTimer) { clearTimeout(restartBannerTimer); restartBannerTimer = null; }
  }
  restartDashboardBtn.addEventListener('click', function(){
    askConfirm('confirm_restart_msg').then(function(ok){
      if (!ok) { return; }
      showRestartBanner();
      apiWithStatus('/api/system/restart', 'POST', {}).then(function(result){
        var data = result.data;
        if (result.status === 401) { hideRestartBanner(); return; }
        if (result.status === 200 && data && data.success !== false) {
          toast(t('msg_restart_started'), 'info');
          return;
        }
        if (result.status === 0) { return; }
        hideRestartBanner();
        toast(data && (data.error || data.detail || data.message) ? String(data.error || data.detail || data.message) : t('err_restart_failed'), 'error');
      });
    });
  });

  /* ---------- Message Reaction ---------- */
  function parseReactionLink(value){
    var text = String(value || '').trim();
    if (!text) { return null; }
    text = text.split(/[?#]/)[0].trim();
    if (!text) { return null; }
    var withoutScheme = text.replace(/^[a-z][a-z0-9+.-]*:\/\//i, '');
    var segments = withoutScheme.split('/').map(function(seg){ return seg.trim(); }).filter(function(seg){ return seg !== ''; });
    if (!segments.length) { return null; }
    var channelsIdx = -1;
    for (var i = 0; i < segments.length; i++) {
      if (segments[i].toLowerCase() === 'channels') { channelsIdx = i; break; }
    }
    var host = null;
    if (channelsIdx > 0) { host = segments[0]; }
    else if (channelsIdx === -1 && segments[0].indexOf('.') !== -1) { host = segments[0]; }
    if (host && !/^(?:[a-z0-9-]+\.)*(?:discord\.com|discordapp\.com)$/i.test(host)) { return null; }
    var pathSegments = channelsIdx >= 0 ? segments.slice(channelsIdx + 1) : segments;
    if (channelsIdx >= 0 && pathSegments.length < 3) { return null; }
    var ids = pathSegments.filter(function(seg){ return /^\d{17,20}$/.test(seg); });
    if (ids.length < 2) { return null; }
    return { channel_id: ids[ids.length - 2], message_id: ids[ids.length - 1] };
  }
  function submitReaction(){
    var parsed = parseReactionLink(reactionLink.value);
    if (!parsed) {
      reactionLink.classList.add('invalid');
      reactionLink.setAttribute('aria-invalid', 'true');
      toast(t('err_reaction_link_invalid'), 'error');
      return;
    }
    reactionLink.classList.remove('invalid');
    reactionLink.setAttribute('aria-invalid', 'false');

    reactionSend.disabled = true;
    reactionSpinner.classList.remove('hidden');
    apiWithStatus('/api/reaction', 'POST', {
      channel_id: parsed.channel_id,
      message_id: parsed.message_id,
      emoji: ''
    }).then(function(result){
      reactionSend.disabled = false;
      reactionSpinner.classList.add('hidden');
      var data = result.data;
      if (result.status === 200 && data && typeof data.reacted === 'number') {
        if (data.error === 'no_emoji') {
          toast(t('err_reaction_no_emoji'), 'error');
          return;
        }
        if (data.error === 'fetch_failed') {
          toast(t('err_reaction_fetch_failed'), 'error');
          return;
        }
        if (data.success && data.reacted > 0) {
          var msg = t('msg_reaction_sent').replace('{n}', data.reacted);
          if (data.emoji) {
            msg = msg.replace('{emoji}', String(data.emoji));
          } else {
            msg = msg.replace('{emoji} ', '').replace('{emoji}', '');
          }
          toast(msg, 'success');
        } else if (data.success) {
          toast(t('msg_reaction_none'), 'error');
        }
        if (data.success) { return; }
      }
      if (result.status === 500 || result.status === 503) {
        toast(t('err_server_error'), 'error');
        return;
      }
      toast(data && data.detail ? String(data.detail) : t('err_request_failed'), 'error');
    });
  }
  reactionLink.addEventListener('input', function(){
    reactionLink.classList.remove('invalid');
    reactionLink.setAttribute('aria-invalid', 'false');
  });
  reactionSend.addEventListener('click', submitReaction);

  /* ---------- Modals: Move / Chat ---------- */
  function openModal(el){
    el.classList.remove('hidden');
    var first = el.querySelector('input, textarea, button');
    if (first) { first.focus(); }
  }
  function closeModal(el){
    if (el) { el.classList.add('hidden'); }
  }
  function openMoveModal(botId){
    moveBotId = botId;
    moveChannels.innerHTML = '<div class="muted">' + esc(t('move_loading')) + '</div>';
    openModal(moveModal);
    api('/api/bots/' + encodeURIComponent(botId) + '/voice-channels', 'GET').then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); closeModal(moveModal); return; }
      var channels = data.channels || [];
      if (!channels.length) {
        moveChannels.innerHTML = '<div class="muted">' + esc(t('move_empty')) + '</div>';
        return;
      }
      moveChannels.innerHTML = channels.map(function(ch){
        var limit = ch.user_limit ? String(ch.user_limit) : '∞';
        return '<button class="channel-item" type="button" data-channel-id="' + esc(ch.id) + '">'
          + '<span>' + esc(ch.name) + '</span>'
          + '<span class="channel-meta">' + esc(ch.guild_name) + ' · ' + (ch.member_count || 0) + '/' + limit + '</span>'
          + '</button>';
      }).join('');
    });
  }
  moveChannels.addEventListener('click', function(event){
    var item = event.target.closest('.channel-item');
    if (!item || !moveBotId) { return; }
    var channelId = item.getAttribute('data-channel-id');
    api('/api/move', 'POST', {target_channel_id: channelId, bot_ids: [moveBotId]}).then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      toast(t('msg_moved').replace('{n}', data.moved), 'success');
      closeModal(moveModal);
    });
  });
  moveCancel.addEventListener('click', function(){ closeModal(moveModal); });
  moveModal.addEventListener('click', function(event){
    if (event.target === moveModal) { closeModal(moveModal); }
  });

  function openChatModal(botId){
    chatBotId = botId;
    chatChannel.value = localStorage.getItem(CHAT_CHANNEL_KEY) || '';
    chatMessage.value = '';
    openModal(chatModal);
    chatChannel.focus();
  }
  function sendChatSingle(){
    var channelId = chatChannel.value.trim();
    var message = chatMessage.value.trim();
    if (!channelId) { toast(t('err_enter_channel_id'), 'error'); return; }
    if (!message) { toast(t('err_enter_message'), 'error'); return; }
    localStorage.setItem(CHAT_CHANNEL_KEY, channelId);
    api('/api/chat/single', 'POST', {bot_id: chatBotId, channel_id: channelId, message: message}).then(function(data){
      if (!data || !data.sent) { toast(t('err_request_failed'), 'error'); return; }
      toast(t('msg_chat_sent'), 'success');
      closeModal(chatModal);
    });
  }
  chatSend.addEventListener('click', sendChatSingle);
  chatMessage.addEventListener('keydown', function(event){
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) { sendChatSingle(); }
  });
  chatCancel.addEventListener('click', function(){ closeModal(chatModal); });
  chatModal.addEventListener('click', function(event){
    if (event.target === chatModal) { closeModal(chatModal); }
  });

  /* ---------- Chat All ---------- */
  chatAllChannel.value = localStorage.getItem(CHAT_CHANNEL_KEY) || '';
  chatAllSend.addEventListener('click', function(){
    var channelId = chatAllChannel.value.trim();
    var message = chatAllMessage.value.trim();
    var delay = parseFloat(chatAllDelay.value);
    if (!channelId) { toast(t('err_enter_channel_id'), 'error'); return; }
    if (!message) { toast(t('err_enter_message'), 'error'); return; }
    if (!isFinite(delay) || delay < 0) { delay = 0; }
    localStorage.setItem(CHAT_CHANNEL_KEY, channelId);
    chatAllSend.disabled = true;
    api('/api/chat/all', 'POST', {channel_id: channelId, message: message, delay: delay}).then(function(data){
      chatAllSend.disabled = false;
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      toast(t('msg_chat_all_sent').replace('{n}', data.sent), 'success');
    });
  });

  /* ---------- Voice playback ---------- */
  var AUDIO_MAX_BYTES = 25 * 1024 * 1024;
  var TTS_LANG_KEY = 'mgl_tts_lang';
  try { ttsLang.value = localStorage.getItem(TTS_LANG_KEY) || 'auto'; } catch (e) {}
  if (!ttsLang.value) { ttsLang.value = 'auto'; }
  ttsLang.addEventListener('change', function(){
    try { localStorage.setItem(TTS_LANG_KEY, ttsLang.value); } catch (e) {}
  });
  function renderAudioTargets(bots){
    var options = ['<option value="">' + esc(t('opt_audio_all')) + '</option>'];
    bots.forEach(function(bot){
      if (!bot.id || !bot.is_in_voice) { return; }
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var where = bot.channel_name ? ' — ' + bot.channel_name : '';
      options.push('<option value="' + esc(bot.id) + '">' + esc(name + where) + '</option>');
    });
    var html = options.join('');
    [audioTarget, $('music-target')].forEach(function(select){
      if (!select) { return; }
      var current = select.value;
      if (select.getAttribute('data-html') !== html) {
        select.innerHTML = html;
        select.setAttribute('data-html', html);
      }
      select.value = current;
      if (select.value !== current) { select.value = ''; }
    });
  }
  function audioVolumeValue(){
    var v = parseFloat(audioVolume.value);
    if (!isFinite(v)) { v = 100; }
    return Math.min(Math.max(v, 0), 200) / 100;
  }
  function audioErrorText(data){
    if (data && typeof data.detail === 'string') { return data.detail; }
    if (data && typeof data.error === 'string') { return data.error; }
    return t('err_request_failed');
  }
  function reportAudioResult(res){
    if (res.status === 401) { return; }
    if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
    if (!res.data.played) { toast(t('err_audio_failed'), 'error'); return; }
    toast(t('msg_audio_playing').replace('{n}', res.data.played).replace('{total}', res.data.targets), 'success');
  }
  function setBusy(button, spinner, busy){
    button.disabled = busy;
    spinner.classList.toggle('hidden', !busy);
  }
  function focusAudioPanel(botId){
    audioTarget.value = botId;
    if (audioTarget.value !== botId) { audioTarget.value = ''; }
    activateTab('tools');
    activateTool('sound');
    $('audio-panel').scrollIntoView({behavior: 'smooth', block: 'start'});
    ttsText.focus({preventScroll: true});
  }
  function stopAudio(botId){
    api('/api/audio/stop', 'POST', {bot_id: botId || null}).then(function(data){
      if (!data) { toast(t('err_request_failed'), 'error'); return; }
      toast(t('msg_audio_stopped').replace('{n}', data.stopped), data.stopped ? 'success' : 'error');
    });
  }
  ttsSpeak.addEventListener('click', function(){
    var text = ttsText.value.trim();
    if (!text) { toast(t('err_enter_tts'), 'error'); return; }
    setBusy(ttsSpeak, ttsSpinner, true);
    apiWithStatus('/api/audio/tts', 'POST', {
      text: text,
      voice: ttsVoice.value.trim() || null,
      language: ttsLang.value || 'auto',
      bot_id: audioTarget.value || null,
      volume: audioVolumeValue()
    }).then(function(res){
      setBusy(ttsSpeak, ttsSpinner, false);
      reportAudioResult(res);
    });
  });
  ttsText.addEventListener('keydown', function(event){
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) { ttsSpeak.click(); }
  });

  /* ---------- Talk instead of typing: mic → Whisper → same TTS voice ---------- */
  var ttsMic = $('tts-mic'), ttsMicLabel = $('tts-mic-label'), ttsMicSpinner = $('tts-mic-spinner'), ttsMicAuto = $('tts-mic-auto');
  var STT_RATE = 16000, MIC_MAX_SECONDS = 60, MIC_HOLD_MS = 350;
  var mic = {stream: null, ctx: null, node: null, chunks: [], rate: 48000, startedAt: 0, pressedAt: 0, timer: null, busy: false};
  try { ttsMicAuto.checked = localStorage.getItem('mgl_tts_mic_auto') !== '0'; } catch (e) {}
  ttsMicAuto.addEventListener('change', function(){
    try { localStorage.setItem('mgl_tts_mic_auto', ttsMicAuto.checked ? '1' : '0'); } catch (e) {}
  });
  function micRecording(){ return !!mic.stream; }
  function micSetUi(){
    var rec = micRecording();
    ttsMic.classList.toggle('recording', rec);
    if (rec) {
      var secs = Math.floor((performance.now() - mic.startedAt) / 1000);
      ttsMicLabel.textContent = t('btn_tts_mic_stop') + ' ' + Math.floor(secs / 60) + ':' + ('0' + (secs % 60)).slice(-2);
    } else {
      ttsMicLabel.textContent = t('btn_tts_mic');
    }
  }
  function micStart(){
    if (mic.busy || micRecording()) { return; }
    if (!window.isSecureContext || !navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      toast(t('err_mic_insecure'), 'error'); return;
    }
    mic.busy = true;
    navigator.mediaDevices.getUserMedia({audio: {channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true}})
      .then(function(stream){
        var Ctx = window.AudioContext || window.webkitAudioContext;
        var ctx = new Ctx();
        var src = ctx.createMediaStreamSource(stream);
        var node = ctx.createScriptProcessor(4096, 1, 1);
        mic.chunks = []; mic.rate = ctx.sampleRate;
        node.onaudioprocess = function(e){ mic.chunks.push(new Float32Array(e.inputBuffer.getChannelData(0))); };
        src.connect(node); node.connect(ctx.destination); // output stays silent; needed for processing to run
        mic.stream = stream; mic.ctx = ctx; mic.node = node;
        mic.startedAt = performance.now();
        mic.timer = setInterval(function(){
          micSetUi();
          if (performance.now() - mic.startedAt > MIC_MAX_SECONDS * 1000) { micStop(true); }
        }, 250);
        mic.busy = false;
        micSetUi();
      })
      .catch(function(){ mic.busy = false; toast(t('err_mic_denied'), 'error'); });
  }
  function micRelease(){
    if (mic.timer) { clearInterval(mic.timer); mic.timer = null; }
    if (mic.node) { try { mic.node.disconnect(); } catch (e) {} mic.node.onaudioprocess = null; }
    if (mic.stream) { mic.stream.getTracks().forEach(function(tr){ tr.stop(); }); }
    if (mic.ctx) { try { mic.ctx.close(); } catch (e) {} }
    mic.stream = null; mic.ctx = null; mic.node = null;
  }
  function micToWav(chunks, rate){
    var total = 0;
    chunks.forEach(function(c){ total += c.length; });
    var input = new Float32Array(total), off = 0;
    chunks.forEach(function(c){ input.set(c, off); off += c.length; });
    // Downsample to 16 kHz by averaging each output sample's input span (cheap low-pass).
    var ratio = rate / STT_RATE, outLen = Math.floor(total / ratio);
    var pcm = new Int16Array(outLen);
    for (var i = 0; i < outLen; i++) {
      var a = Math.floor(i * ratio), b = Math.min(total, Math.max(a + 1, Math.floor((i + 1) * ratio)));
      var sum = 0;
      for (var j = a; j < b; j++) { sum += input[j]; }
      var v = Math.max(-1, Math.min(1, sum / (b - a)));
      pcm[i] = v < 0 ? v * 32768 : v * 32767;
    }
    var buf = new ArrayBuffer(44 + pcm.length * 2), view = new DataView(buf);
    function str(o, s){ for (var k = 0; k < s.length; k++) { view.setUint8(o + k, s.charCodeAt(k)); } }
    str(0, 'RIFF'); view.setUint32(4, 36 + pcm.length * 2, true); str(8, 'WAVE');
    str(12, 'fmt '); view.setUint32(16, 16, true); view.setUint16(20, 1, true); view.setUint16(22, 1, true);
    view.setUint32(24, STT_RATE, true); view.setUint32(28, STT_RATE * 2, true); view.setUint16(32, 2, true); view.setUint16(34, 16, true);
    str(36, 'data'); view.setUint32(40, pcm.length * 2, true);
    new Int16Array(buf, 44).set(pcm);
    return buf;
  }
  function micStop(send){
    if (!micRecording()) { return; }
    var chunks = mic.chunks, rate = mic.rate, seconds = (performance.now() - mic.startedAt) / 1000;
    micRelease();
    micSetUi();
    if (!send) { return; }
    if (seconds < 0.4 || !chunks.length) { toast(t('err_mic_nothing'), 'error'); return; }
    var headers = {'Content-Type': 'audio/wav'};
    if (token) { headers['Authorization'] = 'Bearer ' + token; }
    mic.busy = true;
    setBusy(ttsMic, ttsMicSpinner, true);
    fetch('/api/audio/stt?language=' + encodeURIComponent(ttsLang.value || 'auto'), {method: 'POST', headers: headers, body: micToWav(chunks, rate)})
      .then(function(res){
        if (res.status === 401) { doLogout(); return null; }
        return res.json().then(function(data){ return {status: res.status, data: data}; });
      })
      .catch(function(){ return {status: 0, data: null}; })
      .then(function(res){
        mic.busy = false;
        setBusy(ttsMic, ttsMicSpinner, false);
        if (!res) { return; }
        if (res.status !== 200 || !res.data) { toast((res.data && res.data.detail) || t('err_request_failed'), 'error'); return; }
        var text = String(res.data.text || '').trim();
        if (!text) { toast(t('err_mic_nothing'), 'error'); return; }
        ttsText.value = text;
        if (ttsMicAuto.checked) { ttsSpeak.click(); }
        else { toast(t('msg_mic_heard') + text, 'success'); ttsText.focus(); }
      });
  }
  // Click = toggle; press-and-hold = talk while held, send on release.
  ttsMic.addEventListener('pointerdown', function(event){
    if (event.button !== 0) { return; }
    mic.pressedAt = performance.now();
    if (!micRecording()) { micStart(); mic.pressStarted = true; } else { mic.pressStarted = false; }
  });
  ttsMic.addEventListener('pointerup', function(){
    var held = performance.now() - mic.pressedAt;
    if (mic.pressStarted) {
      if (held >= MIC_HOLD_MS) { var wait = setInterval(function(){ if (!mic.busy) { clearInterval(wait); micStop(true); } }, 30); }
    } else {
      micStop(true);
    }
  });
  ttsMic.addEventListener('keydown', function(event){
    if (event.key !== 'Enter' && event.key !== ' ') { return; }
    event.preventDefault();
    if (micRecording()) { micStop(true); } else { micStart(); }
  });

  /* ---------- Hotkeys (while this tab is focused; saved in localStorage) ---------- */
  // A binding is {code, ctrl, alt, shift, meta}; event.code keeps it working on any keyboard layout.
  var HOTKEY_STORAGE = 'mgl_hotkeys', hotkeysReady = false;
  var HOTKEY_ACTIONS = [
    {id: 'ptt', name: 'hk_ptt', desc: 'hk_ptt_desc', hold: true, def: {code: 'Backquote'}},
    {id: 'stop', name: 'hk_stop', desc: 'hk_stop_desc', def: {code: 'KeyS', alt: true}},
    {id: 'listen', name: 'hk_listen', desc: 'hk_listen_desc', def: {code: 'KeyL', alt: true}}
  ];
  var IS_MAC = /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent);
  var hotkeys = {}, hotkeyCapture = null, pttHeld = null;
  function hotkeyDefaults(){
    var out = {};
    HOTKEY_ACTIONS.forEach(function(a){ out[a.id] = a.def ? JSON.parse(JSON.stringify(a.def)) : null; });
    return out;
  }
  function hotkeysLoad(){
    hotkeys = hotkeyDefaults();
    try {
      var saved = JSON.parse(localStorage.getItem(HOTKEY_STORAGE) || 'null');
      if (saved && typeof saved === 'object') {
        HOTKEY_ACTIONS.forEach(function(a){ if (a.id in saved) { hotkeys[a.id] = saved[a.id]; } });
      }
    } catch (e) {}
  }
  function hotkeysSave(){
    try { localStorage.setItem(HOTKEY_STORAGE, JSON.stringify(hotkeys)); } catch (e) {}
  }
  var MODIFIER_CODES = ['ShiftLeft', 'ShiftRight', 'ControlLeft', 'ControlRight', 'AltLeft', 'AltRight', 'MetaLeft', 'MetaRight', 'OSLeft', 'OSRight'];
  function hotkeyKeyName(code){
    if (/^Key[A-Z]$/.test(code)) { return code.slice(3); }
    if (/^Digit\d$/.test(code)) { return code.slice(5); }
    if (/^Numpad/.test(code)) { return 'Num ' + code.slice(6); }
    var names = {Backquote: '`', Minus: '-', Equal: '=', BracketLeft: '[', BracketRight: ']', Backslash: '\\', Semicolon: ';',
      Quote: "'", Comma: ',', Period: '.', Slash: '/', Space: 'Space', Enter: 'Enter', Tab: 'Tab', CapsLock: 'Caps Lock',
      ArrowUp: '↑', ArrowDown: '↓', ArrowLeft: '←', ArrowRight: '→', Insert: 'Ins', Delete: 'Del', Home: 'Home', End: 'End',
      PageUp: 'PgUp', PageDown: 'PgDn', IntlBackslash: '§'};
    return names[code] || code;
  }
  function hotkeyLabel(b){
    if (!b || !b.code) { return ''; }
    var parts = [];
    if (IS_MAC) {
      if (b.ctrl) { parts.push('⌃'); } if (b.alt) { parts.push('⌥'); } if (b.shift) { parts.push('⇧'); } if (b.meta) { parts.push('⌘'); }
      return parts.join('') + hotkeyKeyName(b.code);
    }
    if (b.ctrl) { parts.push('Ctrl'); } if (b.alt) { parts.push('Alt'); } if (b.shift) { parts.push('Shift'); } if (b.meta) { parts.push('Win'); }
    parts.push(hotkeyKeyName(b.code));
    return parts.join('+');
  }
  function hotkeySame(a, b){
    return !!a && !!b && a.code === b.code && !!a.ctrl === !!b.ctrl && !!a.alt === !!b.alt && !!a.shift === !!b.shift && !!a.meta === !!b.meta;
  }
  function hotkeyFromEvent(e){
    return {code: e.code, ctrl: e.ctrlKey, alt: e.altKey, shift: e.shiftKey, meta: e.metaKey};
  }
  function renderHotkeys(){
    var list = $('hotkeys-list');
    list.innerHTML = HOTKEY_ACTIONS.map(function(a){
      var b = hotkeys[a.id], capturing = hotkeyCapture === a.id;
      var key = capturing ? esc(t('hotkey_press')) : (b && b.code ? esc(hotkeyLabel(b)) : esc(t('hotkey_none')));
      return '<div class="hotkey-row' + (capturing ? ' capturing' : '') + '">'
        + '<span class="hk-text"><span class="hk-name">' + esc(t(a.name)) + '</span><span class="hk-desc">' + esc(t(a.desc)) + '</span></span>'
        + '<kbd class="' + (b && b.code || capturing ? '' : 'none') + '">' + key + '</kbd>'
        + '<button class="btn" type="button" data-hotkey-change="' + a.id + '">' + esc(t(capturing ? 'btn_hotkey_cancel' : 'btn_hotkey_change')) + '</button></div>';
    }).join('');
    var ptt = hotkeys.ptt && hotkeys.ptt.code ? ' (' + hotkeyLabel(hotkeys.ptt) + ')' : '';
    ttsMic.title = t('hint_tts_mic') + ptt;
  }
  $('hotkeys-list').addEventListener('click', function(event){
    var btn = event.target.closest('[data-hotkey-change]');
    if (!btn) { return; }
    var id = btn.getAttribute('data-hotkey-change');
    hotkeyCapture = hotkeyCapture === id ? null : id;
    renderHotkeys();
  });
  $('hotkeys-reset').addEventListener('click', function(){
    hotkeyCapture = null;
    hotkeys = hotkeyDefaults();
    hotkeysSave();
    renderHotkeys();
    toast(t('msg_hotkeys_reset'), 'success');
  });
  function hotkeyCaptureKey(e){
    e.preventDefault();
    e.stopPropagation();
    if (MODIFIER_CODES.indexOf(e.code) !== -1) { return; } // wait for the real key
    var id = hotkeyCapture;
    if (e.code === 'Escape' && !e.ctrlKey && !e.altKey && !e.metaKey && !e.shiftKey) { hotkeyCapture = null; renderHotkeys(); return; }
    if ((e.code === 'Backspace' || e.code === 'Delete') && !e.ctrlKey && !e.altKey && !e.metaKey && !e.shiftKey) {
      hotkeys[id] = null;
    } else {
      var b = hotkeyFromEvent(e);
      HOTKEY_ACTIONS.forEach(function(a){
        if (a.id !== id && hotkeySame(hotkeys[a.id], b)) {
          hotkeys[a.id] = null;
          toast(t('msg_hotkey_moved').replace('{name}', t(a.name)), 'info');
        }
      });
      hotkeys[id] = b;
    }
    hotkeyCapture = null;
    hotkeysSave();
    renderHotkeys();
  }
  function hotkeyTyping(e){
    var el = e.target;
    if (!el || el === document.body) { return false; }
    var tag = (el.tagName || '').toLowerCase();
    if (tag === 'textarea' || tag === 'select' || el.isContentEditable) { return true; }
    if (tag === 'input') {
      var type = (el.type || 'text').toLowerCase();
      return ['checkbox', 'radio', 'button', 'submit', 'range', 'color', 'file'].indexOf(type) === -1;
    }
    return false;
  }
  function hotkeysBlocked(){
    return !token || !loginScreen.classList.contains('hidden');
  }
  function pttRelease(){
    if (!pttHeld) { return; }
    pttHeld = null;
    // getUserMedia may still be pending (first use asks for permission): send once it's recording.
    var wait = setInterval(function(){ if (!mic.busy) { clearInterval(wait); micStop(true); } }, 30);
  }
  function runHotkey(id){
    if (id === 'stop') { stopAudio(null); }
    else if (id === 'listen') {
      if (listen.ws) { listenStop(false); }
      else if (!listenBot.value) { toast(t('listen_no_bots'), 'error'); }
      else { toast(t('msg_listen_starting'), 'info'); listenStart(); }
    }
  }
  document.addEventListener('keydown', function(e){
    if (hotkeyCapture) { hotkeyCaptureKey(e); return; }
    if (hotkeysBlocked() || MODIFIER_CODES.indexOf(e.code) !== -1) { return; }
    var b = hotkeyFromEvent(e);
    var action = HOTKEY_ACTIONS.filter(function(a){ return hotkeySame(hotkeys[a.id], b); })[0];
    if (!action) { return; }
    var plain = !b.ctrl && !b.alt && !b.meta;
    if (plain && hotkeyTyping(e)) { return; } // let people type normally
    e.preventDefault();
    if (e.repeat) { return; }
    if (action.hold) {
      if (pttHeld || micRecording()) { return; }
      pttHeld = e.code;
      micStart();
      return;
    }
    runHotkey(action.id);
  }, true);
  document.addEventListener('keyup', function(e){
    if (pttHeld && e.code === pttHeld) { e.preventDefault(); pttRelease(); }
  }, true);
  // Releasing the key outside the page (tab switch, alt-tab) still sends what was said.
  window.addEventListener('blur', pttRelease);
  hotkeysLoad();
  renderHotkeys();
  hotkeysReady = true;
  /* Several files: pick any number, play one, or play all in order (server-side queue). */
  var audioFilesEl = $('audio-files'), audioClear = $('audio-clear'), audioPlayLabel = $('audio-play-label');
  var AUDIO_EXT = /\.(mp3|wav|ogg|opus|m4a|aac|flac|webm|aiff)$/i;
  var audioItems = [], audioItemSeq = 0, playlistNow = null;
  function fmtSize(bytes){
    return bytes >= 1048576 ? (bytes / 1048576).toFixed(1) + ' MB' : Math.max(1, Math.round(bytes / 1024)) + ' KB';
  }
  function renderAudioFiles(){
    audioFilesEl.classList.toggle('hidden', !audioItems.length);
    audioClear.classList.toggle('hidden', !audioItems.length);
    audioPlayLabel.textContent = audioItems.length > 1 ? t('btn_play_all').replace('{n}', audioItems.length) : t('btn_play_file');
    audioFilesEl.innerHTML = audioItems.map(function(item, i){
      var playing = playlistNow && item.fileId && playlistNow.file_id === item.fileId;
      return '<div class="audio-file-row' + (playing ? ' playing' : '') + '" data-audio-item="' + item.key + '">'
        + '<span class="num">' + (playing ? '▶' : (i + 1)) + '</span>'
        + '<span class="name" title="' + esc(item.file.name) + '">' + esc(item.file.name) + '</span>'
        + '<span class="size">' + fmtSize(item.file.size) + '</span>'
        + '<button class="btn" type="button" data-audio-one="' + item.key + '" title="' + esc(t('btn_play_one')) + '"><span class="ico" data-icon="play"></span></button>'
        + '<button class="btn" type="button" data-audio-remove="' + item.key + '" title="' + esc(t('btn_remove_file')) + '"><span class="ico" data-icon="trash"></span></button>'
        + '</div>';
    }).join('');
    Array.prototype.forEach.call(audioFilesEl.querySelectorAll('[data-icon]'), function(el){
      el.innerHTML = ICONS[el.getAttribute('data-icon')] || '';
    });
  }
  audioFile.addEventListener('change', function(){
    var skipped = 0;
    Array.prototype.forEach.call(audioFile.files || [], function(file){
      if (file.size > AUDIO_MAX_BYTES || file.size === 0 || !AUDIO_EXT.test(file.name)) { skipped++; return; }
      audioItems.push({key: String(++audioItemSeq), file: file, fileId: null});
    });
    audioItems = audioItems.slice(0, 100);
    audioFile.value = ''; // so picking more files (or the same again) adds them
    if (skipped) { toast(t('err_files_skipped').replace('{n}', skipped), 'error'); }
    renderAudioFiles();
  });
  audioFilesEl.addEventListener('click', function(event){
    var one = event.target.closest('[data-audio-one]'), rm = event.target.closest('[data-audio-remove]');
    if (rm) {
      var key = rm.getAttribute('data-audio-remove');
      audioItems = audioItems.filter(function(item){ return item.key !== key; });
      renderAudioFiles();
    } else if (one) {
      var item = audioItems.filter(function(it){ return it.key === one.getAttribute('data-audio-one'); })[0];
      if (item) { playAudioItems([item]); }
    }
  });
  audioClear.addEventListener('click', function(){ audioItems = []; renderAudioFiles(); });
  function uploadAudioItem(item){
    var params = new URLSearchParams({filename: item.file.name, play: 'false'});
    var headers = {'Content-Type': 'application/octet-stream'};
    if (token) { headers['Authorization'] = 'Bearer ' + token; }
    return fetch('/api/audio/upload?' + params.toString(), {method: 'POST', headers: headers, body: item.file})
      .then(function(res){
        if (res.status === 401) { doLogout(); throw new Error(''); }
        return res.json().then(function(data){
          if (res.status !== 200 || !data || !data.file_id) { throw new Error(audioErrorText(data)); }
          item.fileId = data.file_id;
        });
      });
  }
  function playAudioItems(items, retried){
    if (!items.length) { toast(t('err_choose_file'), 'error'); return; }
    setBusy(audioPlay, audioSpinner, true);
    var todo = items.filter(function(item){ return !item.fileId; });
    var chain = Promise.resolve();
    todo.forEach(function(item, i){
      chain = chain.then(function(){
        if (todo.length > 1) { audioPlayLabel.textContent = t('msg_uploading').replace('{i}', i + 1).replace('{n}', todo.length); }
        return uploadAudioItem(item);
      });
    });
    chain.then(function(){
      return apiWithStatus('/api/audio/play-files', 'POST', {
        files: items.map(function(item){ return {file_id: item.fileId, name: item.file.name}; }),
        bot_id: audioTarget.value || null,
        volume: audioVolumeValue()
      });
    }).then(function(res){
      setBusy(audioPlay, audioSpinner, false);
      renderAudioFiles();
      if (res.status === 404 && res.data && res.data.detail && res.data.detail.missing && !retried) {
        // The server cleaned up old uploads: send those files again once.
        var missing = res.data.detail.missing;
        items.forEach(function(item){ if (missing.indexOf(item.fileId) !== -1) { item.fileId = null; } });
        playAudioItems(items, true);
        return;
      }
      if (res.status === 401) { return; }
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
      toast(items.length > 1
        ? t('msg_playlist_started').replace('{total}', res.data.total).replace('{targets}', res.data.targets)
        : t('msg_audio_playing').replace('{n}', res.data.targets).replace('{total}', res.data.targets), 'success');
    }).catch(function(err){
      setBusy(audioPlay, audioSpinner, false);
      renderAudioFiles();
      if (err && err.message) { toast(err.message, 'error'); }
    });
  }
  audioPlay.addEventListener('click', function(){ playAudioItems(audioItems.slice()); });
  function renderPlaylistStatus(playlist){
    var before = playlistNow && playlistNow.file_id, after = playlist && playlist.file_id;
    playlistNow = playlist || null;
    if (before !== after) { renderAudioFiles(); }
  }
  audioStop.addEventListener('click', function(){ stopAudio(audioTarget.value); });

  /* ---------- Music (yt-dlp: search by name, YouTube/SoundCloud/Spotify links) ---------- */
  var musicQuery = $('music-query'), musicSearchBtn = $('music-search'), musicSearchSpinner = $('music-search-spinner');
  var musicPlayBtn = $('music-play'), musicPlaySpinner = $('music-play-spinner');
  var musicPlayer = $('music-player'), musicNowEl = $('music-now'), musicQueueWrap = $('music-queue-wrap'), musicQueueEl = $('music-queue');
  var musicResultsWrap = $('music-results-wrap'), musicResultsEl = $('music-results');
  var musicTarget = $('music-target'), musicVolume = $('music-volume');
  var musicResults = [], musicHtml = '', musicErrorAt = null;
  function musicVolumeValue(){
    var v = parseFloat(musicVolume.value);
    if (!isFinite(v)) { v = 100; }
    return Math.min(Math.max(v, 0), 200) / 100;
  }
  function fmtDuration(seconds){
    if (!seconds && seconds !== 0) { return ''; }
    seconds = Math.round(seconds);
    var h = Math.floor(seconds / 3600), m = Math.floor((seconds % 3600) / 60), s = seconds % 60;
    var mm = h ? String(m).padStart(2, '0') : String(m);
    return (h ? h + ':' : '') + mm + ':' + String(s).padStart(2, '0');
  }
  function fillIcons(root){
    Array.prototype.forEach.call(root.querySelectorAll('[data-icon]'), function(el){
      el.innerHTML = ICONS[el.getAttribute('data-icon')] || '';
    });
  }
  function musicRow(opts){
    return '<div class="audio-file-row music-row' + (opts.playing ? ' playing' : '') + '">'
      + (opts.num !== undefined ? '<span class="num">' + opts.num + '</span>' : '')
      + (opts.thumb ? '<img class="thumb" alt="" loading="lazy" referrerpolicy="no-referrer" src="' + esc(opts.thumb) + '">' : '')
      + '<span class="meta"><span class="name" title="' + esc(opts.title) + '">' + esc(opts.title) + '</span>'
      + (opts.sub ? '<span class="sub">' + esc(opts.sub) + '</span>' : '') + '</span>'
      + (opts.buttons || '') + '</div>';
  }
  function iconBtn(attr, value, icon, titleKey){
    return '<button class="btn" type="button" ' + attr + '="' + value + '" title="' + esc(t(titleKey)) + '"><span class="ico" data-icon="' + icon + '"></span></button>';
  }
  function renderMusic(state){
    var now = state && state.now, queue = (state && state.queue) || [];
    var err = state && state.error;
    if (err && err.at !== musicErrorAt) {
      // First summary after page load: remember the old error without toasting it.
      if (musicErrorAt !== null || Date.now() / 1000 - err.at < 30) {
        var msg = String(err.message || '').split(' | ')[0].replace(/^Download failed:\s*/, '');
        if (msg.length > 160) { msg = msg.slice(0, 160) + '…'; }
        toast(t('err_music_failed').replace('{title}', err.title).replace('{message}', msg), 'error');
      }
      musicErrorAt = err.at;
    }
    var html = '';
    if (now) {
      var sub = now.status === 'downloading' ? t('music_downloading')
        : [fmtDuration(now.duration), now.source && now.source !== 'Youtube' && now.source !== 'YouTube' ? t('music_from').replace('{source}', now.source) : ''].filter(Boolean).join(' · ');
      html = musicRow({title: now.title, sub: sub, thumb: now.thumbnail, playing: now.status === 'playing',
        buttons: iconBtn('data-music-skip', '1', 'skip', 'btn_music_skip') + iconBtn('data-music-stop', '1', 'stop', 'btn_stop_audio')});
    }
    var queueHtml = queue.map(function(item, i){
      return musicRow({num: i + 1, title: item.title, sub: fmtDuration(item.duration),
        buttons: iconBtn('data-music-remove', i, 'trash', 'btn_music_remove')});
    }).join('');
    var key = html + '|' + queueHtml;
    if (key === musicHtml) { return; }
    musicHtml = key;
    musicPlayer.classList.toggle('hidden', !now && !queue.length);
    musicNowEl.innerHTML = html;
    musicQueueWrap.classList.toggle('hidden', !queue.length);
    musicQueueEl.innerHTML = queueHtml;
    fillIcons(musicPlayer);
  }
  function renderMusicResults(){
    musicResultsWrap.classList.toggle('hidden', !musicResults.length);
    musicResultsEl.innerHTML = musicResults.map(function(r, i){
      var sub = [r.channel, fmtDuration(r.duration)].filter(Boolean).join(' · ');
      return musicRow({title: r.title, sub: sub, thumb: r.thumbnail,
        buttons: iconBtn('data-music-now', i, 'play', 'btn_music_play_now') + iconBtn('data-music-add', i, 'plus', 'btn_music_queue')});
    }).join('');
    fillIcons(musicResultsEl);
  }
  function playMusic(body, playNow, button, spinner){
    if (button) { setBusy(button, spinner, true); }
    body.bot_id = musicTarget.value || null;
    body.volume = musicVolumeValue();
    body.play_now = playNow;
    return apiWithStatus('/api/music/play', 'POST', body).then(function(res){
      if (button) { setBusy(button, spinner, false); }
      if (res.status === 401) { return; }
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
      var title = (res.data.track && res.data.track.title) || body.query;
      toast(playNow ? t('msg_music_playing').replace('{title}', title)
        : t('msg_music_queued').replace('{n}', res.data.queued).replace('{title}', title), 'success');
      refreshStatus();
    });
  }
  function searchMusic(){
    var q = musicQuery.value.trim();
    if (!q) { toast(t('err_music_query'), 'error'); return; }
    setBusy(musicSearchBtn, musicSearchSpinner, true);
    apiWithStatus('/api/music/search', 'POST', {query: q}).then(function(res){
      setBusy(musicSearchBtn, musicSearchSpinner, false);
      if (res.status === 401) { return; }
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
      musicResults = res.data.results || [];
      renderMusicResults();
    });
  }
  musicSearchBtn.addEventListener('click', searchMusic);
  musicPlayBtn.addEventListener('click', function(){
    var q = musicQuery.value.trim();
    if (!q) { toast(t('err_music_query'), 'error'); return; }
    playMusic({query: q}, true, musicPlayBtn, musicPlaySpinner);
  });
  musicQuery.addEventListener('keydown', function(event){
    if (event.key !== 'Enter') { return; }
    event.preventDefault();
    // Enter: a link plays right away, a name shows search results.
    if (/^https?:\/\//i.test(musicQuery.value.trim())) { musicPlayBtn.click(); } else { searchMusic(); }
  });
  musicResultsEl.addEventListener('click', function(event){
    var now = event.target.closest('[data-music-now]'), add = event.target.closest('[data-music-add]');
    var btn = now || add;
    if (!btn) { return; }
    var r = musicResults[parseInt(btn.getAttribute(now ? 'data-music-now' : 'data-music-add'), 10)];
    if (!r) { return; }
    btn.disabled = true;
    playMusic({query: r.url, title: r.title, duration: r.duration}, !!now).then(function(){ btn.disabled = false; });
  });
  musicPlayer.addEventListener('click', function(event){
    var skip = event.target.closest('[data-music-skip]'), rm = event.target.closest('[data-music-remove]');
    if (event.target.closest('[data-music-stop]')) {
      stopAudio(musicTarget.value);
    } else if (skip) {
      api('/api/music/skip', 'POST').then(function(data){ if (data && data.success) { toast(t('msg_music_skipped'), 'success'); refreshStatus(); } });
    } else if (rm) {
      api('/api/music/remove', 'POST', {index: parseInt(rm.getAttribute('data-music-remove'), 10)}).then(function(){ refreshStatus(); });
    }
  });

  /* ---------- Tabs ---------- */
  var TAB_STORAGE_KEY = 'mgl_active_tab';
  var TAB_NAMES = ['control', 'tools', 'messages', 'tokens', 'log', 'hotkeys', 'settings'];
  var tabButtons = Array.prototype.slice.call(document.querySelectorAll('.tab-btn'));
  var tabPanels = {
    control: $('panel-control'),
    tools: $('panel-tools'),
    messages: $('panel-messages'),
    tokens: $('panel-tokens'),
    log: $('panel-log'),
    hotkeys: $('panel-hotkeys'),
    settings: $('panel-settings')
  };
  var tabButtonsByName = {};
  tabButtons.forEach(function(btn){ tabButtonsByName[btn.getAttribute('data-tab')] = btn; });
  function savedTabName(){
    try {
      var saved = localStorage.getItem(TAB_STORAGE_KEY);
      return TAB_NAMES.indexOf(saved) !== -1 ? saved : 'control';
    } catch (err) { return 'control'; }
  }
  function scrollLogToBottom(){
    if (!logConsole) { return; }
    logConsole.scrollTop = logConsole.scrollHeight;
    if (window.requestAnimationFrame) {
      window.requestAnimationFrame(function(){ logConsole.scrollTop = logConsole.scrollHeight; });
    }
  }
  function ensureTokenPanelOpen(){
    if (!tokenBody || !tokenBody.classList.contains('hidden')) { return; }
    tokenBody.classList.remove('hidden');
    if (tokenHead) {
      tokenHead.classList.add('open');
      tokenHead.setAttribute('aria-expanded', 'true');
    }
    if (token && !isTokenExpired(token)) { loadTokens(); }
  }
  var currentTab = null;
  function activateTab(name){
    var active = TAB_NAMES.indexOf(name) !== -1 ? name : 'control';
    TAB_NAMES.forEach(function(tabName){
      var selected = tabName === active;
      var btn = tabButtonsByName[tabName];
      if (btn) {
        btn.setAttribute('aria-selected', selected ? 'true' : 'false');
        btn.tabIndex = selected ? 0 : -1;
      }
      var panel = tabPanels[tabName];
      if (panel) { panel.hidden = !selected; }
    });
    try { localStorage.setItem(TAB_STORAGE_KEY, active); } catch (err) {}
    Array.prototype.forEach.call(document.querySelectorAll('[data-tab-link]'), function(link){
      link.setAttribute('aria-current', link.getAttribute('data-tab-link') === active ? 'page' : 'false');
    });
    if (active !== currentTab) { window.scrollTo(0, 0); }
    currentTab = active;
    syncNavTools();
    if (active === 'log') { scrollLogToBottom(); }
    if (active === 'tokens') { ensureTokenPanelOpen(); }
    if (active === 'messages') { inboxOnShow(); }
    return active;
  }
  tabButtons.forEach(function(btn){
    btn.addEventListener('click', function(){ activateTab(btn.getAttribute('data-tab')); });
  });
  var tabList = document.querySelector('.tab-bar');
  if (tabList) {
    tabList.addEventListener('keydown', function(event){
      var keys = ['ArrowRight', 'ArrowLeft', 'ArrowDown', 'ArrowUp', 'Home', 'End'];
      if (keys.indexOf(event.key) === -1) { return; }
      var navNames = TAB_NAMES.filter(function(n){ return tabButtonsByName[n]; });
      var focusedName = document.activeElement && document.activeElement.getAttribute('data-tab');
      var current = navNames.indexOf(focusedName);
      if (current === -1) { return; }
      var next = current;
      if (event.key === 'ArrowRight' || event.key === 'ArrowDown') { next = (current + 1) % navNames.length; }
      else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') { next = (current - 1 + navNames.length) % navNames.length; }
      else if (event.key === 'Home') { next = 0; }
      else if (event.key === 'End') { next = navNames.length - 1; }
      event.preventDefault();
      activateTab(navNames[next]);
      var btn = tabButtonsByName[navNames[next]];
      if (btn) { btn.focus(); }
    });
  }

  /* ---------- Listen in (hear what a bot hears) ---------- */
  var listenBot = $('listen-bot'), listenBtn = $('listen-btn'), listenBtnLabel = $('listen-btn-label'), listenSpinner = $('listen-spinner');
  var listenVolume = $('listen-volume'), listenSpeakersEl = $('listen-speakers'), listenStatus = $('listen-status');
  // LISTEN_BUFFER is the starting jitter buffer; it grows per speaker (up to
  // LISTEN_BUFFER_MAX) whenever that speaker's audio runs dry mid-sentence.
  var LISTEN_RATE = 24000, LISTEN_BUFFER = 0.12, LISTEN_BUFFER_MAX = 0.4, LISTEN_FADE = 96;
  var listen = {ws: null, ctx: null, gain: null, limiter: null, speakers: {}, order: [], botId: null, timer: null};
  try { listenVolume.value = localStorage.getItem('mgl_listen_volume') || '100'; } catch (e) {}
  function renderListenBots(bots){
    var current = listenBot.value || listen.botId || '';
    var inVoice = bots.filter(function(bot){ return bot.id && bot.ready && bot.is_in_voice; });
    var html = inVoice.length ? inVoice.map(function(bot){
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var where = bot.channel_name ? ' — ' + bot.channel_name : '';
      return '<option value="' + esc(bot.id) + '">' + esc(name + where) + '</option>';
    }).join('') : '<option value="">' + esc(t('listen_no_bots')) + '</option>';
    if (listenBot.getAttribute('data-html') !== html) {
      listenBot.innerHTML = html;
      listenBot.setAttribute('data-html', html);
    }
    listenBot.value = current;
    if (!listenBot.value && inVoice.length) { listenBot.value = String(inVoice[0].id); }
    if (!listen.ws) { listenBtn.disabled = !inVoice.length; }
    listen.bots = bots;
    renderListenVideo();
  }
  /* People with camera / Go Live on in the selected bot's channel. Buttons only
     exist while that video is on, so they vanish as soon as someone turns it off. */
  var listenVideoEl = $('listen-video'), listenVideoList = $('listen-video-list');
  var watch = {ws: null, botId: null, userId: null, kind: null, url: null, gotFrame: false};
  function liveVideoFor(botId){
    var bots = listen.bots || [];
    var ours = {};
    bots.forEach(function(b){ if (b.user && b.user.id) { ours[String(b.user.id)] = true; } });
    var bot = bots.filter(function(b){ return String(b.id) === String(botId); })[0];
    return ((bot && bot.live_video) || []).filter(function(v){ return !ours[String(v.user_id)]; });
  }
  function renderListenVideo(){
    var botId = watch.ws ? watch.botId : listenBot.value;
    var live = liveVideoFor(botId);
    if (watch.ws) {
      var still = live.some(function(v){ return v.user_id === watch.userId && (watch.kind === 'stream' ? v.stream : v.camera); });
      if (!still) { watchStop(); toast(t('watch_ended'), 'info'); }
    }
    live = liveVideoFor(listenBot.value);
    listenVideoEl.classList.toggle('hidden', !live.length);
    var html = live.map(function(v){
      var av = v.avatar_url ? '<img class="av" alt="" src="' + esc(v.avatar_url) + '">' : '<span class="av">' + esc(String(v.name || '?').charAt(0).toUpperCase()) + '</span>';
      var btns = '';
      if (v.camera) { btns += '<button class="btn btn-sm" type="button" data-watch-user="' + esc(v.user_id) + '" data-watch-kind="camera"><span class="ico" data-icon="cam"></span>' + esc(t('btn_watch_camera')) + '</button>'; }
      if (v.stream) { btns += '<button class="btn btn-sm" type="button" data-watch-user="' + esc(v.user_id) + '" data-watch-kind="stream"><span class="ico" data-icon="screen"></span>' + esc(t('btn_watch_stream')) + '</button>'; }
      return '<div class="listen-speaker"><span class="live-dot"></span>' + av + '<span class="name">' + esc(v.name || v.user_id) + '</span><span class="btns">' + btns + '</span></div>';
    }).join('');
    if (listenVideoList.getAttribute('data-html') !== html) {
      listenVideoList.innerHTML = html;
      listenVideoList.setAttribute('data-html', html);
      Array.prototype.forEach.call(listenVideoList.querySelectorAll('[data-icon]'), function(el){
        el.innerHTML = ICONS[el.getAttribute('data-icon')] || '';
      });
    }
  }
  function setListenStatus(key, cls){
    if (!key) { listenStatus.classList.add('hidden'); return; }
    listenStatus.textContent = t(key);
    listenStatus.className = 'badge ' + (cls || 'badge-connecting');
  }
  function renderListenSpeakers(){
    if (!listen.ws) { listenSpeakersEl.innerHTML = ''; return; }
    if (!listen.order.length) { listenSpeakersEl.innerHTML = '<span class="muted">' + esc(t('listen_waiting')) + '</span>'; return; }
    listenSpeakersEl.innerHTML = listen.order.map(function(uid){
      var sp = listen.speakers[uid];
      var av = sp.avatar_url ? '<img class="av" alt="" src="' + esc(sp.avatar_url) + '">' : '<span class="av">' + esc(String(sp.name || '?').charAt(0).toUpperCase()) + '</span>';
      return '<div class="listen-speaker' + (sp.muted ? ' muted' : '') + '" data-listen-user="' + esc(uid) + '">' + av
        + '<span class="name">' + esc(sp.name || uid) + (sp.is_bot ? ' <span class="tag">' + esc(t('listen_bot_tag')) + '</span>' : '') + '</span>'
        + '<button class="btn btn-sm mute" type="button" data-listen-mute="' + esc(uid) + '">' + esc(t(sp.muted ? 'listen_unmute' : 'listen_mute')) + '</button></div>';
    }).join('');
  }
  function listenSpeaker(uid){
    var sp = listen.speakers[uid];
    if (!sp) {
      sp = listen.speakers[uid] = {name: uid, next: 0, last: 0, delay: LISTEN_BUFFER, muted: false, gain: listen.ctx.createGain()};
      sp.gain.connect(listen.gain);
      listen.order.push(uid);
      renderListenSpeakers();
    }
    return sp;
  }
  function listenPlay(buf){
    // A message holds one or more records: type(1) + user id(8) + byte length(2) + PCM.
    var view = new DataView(buf), off = 0;
    while (off + 11 <= buf.byteLength) {
      if (view.getUint8(off) !== 1) { return; }
      var uid = view.getBigUint64(off + 1).toString();
      var len = view.getUint16(off + 9);
      off += 11;
      if (off + len > buf.byteLength) { return; }
      if (len >= 2) { listenSchedule(uid, new Int16Array(buf.slice(off, off + (len & ~1)))); }
      off += len;
    }
  }
  function listenSchedule(uid, pcm){
    var ctx = listen.ctx, sp = listenSpeaker(uid);
    var audio = ctx.createBuffer(1, pcm.length, LISTEN_RATE);
    var data = audio.getChannelData(0);
    for (var i = 0; i < pcm.length; i++) { data[i] = pcm[i] / 32768; }
    var now = ctx.currentTime, wall = performance.now();
    if (sp.next < now + 0.01) {
      // Ran dry. If it happened mid-speech the network is jittery: buffer more.
      if (sp.last && wall - sp.last < 400) { sp.delay = Math.min(sp.delay + 0.04, LISTEN_BUFFER_MAX); }
      sp.next = now + sp.delay;
      // Fade in so restarting after a gap doesn't click.
      var fade = Math.min(LISTEN_FADE, data.length);
      for (var j = 0; j < fade; j++) { data[j] *= j / fade; }
    } else if (sp.next > now + sp.delay + 0.5) {
      sp.next = now + sp.delay; // drifted too far ahead: catch up
    }
    var src = ctx.createBufferSource();
    src.buffer = audio;
    src.connect(sp.gain);
    src.start(sp.next);
    sp.next += audio.duration;
    sp.last = wall;
  }
  function listenTick(){
    var now = performance.now();
    Array.prototype.forEach.call(listenSpeakersEl.querySelectorAll('[data-listen-user]'), function(row){
      var sp = listen.speakers[row.getAttribute('data-listen-user')];
      row.classList.toggle('talking', !!sp && !sp.muted && now - sp.last < 250);
    });
  }
  function listenUpdateButton(){
    var on = !!listen.ws;
    listenBtnLabel.textContent = t(on ? 'btn_listen_stop' : 'btn_listen_start');
    listenBtn.classList.toggle('btn-primary', !on);
    listenBtn.classList.toggle('btn-danger', on);
    listenBot.disabled = on;
  }
  function listenStop(silent){
    var ws = listen.ws;
    listen.ws = null;
    if (ws) {
      try { ws.send(JSON.stringify({type: 'stop'})); } catch (e) {}
      try { ws.close(); } catch (e) {}
    }
    if (listen.timer) { clearInterval(listen.timer); listen.timer = null; }
    if (listen.ctx) { try { listen.ctx.close(); } catch (e) {} }
    listen.ctx = null; listen.gain = null; listen.limiter = null; listen.speakers = {}; listen.order = [];
    setBusy(listenBtn, listenSpinner, false);
    setListenStatus(null);
    listenUpdateButton();
    renderListenSpeakers();
    if (!silent) { toast(t('listen_ended'), 'success'); }
  }
  function listenStart(){
    var botId = listenBot.value;
    if (!botId) { toast(t('listen_no_bots'), 'error'); return; }
    var Ctx = window.AudioContext || window.webkitAudioContext;
    if (!Ctx) { toast('Web Audio is not supported in this browser.', 'error'); return; }
    try { listen.ctx = new Ctx({latencyHint: 'playback'}); } catch (e) { listen.ctx = new Ctx(); }
    listen.gain = listen.ctx.createGain();
    listen.gain.gain.value = (parseFloat(listenVolume.value) || 100) / 100;
    // Several people talking at once sum past full scale and clip into
    // harsh noise; a fast limiter keeps the mix clean.
    var lim = listen.limiter = listen.ctx.createDynamicsCompressor();
    lim.threshold.value = -6; lim.knee.value = 4; lim.ratio.value = 20;
    lim.attack.value = 0.002; lim.release.value = 0.2;
    listen.gain.connect(lim);
    lim.connect(listen.ctx.destination);
    listen.botId = botId; listen.speakers = {}; listen.order = [];
    var proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
    var ws = new WebSocket(proto + location.host + '/ws/listen');
    ws.binaryType = 'arraybuffer';
    listen.ws = ws;
    setBusy(listenBtn, listenSpinner, true);
    listenBtn.disabled = false;
    setListenStatus('listen_connecting');
    listenUpdateButton();
    ws.onopen = function(){
      ws.send(JSON.stringify({type: 'auth', token: token}));
      ws.send(JSON.stringify({type: 'listen', bot_id: botId}));
    };
    ws.onmessage = function(event){
      if (listen.ws !== ws) { return; }
      if (typeof event.data !== 'string') { listenPlay(event.data); return; }
      var msg; try { msg = JSON.parse(event.data); } catch (e) { return; }
      if (msg.type === 'ready') {
        setBusy(listenBtn, listenSpinner, false);
        setListenStatus('listen_live', 'badge-voice');
        renderListenSpeakers();
        listen.timer = setInterval(listenTick, 120);
      } else if (msg.type === 'speaker') {
        var sp = listenSpeaker(String(msg.user_id));
        sp.name = msg.name; sp.avatar_url = msg.avatar_url; sp.is_bot = msg.is_bot;
        renderListenSpeakers();
      } else if (msg.type === 'error') {
        toast(msg.message || t('err_request_failed'), 'error');
        listenStop(true);
      }
    };
    ws.onclose = function(){ if (listen.ws === ws) { listenStop(false); } };
    renderListenSpeakers();
  }
  listenBtn.addEventListener('click', function(){ if (listen.ws) { listenStop(false); } else { listenStart(); } });
  listenVolume.addEventListener('input', function(){
    if (listen.gain) { listen.gain.gain.value = (parseFloat(listenVolume.value) || 0) / 100; }
    try { localStorage.setItem('mgl_listen_volume', listenVolume.value); } catch (e) {}
  });
  listenSpeakersEl.addEventListener('click', function(event){
    var btn = event.target.closest('[data-listen-mute]');
    if (!btn) { return; }
    var sp = listen.speakers[btn.getAttribute('data-listen-mute')];
    if (!sp) { return; }
    sp.muted = !sp.muted;
    sp.gain.gain.value = sp.muted ? 0 : 1;
    renderListenSpeakers();
  });

  /* ---------- Watch camera / stream ---------- */
  var watchModal = $('watch-modal'), watchTitle = $('watch-title'), watchStatus = $('watch-status');
  var watchImg = $('watch-img'), watchMsg = $('watch-msg'), watchStage = $('watch-stage');
  function watchSetStatus(key, cls){
    watchStatus.textContent = t(key);
    watchStatus.className = 'badge ' + (cls || 'badge-connecting');
  }
  function watchStop(){
    var ws = watch.ws;
    watch.ws = null;
    if (ws) {
      try { ws.send(JSON.stringify({type: 'stop'})); } catch (e) {}
      try { ws.close(); } catch (e) {}
    }
    if (document.fullscreenElement === watchStage && document.exitFullscreen) { document.exitFullscreen().catch(function(){}); }
    if (watch.url) { URL.revokeObjectURL(watch.url); watch.url = null; }
    watchImg.removeAttribute('src');
    closeModal(watchModal);
  }
  function watchStart(botId, userId, kind){
    if (watch.ws) { watchStop(); }
    var entry = liveVideoFor(botId).filter(function(v){ return v.user_id === userId; })[0] || {};
    watch.botId = botId; watch.userId = userId; watch.kind = kind; watch.gotFrame = false;
    watchTitle.textContent = t(kind === 'stream' ? 'watch_stream_of' : 'watch_camera_of') + (entry.name || userId);
    watchSetStatus('watch_connecting');
    watchMsg.textContent = t('watch_connecting');
    watchMsg.classList.remove('hidden');
    watchModal.classList.remove('hidden');
    var proto = location.protocol === 'https:' ? 'wss://' : 'ws://';
    var ws = new WebSocket(proto + location.host + '/ws/watch');
    ws.binaryType = 'blob';
    watch.ws = ws;
    ws.onopen = function(){
      ws.send(JSON.stringify({type: 'auth', token: token}));
      ws.send(JSON.stringify({type: 'watch', bot_id: botId, user_id: userId, kind: kind}));
    };
    ws.onmessage = function(event){
      if (watch.ws !== ws) { return; }
      if (typeof event.data !== 'string') {
        var url = URL.createObjectURL(event.data);
        var old = watch.url;
        watch.url = url;
        watchImg.src = url;
        if (old) { setTimeout(function(){ URL.revokeObjectURL(old); }, 1000); }
        if (!watch.gotFrame) { watch.gotFrame = true; watchMsg.classList.add('hidden'); }
        return;
      }
      var msg; try { msg = JSON.parse(event.data); } catch (e) { return; }
      if (msg.type === 'ready') {
        watchSetStatus('watch_live', 'badge-voice');
        if (!watch.gotFrame) { watchMsg.textContent = t('watch_waiting'); }
      } else if (msg.type === 'waiting') {
        if (!watch.gotFrame) { watchMsg.textContent = t('watch_no_picture'); }
      } else if (msg.type === 'ended') {
        toast(t('watch_ended'), 'info');
        watchStop();
      } else if (msg.type === 'error') {
        toast(msg.message || t('err_request_failed'), 'error');
        watchStop();
      }
    };
    ws.onclose = function(){ if (watch.ws === ws) { watchStop(); } };
  }
  listenVideoList.addEventListener('click', function(event){
    var btn = event.target.closest('[data-watch-user]');
    if (!btn) { return; }
    var uid = btn.getAttribute('data-watch-user'), kind = btn.getAttribute('data-watch-kind');
    if (watch.ws && watch.userId === uid && watch.kind === kind) { return; } // already open (double click)
    watchStart(listenBot.value, uid, kind);
  });
  listenBot.addEventListener('change', renderListenVideo);
  $('watch-close').addEventListener('click', watchStop);
  $('watch-full').addEventListener('click', function(){
    if (document.fullscreenElement) { document.exitFullscreen().catch(function(){}); }
    else if (watchStage.requestFullscreen) { watchStage.requestFullscreen().catch(function(){}); }
  });
  watchModal.addEventListener('click', function(event){ if (event.target === watchModal) { watchStop(); } });

  /* ---------- Messages (DM inbox) ---------- */
  var inboxBotsEl = $('inbox-bots'), inboxConvosEl = $('inbox-convos'), inboxMessagesEl = $('inbox-messages');
  var inboxHead = $('inbox-thread-head'), inboxInput = $('inbox-input'), inboxSend = $('inbox-send'), inboxSpinner = $('inbox-spinner');
  var inboxSearch = $('inbox-search'), inboxTabBadge = $('inbox-tab-badge');
  var INBOX_BOT_KEY = 'mgl_inbox_bot';
  var inbox = {
    bots: [], bot: null, convos: [], channel: null, messages: [], hasMore: false, loading: false,
    unread: {}  // botId -> {channelId: count}
  };
  try { inbox.bot = localStorage.getItem(INBOX_BOT_KEY); } catch (e) {}

  function inboxInitials(name){
    var parts = String(name || '?').trim().split(/\s+/);
    return esc(((parts[0] || '?')[0] + (parts[1] ? parts[1][0] : '')).toUpperCase());
  }
  function inboxAvatar(url, name, cls){
    if (url) { return '<img class="' + (cls || 'av') + '" alt="" loading="lazy" src="' + esc(url) + '">'; }
    return '<span class="' + (cls || 'av') + '">' + inboxInitials(name) + '</span>';
  }
  function inboxTime(ts, withDate){
    if (!ts) { return ''; }
    var d = new Date(ts * 1000), now = new Date();
    var hm = ('0' + d.getHours()).slice(-2) + ':' + ('0' + d.getMinutes()).slice(-2);
    var sameDay = d.toDateString() === now.toDateString();
    if (sameDay && !withDate) { return hm; }
    var date = ('0' + d.getDate()).slice(-2) + '.' + ('0' + (d.getMonth() + 1)).slice(-2) + (d.getFullYear() !== now.getFullYear() ? '.' + d.getFullYear() : '');
    return withDate ? date + ' ' + hm : date;
  }
  function inboxUnreadFor(botId, channelId){
    var b = inbox.unread[botId] || {};
    if (channelId) { return b[channelId] || 0; }
    var n = 0; for (var k in b) { n += b[k]; } return n;
  }
  function inboxTotalUnread(){
    var n = 0; for (var b in inbox.unread) { n += inboxUnreadFor(b); } return n;
  }
  function inboxUpdateTabBadge(){
    var n = inboxTotalUnread();
    inboxTabBadge.textContent = n > 99 ? '99+' : n;
    inboxTabBadge.classList.toggle('hidden', n === 0);
    var bottomBadge = $('bottom-inbox-badge');
    if (bottomBadge) { bottomBadge.textContent = inboxTabBadge.textContent; bottomBadge.classList.toggle('hidden', n === 0); }
  }
  function renderInboxBots(bots){
    inbox.bots = bots.filter(function(bot){ return bot.id && bot.ready; });
    if (!inbox.bots.length) { inboxBotsEl.innerHTML = '<span class="muted">' + esc(t('inbox_no_bots')) + '</span>'; return; }
    inboxBotsEl.innerHTML = inbox.bots.map(function(bot){
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var unread = inboxUnreadFor(String(bot.id));
      return '<button type="button" class="inbox-item' + (String(bot.id) === inbox.bot ? ' active' : '') + '" data-inbox-bot="' + esc(bot.id) + '">'
        + inboxAvatar(user.avatar_url, name) + '<span class="meta"><span class="title">' + esc(name) + '</span>'
        + '<span class="sub">' + esc(user.username || '') + '</span></span>'
        + (unread ? '<span class="inbox-badge">' + unread + '</span>' : '') + '</button>';
    }).join('');
  }
  function renderInboxConvos(){
    if (!inbox.bot) { inboxConvosEl.innerHTML = '<span class="muted">' + esc(t('inbox_pick_bot')) + '</span>'; return; }
    var q = inboxSearch.value.trim().toLowerCase();
    var list = inbox.convos.filter(function(c){ return !q || String(c.name).toLowerCase().indexOf(q) !== -1; });
    if (!list.length) { inboxConvosEl.innerHTML = '<span class="muted">' + esc(t('inbox_no_convos')) + '</span>'; return; }
    inboxConvosEl.innerHTML = list.map(function(c){
      var unread = inboxUnreadFor(inbox.bot, c.channel_id);
      var sub = c.type === 'group' ? t('inbox_group') + ' · ' + (c.recipients || []).length : ((c.recipients[0] || {}).username || '');
      return '<button type="button" class="inbox-item' + (inbox.channel && inbox.channel.channel_id === c.channel_id ? ' active' : '') + '" data-inbox-channel="' + esc(c.channel_id) + '">'
        + inboxAvatar(c.avatar_url, c.name) + '<span class="meta"><span class="title">' + esc(c.name) + '</span>'
        + '<span class="sub">' + esc(sub) + (c.last_message_at ? ' · ' + esc(inboxTime(c.last_message_at)) : '') + '</span></span>'
        + (unread ? '<span class="inbox-badge">' + unread + '</span>' : '') + '</button>';
    }).join('');
  }
  function inboxLinkify(text){
    return esc(text).replace(/(https?:\/\/[^\s<]+)/g, '<a href="$1" target="_blank" rel="noopener noreferrer">$1</a>');
  }
  function inboxMessageHtml(m, prev){
    var first = !prev || prev.author.id !== m.author.id || (m.created_at - prev.created_at) > 300;
    var day = !prev || new Date(prev.created_at * 1000).toDateString() !== new Date(m.created_at * 1000).toDateString();
    var html = day ? '<div class="inbox-day">' + esc(inboxTime(m.created_at, true).split(' ')[0]) + '</div>' : '';
    var att = (m.attachments || []).map(function(a){
      if (a.content_type && a.content_type.indexOf('image/') === 0) {
        return '<a href="' + esc(a.url) + '" target="_blank" rel="noopener noreferrer"><img alt="" loading="lazy" src="' + esc(a.url) + '"></a>';
      }
      return '<a class="file" href="' + esc(a.url) + '" target="_blank" rel="noopener noreferrer">📎 ' + esc(a.filename) + '</a>';
    }).join('');
    var extras = [];
    (m.stickers || []).forEach(function(name){ extras.push('[' + t('inbox_sticker') + ': ' + name + ']'); });
    if (m.embeds) { extras.push('[' + m.embeds + ' ' + t('inbox_embed') + ']'); }
    html += '<div class="msg' + ((first || day) ? ' first' : '') + '" data-msg="' + esc(m.id) + '">'
      + ((first || day) ? inboxAvatar(m.author.avatar_url, m.author.name) : '<span class="av-gap"></span>')
      + '<div class="body">'
      + ((first || day) ? '<div class="who' + (m.is_self ? ' self' : '') + '">' + esc(m.author.name) + '<span class="when">' + esc(inboxTime(m.created_at, true)) + (m.edited ? ' (edited)' : '') + '</span></div>' : '')
      + (m.content ? '<div class="text">' + inboxLinkify(m.content) + '</div>' : '')
      + (att ? '<div class="att">' + att + '</div>' : '')
      + (extras.length ? '<div class="extra">' + esc(extras.join(' ')) + '</div>' : '')
      + '</div></div>';
    return html;
  }
  function renderInboxThread(keepScroll){
    var c = inbox.channel;
    if (!c) {
      inboxHead.innerHTML = '<h2>' + esc(t('inbox_no_chat')) + '</h2>';
      inboxMessagesEl.innerHTML = '';
      inboxInput.disabled = true; inboxSend.disabled = true;
      return;
    }
    inboxHead.innerHTML = inboxAvatar(c.avatar_url, c.name) + '<h2>' + esc(c.name) + '</h2>';
    var prevHeight = inboxMessagesEl.scrollHeight, prevTop = inboxMessagesEl.scrollTop;
    var html = inbox.hasMore ? '<button id="inbox-older" class="btn btn-sm inbox-older" type="button">' + esc(t('inbox_load_older')) + '</button>' : '';
    if (!inbox.messages.length) { html += '<span class="muted">' + esc(t('inbox_empty_chat')) + '</span>'; }
    inbox.messages.forEach(function(m, i){ html += inboxMessageHtml(m, inbox.messages[i - 1]); });
    inboxMessagesEl.innerHTML = html;
    if (keepScroll) { inboxMessagesEl.scrollTop = inboxMessagesEl.scrollHeight - prevHeight + prevTop; }
    else { inboxMessagesEl.scrollTop = inboxMessagesEl.scrollHeight; }
    inboxInput.disabled = false; inboxSend.disabled = false;
  }
  function inboxSelectBot(botId){
    if (inbox.bot !== botId) { inbox.channel = null; inbox.messages = []; renderInboxThread(); }
    inbox.bot = botId;
    try { localStorage.setItem(INBOX_BOT_KEY, botId); } catch (e) {}
    renderInboxBots(inbox.bots.length ? inbox.bots : []);
    inboxLoadConvos();
  }
  function inboxLoadConvos(){
    if (!inbox.bot) { renderInboxConvos(); return; }
    var botId = inbox.bot;
    apiWithStatus('/api/bots/' + encodeURIComponent(botId) + '/dms', 'GET').then(function(res){
      if (botId !== inbox.bot) { return; }
      if (res.status !== 200 || !res.data) { inbox.convos = []; renderInboxConvos(); toast(audioErrorText(res.data), 'error'); return; }
      inbox.convos = res.data.channels || [];
      renderInboxConvos();
    });
  }
  function inboxOpenChannel(channelId){
    var c = inbox.convos.filter(function(x){ return x.channel_id === channelId; })[0];
    if (!c) { return; }
    inbox.channel = c; inbox.messages = []; inbox.hasMore = false;
    if (inbox.unread[inbox.bot]) { delete inbox.unread[inbox.bot][channelId]; }
    inboxUpdateTabBadge(); renderInboxConvos(); renderInboxBots(inbox.bots);
    inboxHead.innerHTML = inboxAvatar(c.avatar_url, c.name) + '<h2>' + esc(c.name) + '</h2>';
    inboxMessagesEl.innerHTML = '<span class="spinner"></span>';
    inboxFetch(null);
  }
  function inboxFetch(before){
    if (inbox.loading || !inbox.channel) { return; }
    inbox.loading = true;
    var botId = inbox.bot, channelId = inbox.channel.channel_id;
    var url = '/api/bots/' + encodeURIComponent(botId) + '/dms/' + channelId + '/messages?limit=50' + (before ? '&before=' + before : '');
    apiWithStatus(url, 'GET').then(function(res){
      inbox.loading = false;
      if (botId !== inbox.bot || !inbox.channel || channelId !== inbox.channel.channel_id) { return; }
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); renderInboxThread(); return; }
      var older = res.data.messages || [];
      inbox.messages = before ? older.concat(inbox.messages) : older;
      inbox.hasMore = !!res.data.has_more;
      renderInboxThread(!!before);
      if (!before) { setTimeout(function(){ inboxInput.focus(); }, 0); }
    });
  }
  function inboxSendMessage(){
    var text = inboxInput.value.trim();
    if (!text || !inbox.channel) { return; }
    var botId = inbox.bot, channelId = inbox.channel.channel_id;
    setBusy(inboxSend, inboxSpinner, true);
    apiWithStatus('/api/bots/' + encodeURIComponent(botId) + '/dms/' + channelId + '/send', 'POST', {message: text}).then(function(res){
      setBusy(inboxSend, inboxSpinner, false);
      if (res.status !== 200 || !res.data || !res.data.success) { toast(audioErrorText(res.data), 'error'); return; }
      inboxInput.value = '';
      inboxOnEvent({bot_id: botId, channel: inbox.channel, message: res.data.message});
      inboxInput.focus();
    });
  }
  function inboxOnEvent(ev){
    if (!ev || !ev.message || !ev.channel) { return; }
    var botId = String(ev.bot_id), ch = ev.channel, m = ev.message;
    var viewing = inbox.bot === botId && inbox.channel && inbox.channel.channel_id === ch.channel_id
      && tabPanels.messages && !tabPanels.messages.hidden && !document.hidden;
    if (inbox.bot === botId) {
      var existing = inbox.convos.filter(function(c){ return c.channel_id === ch.channel_id; })[0];
      inbox.convos = inbox.convos.filter(function(c){ return c.channel_id !== ch.channel_id; });
      inbox.convos.unshift(existing ? Object.assign(existing, {last_message_id: m.id, last_message_at: m.created_at}) : ch);
    }
    if (inbox.bot === botId && inbox.channel && inbox.channel.channel_id === ch.channel_id) {
      var dup = inbox.messages.some(function(x){ return x.id === m.id; });
      if (!dup) {
        var atBottom = inboxMessagesEl.scrollHeight - inboxMessagesEl.scrollTop - inboxMessagesEl.clientHeight < 80;
        inbox.messages.push(m);
        renderInboxThread(!atBottom && !m.is_self);
      }
    }
    if (!m.is_self && !viewing) {
      inbox.unread[botId] = inbox.unread[botId] || {};
      inbox.unread[botId][ch.channel_id] = (inbox.unread[botId][ch.channel_id] || 0) + 1;
      var bot = inbox.bots.filter(function(b){ return String(b.id) === botId; })[0];
      var botName = bot ? ((bot.user || {}).display_name || (bot.user || {}).username || bot.token_masked) : botId;
      toast(t('inbox_new_dm').replace('{bot}', botName).replace('{who}', m.author.name), 'success');
    }
    inboxUpdateTabBadge();
    renderInboxConvos();
    renderInboxBots(inbox.bots);
  }
  function inboxOnShow(){
    if (!inbox.bot || !inbox.bots.some(function(b){ return String(b.id) === inbox.bot; })) {
      if (inbox.bots.length) { inboxSelectBot(String(inbox.bots[0].id)); }
      return;
    }
    if (!inbox.convos.length) { inboxLoadConvos(); }
    if (inbox.channel && inbox.unread[inbox.bot] && inbox.unread[inbox.bot][inbox.channel.channel_id]) {
      delete inbox.unread[inbox.bot][inbox.channel.channel_id];
      inboxUpdateTabBadge(); renderInboxConvos(); renderInboxBots(inbox.bots);
    }
  }
  inboxBotsEl.addEventListener('click', function(event){
    var btn = event.target.closest('[data-inbox-bot]');
    if (btn) { inboxSelectBot(btn.getAttribute('data-inbox-bot')); }
  });
  inboxConvosEl.addEventListener('click', function(event){
    var btn = event.target.closest('[data-inbox-channel]');
    if (btn) { inboxOpenChannel(btn.getAttribute('data-inbox-channel')); }
  });
  inboxMessagesEl.addEventListener('click', function(event){
    if (event.target.closest('#inbox-older') && inbox.messages.length) { inboxFetch(inbox.messages[0].id); }
  });
  $('inbox-refresh').addEventListener('click', function(){
    inboxLoadConvos();
    if (inbox.channel) { inboxFetch(null); }
  });
  inboxSearch.addEventListener('input', renderInboxConvos);
  inboxSend.addEventListener('click', inboxSendMessage);
  inboxInput.addEventListener('keydown', function(event){
    if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) { event.preventDefault(); inboxSendMessage(); }
  });

  /* ---------- Direct message ---------- */
  var dmBot = $('dm-bot'), dmUser = $('dm-user'), dmMessage = $('dm-message'), dmSend = $('dm-send'), dmSpinner = $('dm-spinner');
  function renderDmBots(bots){
    var current = dmBot.value;
    var ready = bots.filter(function(bot){ return bot.id && bot.ready; });
    var html = ready.length ? ready.map(function(bot){
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      return '<option value="' + esc(bot.id) + '">' + esc(name) + '</option>';
    }).join('') : '<option value="">' + esc(t('dm_no_bots')) + '</option>';
    if (dmBot.getAttribute('data-html') !== html) {
      dmBot.innerHTML = html;
      dmBot.setAttribute('data-html', html);
    }
    dmBot.value = current;
    if (!dmBot.value && ready.length) { dmBot.value = String(ready[0].id); }
    dmSend.disabled = !ready.length;
  }
  dmUser.addEventListener('input', function(){ dmUser.classList.remove('invalid'); });
  dmSend.addEventListener('click', function(){
    var userId = dmUser.value.trim();
    var message = dmMessage.value.trim();
    if (!/^\d{17,20}$/.test(userId)) { dmUser.classList.add('invalid'); toast(t('err_dm_user'), 'error'); return; }
    if (!message) { toast(t('err_enter_message'), 'error'); return; }
    if (!dmBot.value) { toast(t('dm_no_bots'), 'error'); return; }
    setBusy(dmSend, dmSpinner, true);
    apiWithStatus('/api/dm', 'POST', {bot_id: dmBot.value, user_id: userId, message: message}).then(function(res){
      setBusy(dmSend, dmSpinner, false);
      if (res.status !== 200 || !res.data || !res.data.success) { toast(audioErrorText(res.data), 'error'); return; }
      dmMessage.value = '';
      toast(t('msg_dm_sent'), 'success');
    });
  });
  dmMessage.addEventListener('keydown', function(event){
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) { dmSend.click(); }
  });

  /* ---------- Soundboard ---------- */
  var sbTarget = $('sb-target'), sbLoad = $('sb-load'), sbSpinner = $('sb-spinner'), sbSearch = $('sb-search'), sbList = $('sb-list');
  var sbData = null, sbPreview = null, sbLoading = false, sbPollTimer = null;
  var sbCount = $('sb-count'), sbInterval = $('sb-interval'), sbStop = $('sb-stop'), sbProgress = $('sb-progress');
  var SB_CACHE_KEY = 'mgl_soundboard_cache', SB_OPTS_KEY = 'mgl_soundboard_opts';
  // Discord default sounds (fixed) - shown immediately, no fetch needed.
  var SB_DEFAULTS = [
    {sound_id: '1', name: 'quack', emoji_name: '🦆'},
    {sound_id: '2', name: 'airhorn', emoji_name: '🔊'},
    {sound_id: '3', name: 'cricket', emoji_name: '🦗'},
    {sound_id: '4', name: 'golf clap', emoji_name: '👏'},
    {sound_id: '5', name: 'sad horn', emoji_name: '🎺'},
    {sound_id: '7', name: 'ba dum tss', emoji_name: '🥁'}
  ];
  try { sbData = JSON.parse(localStorage.getItem(SB_CACHE_KEY) || 'null'); } catch (e) { sbData = null; }
  if (!sbData || !sbData.default || !sbData.default.length) {
    sbData = {guild_id: sbData && sbData.guild_id, guild_name: sbData && sbData.guild_name, guild: (sbData && sbData.guild) || [], default: SB_DEFAULTS};
  }
  try {
    var sbOpts = JSON.parse(localStorage.getItem(SB_OPTS_KEY) || '{}');
    if (sbOpts.count) { sbCount.value = sbOpts.count; }
    if (sbOpts.interval) { sbInterval.value = sbOpts.interval; }
  } catch (e) {}
  function sbSaveOpts(){
    try { localStorage.setItem(SB_OPTS_KEY, JSON.stringify({count: sbCount.value, interval: sbInterval.value})); } catch (e) {}
  }
  sbCount.addEventListener('change', sbSaveOpts);
  sbInterval.addEventListener('change', sbSaveOpts);
  function loadSoundboard(silent){
    if (sbLoading) { return; }
    sbLoading = true;
    setBusy(sbLoad, sbSpinner, true);
    var qs = sbTarget.value ? '?bot_id=' + encodeURIComponent(sbTarget.value) : '';
    apiWithStatus('/api/soundboard' + qs, 'GET').then(function(res){
      sbLoading = false;
      setBusy(sbLoad, sbSpinner, false);
      if (res.status !== 200 || !res.data) { if (!silent) { toast(audioErrorText(res.data), 'error'); } return; }
      sbData = res.data;
      if (!sbData.default || !sbData.default.length) { sbData.default = SB_DEFAULTS; }
      try { localStorage.setItem(SB_CACHE_KEY, JSON.stringify(sbData)); } catch (e) {}
      renderSoundboard();
    });
  }
  function renderSoundboardTargets(bots){
    var current = sbTarget.value;
    var options = ['<option value="">' + esc(t('opt_audio_all')) + '</option>'];
    bots.forEach(function(bot){
      if (!bot.id || !bot.is_in_voice) { return; }
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var where = bot.channel_name ? ' — ' + bot.channel_name : '';
      options.push('<option value="' + esc(bot.id) + '">' + esc(name + where) + '</option>');
    });
    var html = options.join('');
    if (sbTarget.getAttribute('data-html') !== html) {
      sbTarget.innerHTML = html;
      sbTarget.setAttribute('data-html', html);
    }
    sbTarget.value = current;
    if (sbTarget.value !== current) { sbTarget.value = ''; }
    // Auto-fetch (and refresh the cache) the first time a bot is in voice.
    var anyInVoice = bots.some(function(bot){ return bot.id && bot.is_in_voice; });
    if (anyInVoice && !sbFetchedOnce) { sbFetchedOnce = true; loadSoundboard(true); }
  }
  var sbFetchedOnce = false;
  function sbEmoji(sound){
    if (sound.emoji_id) {
      return '<img alt="" loading="lazy" src="https://cdn.discordapp.com/emojis/' + esc(sound.emoji_id) + '.webp?size=32">';
    }
    return esc(sound.emoji_name || '🔊');
  }
  function sbButtons(sounds){
    return sounds.map(function(sound){
      return '<button class="sb-sound" type="button" data-sound="' + esc(sound.sound_id) + '" data-guild="' + esc(sound.guild_id || '') + '"'
        + (sound.available === false ? ' disabled' : '') + ' title="' + esc(sound.name) + '">'
        + '<span class="sb-emoji">' + sbEmoji(sound) + '</span>'
        + '<span class="sb-name">' + esc(sound.name) + '</span>'
        + '<span class="sb-preview" data-preview="' + esc(sound.sound_id) + '" title="Preview">👂</span>'
        + '</button>';
    }).join('');
  }
  function renderSoundboard(){
    if (!sbData) { return; }
    var q = sbSearch.value.trim().toLowerCase();
    function match(sound){ return !q || String(sound.name).toLowerCase().indexOf(q) !== -1; }
    var guildSounds = (sbData.guild || []).filter(match);
    var defaults = (sbData.default || []).filter(match);
    var html = '';
    if (sbData.guild_id) {
      html += '<div class="sb-group-title">' + esc(t('sb_server').replace('{name}', sbData.guild_name || sbData.guild_id)) + '</div>';
      html += guildSounds.length ? '<div class="sb-grid">' + sbButtons(guildSounds) + '</div>'
        : '<span class="muted">' + esc(t(q ? 'sb_no_match' : 'sb_no_server')) + '</span>';
    }
    html += '<div class="sb-group-title">' + esc(t('sb_default')) + '</div>';
    html += defaults.length ? '<div class="sb-grid">' + sbButtons(defaults) + '</div>'
      : '<span class="muted">' + esc(t('sb_no_match')) + '</span>';
    sbList.innerHTML = html;
  }
  sbLoad.addEventListener('click', function(){ loadSoundboard(false); });
  renderSoundboard();

  function renderSbProgress(p){
    if (!p || !p.total) { sbProgress.textContent = ''; sbStop.disabled = true; return; }
    var key = p.running ? 'sb_progress' : 'sb_progress_done';
    var text = t(key).replace('{name}', p.name || 'sound').replace('{done}', p.done).replace('{total}', p.total);
    if (p.error && !p.running) { text += ' — ' + p.error; }
    sbProgress.textContent = text;
    sbStop.disabled = !p.running;
  }
  function pollSoundboard(){
    if (sbPollTimer) { return; }
    sbPollTimer = setInterval(function(){
      api('/api/soundboard/status', 'GET').then(function(p){
        renderSbProgress(p);
        if (!p || !p.running) { clearInterval(sbPollTimer); sbPollTimer = null; }
      });
    }, 1000);
  }
  sbStop.addEventListener('click', function(){
    api('/api/soundboard/stop', 'POST', {}).then(function(data){ if (data) { renderSbProgress(data.progress); } });
  });
  sbSearch.addEventListener('input', renderSoundboard);
  sbList.addEventListener('click', function(event){
    var preview = event.target.closest('[data-preview]');
    if (preview) {
      event.stopPropagation();
      try {
        if (sbPreview) { sbPreview.pause(); }
        sbPreview = new Audio('https://cdn.discordapp.com/soundboard-sounds/' + preview.getAttribute('data-preview'));
        sbPreview.volume = 0.6;
        sbPreview.play().catch(function(){});
      } catch (e) {}
      return;
    }
    var button = event.target.closest('[data-sound]');
    if (!button || button.disabled) { return; }
    var count = Math.min(Math.max(parseInt(sbCount.value, 10) || 1, 1), 500);
    var interval = Math.min(Math.max(parseFloat(sbInterval.value) || 2, 0.3), 300);
    var nameEl = button.querySelector('.sb-name');
    button.disabled = true;
    apiWithStatus('/api/soundboard/play', 'POST', {
      sound_id: button.getAttribute('data-sound'),
      source_guild_id: button.getAttribute('data-guild') || null,
      bot_id: sbTarget.value || null,
      count: count,
      interval: interval,
      name: nameEl ? nameEl.textContent : null
    }).then(function(res){
      button.disabled = false;
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
      if (res.data.started) {
        renderSbProgress(res.data.progress);
        pollSoundboard();
        toast(t('msg_sb_started').replace('{total}', count).replace('{n}', res.data.targets), 'success');
        return;
      }
      if (!res.data.played) {
        toast((res.data.errors && res.data.errors[0]) || t('err_audio_failed'), 'error');
        return;
      }
      button.classList.add('sb-flash');
      setTimeout(function(){ button.classList.remove('sb-flash'); }, 600);
      toast(t('msg_sb_played').replace('{n}', res.data.played).replace('{total}', res.data.targets), 'success');
    });
  });

  /* ---------- Voice AI ---------- */
  var vaiBot = $('vai-bot'), vaiListen = $('vai-listen'), vaiListenLabel = $('vai-listen-label'), vaiSpinner = $('vai-spinner');
  var vaiKey = $('vai-key'), vaiModel = $('vai-model'), vaiInstructions = $('vai-instructions'), vaiUsers = $('vai-users');
  var vaiSilence = $('vai-silence'), vaiLang = $('vai-lang'), vaiVoice = $('vai-voice');
  var vaiAutoReply = $('vai-auto-reply'), vaiSaveClips = $('vai-save-clips'), vaiEvents = $('vai-events');
  var vaiSave = $('vai-save'), vaiClear = $('vai-clear');
  var vaiProvider = $('vai-provider'), vaiWake = $('vai-wake'), vaiGroqKey = $('vai-groq-key'), vaiGroqModel = $('vai-groq-model');
  var vaiTtsEngine = $('vai-tts-engine');
  function vaiProviderRows(){
    $('vai-groq-row').classList.toggle('hidden', vaiProvider.value !== 'groq');
    $('vai-gemini-row').classList.toggle('hidden', vaiProvider.value !== 'gemini');
  }
  vaiProvider.addEventListener('change', vaiProviderRows);
  var vaiBots = [], vaiLoaded = false, vaiPollTimer = null;
  function vaiSelectedBot(){
    var id = vaiBot.value;
    for (var i = 0; i < vaiBots.length; i++) { if (String(vaiBots[i].id) === id) { return vaiBots[i]; } }
    return null;
  }
  function vaiUpdateButton(){
    var bot = vaiSelectedBot();
    var on = !!(bot && bot.is_listening);
    vaiListenLabel.textContent = t(on ? 'btn_vai_stop' : 'btn_vai_start');
    vaiListen.classList.toggle('btn-primary', !on);
    vaiListen.disabled = !bot;
  }
  function renderVoiceAiBots(bots){
    vaiBots = bots.filter(function(bot){ return bot.id && bot.ready && (bot.is_in_voice || bot.is_listening); });
    var current = vaiBot.value;
    var html = vaiBots.length ? vaiBots.map(function(bot){
      var user = bot.user || {};
      var name = user.display_name || user.username || bot.token_masked;
      var where = bot.channel_name ? ' — ' + bot.channel_name : '';
      var mark = bot.is_listening ? ' 🎙' : '';
      return '<option value="' + esc(bot.id) + '">' + esc(name + where + mark) + '</option>';
    }).join('') : '<option value="">' + esc(t('vai_no_bots')) + '</option>';
    if (vaiBot.getAttribute('data-html') !== html) {
      vaiBot.innerHTML = html;
      vaiBot.setAttribute('data-html', html);
    }
    vaiBot.value = current;
    if (vaiBot.value !== current && vaiBots.length) { vaiBot.value = String(vaiBots[0].id); }
    vaiUpdateButton();
    var anyListening = vaiBots.some(function(bot){ return bot.is_listening; });
    if (anyListening && !vaiPollTimer) {
      vaiPollTimer = setInterval(function(){ if (token) { loadVoiceAi(false); } }, 3000);
    } else if (!anyListening && vaiPollTimer) {
      clearInterval(vaiPollTimer); vaiPollTimer = null;
    }
  }
  vaiBot.addEventListener('change', vaiUpdateButton);
  function fmtClock(ts){
    var d = new Date(ts * 1000);
    return ('0' + d.getHours()).slice(-2) + ':' + ('0' + d.getMinutes()).slice(-2) + ':' + ('0' + d.getSeconds()).slice(-2);
  }
  function renderVoiceAiEvents(events){
    if (!events || !events.length) { vaiEvents.innerHTML = '<span class="muted">' + esc(t('vai_empty')) + '</span>'; return; }
    vaiEvents.innerHTML = events.map(function(ev){
      var head = fmtClock(ev.time) + ' · ' + esc(ev.speaker || '?') + (ev.seconds ? ' · ' + ev.seconds + 's' : '') + '';
      var body = '';
      if (ev.transcript) { body += '<div class="said">🎙 ' + esc(ev.transcript) + '</div>'; }
      if (ev.reply) { body += '<div class="reply">🤖 ' + esc(ev.reply) + '</div>'; }
      if (ev.timings) {
        var tm = [];
        ['stt', 'ai', 'tts'].forEach(function(k){ if (ev.timings[k] !== undefined) { tm.push(k.toUpperCase() + ' ' + ev.timings[k] + 's'); } });
        if (ev.stt_engine) { tm.push('STT=' + ev.stt_engine); }
        if (ev.model) { tm.push(ev.model); }
        if (tm.length) { body += '<div class="who">⏱ ' + esc(tm.join(' · ')) + '</div>'; }
      }
      if (ev.note) { body += '<div class="who">' + esc(ev.note) + (ev.clip ? ' → ' + esc(ev.clip) : '') + '</div>'; }
      if (ev.error) { body += '<div class="err">' + esc(ev.error) + '</div>'; }
      return '<div class="vai-event"><div class="who">' + head + '</div>' + body + '</div>';
    }).join('');
  }
  function applyVoiceAi(data, fillForm){
    if (!data || !data.config) { return; }
    var cfg = data.config;
    if (fillForm) {
      vaiKey.value = '';
      vaiKey.placeholder = cfg.has_api_key ? t('ph_vai_key_set').replace('{key}', cfg.api_key_masked) : t('ph_vai_key');
      vaiGroqKey.value = '';
      vaiGroqKey.placeholder = cfg.has_groq_api_key ? t('ph_vai_key_set').replace('{key}', cfg.groq_api_key_masked) : t('ph_vai_groq_key');
      vaiProvider.value = cfg.provider || 'groq';
      vaiProviderRows();
      vaiGroqModel.value = cfg.groq_model || '';
      vaiWake.value = cfg.wake_words || '';
      $('vai-followup').value = cfg.followup_seconds;
      vaiTtsEngine.value = cfg.tts_engine || 'piper';
      $('vai-stt-engine').value = cfg.stt_engine || 'local';
      $('vai-stt-model').value = cfg.local_stt_model || 'small';
      if (!$('vai-stt-model').value) { $('vai-stt-model').value = 'small'; }
      vaiModel.value = cfg.model || '';
      vaiInstructions.value = cfg.instructions || '';
      vaiUsers.value = (cfg.allowed_user_ids || []).join(', ');
      vaiSilence.value = cfg.silence_seconds;
      vaiLang.value = cfg.tts_language || 'auto';
      vaiVoice.value = cfg.tts_voice || '';
      vaiAutoReply.checked = !!cfg.auto_reply;
      vaiSaveClips.checked = !!cfg.save_clips;
    }
    renderVoiceAiEvents(data.events);
  }
  function loadVoiceAi(fillForm){
    api('/api/voice-ai', 'GET').then(function(data){
      if (data) { applyVoiceAi(data, fillForm); vaiLoaded = true; }
    });
  }
  vaiSave.addEventListener('click', function(){
    var silence = parseFloat(vaiSilence.value);
    var body = {
      model: vaiModel.value.trim(),
      instructions: vaiInstructions.value,
      allowed_user_ids: vaiUsers.value.split(/[\s,]+/).filter(function(s){ return s; }),
      silence_seconds: isFinite(silence) ? Math.min(Math.max(silence, 0.3), 5) : 0.6,
      tts_language: vaiLang.value || 'auto',
      tts_voice: vaiVoice.value.trim(),
      auto_reply: vaiAutoReply.checked,
      save_clips: vaiSaveClips.checked,
      volume: audioVolumeValue()
    };
    if (vaiKey.value.trim()) { body.api_key = vaiKey.value.trim(); }
    if (vaiGroqKey.value.trim()) { body.groq_api_key = vaiGroqKey.value.trim(); }
    body.provider = vaiProvider.value;
    body.groq_model = vaiGroqModel.value.trim();
    body.wake_words = vaiWake.value;
    var fu = parseFloat($('vai-followup').value);
    if (isFinite(fu)) { body.followup_seconds = Math.min(Math.max(fu, 0), 120); }
    body.tts_engine = vaiTtsEngine.value;
    body.stt_engine = $('vai-stt-engine').value;
    body.local_stt_model = $('vai-stt-model').value;
    apiWithStatus('/api/voice-ai', 'PUT', body).then(function(res){
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); return; }
      applyVoiceAi(res.data, true);
      toast(t('msg_vai_saved'), 'success');
    });
  });
  vaiClear.addEventListener('click', function(){
    api('/api/voice-ai/clear', 'POST', {}).then(function(data){ if (data) { applyVoiceAi(data, false); } });
  });
  vaiListen.addEventListener('click', function(){
    var bot = vaiSelectedBot();
    if (!bot) { return; }
    var enable = !bot.is_listening;
    setBusy(vaiListen, vaiSpinner, true);
    apiWithStatus('/api/voice-ai/listen', 'POST', {bot_id: String(bot.id), enabled: enable}).then(function(res){
      setBusy(vaiListen, vaiSpinner, false);
      if (res.status !== 200 || !res.data) { toast(audioErrorText(res.data), 'error'); vaiUpdateButton(); return; }
      bot.is_listening = enable;
      vaiUpdateButton();
      applyVoiceAi(res.data, false);
      toast(t(enable ? 'msg_vai_on' : 'msg_vai_off'), 'success');
      refreshStatus();
    });
  });

  /* ---------- Tool dock ---------- */
  var TOOL_KEY = 'mgl_tool_tab';
  var toolTabs = Array.prototype.slice.call(document.querySelectorAll('.tool-tab')), activeTool = 'session';
  function activateTool(name){
    var exists = toolTabs.some(function(btn){ return btn.getAttribute('data-tool') === name; });
    if (!exists) { name = 'session'; }
    toolTabs.forEach(function(btn){
      btn.setAttribute('aria-selected', btn.getAttribute('data-tool') === name ? 'true' : 'false');
    });
    Array.prototype.forEach.call(document.querySelectorAll('[data-tool-pane]'), function(pane){
      pane.hidden = pane.getAttribute('data-tool-pane') !== name;
    });
    try { localStorage.setItem(TOOL_KEY, name); } catch (e) {}
    activeTool = name;
    syncNavTools();
    var tab = document.querySelector('.tool-tab[aria-selected="true"]');
    if (tab && tab.parentNode.scrollWidth > tab.parentNode.clientWidth) {
      tab.parentNode.scrollLeft = tab.offsetLeft - (tab.parentNode.clientWidth - tab.offsetWidth) / 2;
    }
  }
  /* Sidebar tool links light up only while the Tools tab shows that tool. */
  function syncNavTools(){
    var onTools = currentTab === 'tools';
    Array.prototype.forEach.call(document.querySelectorAll('.nav-tool'), function(btn){
      var on = onTools && btn.getAttribute('data-goto-tool') === activeTool;
      btn.classList.toggle('on', on);
      btn.setAttribute('aria-current', on ? 'page' : 'false');
    });
  }
  toolTabs.forEach(function(btn){
    btn.addEventListener('click', function(){ activateTool(btn.getAttribute('data-tool')); });
  });
  try { activateTool(localStorage.getItem(TOOL_KEY) || 'session'); } catch (e) { activateTool('session'); }

  /* ---------- Init ---------- */
  injectAssets();
  applyLanguage();
  activateTab(savedTabName());
  function syncModeFields(){
    leaderWrap.classList.toggle('hidden', modeSelect.value !== 'auto_room');
    relayWrap.classList.toggle('hidden', modeSelect.value !== 'relay');
  }
  modeSelect.addEventListener('change', syncModeFields);
  syncModeFields();
  relayResetBtn.addEventListener('click', function(){
    askConfirm('confirm_relay_reset_msg').then(function(ok){
      if (!ok) { return; }
      api('/api/relay/reset', 'POST').then(function(data){
        if (!data) { toast(t('err_request_failed'), 'error'); return; }
        relayKickedCount.textContent = '0';
        toast(t('msg_relay_reset').replace('{n}', data.cleared), 'success');
      });
    });
  });
  /* ---------- Shell: sidebar tools, mobile nav, theme ---------- */
  var appEl = $('dashboard'), sysCard = document.querySelector('.sys-card');
  var sysCardUptime = $('sys-card-uptime'), sysCardState = $('sys-card-state');
  function closeNav(){ appEl.classList.remove('nav-open'); $('nav-toggle').setAttribute('aria-expanded', 'false'); }
  $('nav-toggle').addEventListener('click', function(){
    var open = !appEl.classList.contains('nav-open');
    appEl.classList.toggle('nav-open', open);
    this.setAttribute('aria-expanded', open ? 'true' : 'false');
  });
  $('nav-scrim').addEventListener('click', closeNav);
  tabButtons.forEach(function(btn){ btn.addEventListener('click', closeNav); });
  Array.prototype.forEach.call(document.querySelectorAll('[data-goto-tool]'), function(btn){
    btn.addEventListener('click', function(){
      activateTab('tools');
      activateTool(btn.getAttribute('data-goto-tool'));
      closeNav();
    });
  });
  Array.prototype.forEach.call(document.querySelectorAll('[data-tab-link]'), function(btn){
    btn.addEventListener('click', function(){ activateTab(btn.getAttribute('data-tab-link')); closeNav(); });
  });
  Array.prototype.forEach.call(document.querySelectorAll('[data-open-nav]'), function(btn){
    btn.addEventListener('click', function(){ appEl.classList.add('nav-open'); $('nav-toggle').setAttribute('aria-expanded', 'true'); });
  });
  Array.prototype.forEach.call(document.querySelectorAll('[data-proxy-click]'), function(btn){
    btn.addEventListener('click', function(){ var target = $(btn.getAttribute('data-proxy-click')); if (target && !target.disabled) { target.click(); } });
  });
  var THEME_KEY = 'chorus_theme', themeBtn = $('theme-toggle');
  function applyTheme(theme){
    if (theme === 'light') { document.documentElement.setAttribute('data-theme', 'light'); }
    else { document.documentElement.removeAttribute('data-theme'); }
    themeBtn.innerHTML = icon(theme === 'light' ? 'moon' : 'sun');
  }
  try { applyTheme(localStorage.getItem(THEME_KEY) || 'dark'); } catch (e) { applyTheme('dark'); }
  themeBtn.addEventListener('click', function(){
    var next = document.documentElement.getAttribute('data-theme') === 'light' ? 'dark' : 'light';
    applyTheme(next);
    try { localStorage.setItem(THEME_KEY, next); } catch (e) {}
  });
  setInterval(function(){
    statUptime.textContent = fmtUptime(baseUptime + (Date.now() - baseUptimeStamp) / 1000);
    sysCardUptime.textContent = statUptime.textContent;
    var online = !!(ws && ws.readyState === WebSocket.OPEN);
    sysCard.classList.toggle('offline', !online);
    sysCardState.textContent = online ? 'System online' : 'Reconnecting…';
  }, 1000);
  setInterval(function(){ if (token) { refreshStatus(); } }, 30000);

  if (token && !isTokenExpired(token)) {
    showDashboard();
    connectWS();
    refreshStatus();
  } else {
    token = '';
    localStorage.removeItem(TOKEN_KEY);
    showLogin();
    passwordInput.focus();
  }
})();
</script>
</body>
</html>
"""
