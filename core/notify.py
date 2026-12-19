"""Announce new tunnel links through a Discord webhook.

``dashboard.py`` registers ``notify_new_url`` as the tunnel manager callback.
Every error is swallowed (and logged to ``app_logger``) so it can never crash
startup.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import aiohttp

from config import config
from core.logger import app_logger

WEBHOOK_TIMEOUT_SECONDS = 10.0
WEBHOOK_MAX_ATTEMPTS = 2
WEBHOOK_RETRY_DELAY_SECONDS = 1.0

_notified_urls: set[str] = set()


async def notify_new_url(url: str) -> None:
    """Send a new tunnel link to the webhook (once per URL per process)."""
    if not url or url in _notified_urls:
        return
    _notified_urls.add(url)
    try:
        await _send_webhook_notification(url)
    except Exception as exc:  # never crash startup
        app_logger.error("Announcing the new tunnel link failed: %s", exc)


async def _send_webhook_notification(url: str) -> bool:
    """POST the new link to the Discord webhook (embed, 10 s timeout, one retry)."""
    webhook_url = (getattr(config, "webhook_url", "") or "").strip()
    if not webhook_url:
        app_logger.info("WEBHOOK_URL not configured; skipping webhook notification.")
        return False

    payload: dict[str, Any] = {
        "content": url,
        "embeds": [
            {
                "title": "Discord Voice — new dashboard link",
                "description": url,
                "color": 0x5865F2,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        ],
    }

    for attempt in range(1, WEBHOOK_MAX_ATTEMPTS + 1):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    webhook_url,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=WEBHOOK_TIMEOUT_SECONDS),
                ) as response:
                    if 200 <= response.status < 300:
                        app_logger.info(
                            "Sent the new tunnel link to the Discord webhook (HTTP %d)",
                            response.status,
                        )
                        return True
                    body = ""
                    try:
                        body = (await response.text())[:200]
                    except Exception:
                        body = ""
                    app_logger.warning(
                        "Webhook returned HTTP %d (attempt %d/%d): %s",
                        response.status,
                        attempt,
                        WEBHOOK_MAX_ATTEMPTS,
                        body,
                    )
        except Exception as exc:
            app_logger.warning(
                "Webhook request failed (attempt %d/%d): %s",
                attempt,
                WEBHOOK_MAX_ATTEMPTS,
                exc,
            )

        if attempt < WEBHOOK_MAX_ATTEMPTS:
            await asyncio.sleep(WEBHOOK_RETRY_DELAY_SECONDS)

    app_logger.error("Could not send the webhook notification after %d attempts.", WEBHOOK_MAX_ATTEMPTS)
    return False


__all__ = ["notify_new_url"]
