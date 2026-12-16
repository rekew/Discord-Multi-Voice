"""Thông báo link tunnel mới qua Discord webhook.

``dashboard.py`` đăng ký ``notify_new_url`` làm callback cho tunnel manager.
Mọi lỗi đều được nuốt (log ra ``app_logger``) để không bao giờ làm crash
quá trình khởi động.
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
    """Gửi link tunnel mới lên webhook (một lần/URL/process)."""
    if not url or url in _notified_urls:
        return
    _notified_urls.add(url)
    try:
        await _send_webhook_notification(url)
    except Exception as exc:  # không bao giờ làm crash startup
        app_logger.error("Thông báo link tunnel mới thất bại: %s", exc)


async def _send_webhook_notification(url: str) -> bool:
    """POST link mới lên Discord webhook (embed, timeout 10s, thử lại 1 lần)."""
    webhook_url = (getattr(config, "webhook_url", "") or "").strip()
    if not webhook_url:
        app_logger.info("Chưa cấu hình WEBHOOK_URL; bỏ qua thông báo webhook.")
        return False

    payload: dict[str, Any] = {
        "content": url,
        "embeds": [
            {
                "title": "Discord Voice — link dashboard mới",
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
                            "Đã gửi link tunnel mới lên Discord webhook (HTTP %d)",
                            response.status,
                        )
                        return True
                    body = ""
                    try:
                        body = (await response.text())[:200]
                    except Exception:
                        body = ""
                    app_logger.warning(
                        "Webhook trả HTTP %d (lần %d/%d): %s",
                        response.status,
                        attempt,
                        WEBHOOK_MAX_ATTEMPTS,
                        body,
                    )
        except Exception as exc:
            app_logger.warning(
                "Gửi webhook thất bại (lần %d/%d): %s",
                attempt,
                WEBHOOK_MAX_ATTEMPTS,
                exc,
            )

        if attempt < WEBHOOK_MAX_ATTEMPTS:
            await asyncio.sleep(WEBHOOK_RETRY_DELAY_SECONDS)

    app_logger.error("Không gửi được thông báo webhook sau %d lần thử.", WEBHOOK_MAX_ATTEMPTS)
    return False


__all__ = ["notify_new_url"]
