"""Application configuration and first-run setup."""

from __future__ import annotations

import getpass
import json
import logging
import os
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


logger = logging.getLogger(__name__)
PROJECT_DIR = Path(__file__).resolve().parent
# User data (.env, tokens, state, logs, models...). Defaults to the
# project folder; Docker sets DATA_DIR=/data (a volume) so it survives updates.
DATA_DIR = Path(os.getenv("DATA_DIR") or PROJECT_DIR)
DATA_DIR.mkdir(parents=True, exist_ok=True)
ENV_FILE = DATA_DIR / ".env"
START_STATE_FILE = DATA_DIR / "dashboard_state.json"
def _env_int(name: str, default: int) -> int:
    """Read an integer environment variable, falling back when invalid."""
    value = os.getenv(name)
    if value is None or not value.strip():
        return default

    try:
        return int(value)
    except ValueError:
        logger.warning("Invalid value for %s; using default %d", name, default)
        return default


def _env_bool(name: str, default: bool) -> bool:
    """Read a boolean environment variable, falling back when invalid."""
    value = os.getenv(name)
    if value is None or not value.strip():
        return default

    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False

    logger.warning("Invalid value for %s; using default %s", name, default)
    return default


def first_run_setup() -> None:
    """Create the local environment file when the application runs initially."""
    if ENV_FILE.exists():
        return

    password = os.getenv("DASHBOARD_PASSWORD", "").strip()
    if not password:
        if sys.stdin is not None and sys.stdin.isatty():
            password = getpass.getpass("Set a dashboard password: ")
        else:
            # No terminal (Docker/service): generate a random password and print it to the log.
            password = secrets.token_urlsafe(9)
            logger.warning(
                "DASHBOARD_PASSWORD not set — generated a dashboard password: %s "
                "(change it in Settings or in %s)", password, ENV_FILE,
            )
    jwt_secret = secrets.token_hex(32)
    ENV_FILE.write_text(
        f"DASHBOARD_PASSWORD={password}\nJWT_SECRET={jwt_secret}\n",
        encoding="utf-8",
    )
    try:
        os.chmod(ENV_FILE, 0o600)
    except OSError as exc:
        logger.warning("Could not set 0o600 permissions on %s: %s", ENV_FILE, exc)
    logger.info("Created the environment file for the first time at %s", ENV_FILE)


@dataclass
class AppConfig:
    """Typed application settings loaded from the project environment file."""

    host: str = "0.0.0.0"
    port: int = 8080
    password: str = ""
    jwt_secret: str = ""
    jwt_algorithm: str = "HS256"
    jwt_expire_hours: int = 72
    tokens_file: str = "tokens.txt"
    enable_tunnel: bool = True
    cloudflared_path: str = "/usr/local/bin/cloudflared"
    webhook_url: str = ""
    auto_filter_tokens: bool = True
    auto_start_bots: bool = False

    def __post_init__(self) -> None:
        """Load environment values after constructing the configuration."""
        self.reload()

    def reload(self) -> None:
        """Re-read ``.env`` and update all configuration attributes."""
        load_dotenv(dotenv_path=ENV_FILE, override=True)

        self.host = os.getenv("HOST", "0.0.0.0")
        self.port = _env_int("PORT", 8080)
        self.password = os.getenv("DASHBOARD_PASSWORD", "")
        self.jwt_secret = os.getenv("JWT_SECRET", "")
        self.jwt_algorithm = os.getenv("JWT_ALGORITHM", "HS256")
        self.jwt_expire_hours = _env_int("JWT_EXPIRE_HOURS", 72)
        self.tokens_file = os.getenv("TOKENS_FILE", "tokens.txt")
        self.enable_tunnel = _env_bool("ENABLE_TUNNEL", True)
        self.cloudflared_path = os.getenv(
            "CLOUDFLARED_PATH", "/usr/local/bin/cloudflared"
        )
        self.webhook_url = (os.getenv("WEBHOOK_URL", "") or "").strip()
        self.auto_filter_tokens = _env_bool("AUTO_FILTER_TOKENS", True)
        self.auto_start_bots = _env_bool("AUTO_START_BOTS", False)


def load_start_state() -> dict | None:
    """Read the saved START payload (``dashboard_state.json``); None if missing/broken."""
    try:
        if not START_STATE_FILE.exists():
            return None
        data = json.loads(START_STATE_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("Could not read %s: %s", START_STATE_FILE, exc)
        return None
    if not isinstance(data, dict):
        logger.warning("Invalid format in %s; ignoring it.", START_STATE_FILE)
        return None
    return data


def save_start_state(payload: dict) -> None:
    """Save a successful START payload to auto-start after a restart (best-effort)."""
    try:
        START_STATE_FILE.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        logger.info("Saved START state to %s", START_STATE_FILE)
    except OSError as exc:
        logger.warning("Could not save %s: %s", START_STATE_FILE, exc)


first_run_setup()
config = AppConfig()
