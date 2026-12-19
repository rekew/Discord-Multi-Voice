"""Music: find songs by name or link (YouTube, SoundCloud, Spotify) and download the audio.

No API keys: search and download go through yt-dlp. A Spotify track link is
turned into "artist - title" from the public track page and then searched on
YouTube, because Spotify's own audio is DRM-protected.

When YouTube refuses a download (e.g. "Sign in to confirm you're not a bot"),
the same song is looked up on SoundCloud instead. Optionally, yt-dlp can use
your own YouTube sign-in: put a cookies file at ``youtube_cookies.txt`` in the
data folder, or set ``YTDLP_COOKIES_FROM_BROWSER`` (e.g. ``chrome``).
"""

from __future__ import annotations

import asyncio
import html
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any

import aiohttp

from core.engine import _DATA_DIR, AUDIO_CACHE_DIR
from core.logger import app_logger

SEARCH_LIMIT = 8
SEARCH_TIMEOUT_SECONDS = 30.0
DOWNLOAD_TIMEOUT_SECONDS = 180.0
# Skip very long uploads (10-hour loops, livestream archives).
MAX_DURATION_SECONDS = 2 * 3600
MAX_FILESIZE_BYTES = 200 * 1024 * 1024

_URL = re.compile(r"^https?://", re.IGNORECASE)
_SPOTIFY_TRACK = re.compile(
    r"^https?://open\.spotify\.com/(?:intl-[a-z]{2}(?:-[a-z]{2})?/)?track/([A-Za-z0-9]+)",
    re.IGNORECASE,
)
_SPOTIFY_ANY = re.compile(r"^https?://(?:open|play)\.spotify\.com/", re.IGNORECASE)
_YOUTUBE_ID = re.compile(
    r"^https?://(?:www\.|m\.|music\.)?(?:youtube\.com/watch\?(?:.*&)?v=|youtu\.be/|youtube\.com/shorts/)([A-Za-z0-9_-]{11})",
    re.IGNORECASE,
)
# Bits of YouTube titles that hurt a search on another site.
_TITLE_NOISE = re.compile(
    r"[\(\[][^\)\]]*(official|video|audio|lyric|visuali[sz]er|hd|hq|4k|remaster|mv|m/v)[^\)\]]*[\)\]]"
    r"|\bofficial\s+(music\s+)?(video|audio|track)\b|[\"“”]",
    re.IGNORECASE,
)
# SoundCloud Go+ tracks only give non-subscribers a 30 s preview.
_PREVIEW_SECONDS = 31
COOKIES_FILE = _DATA_DIR / "youtube_cookies.txt"
_META = re.compile(r'<meta\s+property="(og:title|og:description)"\s+content="([^"]*)"', re.IGNORECASE)


class MusicError(Exception):
    """A user-facing problem (nothing found, unsupported link, download failed)."""


class _QuietLogger:
    """Send yt-dlp's output to our debug log instead of the terminal (errors are raised anyway)."""

    def debug(self, msg: str) -> None:
        app_logger.debug("yt-dlp: %s", msg)

    info = debug
    warning = debug
    error = debug


def _yt_dlp() -> Any:
    try:
        import yt_dlp  # imported lazily: it's heavy and optional until music is used
    except ImportError as exc:
        raise MusicError("yt-dlp is not installed (pip install -r requirements.txt)") from exc
    return yt_dlp


def _base_options() -> dict[str, Any]:
    options: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "noprogress": True,
        "logger": _QuietLogger(),
    }
    # YouTube needs a JavaScript runtime for some formats; use whichever is installed.
    runtimes = {name: {} for name in ("deno", "node", "bun") if shutil.which(name)}
    if runtimes:
        options["js_runtimes"] = runtimes
    # Optional: the user's own YouTube sign-in (YouTube's suggested fix for its bot check).
    browser = os.getenv("YTDLP_COOKIES_FROM_BROWSER", "").strip()
    if browser:
        options["cookiesfrombrowser"] = (browser,)
    elif COOKIES_FILE.is_file():
        options["cookiefile"] = str(COOKIES_FILE)
    return options


def _entry_info(entry: dict[str, Any]) -> dict[str, Any]:
    url = entry.get("webpage_url") or entry.get("url") or ""
    if url and not _URL.match(url) and entry.get("id"):
        url = f"https://www.youtube.com/watch?v={entry['id']}"
    thumbnails = entry.get("thumbnails") or []
    thumbnail = entry.get("thumbnail") or (thumbnails[-1].get("url") if thumbnails else None)
    duration = entry.get("duration")
    return {
        "title": entry.get("title") or url,
        "url": url,
        "duration": int(duration) if isinstance(duration, (int, float)) else None,
        "channel": entry.get("channel") or entry.get("uploader"),
        "thumbnail": thumbnail,
    }


async def spotify_track_query(url: str) -> str:
    """"Artist - Title" for a Spotify track link, read from its public page."""
    if not _SPOTIFY_TRACK.match(url):
        raise MusicError("Only Spotify track links are supported (not playlists, albums or podcasts)")
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"User-Agent": "Mozilla/5.0", "Accept-Language": "en-US,en;q=0.9"}
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.get(url) as response:
                if response.status != 200:
                    raise MusicError(f"Spotify returned HTTP {response.status} for that link")
                page = await response.text()
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        raise MusicError(f"Could not open the Spotify link: {exc}") from exc
    meta = {key.lower(): html.unescape(value) for key, value in _META.findall(page)}
    title = meta.get("og:title", "").strip()
    if not title:
        raise MusicError("Could not read the song from that Spotify link")
    # og:description looks like "Artist · Album · Song · 1987"
    artist = meta.get("og:description", "").split("·")[0].strip()
    return f"{artist} - {title}" if artist else title


async def _to_ytdlp_target(query: str) -> str:
    """What to hand yt-dlp: a direct URL, or a YouTube search for text / Spotify links."""
    query = query.strip()
    if not query:
        raise MusicError("Enter a song name or a link")
    if _SPOTIFY_ANY.match(query):
        query = await spotify_track_query(query)
        app_logger.info("Spotify link -> searching YouTube for: %s", query)
        return f"ytsearch1:{query}"
    if _URL.match(query):
        return query
    return f"ytsearch1:{query}"


def _first_entry(info: dict[str, Any]) -> dict[str, Any]:
    if info.get("_type") == "playlist" or "entries" in info:
        entries = [e for e in (info.get("entries") or []) if e]
        if not entries:
            raise MusicError("Nothing found")
        return entries[0]
    return info


async def search(query: str, limit: int = SEARCH_LIMIT) -> list[dict[str, Any]]:
    """Search YouTube (or resolve a link) and return up to ``limit`` results."""
    target = await _to_ytdlp_target(query)
    if target.startswith("ytsearch1:"):
        target = f"ytsearch{limit}:{target[len('ytsearch1:'):]}"
    yt_dlp = _yt_dlp()

    def run() -> list[dict[str, Any]]:
        options = {**_base_options(), "skip_download": True, "extract_flat": "in_playlist"}
        with yt_dlp.YoutubeDL(options) as ydl:
            info = ydl.extract_info(target, download=False)
        entries = info.get("entries") if "entries" in info else [info]
        return [_entry_info(e) for e in (entries or []) if e]

    try:
        results = await asyncio.wait_for(asyncio.to_thread(run), SEARCH_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise MusicError("Search took too long, try again") from exc
    except MusicError:
        raise
    except Exception as exc:
        if not target.startswith("ytsearch"):
            raise MusicError(f"Search failed: {_clean_error(exc)}") from exc
        # YouTube search refused: search SoundCloud instead.
        app_logger.warning("YouTube search failed (%s); searching SoundCloud.", _clean_error(exc))
        target = "scsearch" + target.split(":", 1)[0][len("ytsearch"):] + ":" + target.split(":", 1)[1]
        try:
            results = await asyncio.wait_for(asyncio.to_thread(run), SEARCH_TIMEOUT_SECONDS)
        except Exception as sc_exc:
            raise MusicError(f"Search failed: {_clean_error(exc)}") from sc_exc
    if not results:
        raise MusicError("Nothing found")
    return results


async def resolve(query: str) -> dict[str, Any]:
    """Turn a name or link into one concrete track (title, url, duration) without downloading."""
    return (await search(query, limit=1))[0]


async def download(
    url: str, title: str | None = None, duration: float | None = None
) -> tuple[Path, dict[str, Any]]:
    """Download a track's audio; if YouTube refuses, play the same song from SoundCloud.

    Returns ``(path, info)``; ``info["source"]`` says where the audio came from.
    """
    try:
        return await _download(url)
    except MusicError as exc:
        if not (_YOUTUBE_ID.match(url) and title):
            raise
        youtube_error = exc
    app_logger.warning("YouTube refused %s (%s); trying SoundCloud.", title, youtube_error)
    try:
        track = await _soundcloud_match(title, duration)
        path, info = await _download(track["url"])
    except MusicError as exc:
        raise MusicError(f"{youtube_error} | SoundCloud: {exc}") from exc
    info["source"] = "SoundCloud"
    info["title"] = track["title"]
    return path, info


def clean_title(title: str) -> str:
    """Strip "(Official Video)", "[HD]", quotes etc. so other sites find the song."""
    text = _TITLE_NOISE.sub(" ", title)
    return re.sub(r"\s+", " ", text).strip(" -–|") or title


async def _soundcloud_match(title: str, duration: float | None) -> dict[str, Any]:
    """Best SoundCloud result for a song: no 30 s previews, length closest to ``duration``."""
    yt_dlp = _yt_dlp()
    query = clean_title(title)

    def run() -> list[dict[str, Any]]:
        options = {**_base_options(), "skip_download": True, "extract_flat": "in_playlist"}
        with yt_dlp.YoutubeDL(options) as ydl:
            info = ydl.extract_info(f"scsearch6:{query}", download=False)
        return [_entry_info(e) for e in (info.get("entries") or []) if e]

    try:
        results = await asyncio.wait_for(asyncio.to_thread(run), SEARCH_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise MusicError("search took too long") from exc
    except Exception as exc:
        raise MusicError(_clean_error(exc)) from exc
    full = [r for r in results if (r["duration"] or 0) > _PREVIEW_SECONDS]
    if not full:
        raise MusicError(f"no full-length match for “{query}”")
    if duration:
        full.sort(key=lambda r: abs((r["duration"] or 0) - duration))
    return full[0]


async def _download(url: str) -> tuple[Path, dict[str, Any]]:
    """Download the audio of one track into the audio cache; reuses an earlier download."""
    yt_dlp = _yt_dlp()
    AUDIO_CACHE_DIR.mkdir(parents=True, exist_ok=True)

    match = _YOUTUBE_ID.match(url)
    if match:
        cached = [
            p for p in AUDIO_CACHE_DIR.glob(f"music-youtube-{match.group(1)}.*")
            if p.suffix not in (".part", ".ytdl") and p.stat().st_size > 0
        ]
        if cached:
            _touch(cached[0])
            return cached[0], {"url": url, "source": "YouTube"}

    def too_long(info: dict[str, Any], *, incomplete: bool) -> str | None:
        duration = info.get("duration")
        if info.get("is_live"):
            return "Live streams can't be played"
        if isinstance(duration, (int, float)) and duration > MAX_DURATION_SECONDS:
            return f"Too long (over {MAX_DURATION_SECONDS // 3600} h)"
        return None

    def run() -> tuple[Path, dict[str, Any]]:
        options = {
            **_base_options(),
            "format": "bestaudio/best",
            "outtmpl": str(AUDIO_CACHE_DIR / "music-%(extractor)s-%(id)s.%(ext)s"),
            "max_filesize": MAX_FILESIZE_BYTES,
            "match_filter": too_long,
        }
        with yt_dlp.YoutubeDL(options) as ydl:
            info = _first_entry(ydl.extract_info(url, download=True))
        downloads = info.get("requested_downloads") or []
        path = Path(downloads[0]["filepath"]) if downloads else Path(ydl.prepare_filename(info))
        if not path.is_file():
            reason = too_long(info, incomplete=False)
            raise MusicError(reason or "Download failed (file too big or unavailable)")
        return path, {**_entry_info(info), "source": info.get("extractor_key") or "YouTube"}

    try:
        path, info = await asyncio.wait_for(asyncio.to_thread(run), DOWNLOAD_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        raise MusicError("Download took too long") from exc
    except MusicError:
        raise
    except Exception as exc:
        raise MusicError(f"Download failed: {_clean_error(exc)}") from exc
    _touch(path)
    return path, info


def _touch(path: Path) -> None:
    """Mark as in use so the audio-cache cleanup leaves it alone."""
    now = time.time()
    try:
        os.utime(path, (now, now))
    except OSError:
        pass


def _clean_error(exc: Exception) -> str:
    text = str(exc).replace("ERROR: ", "").strip()
    text = re.sub(r"\x1b\[[0-9;]*m", "", text)  # yt-dlp colours
    return text.splitlines()[0][:300] if text else type(exc).__name__


__all__ = ["MusicError", "download", "resolve", "search", "spotify_track_query"]
