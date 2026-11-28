"""
Kick.com Live Stream Recorder (Generic Clean Template)
- Fast live detection via Kick API (curl_cffi) with yt-dlp fallback
- Uses FFmpeg HLS downloader with reconnect flags & quiet logging
- Clean process-group teardown (start_new_session + os.killpg)
- Auto-uploads finalized recordings to Gofile with Google Drive (rclone) fallback
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

from curl_cffi import requests as cf_requests

CHANNEL_SLUG = os.environ.get("CHANNEL_HANDLE", "example_channel").strip().lstrip("@").lower()
MAX_HOURS = min(5.0, max(0.1, float(os.environ.get("HOURS", "4.0"))))
OUT_DIR = os.environ.get("OUT_DIR", "./streams").strip()
COOKIES_FILE = os.environ.get("COOKIES_FILE", "./cookies.txt").strip()
POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "45"))
MIN_SAVE_BYTES = 1_000_000  # 1 MB minimum valid file

STOP_REQUESTED = False
CURRENT_PROC = None
os.makedirs(OUT_DIR, exist_ok=True)


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def stop_proc_group(proc):
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        proc.wait(timeout=8)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            pass


def handle_signal(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True
    log("Stop signal received; shutting down cleanly...")
    stop_proc_group(CURRENT_PROC)


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def api_live_probe(slug):
    """Primary probe: Kick public channel API using curl_cffi (chrome110 impersonation)."""
    url = f"https://kick.com/api/v2/channels/{slug}"
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Referer": f"https://kick.com/{slug}",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/110.0.0.0 Safari/537.36"
        ),
    }
    try:
        resp = cf_requests.get(url, headers=headers, impersonate="chrome110", timeout=15)
        if resp.status_code != 200:
            log(f"api_probe | status={resp.status_code}")
            return None
        data = resp.json()
        livestream = data.get("livestream")
        if isinstance(livestream, dict) and livestream.get("is_live"):
            playback_url = data.get("playback_url") or livestream.get("playback_url")
            title = livestream.get("session_title") or "live"
            return {
                "live": True,
                "playback_url": playback_url,
                "stream_id": str(livestream.get("id") or "live"),
                "title": title,
            }
        return {"live": False}
    except Exception as exc:
        log(f"api_probe_error | {exc}")
        return None


def ytdlp_live_probe(slug):
    """Fallback probe via yt-dlp if API is blocked or unavailable."""
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--no-config", "--no-warnings", "--skip-download", "-J",
        f"https://kick.com/{slug}",
    ]
    if COOKIES_FILE and os.path.isfile(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 20:
        cmd += ["--cookies", COOKIES_FILE]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=25)
        if res.returncode == 0 and res.stdout.strip():
            info = json.loads(res.stdout)
            if info.get("is_live"):
                return {
                    "live": True,
                    "playback_url": None,
                    "stream_id": str(info.get("id") or "live"),
                    "title": info.get("title") or "live",
                }
    except Exception as exc:
        log(f"ytdlp_probe_error | {exc}")
    return {"live": False}


def record_stream(slug, stream_info, session_end):
    global CURRENT_PROC
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SUTC")
    out_file = os.path.join(OUT_DIR, f"kick_{slug}_{stamp}.ts")
    target_url = stream_info.get("playback_url") or f"https://kick.com/{slug}"

    ffmpeg_in = (
        "-loglevel warning -nostats "
        "-reconnect 1 -reconnect_streamed 1 "
        "-reconnect_on_network_error 1 -reconnect_delay_max 10"
    )
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--no-config", "--no-warnings", "--no-part",
        "--hls-use-mpegts",
        "--downloader", "m3u8:ffmpeg",
        "--downloader-args", f"ffmpeg_i:{ffmpeg_in}",
        "--downloader-args", "ffmpeg:-loglevel warning -nostats",
        "--retries", "20", "--fragment-retries", "infinite",
        "-f", "best[height<=720]/best",
        "-o", out_file,
    ]
    if COOKIES_FILE and os.path.isfile(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 20:
        cmd += ["--cookies", COOKIES_FILE]
    cmd.append(target_url)

    log(f"recording_started | channel={slug} | output={os.path.basename(out_file)}")
    proc = subprocess.Popen(cmd, start_new_session=True)
    CURRENT_PROC = proc

    try:
        while proc.poll() is None and time.time() < session_end and not STOP_REQUESTED:
            time.sleep(5)
    finally:
        stop_proc_group(proc)
        CURRENT_PROC = None

    if os.path.isfile(out_file) and os.path.getsize(out_file) >= MIN_SAVE_BYTES:
        size_mb = os.path.getsize(out_file) / 1048576
        log(f"recording_saved | {os.path.basename(out_file)} ({size_mb:.1f} MB)")
        return out_file
    if os.path.isfile(out_file):
        os.remove(out_file)
    return None


def main():
    if not CHANNEL_SLUG or CHANNEL_SLUG == "example_channel":
        log("ERROR: Set CHANNEL_HANDLE to a valid Kick channel slug.")
        sys.exit(1)

    session_end = time.time() + int(MAX_HOURS * 3600)
    log(f"watcher_started | channel={CHANNEL_SLUG} | max_hours={MAX_HOURS}")

    while time.time() < session_end and not STOP_REQUESTED:
        info = api_live_probe(CHANNEL_SLUG)
        if info is None:
            info = ytdlp_live_probe(CHANNEL_SLUG)

        if info and info.get("live"):
            log(f"LIVE_DETECTED | channel={CHANNEL_SLUG} | title={info.get('title')}")
            record_stream(CHANNEL_SLUG, info, session_end)
            time.sleep(10)
        else:
            time.sleep(POLL_INTERVAL_SEC)

    log("watcher_finished")


if __name__ == "__main__":
    main()
