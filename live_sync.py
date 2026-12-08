"""
Multi-Creator 24/7 Kick Stream Recorder & Cloud Sync
- Fast, reliable live detection via Kick API (curl_cffi chrome110) with yt-dlp fallback
- Stream-safe segmented MPEG-TS (.ts) recording via FFmpeg (no .mp4.part corruption, no pipe deadlock)
- Automatic yt-dlp fallback if direct playback_url fails
- Continuous background upload of completed 30m chunks + immediate final upload to Drive (KickRecordings/)
"""
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from curl_cffi import requests as cf_requests

import upload_and_update_site as uploader

MODE = os.environ.get("MODE", "360p_saver")
COOKIES_FILE = os.environ.get("COOKIES_FILE", "./cookies.txt").strip()
MAX_RUNTIME_HOURS = float(os.environ.get("MAX_RUNTIME_HOURS", "3.85"))
CHECK_INTERVAL_SEC = int(os.environ.get("CHECK_INTERVAL_SEC", "30"))
SEGMENT_SECONDS = int(os.environ.get("SEGMENT_SECONDS", "3600"))
CHANNELS_INPUT = os.environ.get("CHANNELS", "").strip()

OUT_DIR = Path("./output_streams")
OUT_DIR.mkdir(parents=True, exist_ok=True)
LOG_DIR = Path("./output_logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)

STOP_REQUESTED = False


def handle_signal(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True
    print(f"\n[SIGNAL] Received {signum}; shutting down recordings cleanly...", flush=True)


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def get_channel_list():
    channels = []
    if CHANNELS_INPUT:
        for ch in CHANNELS_INPUT.replace(";", ",").split(","):
            c = ch.strip().lower().lstrip("@")
            if c and c not in channels:
                channels.append(c)

    txt_path = Path("channels.txt")
    if txt_path.is_file():
        for line in txt_path.read_text(encoding="utf-8").splitlines():
            line = line.strip().lower().lstrip("@")
            if line and not line.startswith("#") and line not in channels:
                channels.append(line)

    if not channels:
        channels = ["uziilive"]
    return channels


TARGET_CHANNELS = get_channel_list()
print(f"[START] Multi-Creator Kick Monitor Active for {len(TARGET_CHANNELS)} channels:", flush=True)
for idx, ch in enumerate(TARGET_CHANNELS, start=1):
    print(f"  {idx}. {ch}", flush=True)
print(f"[CONFIG] Mode: {MODE} | Max Session: {MAX_RUNTIME_HOURS}h | Check: {CHECK_INTERVAL_SEC}s | Segment: {SEGMENT_SECONDS}s\n", flush=True)


def has_cookies():
    return bool(COOKIES_FILE) and os.path.isfile(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 20


def check_live(channel):
    """Primary: Kick v2 API via curl_cffi (bypasses Cloudflare). Fallback: yt-dlp."""
    url = f"https://kick.com/api/v2/channels/{channel}"
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Referer": f"https://kick.com/{channel}",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/110.0.0.0 Safari/537.36"
        ),
    }
    try:
        resp = cf_requests.get(url, headers=headers, impersonate="chrome110", timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            livestream = data.get("livestream")
            if isinstance(livestream, dict) and livestream.get("is_live"):
                playback_url = data.get("playback_url") or livestream.get("playback_url")
                title = livestream.get("session_title") or "live"
                return {
                    "live": True,
                    "playback_url": playback_url,
                    "title": title,
                    "source": "api",
                }
            return {"live": False}
        else:
            print(f"[PROBE] {channel} API status={resp.status_code}; trying yt-dlp fallback", flush=True)
    except Exception as e:
        print(f"[PROBE] {channel} API error: {e}; trying yt-dlp fallback", flush=True)

    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--no-config", "--no-warnings", "--skip-download",
        "--impersonate", "chrome", "-J",
        f"https://kick.com/{channel}",
    ]
    if has_cookies():
        cmd += ["--cookies", COOKIES_FILE]
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=25, text=True)
        if res.returncode == 0 and res.stdout.strip():
            info = json.loads(res.stdout)
            if info.get("is_live"):
                return {
                    "live": True,
                    "playback_url": info.get("url") or info.get("manifest_url"),
                    "title": info.get("title") or "live",
                    "source": "yt-dlp",
                }
    except Exception as e:
        print(f"[PROBE] {channel} yt-dlp fallback error: {e}", flush=True)

    return {"live": False}


def build_ffmpeg_args():
    if "360p_saver" in MODE:
        return [
            "-vf", "scale=-2:360:flags=lanczos",
            "-c:v", "libx264", "-preset", "veryfast",
            "-b:v", "450k", "-maxrate", "550k", "-bufsize", "900k",
            "-c:a", "aac", "-b:a", "64k", "-ar", "44100",
        ]
    elif "360p_high" in MODE:
        return [
            "-vf", "scale=-2:360:flags=lanczos",
            "-c:v", "libx264", "-preset", "veryfast",
            "-b:v", "1000k", "-maxrate", "1200k", "-bufsize", "2000k",
            "-c:a", "aac", "-b:a", "128k", "-ar", "44100",
        ]
    return ["-c", "copy"]


def stop_proc_group(proc):
    if proc is None or proc.poll() is not None:
        return
    for sig, wait_sec in ((signal.SIGINT, 10), (signal.SIGTERM, 6), (signal.SIGKILL, 3)):
        try:
            os.killpg(proc.pid, sig)
            proc.wait(timeout=wait_sec)
            return
        except Exception:
            continue


def start_recorder(channel, info, use_ytdlp_fallback=False):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    ch_dir = OUT_DIR / channel
    ch_dir.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"{channel}_{stamp}.log"
    log_fh = open(log_path, "ab")

    playback_url = info.get("playback_url")
    if playback_url and not use_ytdlp_fallback:
        out_pattern = str(ch_dir / f"kick_{channel}_{stamp}_part%03d.ts")
        cmd = [
            "ffmpeg",
            "-hide_banner", "-loglevel", "warning", "-nostats",
            "-rw_timeout", "15000000",
            "-reconnect", "1", "-reconnect_streamed", "1",
            "-reconnect_on_network_error", "1", "-reconnect_delay_max", "10",
            "-i", playback_url,
            *build_ffmpeg_args(),
            "-f", "segment",
            "-segment_time", str(SEGMENT_SECONDS),
            "-segment_format", "mpegts",
            "-reset_timestamps", "1",
            out_pattern,
        ]
        backend = "ffmpeg"
    else:
        out_file = str(ch_dir / f"kick_{channel}_{stamp}_ytdlp.ts")
        ffmpeg_in = (
            "-loglevel warning -nostats "
            "-reconnect 1 -reconnect_streamed 1 "
            "-reconnect_on_network_error 1 -reconnect_delay_max 10"
        )
        cmd = [
            sys.executable, "-m", "yt_dlp",
            "--no-config", "--no-warnings", "--no-part",
            "--impersonate", "chrome",
            "--hls-use-mpegts",
            "--downloader", "m3u8:ffmpeg",
            "--downloader-args", f"ffmpeg_i:{ffmpeg_in}",
            "--downloader-args", "ffmpeg:-loglevel warning -nostats",
            "--retries", "20", "--fragment-retries", "infinite",
            "-f", "best[height<=720]/best",
            "-o", out_file,
        ]
        if has_cookies():
            cmd += ["--cookies", COOKIES_FILE]
        cmd.append(f"https://kick.com/{channel}")
        backend = "yt-dlp"

    print(
        f"🔴 [{datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}] {channel.upper()} IS LIVE! "
        f"Starting {backend} capture -> {ch_dir.name}/ (title: {info.get('title', 'live')[:50]})",
        flush=True,
    )
    proc = subprocess.Popen(
        cmd,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return {
        "proc": proc,
        "ch_dir": ch_dir,
        "log_fh": log_fh,
        "log_path": log_path,
        "start_time": time.time(),
        "backend": backend,
        "info": info,
    }


upload_queue = queue.Queue()
queued_files = set()


def upload_worker():
    remote = uploader.setup_rclone()
    while True:
        filepath = upload_queue.get()
        if filepath is None:
            upload_queue.task_done()
            break
        try:
            uploader.upload_file(filepath, remote=remote, delete_on_success=True)
        except Exception as e:
            print(f"[WARN] Upload worker exception for {filepath}: {e}", flush=True)
        finally:
            upload_queue.task_done()


def enqueue_completed_segments(active_channels_set):
    now = time.time()
    for path in sorted(OUT_DIR.glob("*/*.ts")):
        ap = str(path.resolve())
        if ap in queued_files:
            continue
        channel = path.parent.name
        try:
            st = path.stat()
        except FileNotFoundError:
            continue
        if st.st_size < 500_000:
            continue
        # If channel is still actively recording, only upload segments idle for >=15s (closed by ffmpeg)
        if channel in active_channels_set and (now - st.st_mtime) < 15:
            continue
        queued_files.add(ap)
        upload_queue.put(ap)


NUM_UPLOAD_WORKERS = 3


def main():
    workers = []
    for _ in range(NUM_UPLOAD_WORKERS):
        t = threading.Thread(target=upload_worker, daemon=True)
        t.start()
        workers.append(t)

    active_recordings = {}
    fallback_cooldown = {}
    overall_end_time = time.time() + (MAX_RUNTIME_HOURS * 3600)

    while time.time() < overall_end_time and not STOP_REQUESTED:
        # 1. Check active recordings
        finished_channels = []
        for channel, data in active_recordings.items():
            proc = data["proc"]
            if proc.poll() is not None:
                elapsed = time.time() - data["start_time"]
                try:
                    data["log_fh"].close()
                except Exception:
                    pass
                print(
                    f"⚪ [{datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}] {channel.upper()} "
                    f"{data['backend']} exited (code={proc.returncode}, duration={elapsed/60:.1f}m)",
                    flush=True,
                )
                # Print last few lines of log if it failed very quickly
                if elapsed < 30 and data["log_path"].is_file():
                    tail = data["log_path"].read_text(encoding="utf-8", errors="ignore")[-400:]
                    if tail.strip():
                        print(f"[LOG {channel}] {tail.strip()}", flush=True)
                    if data["backend"] == "ffmpeg" and time.time() > fallback_cooldown.get(channel, 0):
                        fallback_cooldown[channel] = time.time() + 120
                        print(f"[FALLBACK] Retrying {channel} via yt-dlp...", flush=True)
                        finished_channels.append((channel, True))
                        continue
                finished_channels.append((channel, False))

        for fc, retry_ytdlp in finished_channels:
            prev = active_recordings.pop(fc, None)
            if retry_ytdlp and prev:
                active_recordings[fc] = start_recorder(fc, prev["info"], use_ytdlp_fallback=True)

        # 2. Enqueue any completed .ts segments for immediate Drive upload
        enqueue_completed_segments(set(active_recordings.keys()))

        # 3. Probe offline channels
        for channel in TARGET_CHANNELS:
            if STOP_REQUESTED or time.time() >= overall_end_time:
                break
            if channel in active_recordings:
                continue
            info = check_live(channel)
            if info.get("live"):
                active_recordings[channel] = start_recorder(channel, info)

        recording_names = list(active_recordings.keys())
        ts_now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        if recording_names:
            print(f"[{ts_now}] Recording: {', '.join(recording_names)} | Monitoring: {len(TARGET_CHANNELS)}", flush=True)
        else:
            print(f"[{ts_now}] All {len(TARGET_CHANNELS)} channels offline. Rechecking in {CHECK_INTERVAL_SEC}s...", flush=True)

        time.sleep(CHECK_INTERVAL_SEC)

    # Graceful shutdown of all active recordings
    print("\n[INFO] Session runtime limit reached. Stopping active recordings cleanly...", flush=True)
    for ch, data in active_recordings.items():
        stop_proc_group(data["proc"])
        try:
            data["log_fh"].close()
        except Exception:
            pass

    # Enqueue all remaining files, wait for parallel upload workers, then final sweep
    enqueue_completed_segments(set())
    for _ in range(NUM_UPLOAD_WORKERS):
        upload_queue.put(None)
    upload_queue.join()
    uploader.sweep_and_upload()
    print("✅ Multi-creator Kick monitoring cycle finished.", flush=True)


if __name__ == "__main__":
    main()
