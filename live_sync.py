"""
Continuous Kick stream capture with automatic live-monitoring & instant data-saver transcoding
"""
import os
import sys
import time
import subprocess
from datetime import datetime, timezone

CHANNEL = os.environ.get("CHANNEL", "uziilive").strip().lower()
MODE = os.environ.get("MODE", "360p_saver")
COOKIES_FILE = os.environ.get("COOKIES_FILE", "./cookies.txt").strip()
MAX_RUNTIME_HOURS = float(os.environ.get("MAX_RUNTIME_HOURS", "5.5"))
CHECK_INTERVAL_SEC = int(os.environ.get("CHECK_INTERVAL_SEC", "30"))

OUT_DIR = "./output_streams"
os.makedirs(OUT_DIR, exist_ok=True)

print(f"[INFO] Monitoring channel: {CHANNEL} | Mode: {MODE} | Max Hours: {MAX_RUNTIME_HOURS}", flush=True)

# Map chosen quality to FFmpeg parameters
if "360p_saver" in MODE:
    V_FILTER = "scale=-2:360:flags=lanczos"
    V_ARGS = ["-c:v", "libx264", "-preset", "veryfast", "-b:v", "450k", "-maxrate", "550k", "-bufsize", "900k", "-c:a", "aac", "-b:a", "64k", "-ar", "44100"]
elif "360p_high" in MODE:
    V_FILTER = "scale=-2:360:flags=lanczos"
    V_ARGS = ["-c:v", "libx264", "-preset", "veryfast", "-b:v", "1000k", "-maxrate", "1200k", "-bufsize", "2000k", "-c:a", "aac", "-b:a", "128k", "-ar", "44100"]
else:
    V_FILTER = None
    V_ARGS = ["-c", "copy"]

def has_cookies():
    return bool(COOKIES_FILE) and os.path.isfile(COOKIES_FILE) and os.path.getsize(COOKIES_FILE) > 20

def is_channel_live(channel):
    """Fast check using yt-dlp to see if channel is currently live without downloading"""
    chk_cmd = [
        sys.executable, "-m", "yt_dlp",
        "--dump-json",
        "--no-warnings",
        "--quiet",
        f"https://kick.com/{channel}"
    ]
    if has_cookies():
        chk_cmd += ["--cookies", COOKIES_FILE]
    try:
        res = subprocess.run(chk_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=25, text=True)
        return res.returncode == 0 and bool(res.stdout.strip())
    except Exception:
        return False

def record_stream(channel):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out_file = os.path.join(OUT_DIR, f"{channel}_{stamp}.mp4")
    
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--no-warnings",
        "-f", "best[height<=720]/best",
        "-o", out_file,
    ]
    if has_cookies():
        cmd += ["--cookies", COOKIES_FILE]
        
    if V_FILTER:
        cmd += ["--postprocessor-args", f"ffmpeg:-vf {V_FILTER} {' '.join(V_ARGS)} -movflags +faststart"]
    else:
        cmd += ["--postprocessor-args", "ffmpeg:-c copy -movflags +faststart"]
        
    cmd += [f"https://kick.com/{channel}"]
    
    print(f"[LIVE DETECTED] Starting stream capture for {channel} -> {out_file}...", flush=True)
    try:
        proc = subprocess.Popen(cmd)
        while proc.poll() is None:
            time.sleep(10)
        print(f"[STREAM FINISHED] Capture finished with exit code {proc.returncode}", flush=True)
        
        # Trigger immediate upload if file exists
        if os.path.isfile(out_file) and os.path.getsize(out_file) > 1_000_000:
            print(f"[UPLOAD] Triggering upload for {out_file}...", flush=True)
            subprocess.run([sys.executable, "upload_and_update_site.py"])
    except Exception as e:
        print(f"[ERROR in record_stream] {e}", flush=True)

# Main monitoring loop
overall_end_time = time.time() + (MAX_RUNTIME_HOURS * 3600)
print(f"[START] Monitoring loop started. Checking every {CHECK_INTERVAL_SEC}s...", flush=True)

while time.time() < overall_end_time:
    try:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Checking if {CHANNEL} is live...", flush=True)
        if is_channel_live(CHANNEL):
            print(f"🔴 {CHANNEL} IS LIVE! Recording immediately...", flush=True)
            record_stream(CHANNEL)
            print("Stream ended, resuming monitor in 30s...", flush=True)
        else:
            print(f"⚪ {CHANNEL} is currently offline. Sleeping {CHECK_INTERVAL_SEC}s...", flush=True)
    except Exception as e:
        print(f"[CHECK ERROR] {e}", flush=True)
        
    time.sleep(CHECK_INTERVAL_SEC)

print("[INFO] Overall monitoring session completed.", flush=True)
