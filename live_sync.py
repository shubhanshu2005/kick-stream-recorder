"""
Continuous stream capture with instant data-saver transcoding
"""
import os
import sys
import time
import subprocess
from datetime import datetime, timezone

CHANNEL = os.environ.get("CHANNEL", "uziilive").strip().lower()
MODE = os.environ.get("MODE", "360p_saver")
OUT_DIR = "./output_streams"
os.makedirs(OUT_DIR, exist_ok=True)

print(f"[INFO] Monitoring channel: {CHANNEL} with mode: {MODE}", flush=True)

# Map chosen quality to FFmpeg parameters
if "360p_saver" in MODE:
    # 360p extreme data saver (~400kbps, 1 hour is only ~180MB)
    V_FILTER = "scale=-2:360"
    V_BITRATE = ["-c:v", "libx264", "-preset", "veryfast", "-b:v", "400k", "-maxrate", "500k", "-bufsize", "800k", "-c:a", "aac", "-b:a", "64k"]
elif "360p_high" in MODE:
    # 360p high bitrate (~1000kbps, sharp mobile gaming)
    V_FILTER = "scale=-2:360"
    V_BITRATE = ["-c:v", "libx264", "-preset", "veryfast", "-b:v", "1000k", "-maxrate", "1200k", "-bufsize", "2000k", "-c:a", "aac", "-b:a", "128k"]
else:
    # Original Kick lossless copy
    V_FILTER = None
    V_BITRATE = ["-c", "copy"]

target_url = f"https://kick.com/{CHANNEL}"
stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
out_file = os.path.join(OUT_DIR, f"{CHANNEL}_{stamp}.mp4")

cmd = [
    sys.executable, "-m", "yt_dlp",
    "--no-warnings",
    "-f", "best[height<=720]/best",
]

if V_FILTER:
    cmd += ["--postprocessor-args", f"ffmpeg:-vf {V_FILTER} {' '.join(V_BITRATE)}"]
else:
    cmd += ["--postprocessor-args", "ffmpeg:-c copy"]

cmd += ["-o", out_file, target_url]

print(f"[INFO] Running recorder command for up to 3.8 hours...", flush=True)
try:
    # Let it record the live stream for the session duration (max 3.8 hours per runner)
    proc = subprocess.Popen(cmd)
    end_time = time.time() + (3.8 * 3600)
    while proc.poll() is None and time.time() < end_time:
        time.sleep(10)
    if proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=10)
except Exception as e:
    print(f"[ERROR] {e}", flush=True)

print("[INFO] Capture window finished.", flush=True)
