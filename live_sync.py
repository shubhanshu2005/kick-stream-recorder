"""
Multi-Creator 24/7 Kick Stream Recorder & Cloud Sync
Monitors all configured Kick creators concurrently in real-time.
"""
import os
import sys
import time
import subprocess
from datetime import datetime, timezone
from pathlib import Path

MODE = os.environ.get("MODE", "360p_saver")
COOKIES_FILE = os.environ.get("COOKIES_FILE", "./cookies.txt").strip()
MAX_RUNTIME_HOURS = float(os.environ.get("MAX_RUNTIME_HOURS", "5.5"))
CHECK_INTERVAL_SEC = int(os.environ.get("CHECK_INTERVAL_SEC", "30"))
CHANNELS_INPUT = os.environ.get("CHANNELS", "").strip()

OUT_DIR = Path("./output_streams")
OUT_DIR.mkdir(parents=True, exist_ok=True)

# 1. Parse Channels
def get_channel_list():
    channels = []
    if CHANNELS_INPUT:
        for ch in CHANNELS_INPUT.replace(";", ",").split(","):
            c = ch.strip().lower()
            if c and c not in channels:
                channels.append(c)
    
    # Also load from channels.txt if exists
    txt_path = Path("channels.txt")
    if txt_path.is_file():
        for line in txt_path.read_text(encoding="utf-8").splitlines():
            line = line.strip().lower()
            if line and not line.startswith("#") and line not in channels:
                channels.append(line)
                
    if not channels:
        channels = ["uziilive"]
    return channels

TARGET_CHANNELS = get_channel_list()
print(f"[START] Multi-Creator Monitor Active for {len(TARGET_CHANNELS)} channels:", flush=True)
for idx, ch in enumerate(TARGET_CHANNELS, start=1):
    print(f"  {idx}. {ch}", flush=True)
print(f"[CONFIG] Mode: {MODE} | Max Session: {MAX_RUNTIME_HOURS}h | Check: {CHECK_INTERVAL_SEC}s\n", flush=True)

# Quality configurations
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

def check_live(channel):
    # Primary: yt-dlp with chrome impersonation (bypasses Kick Cloudflare)
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--dump-json",
        "--no-warnings",
        "--quiet",
        "--impersonate", "chrome",
        f"https://kick.com/{channel}"
    ]
    if has_cookies():
        cmd += ["--cookies", COOKIES_FILE]
    try:
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=25, text=True)
        if res.returncode == 0 and bool(res.stdout.strip()):
            return True
    except Exception:
        pass
    # Fallback: Kick v2 API check
    try:
        import urllib.request, json as _json
        req = urllib.request.Request(
            f"https://kick.com/api/v2/channels/{channel}",
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
        )
        data = _json.loads(urllib.request.urlopen(req, timeout=10).read().decode())
        return bool(data.get("livestream"))
    except Exception:
        return False

def start_recorder(channel):
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    out_file = OUT_DIR / f"{channel}_{stamp}.mp4"
    
    cmd = [
        sys.executable, "-m", "yt_dlp",
        "--no-warnings",
        "--impersonate", "chrome",
        "-f", "best[height<=720]/best",
        "-o", str(out_file),
    ]
    if has_cookies():
        cmd += ["--cookies", COOKIES_FILE]
        
    if V_FILTER:
        cmd += ["--postprocessor-args", f"ffmpeg:-vf {V_FILTER} {' '.join(V_ARGS)} -movflags +faststart"]
    else:
        cmd += ["--postprocessor-args", "ffmpeg:-c copy -movflags +faststart"]
        
    cmd += [f"https://kick.com/{channel}"]
    
    print(f"🔴 [{datetime.now().strftime('%H:%M:%S')}] {channel.upper()} IS LIVE! Starting capture -> {out_file.name}", flush=True)
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    return {"proc": proc, "outfile": out_file, "start_time": time.time()}

# Active recording tracking {channel: {proc, outfile, start_time}}
active_recordings = {}

overall_end_time = time.time() + (MAX_RUNTIME_HOURS * 3600)

while time.time() < overall_end_time:
    # 1. Check all active recordings
    finished_channels = []
    for channel, data in active_recordings.items():
        proc = data["proc"]
        if proc.poll() is not None:
            outfile = data["outfile"]
            elapsed_min = (time.time() - data["start_time"]) / 60
            print(f"⚪ [{datetime.now().strftime('%H:%M:%S')}] {channel.upper()} stream ended (Duration: {elapsed_min:.1f}m)", flush=True)
            
            # If recording exists and > 1MB, upload immediately
            if outfile.is_file() and outfile.stat().st_size > 1_000_000:
                print(f"📤 Uploading {outfile.name} ({outfile.stat().st_size / (1024**2):.1f} MB) to Google Drive...", flush=True)
                try:
                    subprocess.Popen([sys.executable, "upload_and_update_site.py"])
                except Exception as e:
                    print(f"⚠️ Upload trigger error: {e}", flush=True)
                    
            finished_channels.append(channel)
            
    for fc in finished_channels:
        active_recordings.pop(fc, None)
        
    # 2. Check offline channels
    for channel in TARGET_CHANNELS:
        if channel in active_recordings:
            continue
            
        is_live = check_live(channel)
        if is_live:
            active_recordings[channel] = start_recorder(channel)
            
    # Print status line
    recording_names = list(active_recordings.keys())
    if recording_names:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Currently recording: {', '.join(recording_names)} | Monitoring total: {len(TARGET_CHANNELS)}", flush=True)
    else:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] All {len(TARGET_CHANNELS)} channels offline. Rechecking in {CHECK_INTERVAL_SEC}s...", flush=True)
        
    time.sleep(CHECK_INTERVAL_SEC)

# Cleanup on overall timeout
print("\n[INFO] Session runtime limit reached. Terminating active recordings safely...", flush=True)
for ch, data in active_recordings.items():
    try:
        data["proc"].terminate()
        data["proc"].wait(timeout=10)
    except Exception:
        pass
        
# Final upload trigger
subprocess.run([sys.executable, "upload_and_update_site.py"])
print("✅ Multi-creator monitoring cycle finished.", flush=True)
