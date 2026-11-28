"""
YouTube Live Stream Recorder — Clean Production Template
- Strict videoDetails + channelId live detection (no false sidebar matches)
- Zero-gap FFmpeg 1-hour MPEG-TS segmenting (immune to disk-full crashes)
- Active-segment stall detector (immune to uploaded chunks being deleted)
- Auto-upload to Gofile (with dynamic server fallback) + verified Google Drive (rclone) fallback
"""

import configparser
import glob
import json
import os
import re
import shutil
import signal
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from queue import Empty, Queue

# ===================== CONFIGURATION =====================
CHANNEL_HANDLE = os.getenv("CHANNEL_HANDLE", "@example_channel").strip()
TARGET_CHANNEL_ID = os.getenv("TARGET_CHANNEL_ID", "").strip()
MAX_RUNTIME_HOURS = min(11.25, max(0.1, float(os.getenv("HOURS", "4.5"))))
SEGMENT_SECONDS = int(os.getenv("SEGMENT_SECONDS", "3600"))   # 1-hour rolling chunks
PROBE_INTERVAL_SEC = int(os.getenv("PROBE_INTERVAL_SEC", "30"))
MIN_CHUNK_BYTES = 1_000_000                                   # 1 MB minimum valid chunk
MIN_FREE_DISK_BYTES = 2 * 1024**3                             # 2 GB disk safety floor

WORK_DIR = os.getenv("WORK_DIR", "/tmp/yt_recorder").strip()
CHUNKS_DIR = os.path.join(WORK_DIR, "chunks")
LOGS_DIR = os.path.join(WORK_DIR, "logs")
COOKIE_PATH = os.getenv("COOKIE_FILE", os.path.join(WORK_DIR, "cookies.txt")).strip()
RCLONE_PATH = os.getenv("RCLONE_FILE", os.path.join(WORK_DIR, "rclone.conf")).strip()

GOFILE_TOKEN = os.getenv("GOFILE_TOKEN", "").strip()
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

os.makedirs(CHUNKS_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

LOG_LOCK = threading.Lock()
STOP_EVENT = threading.Event()
UPLOAD_QUEUE = Queue()
ACTIVE_PROCS = set()
PROCS_LOCK = threading.Lock()
DRIVE_REMOTE = None


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    with LOG_LOCK:
        print(f"[{ts}] {msg}", flush=True)


def has_cookies():
    return bool(COOKIE_PATH) and os.path.isfile(COOKIE_PATH) and os.path.getsize(COOKIE_PATH) > 50


def detect_drive_remote():
    if not (RCLONE_PATH and os.path.isfile(RCLONE_PATH)):
        return None
    cp = configparser.ConfigParser(interpolation=None)
    try:
        cp.read(RCLONE_PATH, encoding="utf-8-sig")
        for sec in cp.sections():
            if cp.get(sec, "type", fallback="").strip().lower() == "drive":
                return sec
    except Exception:
        pass
    return None


def notify_tg(text):
    if not (TG_TOKEN and TG_CHAT_ID):
        return
    try:
        data = urllib.parse.urlencode({"chat_id": TG_CHAT_ID, "text": text}).encode()
        urllib.request.urlopen(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage", data=data, timeout=10)
    except Exception:
        pass


def stop_proc_group(proc):
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGINT)
        proc.wait(timeout=8)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            pass


def handle_signal(signum, frame):
    STOP_EVENT.set()
    log("Stop signal received; flushing uploads...")
    with PROCS_LOCK:
        for p in list(ACTIVE_PROCS):
            stop_proc_group(p)


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


# ===================== UPLOAD ENGINE =====================
def upload_to_gofile(filepath):
    auth = ["-H", f"Authorization: Bearer {GOFILE_TOKEN}"] if GOFILE_TOKEN else []
    endpoints = ["https://upload.gofile.io/uploadfile"]
    try:
        srv_raw = subprocess.check_output(["curl", "-s", "--max-time", "10", "https://api.gofile.io/servers"], text=True, timeout=12)
        srv = (json.loads(srv_raw).get("data", {}).get("servers") or [{}])[0].get("name")
        if srv:
            endpoints.append(f"https://{srv}.gofile.io/contents/uploadfile")
    except Exception:
        pass

    for url in endpoints:
        try:
            cmd = ["curl", "-s", "--connect-timeout", "20", "--max-time", "900"] + auth + ["-X", "POST", url, "-F", f"file=@{filepath}"]
            out = subprocess.check_output(cmd, text=True, timeout=920)
            res = json.loads(out)
            if res.get("status") == "ok":
                link = (res.get("data") or {}).get("downloadPage")
                if link:
                    return link
        except Exception as exc:
            log(f"gofile_attempt_err | {os.path.basename(filepath)} | {exc}")
    return None


def upload_to_gdrive(filepath, handle):
    if not (DRIVE_REMOTE and os.path.isfile(RCLONE_PATH)):
        return None
    clean_ch = handle.lstrip("@")
    date_dir = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    fname = os.path.basename(filepath)
    remote_path = f"{DRIVE_REMOTE}:YouTubeRecordings/{clean_ch}/{date_dir}/{fname}"
    local_size = os.path.getsize(filepath)
    try:
        subprocess.run(
            ["rclone", "--config", RCLONE_PATH, "copyto", filepath, remote_path, "--drive-chunk-size", "64M", "--transfers", "1", "--retries", "3"],
            check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=1800,
        )
        stat_out = subprocess.check_output(["rclone", "--config", RCLONE_PATH, "lsjson", remote_path, "--stat"], text=True, timeout=30)
        st = json.loads(stat_out)
        if st.get("ID") and int(st.get("Size", 0)) == local_size:
            return f"https://drive.google.com/file/d/{st['ID']}/view"
    except Exception as exc:
        log(f"gdrive_upload_error | {fname} | {exc}")
    return None


def upload_worker():
    while not (STOP_EVENT.is_set() and UPLOAD_QUEUE.empty()):
        try:
            filepath, handle, attempt = UPLOAD_QUEUE.get(timeout=2)
        except Empty:
            continue
        if not os.path.isfile(filepath):
            UPLOAD_QUEUE.task_done()
            continue

        fname = os.path.basename(filepath)
        size_mb = os.path.getsize(filepath) / 1048576
        log(f"upload_started | {handle} | {fname} ({size_mb:.1f} MB)")

        method, link = "Google Drive", upload_to_gdrive(filepath, handle)
        if not link:
            method, link = "Gofile", upload_to_gofile(filepath)

        if link:
            log(f"UPLOAD_PASS ({method}) | {handle} | {fname} ({size_mb:.1f} MB)")
            notify_tg(f"Recorded ({method})\nChannel: {handle}\nFile: {fname} ({size_mb:.1f} MB)")
            summary_file = os.getenv("GITHUB_STEP_SUMMARY")
            if summary_file:
                with open(summary_file, "a", encoding="utf-8") as sf:
                    sf.write(f"- **{method} ({fname}, {size_mb:.1f} MB):** Uploaded\n")
            try:
                os.remove(filepath)
            except Exception:
                pass
        else:
            log(f"UPLOAD_FAIL (attempt {attempt}) | {handle} | {fname}")
            if attempt < 3 and shutil.disk_usage(WORK_DIR).free > MIN_FREE_DISK_BYTES:
                time.sleep(15)
                UPLOAD_QUEUE.put((filepath, handle, attempt + 1))
        UPLOAD_QUEUE.task_done()


# ===================== STRICT LIVE DETECTOR =====================
def extract_json_after(html, key, max_scan=200000):
    m = re.search(re.escape(key) + r"\s*:", html or "")
    if not m:
        return None
    start = html.find("{", m.end())
    if start == -1:
        return None
    depth, in_str, esc = 0, False, False
    for i in range(start, min(len(html), start + max_scan)):
        c = html[i]
        if esc:
            esc = False
            continue
        if c == "\\" and in_str:
            esc = True
            continue
        if c == '"':
            in_str = not in_str
            continue
        if not in_str:
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    try:
                        obj = json.loads(html[start : i + 1])
                        return obj if isinstance(obj, dict) else None
                    except Exception:
                        return None
    return None


def parse_live_video_details(html, target_cid):
    vd = extract_json_after(html, '"videoDetails"')
    if not vd or not vd.get("videoId"):
        return None
    if target_cid and vd.get("channelId") and vd.get("channelId") != target_cid:
        return None
    if vd.get("isUpcoming"):
        return None
    bc = extract_json_after(html, '"liveBroadcastDetails"') or {}
    is_live_now = bc.get("isLiveNow")
    if is_live_now is True or (vd.get("isLive") is True and is_live_now is not False):
        return str(vd["videoId"])
    return None


def curl_get(url):
    cmd = [
        "curl", "-s", "-L", "--compressed", "--max-time", "10",
        "-H", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "-H", "Accept-Language: en-US,en;q=0.9",
    ]
    if has_cookies():
        cmd += ["--cookie", COOKIE_PATH]
    cmd.append(url)
    try:
        return subprocess.check_output(cmd, text=True, encoding="utf-8", errors="replace", timeout=12)
    except Exception:
        return ""


def fetch_live_video_id():
    html_live = curl_get(f"https://www.youtube.com/{CHANNEL_HANDLE}/live")
    vid = parse_live_video_details(html_live, TARGET_CHANNEL_ID)
    if vid:
        return vid, "live_url"

    html_streams = curl_get(f"https://www.youtube.com/{CHANNEL_HANDLE}/streams")
    checked = set()
    for m in re.finditer(r'"videoId"\s*:\s*"([A-Za-z0-9_-]{11})"', html_streams):
        cand = m.group(1)
        if cand in checked:
            continue
        ctx = html_streams[max(0, m.start() - 1200) : min(len(html_streams), m.end() + 1200)].lower()
        if any(k in ctx for k in ('"islivenow":true', '"style":"live"', "badge_style_type_live_now")):
            checked.add(cand)
            w_html = curl_get(f"https://www.youtube.com/watch?v={cand}")
            verified = parse_live_video_details(w_html, TARGET_CHANNEL_ID)
            if verified:
                return verified, "streams_tab"
    return None, None


# ===================== ZERO-GAP FFMPEG RECORDER =====================
def record_stream_continuous(video_id, session_end):
    slug = re.sub(r"[^A-Za-z0-9_-]+", "_", CHANNEL_HANDLE.lstrip("@"))
    watch_url = f"https://www.youtube.com/watch?v={video_id}"
    js_args = ["--js-runtimes", "node", "--remote-components", "ejs:github"] if shutil.which("node") else ["--remote-components", "ejs:github"]
    clients = ["web_safari", "web_creator", "mweb", "tv", "web"] if has_cookies() else ["android", "mweb", "web_safari", "tv"]

    captured_any = False
    err_reason = "ended"

    for client in clients:
        if STOP_EVENT.is_set() or time.time() >= session_end:
            return captured_any, "session_end"

        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SUTC")
        seg_prefix = os.path.join(CHUNKS_DIR, f"{slug}_{video_id}_{stamp}_part")
        seg_pattern = f"{seg_prefix}%03d.ts"
        ff_log_path = os.path.join(LOGS_DIR, f"ffmpeg_{slug}.log")

        yt_cmd = [
            "yt-dlp", "--no-config", "--no-warnings", "--quiet", "--no-progress",
            "--no-playlist", "--no-live-from-start",
            "--match-filters", "is_live", "--force-ipv4",
            "--hls-use-mpegts", "--downloader", "m3u8:native",
            "--retries", "15", "--fragment-retries", "infinite", "--skip-unavailable-fragments",
            "--impersonate", "chrome",
            "-f", "b[height=720][protocol*=m3u8]/b[protocol*=m3u8]/b[height=720]/b",
            "-S", "res,fps,br",
            "-o", "-",
        ] + js_args

        if client not in ("android", "ios", "android_vr"):
            yt_cmd += [
                "--extractor-args", f"youtube:player_client={client};fetch_pot=always",
                "--extractor-args", "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416",
            ]
            if has_cookies():
                yt_cmd += ["--cookies", COOKIE_PATH]
        else:
            yt_cmd += ["--extractor-args", f"youtube:player_client={client}"]
        yt_cmd.append(watch_url)

        ff_cmd = [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-fflags", "+genpts+discardcorrupt",
            "-i", "pipe:0",
            "-c", "copy",
            "-f", "segment",
            "-segment_format", "mpegts",
            "-segment_time", str(SEGMENT_SECONDS),
            "-reset_timestamps", "1",
            seg_pattern,
        ]

        log(f"stream_start | {CHANNEL_HANDLE} | vid={video_id} | client={client}")
        ff_log_fh = open(ff_log_path, "ab")
        yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        ff_proc = subprocess.Popen(ff_cmd, stdin=yt_proc.stdout, stdout=subprocess.DEVNULL, stderr=ff_log_fh, start_new_session=True)
        yt_proc.stdout.close()

        with PROCS_LOCK:
            ACTIVE_PROCS.add(yt_proc)
            ACTIVE_PROCS.add(ff_proc)

        err_reason = "ended"

        def err_reader(stream):
            nonlocal err_reason
            for raw in iter(stream.readline, b""):
                line = raw.decode("utf-8", errors="replace").strip()
                low = line.lower()
                if "sign in to confirm" in low:
                    err_reason = "botcheck"
                elif "members-only" in low or "join this channel" in low:
                    err_reason = "members_only"
                elif "http error 403" in low or "403 forbidden" in low:
                    err_reason = "forbidden_403"
                elif any(k in low for k in ("does not pass filter", "live event has ended", "not currently live")):
                    err_reason = "stream_ended"
                elif "error:" in low:
                    log(f"yt_dlp_err | {line[:180]}")

        t_err = threading.Thread(target=err_reader, args=(yt_proc.stderr,), daemon=True)
        t_err.start()

        queued_files = set()
        last_active_seg = None
        last_active_size = 0
        last_growth = time.time()

        try:
            while yt_proc.poll() is None and ff_proc.poll() is None and not STOP_EVENT.is_set() and time.time() < session_end:
                time.sleep(4)
                segs = sorted(glob.glob(f"{seg_prefix}*.ts"))
                if len(segs) >= 2:
                    for done_seg in segs[:-1]:
                        if done_seg not in queued_files and os.path.isfile(done_seg):
                            sz = os.path.getsize(done_seg)
                            if sz >= MIN_CHUNK_BYTES:
                                queued_files.add(done_seg)
                                captured_any = True
                                log(f"segment_ready | {os.path.basename(done_seg)} ({sz / 1048576:.1f} MB) -> queuing upload")
                                UPLOAD_QUEUE.put((done_seg, CHANNEL_HANDLE, 1))

                if segs:
                    cur_seg = segs[-1]
                    cur_sz = os.path.getsize(cur_seg) if os.path.isfile(cur_seg) else 0
                    if cur_seg != last_active_seg or cur_sz > last_active_size:
                        last_active_seg = cur_seg
                        last_active_size = cur_sz
                        last_growth = time.time()
                if time.time() - last_growth > 150:
                    err_reason = "stalled"
                    log("stream_stalled | no growth for 150s, reconnecting...")
                    break
        finally:
            stop_proc_group(yt_proc)
            stop_proc_group(ff_proc)
            t_err.join(timeout=3)
            ff_log_fh.close()
            with PROCS_LOCK:
                ACTIVE_PROCS.discard(yt_proc)
                ACTIVE_PROCS.discard(ff_proc)

        for rem_seg in sorted(glob.glob(f"{seg_prefix}*.ts")):
            if rem_seg not in queued_files and os.path.isfile(rem_seg):
                sz = os.path.getsize(rem_seg)
                if sz >= MIN_CHUNK_BYTES:
                    queued_files.add(rem_seg)
                    captured_any = True
                    log(f"final_segment_saved | {os.path.basename(rem_seg)} ({sz / 1048576:.1f} MB) -> queuing upload")
                    UPLOAD_QUEUE.put((rem_seg, CHANNEL_HANDLE, 1))
                else:
                    try:
                        os.remove(rem_seg)
                    except Exception:
                        pass

        if captured_any:
            return True, err_reason
        if err_reason == "stream_ended":
            return False, "stream_ended"
        time.sleep(2)

    return False, err_reason


def main():
    global DRIVE_REMOTE
    DRIVE_REMOTE = detect_drive_remote()
    session_end = time.time() + int(MAX_RUNTIME_HOURS * 3600)
    log(f"STARTED | channel={CHANNEL_HANDLE} | cookies={has_cookies()} | drive={DRIVE_REMOTE} | max_hours={MAX_RUNTIME_HOURS}")

    threading.Thread(target=upload_worker, daemon=True).start()

    try:
        while not STOP_EVENT.is_set() and time.time() < session_end:
            vid, src = fetch_live_video_id()
            if not vid:
                time.sleep(PROBE_INTERVAL_SEC)
                continue

            log(f"LIVE_DETECTED | {CHANNEL_HANDLE} | vid={vid} | source={src}")
            fail_streak = 0
            while not STOP_EVENT.is_set() and time.time() < session_end:
                ok, reason = record_stream_continuous(vid, session_end)
                if ok:
                    fail_streak = 0
                    time.sleep(2)
                elif reason == "stream_ended":
                    break
                else:
                    fail_streak += 1
                    if fail_streak >= 3:
                        break
                    time.sleep(5)
            time.sleep(6)
    finally:
        STOP_EVENT.set()
        with PROCS_LOCK:
            for p in list(ACTIVE_PROCS):
                stop_proc_group(p)
        UPLOAD_QUEUE.join()
        log("CLEAN EXIT | All uploads completed.")


if __name__ == "__main__":
    main()
