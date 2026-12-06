# ==============================================================================
# YOUTUBE LIVE STREAM ARCHIVER v3.8.3 — STANDALONE SHAREABLE EDITION (Kaggle)
# ==============================================================================
# Features:
#   - 24/7 multi-channel monitoring (recommended: 4-6 channels per Kaggle notebook)
#   - Hybrid Auth + Cloudflare WARP (Blue-Green proxy rotation on botcheck/403):
#       * Primary: Cookieless + WARP (best stability for public streams)
#       * Fallback: Cookie + WARP (auto-switches on members-only / age-restricted)
#   - Anti-Chopping Guard: ffprobe duration check + upload deduplication
#       * Preserves completed 1h chunks & legitimate short stream endings
#       * Discards tiny botcheck/403 retry partials (< MIN_PARTIAL_DURATION_SEC)
#   - Landscape (1280x720) & Portrait/Shorts Live (720x1280) 720p preference
#   - bgutil PO-Token server (auto-matches installed pip version) + Deno JS runtime
#   - Parallel uploads: Gofile (no account needed) + Google Drive (rclone) + Pixeldrain
#   - Optional Telegram notifications + SHA-256 rescue to /kaggle/working/failed_uploads
#   - 11.0h safe runtime with graceful shutdown & upload queue drain
# ==============================================================================

import configparser
import glob
import hashlib
import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from queue import Empty, Queue

# ===================== 1. USER SETTINGS (YAHAN APNA DATA DAALO) =====================
# Apne YouTube channels add karo.
# Channel ID (24-char "UC..." ID) optional hai, lekin dene se live detection zyada accurate hota hai.
YOUTUBE_CHANNELS = [
    {"name": "Rz Unscripted", "handle": "@rzunscripted08", "channel_id": "UCrM7NqiwJt-vZQSutXbWxlQ"},
    {"name": "Rishikesh Bawaal", "handle": "@Rishikeshbawaal", "channel_id": "UCabpdv56SjK3Vexbw2-TFmg"},
    {"name": "Jassi Is Live 06", "handle": "@jassiislivee06", "channel_id": "UCIwT40YldDSQ64zVL1HJ1Bw"},
    {"name": "The Jassi Live", "handle": "@thejassilive", "channel_id": "UC5TqzXAyi39csmR72vynW2w"},
    {"name": "HEYB69", "handle": "@HEYB69IRL", "channel_id": "UCIj7XNPnTHQ8WRQVcDyfEiA"},
    {"name": "Rz Is Live 00", "handle": "@rzislive00", "channel_id": "UC9h8oT8--WPY1R4z-OMDKNg"},
    {"name": "Realzeal.official", "handle": "@Realzeal.official", "channel_id": "UCDxTnyiBjk-SI3ySaGjw9wA"},
    {"name": "Roshan Echo", "handle": "@Roshanecho", "channel_id": "UCppBiGQ7ct83q8IcLKSF2vQ"},
    {"name": "Keyhhtt", "handle": "@keyhhtt", "channel_id": "UCIO9Yxrs9uAZgdrrZr-yc3A"},
    {"name": "Anurag Pratap", "handle": "@anuragpratap7633", "channel_id": "UCMMSseLajKweHbkONabSIDw"},
    {"name": "Lord Kaos Live", "handle": "@LordKaosLive", "channel_id": "UCXko2yIdrU5G9Mr_VSTFPKQ"},
    {"name": "floxiclip", "handle": "@floxiclip", "channel_id": "UCNty54b8Vzmk-9BRYfF0EVQ"},
    {"name": "Ujx Live 2.0", "handle": "@Ujxlivee2.0", "channel_id": "UCjAB47M8LiPXi61pQd_ii1Q"},
    {"name": "Nosharam Vibes", "handle": "@Nosharamvibess", "channel_id": "UC_d2nlH997INIcBH2K5FtPA"},
]

SEGMENT_SECONDS = int(os.environ.get("SEGMENT_SECONDS", "3600"))  # 1-hour rolling chunks (override via env for tests)
MAX_RUNTIME_HOURS = float(os.environ.get("MAX_RUNTIME_HOURS", "5.2"))           # Kaggle 12h limit se pehle clean exit (11.0h safe)
MAX_TOTAL_HOURS = float(os.environ.get("MAX_TOTAL_HOURS", "5.6"))             # Hard shutdown + upload drain deadline
MIN_CHUNK_BYTES = 1_000_000        # Minimum file size (1 MB)
MIN_MEDIA_DURATION_SEC = 5.0       # 5s se chhote corrupt stubs skip honge
MIN_PARTIAL_DURATION_SEC = 45.0    # Anti-chopping floor (botcheck/403 tiny partials discard)
DRIVE_FOLDER = os.environ.get("DRIVE_FOLDER_OVERRIDE", "YouTubeRecordings").strip() or "YouTubeRecordings"  # Google Drive me main folder ka naam
UPLOAD_WORKERS = 2                 # Parallel upload threads
FAST_POLL_MODE = True              # True = 25s poll (high priority); False = 45-60s poll
# ====================================================================================

_test_ch_raw = os.environ.get("TEST_CHANNELS_JSON", "").strip()
if _test_ch_raw:
    if _test_ch_raw.startswith("["):
        YOUTUBE_CHANNELS = json.loads(_test_ch_raw)
    else:
        YOUTUBE_CHANNELS = [
            {"name": p.split(":")[0].lstrip("@"), "handle": p.split(":")[0], "channel_id": p.split(":")[1] if ":" in p else ""}
            for p in _test_ch_raw.split(",") if p.strip()
        ]

# Validate user edited placeholders
_VALID_CHANNELS = []
for _ch in YOUTUBE_CHANNELS:
    _h = str(_ch.get("handle", "")).strip()
    if not _h:
        continue
    if not _h.startswith("@"):
        _h = "@" + _h
    _cid = str(_ch.get("channel_id", "")).strip()
    if _cid.startswith("UC_REPLACE"):
        _cid = ""
    _VALID_CHANNELS.append({
        "name": str(_ch.get("name") or _h.lstrip("@")).strip(),
        "handle": _h,
        "channel_id": _cid,
    })

assert _VALID_CHANNELS, "FAIL: YOUTUBE_CHANNELS khali hai! Apne channels add karo."
assert not any(c["handle"].lower().startswith("@channel_handle_") for c in _VALID_CHANNELS), (
    "FAIL: Pehle YOUTUBE_CHANNELS me '@channel_handle_1' hata kar apne asli YouTube handles daalo!"
)

os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
os.environ.setdefault("no_proxy", "127.0.0.1,localhost")

CORE_VERSION = "v3.8.3-standalone"
PROCESS_START = time.time()
ABS_SHUTDOWN_DEADLINE = PROCESS_START + int(MAX_TOTAL_HOURS * 3600)
ACTIVE_SHUTDOWN_DEADLINE = ABS_SHUTDOWN_DEADLINE

WORK_DIR = os.environ.get("ARCHIVER_WORK_DIR", "/tmp/yt_archiver")
CHUNKS_DIR = f"{WORK_DIR}/chunks"
LOGS_DIR = f"{WORK_DIR}/logs"
MASTER_COOKIE_PATH = f"{WORK_DIR}/cookies_master.txt"
RCLONE_PATH = f"{WORK_DIR}/rclone.conf"
LINKS_BASE = "/kaggle/working" if os.path.isdir("/kaggle/working") else WORK_DIR
LINKS_FILE = f"{LINKS_BASE}/youtube_links.txt"
MIN_FREE_DISK_BYTES = 3 * 1024**3

os.makedirs(CHUNKS_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

LOG_LOCK = threading.Lock()
LINKS_SYNC_LOCK = threading.Lock()
SHUTDOWN_LOCK = threading.Lock()
PROCS_LOCK = threading.Lock()
EXTRACT_LOCK = threading.Lock()
BGUTIL_LOCK = threading.Lock()
REMOTE_LOCK = threading.Lock()
SUPPRESS_LOCK = threading.Lock()
UNCONFIRMED_LOCK = threading.Lock()
UPLOAD_STATS_LOCK = threading.Lock()
UPLOAD_PROCS_LOCK = threading.Lock()
AUTH_LOCK = threading.Lock()
QUEUED_PATHS_LOCK = threading.Lock()

STOP_EVENT = threading.Event()
UPLOAD_DRAIN_EVENT = threading.Event()
UPLOAD_QUEUE = Queue()

ACTIVE_PROCS = set()
UPLOAD_PROCS = set()
DRIVE_REMOTES = []
DEAD_REMOTES = set()
REMOTE_401_STRIKES = {}
SUPPRESSED_VIDS = {}
ALERTED_RESTRICTED = set()
UNCONFIRMED_UPLOADS = []
UPLOAD_STATS = {"gdrive": 0, "gofile": 0, "pixeldrain": 0}
AUTH_MODE_CACHE = {}
QUEUED_PATHS = set()

BGUTIL_PROC = None
BGUTIL_LOG_FH = None
JS_RUNTIME_ARGS = ["--remote-components", "ejs:github"]
HAS_COOKIES = False

GOFILE_TOKEN = ""
PD_API_KEY = ""
TG_TOKEN = ""
TG_CHAT_ID = ""

UA_CHROME = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


# ===================== 2. HELPERS & PROCESS CONTROL =====================
def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    with LOG_LOCK:
        print(f"[{ts}] [yt] {msg}", flush=True)


def save_link(handle, fname, size_mb, method, link):
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    line = f"[{ts}] {handle} | {fname} ({size_mb:.1f} MB) | {method} | {link}\n"
    with LOG_LOCK:
        with open(LINKS_FILE, "a", encoding="utf-8") as fh:
            fh.write(line)


def get_secret(name):
    val = os.environ.get(name, "").strip()
    if val:
        return val
    try:
        from kaggle_secrets import UserSecretsClient
        return (UserSecretsClient().get_secret(name) or "").strip()
    except Exception:
        return ""


def _sleep_stop(sec):
    end = time.time() + sec
    while time.time() < end:
        if STOP_EVENT.is_set():
            return
        time.sleep(min(1.0, max(0.05, end - time.time())))


def _set_shutdown_deadline():
    global ACTIVE_SHUTDOWN_DEADLINE
    with SHUTDOWN_LOCK:
        ACTIVE_SHUTDOWN_DEADLINE = min(ABS_SHUTDOWN_DEADLINE, time.time() + 1800)


def _get_shutdown_deadline():
    with SHUTDOWN_LOCK:
        return ACTIVE_SHUTDOWN_DEADLINE


def _rem_budget(default_s):
    if not STOP_EVENT.is_set():
        return default_s
    rem = int(_get_shutdown_deadline() - time.time())
    return max(0, min(default_s, rem))


def stop_proc_group(proc, grace_s=8.0):
    if proc is None or proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGINT)
        proc.wait(timeout=grace_s)
    except Exception:
        pass
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=3.0)
        except Exception:
            pass
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=2.0)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


def _abort_proc(proc, grace_s=2.0):
    if proc is None or proc.poll() is not None:
        return
    if STOP_EVENT.is_set():
        rem = _get_shutdown_deadline() - time.time()
        grace_s = max(0.0, min(grace_s, rem))
    if grace_s > 0.2:
        try:
            os.killpg(proc.pid, signal.SIGINT)
            proc.wait(timeout=grace_s)
        except Exception:
            pass
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=1.5)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
    try:
        if proc.stdout:
            proc.stdout.close()
        if proc.stderr:
            proc.stderr.close()
    except Exception:
        pass


def _run_bounded(cmd, default_s, min_rem=5):
    if STOP_EVENT.is_set() and _rem_budget(default_s) < min_rem:
        return None, "", "shutdown_deadline_skipped"
    start_t = time.time()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
    with UPLOAD_PROCS_LOCK:
        UPLOAD_PROCS.add(proc)
    try:
        while True:
            now = time.time()
            if (now - start_t) >= default_s:
                _abort_proc(proc, grace_s=1.0)
                return None, "", "timeout"
            if STOP_EVENT.is_set() and now >= _get_shutdown_deadline():
                _abort_proc(proc, grace_s=0.0)
                return None, "", "shutdown_deadline_aborted"
            wait_step = min(1.0, max(0.05, default_s - (now - start_t)))
            if STOP_EVENT.is_set():
                wait_step = min(wait_step, max(0.05, _get_shutdown_deadline() - now))
            try:
                out_b, err_b = proc.communicate(timeout=wait_step)
                return proc.returncode, out_b.decode("utf-8", errors="replace"), err_b.decode("utf-8", errors="replace")
            except subprocess.TimeoutExpired:
                continue
    finally:
        with UPLOAD_PROCS_LOCK:
            UPLOAD_PROCS.discard(proc)


def _reset_401(rem):
    with REMOTE_LOCK:
        REMOTE_401_STRIKES[rem] = 0


def _record_401(rem, ctx):
    with REMOTE_LOCK:
        REMOTE_401_STRIKES[rem] = REMOTE_401_STRIKES.get(rem, 0) + 1
        strikes = REMOTE_401_STRIKES[rem]
        if strikes >= 2:
            DEAD_REMOTES.add(rem)
    if strikes >= 2:
        log(f"gdrive_remote_disabled | {rem} | 2x consecutive 401 ({ctx}) -> disabled for session")
    else:
        log(f"gdrive_401_strike1 | {rem} | ({ctx}) -> 1st consecutive 401, keeping remote active for retry")


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for blk in iter(lambda: f.read(1048576), b""):
            h.update(blk)
    return h.hexdigest()


def _rescue_to_working(filepath):
    if not os.path.isfile(filepath) or not os.path.isdir("/kaggle/working"):
        return False
    try:
        sz = os.path.getsize(filepath)
        free_b = shutil.disk_usage("/kaggle/working").free
        if free_b < sz + 500 * 1024 * 1024:
            log(f"rescue_skip_low_space | {os.path.basename(filepath)} | free={free_b / 1073741824:.2f}GB")
            return False
        dst_dir = "/kaggle/working/failed_uploads"
        os.makedirs(dst_dir, exist_ok=True)
        base, ext = os.path.splitext(os.path.basename(filepath))
        dst = os.path.join(dst_dir, f"{base}{ext}")
        if os.path.exists(dst):
            dst = os.path.join(dst_dir, f"{base}_{int(time.time())}_{random.randint(100, 999)}{ext}")
        src_hash = _sha256_file(filepath)
        shutil.copy2(filepath, dst)
        if os.path.isfile(dst) and os.path.getsize(dst) == sz and _sha256_file(dst) == src_hash:
            log(f"RESCUED_TO_WORKING | {dst} ({sz / 1048576:.1f} MB, sha256={src_hash[:12]})")
            return True
    except Exception as e:
        log(f"rescue_err | {os.path.basename(filepath)} | {e}")
    return False


# ===================== 3. INSTALL DEPENDENCIES, DENO & BGUTIL =====================
def setup_js_runtime():
    global JS_RUNTIME_ARGS
    deno_bin = "/tmp/deno"
    if not os.path.isfile(deno_bin):
        try:
            zip_path = "/tmp/deno.zip"
            subprocess.run(
                [
                    "curl", "-fsSL", "-o", zip_path,
                    "https://github.com/denoland/deno/releases/latest/download/deno-x86_64-unknown-linux-gnu.zip",
                ],
                check=True,
                timeout=60,
            )
            with zipfile.ZipFile(zip_path, "r") as zf:
                zf.extract("deno", "/tmp")
            os.chmod(deno_bin, 0o755)
            os.remove(zip_path)
        except Exception as e:
            log(f"[WARN] Deno install skipped ({e}); falling back to system node")

    if os.path.isfile(deno_bin):
        JS_RUNTIME_ARGS = ["--js-runtimes", f"deno:{deno_bin}", "--remote-components", "ejs:github"]
    elif shutil.which("node"):
        JS_RUNTIME_ARGS = ["--js-runtimes", "node", "--remote-components", "ejs:github"]
    else:
        JS_RUNTIME_ARGS = ["--remote-components", "ejs:github"]


def install_tools():
    log("=== 1. Installing ffmpeg, rclone, yt-dlp, bgutil & Deno ===")
    bg_pip_ver = os.environ.get("BGUTIL_PROVIDER_VER", "").strip()
    bg_git_ref = os.environ.get("BGUTIL_GIT_REF", "").strip()
    bg_pkg = f"bgutil-ytdlp-pot-provider=={bg_pip_ver}" if bg_pip_ver else "bgutil-ytdlp-pot-provider"

    cmd = "\n".join([
        "set -e",
        "apt-get update -qq >/dev/null 2>&1 || true",
        "command -v ffmpeg >/dev/null 2>&1 || apt-get install -y -qq ffmpeg >/dev/null 2>&1",
        "command -v rclone >/dev/null 2>&1 || curl -fsSL https://rclone.org/install.sh | bash >/dev/null 2>&1",
        f'pip install -q -U --pre "yt-dlp[default,curl-cffi]" "{bg_pkg}"',
        'BG_VER=$(python3 -c "import importlib.metadata as m; print(m.version(\'bgutil-ytdlp-pot-provider\'))" 2>/dev/null || echo "")',
        f'BG_REF="{bg_git_ref}"',
        'if [ ! -d "/tmp/bgutil-ytdlp-pot-provider/server" ]; then',
        '  if [ -n "$BG_REF" ]; then',
        '    git clone --depth 1 --branch "$BG_REF" https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1 || (',
        '      git clone https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1 &&',
        '      cd /tmp/bgutil-ytdlp-pot-provider && git checkout -q "$BG_REF"',
        '    )',
        '  elif [ -n "$BG_VER" ]; then',
        '    git clone --depth 1 --branch "v$BG_VER" https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1 || \\',
        '    git clone --depth 1 --branch "$BG_VER" https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1 || \\',
        '    git clone --depth 1 https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1',
        '  else',
        '    git clone --depth 1 https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /tmp/bgutil-ytdlp-pot-provider >/dev/null 2>&1',
        '  fi',
        '  cd /tmp/bgutil-ytdlp-pot-provider/server',
        '  npm install --no-audit --no-fund >/dev/null 2>&1',
        '  npx tsc >/dev/null 2>&1',
        'fi',
    ])
    subprocess.run(cmd, shell=True, check=True, executable="/bin/bash")
    setup_js_runtime()
    try:
        node_v = subprocess.check_output(["node", "-v"], text=True, timeout=5).strip()
    except Exception:
        node_v = "missing"
    try:
        import importlib.metadata as _im
        bg_v = _im.version("bgutil-ytdlp-pot-provider")
    except Exception:
        bg_v = "unknown"
    try:
        bg_sha = subprocess.check_output(
            ["git", "-C", "/tmp/bgutil-ytdlp-pot-provider", "rev-parse", "--short", "HEAD"],
            text=True, timeout=5,
        ).strip()
    except Exception:
        bg_sha = "unknown"
    log(f"[VERSIONS] node={node_v} | bgutil_pip={bg_v} | bgutil_server_commit={bg_sha}")


def ping_pot():
    try:
        r = subprocess.run(
            ["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "4", "http://127.0.0.1:4416/ping"],
            capture_output=True, text=True, timeout=6,
        )
        return r.stdout.strip() == "200"
    except Exception:
        return False


def start_bgutil():
    global BGUTIL_PROC, BGUTIL_LOG_FH
    with BGUTIL_LOCK:
        if ping_pot():
            return True
        if BGUTIL_PROC:
            stop_proc_group(BGUTIL_PROC)
        BGUTIL_LOG_FH = open(f"{LOGS_DIR}/bgutil.log", "a")
        BGUTIL_PROC = subprocess.Popen(
            ["node", "/tmp/bgutil-ytdlp-pot-provider/server/build/main.js", "--port", "4416"],
            stdout=BGUTIL_LOG_FH, stderr=BGUTIL_LOG_FH, start_new_session=True,
        )
        for _ in range(12):
            if ping_pot():
                return True
            time.sleep(1)
        return False


# ===================== 4. BLUE-GREEN CLOUDFLARE WARP MANAGER =====================
class WarpManager:
    PORTS = (40001, 40002)
    ENDPOINTS = [
        "162.159.192.1:2408",
        "162.159.192.1:500",
        "162.159.192.1:4500",
        "162.159.192.1:1701",
        "engage.cloudflareclient.com:2408",
    ]

    def __init__(self):
        self.lock = threading.Lock()
        self.active_port = None
        self.procs = {}
        self.refcounts = {p: 0 for p in self.PORTS}
        self.ep_idx = 0
        self.last_rotate = 0.0
        self.last_ip = ""

    def _ensure_binaries(self):
        if os.path.isfile("/tmp/wireproxy") and os.path.isfile("/tmp/wgcf"):
            return
        subprocess.run(
            """
set -e
cd /tmp
curl -fsSL -o /tmp/wgcf "https://github.com/ViRb3/wgcf/releases/download/v2.3.1/wgcf_2.3.1_linux_amd64"
chmod +x /tmp/wgcf
curl -fsSL -o /tmp/wireproxy.tar.gz "https://github.com/windtf/wireproxy/releases/latest/download/wireproxy_linux_amd64.tar.gz"
tar -xzf /tmp/wireproxy.tar.gz wireproxy
chmod +x /tmp/wireproxy
""",
            shell=True, check=True, executable="/bin/bash", timeout=90,
        )

    def _generate_profile(self, force_new=False):
        if not force_new and os.path.isfile("/tmp/wgcf-profile.conf"):
            return
        for p in ("/tmp/wgcf-account.toml", "/tmp/wgcf-profile.conf"):
            if os.path.isfile(p):
                os.remove(p)
        subprocess.run(
            "cd /tmp && (yes | /tmp/wgcf register --accept-tos >/dev/null 2>&1 || /tmp/wgcf register --accept-tos >/dev/null 2>&1) "
            "&& /tmp/wgcf generate --keepalive=25 >/dev/null 2>&1",
            shell=True, check=True, executable="/bin/bash", timeout=60,
        )
        time.sleep(3)

    def _write_conf(self, port, endpoint):
        raw = open("/tmp/wgcf-profile.conf", "r", encoding="utf-8").read()
        raw = re.sub(r"(?m)^Endpoint\s*=.*$", f"Endpoint = {endpoint}", raw)
        if "PersistentKeepalive" not in raw:
            raw += "\nPersistentKeepalive = 25\n"
        conf_path = f"/tmp/wireproxy_{port}.conf"
        raw += f"\n[http]\nBindAddress = 127.0.0.1:{port}\n\n[Socks5]\nBindAddress = 127.0.0.1:{port + 100}\n"
        open(conf_path, "w", encoding="utf-8").write(raw)
        return conf_path

    def _stop_port_unlocked(self, port):
        entry = self.procs.pop(port, None)
        if entry:
            proc, fh = entry
            stop_proc_group(proc)
            try:
                fh.close()
            except Exception:
                pass

    def verify_port(self, port, timeout=5, allow_ipify=True):
        px = f"http://127.0.0.1:{port}"
        try:
            trace = subprocess.check_output(
                ["curl", "-s", "--max-time", str(timeout), "--proxy", px, "https://1.1.1.1/cdn-cgi/trace"],
                text=True, timeout=timeout + 2,
            )
            kv = dict(line.split("=", 1) for line in trace.splitlines() if "=" in line)
            if kv.get("warp", "").lower() in ("on", "plus") and kv.get("ip"):
                return kv["ip"].strip()
        except Exception:
            pass
        if not allow_ipify:
            return ""
        try:
            ip = subprocess.check_output(
                ["curl", "-s", "--max-time", str(timeout), "--proxy", px, "https://api.ipify.org"],
                text=True, timeout=timeout + 2,
            ).strip()
            if ip and len(ip) < 64:
                return ip
        except Exception:
            pass
        return ""

    def _try_endpoints_unlocked(self, target_port, old_active, reason):
        for offset in range(len(self.ENDPOINTS)):
            ep = self.ENDPOINTS[(self.ep_idx + offset) % len(self.ENDPOINTS)]
            conf_path = self._write_conf(target_port, ep)
            self._stop_port_unlocked(target_port)
            fh = open(f"{LOGS_DIR}/wireproxy_{target_port}.log", "a")
            proc = subprocess.Popen(
                ["/tmp/wireproxy", "-c", conf_path], stdout=fh, stderr=fh, start_new_session=True,
            )
            self.procs[target_port] = (proc, fh)
            for wait_s in (2.5, 3.5):
                time.sleep(wait_s)
                ip = self.verify_port(target_port, timeout=4, allow_ipify=False)
                if ip:
                    if not reason.startswith("boot") and self.last_ip and ip == self.last_ip and offset < len(self.ENDPOINTS) - 1:
                        log(f"[WARP] Endpoint {ep} returned same IP ({ip}); probing next endpoint...")
                        break
                    self.ep_idx = (self.ep_idx + offset) % len(self.ENDPOINTS)
                    self.active_port = target_port
                    if not reason.startswith("boot"):
                        self.last_rotate = time.time()
                    self.last_ip = ip
                    if old_active and old_active != target_port and self.refcounts[old_active] <= 0:
                        self._stop_port_unlocked(old_active)
                    log(f"[PASS] WARP ({reason}) active on port {target_port} via {ep} -> warp=on ip={ip}")
                    return f"http://127.0.0.1:{target_port}"
            self._stop_port_unlocked(target_port)
        return ""

    def start_or_rotate(self, rotate=False, force_if_dead=False, reason="boot"):
        with self.lock:
            now = time.time()
            if rotate and not force_if_dead and (now - self.last_rotate < 60):
                log(f"[WARP] Cooldown active ({int(60 - (now - self.last_rotate))}s left) -> keeping port {self.active_port}")
                return f"http://127.0.0.1:{self.active_port}" if self.active_port else ""

            if self.active_port is None:
                target_port = self.PORTS[0]
            elif self.refcounts[self.active_port] == 0:
                target_port = self.active_port
            else:
                alt = self.PORTS[1] if self.active_port == self.PORTS[0] else self.PORTS[0]
                if self.refcounts[alt] == 0:
                    target_port = alt
                else:
                    log("[WARP] Both proxy ports busy -> skipping rotation")
                    return f"http://127.0.0.1:{self.active_port}"

            try:
                self._ensure_binaries()
                self._generate_profile(force_new=rotate)
                if rotate:
                    self.ep_idx = (self.ep_idx + 1) % len(self.ENDPOINTS)
                old_active = self.active_port
                px = self._try_endpoints_unlocked(target_port, old_active, reason)
                if px:
                    return px
                if not rotate:
                    log("[WARP] Boot profile did not handshake -> regenerating fresh WARP account...")
                    self._generate_profile(force_new=True)
                    px = self._try_endpoints_unlocked(target_port, old_active, f"{reason}_rekey")
                    if px:
                        return px
                log("[WARN] All WARP endpoints failed; keeping previous state")
            except Exception as e:
                log(f"[WARN] WARP setup error ({e})")
            return f"http://127.0.0.1:{self.active_port}" if self.active_port else ""

    def current_proxy(self):
        with self.lock:
            return f"http://127.0.0.1:{self.active_port}" if self.active_port else ""

    def acquire_proxy(self):
        with self.lock:
            if self.active_port is None:
                return "", None
            p = self.active_port
            self.refcounts[p] += 1
            return f"http://127.0.0.1:{p}", p

    def release_proxy(self, port):
        if port is None:
            return
        with self.lock:
            self.refcounts[port] = max(0, self.refcounts[port] - 1)
            if port != self.active_port and self.refcounts[port] == 0 and port in self.procs:
                log(f"[WARP] Drained old port {port} -> stopping cleanly")
                self._stop_port_unlocked(port)

    def stop_all(self):
        with self.lock:
            for p in list(self.procs.keys()):
                self._stop_port_unlocked(p)
            self.active_port = None


WARP = WarpManager()


def daemon_watchdog():
    warp_fails = 0
    while not STOP_EVENT.is_set():
        for _ in range(60):
            if STOP_EVENT.is_set():
                return
            time.sleep(1)
        if not ping_pot():
            log("[WATCHDOG] bgutil PO-Token down -> restarting...")
            if start_bgutil():
                log("[WATCHDOG] bgutil recovered")
        with WARP.lock:
            ap = WARP.active_port
        if ap and WARP.verify_port(ap, timeout=8):
            warp_fails = 0
        else:
            warp_fails += 1
            if warp_fails >= 2:
                log("[WATCHDOG] WARP tunnel dead -> blue-green rotating...")
                WARP.start_or_rotate(rotate=True, force_if_dead=True, reason="watchdog")
                warp_fails = 0


# ===================== 5. SECRETS, OPTIONAL COOKIES & RCLONE =====================


def load_secrets_and_configs():
    global GOFILE_TOKEN, PD_API_KEY, TG_TOKEN, TG_CHAT_ID, HAS_COOKIES

    GOFILE_TOKEN = get_secret("GOFILE_TOKEN")
    PD_API_KEY = get_secret("PIXELDRAIN_API_KEY")
    TG_TOKEN = get_secret("TELEGRAM_BOT_TOKEN")
    TG_CHAT_ID = get_secret("TELEGRAM_CHAT_ID")

    # Optional Google Drive via attached rclone.conf dataset OR RCLONE_CONFIG Kaggle Secret
    rc_files = sorted(glob.glob("/kaggle/input/**/*rclone*", recursive=True))
    if rc_files:
        raw_rc = open(rc_files[0], "r", encoding="utf-8-sig", errors="replace").read().lstrip("\ufeff")
    else:
        raw_rc = get_secret("RCLONE_CONFIG").lstrip("\ufeff")
        if "\\n" in raw_rc and "\n" not in raw_rc:
            raw_rc = raw_rc.replace("\\n", "\n")
        if "\n" not in raw_rc and "[" in raw_rc:
            raw_rc = re.sub(r"\s+(?=\[[^\]]+\])", "\n", raw_rc)
            raw_rc = re.sub(r"(\[[^\]]+\])\s+", r"\1\n", raw_rc)
            raw_rc = re.sub(
                r"\s+((?:type|scope|token|client_id|client_secret|team_drive|root_folder_id|service_account_file)\s*=)",
                r"\n\1", raw_rc,
            )

    if raw_rc and shutil.which("rclone"):
        DRIVE_REMOTES.clear()
        open(RCLONE_PATH, "w", encoding="utf-8", newline="\n").write(raw_rc.strip() + "\n")
        os.chmod(RCLONE_PATH, 0o600)
        cp = configparser.ConfigParser(interpolation=None)
        cp.read(RCLONE_PATH, encoding="utf-8")
        for cand in [s for s in cp.sections() if cp.get(s, "type", fallback="").strip().lower() == "drive"]:
            connected = False
            for boot_try in (1, 2):
                try:
                    t = subprocess.run(
                        [
                            "rclone", "--config", RCLONE_PATH, "about", f"{cand}:", "--json",
                            "--retries", "1", "--contimeout", "8s", "--timeout", "10s",
                        ],
                        capture_output=True, text=True, timeout=20,
                    )
                    if t.returncode == 0:
                        fgb = (json.loads(t.stdout).get("free") or 0) / 1073741824.0
                        DRIVE_REMOTES.append(cand)
                        _reset_401(cand)
                        log(f"[PASS] Google Drive connected: '{cand}' (free={fgb:.1f} GB)")
                        connected = True
                        break
                    err_low = (t.stderr or "").lower()
                    if "invalid_grant" in err_low or "error 401" in err_low or "invalid credentials" in err_low:
                        _record_401(cand, f"boot_try{boot_try}")
                    else:
                        _reset_401(cand)
                        log(f"[WARN] Drive '{cand}' boot_try{boot_try} rc={t.returncode}: {(t.stderr or '').strip()[:140]}")
                except Exception as e:
                    _reset_401(cand)
                    log(f"[WARN] Drive '{cand}' boot_try{boot_try} failed: {e}")
                if boot_try == 1:
                    time.sleep(3)
            with REMOTE_LOCK:
                is_dead = cand in DEAD_REMOTES
            if not connected and not is_dead:
                DRIVE_REMOTES.append(cand)
                log(f"[WARN] Drive '{cand}' kept active after transient boot error")
    else:
        log("[INFO] No rclone config found -> uploading to Gofile only (Google Drive optional)")

    # Optional YouTube cookies (ONLY needed for members-only / age-restricted streams)
    ck_files = [f for f in sorted(glob.glob("/kaggle/input/**/*cookie*.txt", recursive=True)) if "kick" not in f.lower()]
    if ck_files:
        raw_ck = open(ck_files[0], "r", encoding="utf-8-sig", errors="replace").read().lstrip("\ufeff")
    else:
        raw_ck = get_secret("YT_COOKIES").lstrip("\ufeff")
        if "\\n" in raw_ck and "\n" not in raw_ck:
            raw_ck = raw_ck.replace("\\n", "\n")
        if "\n" not in raw_ck and ".youtube.com" in raw_ck:
            raw_ck = re.sub(r"\s+(?=\.youtube\.com\s+(?:TRUE|FALSE)\s+/)", "\n", raw_ck)

    if raw_ck.strip():
        clean_lines = ["# Netscape HTTP Cookie File"]
        for line in raw_ck.splitlines():
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            parts = line.split("\t") if "\t" in line else line.split()
            if len(parts) >= 7 and not parts[5].startswith("ST-"):
                clean_lines.append("\t".join(parts[:7]))
        ck_text = "\n".join(clean_lines) + "\n"
        if any(k in ck_text for k in ("__Secure-1PSID", "SAPISID", "LOGIN_INFO")):
            open(MASTER_COOKIE_PATH, "w", encoding="utf-8", newline="\n").write(ck_text)
            os.chmod(MASTER_COOKIE_PATH, 0o600)
            HAS_COOKIES = True
            log(f"[PASS] Optional YouTube cookies loaded ({len(clean_lines) - 1} entries) -> Hybrid mode ON")
        else:
            log("[WARN] YT_COOKIES found but missing auth keys -> running cookieless+WARP only")
    else:
        log("[INFO] No YouTube cookies configured -> running cookieless+WARP (perfect for public streams)")


def get_channel_cookie_path(ch):
    if not HAS_COOKIES or not os.path.isfile(MASTER_COOKIE_PATH):
        return None
    slug = ch["handle"].lstrip("@").replace(".", "_")
    path = f"{WORK_DIR}/cookies_{slug}.txt"
    if not os.path.isfile(path) or os.path.getsize(path) < 200:
        shutil.copyfile(MASTER_COOKIE_PATH, path)
    return path


# ===================== 6. PARALLEL UPLOAD ENGINE (WITH DEDUP & DURATION CHECK) =====================
def notify_tg(text):
    if not (TG_TOKEN and TG_CHAT_ID):
        return
    try:
        subprocess.run(
            [
                "curl", "-s", "--max-time", "10", "-X", "POST",
                f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                "-d", f"chat_id={TG_CHAT_ID}",
                "--data-urlencode", f"text={text}",
            ],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=12,
        )
    except Exception:
        pass


def get_media_duration(filepath):
    if not os.path.isfile(filepath):
        return 0.0
    if not shutil.which("ffprobe"):
        return None
    try:
        out = subprocess.check_output(
            [
                "ffprobe", "-v", "error", "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1", filepath,
            ],
            text=True, timeout=12,
        ).strip()
        if not out or out.upper() == "N/A":
            return None
        return float(out)
    except Exception:
        return None


def is_valid_media(filepath, min_duration=None):
    if not os.path.isfile(filepath) or os.path.getsize(filepath) < MIN_CHUNK_BYTES:
        return False
    floor = MIN_MEDIA_DURATION_SEC if min_duration is None else float(min_duration)
    dur = get_media_duration(filepath)
    if dur is not None:
        if dur < floor:
            log(f"corrupt_media_skip | {os.path.basename(filepath)} | dur={dur:.1f}s < {floor:.1f}s")
            return False
        return True
    return os.path.getsize(filepath) >= MIN_CHUNK_BYTES


def upload_to_gofile(filepath):
    if STOP_EVENT.is_set() and _rem_budget(1200) < 15:
        return None
    auth = ["-H", f"Authorization: Bearer {GOFILE_TOKEN}"] if GOFILE_TOKEN else []
    endpoints = ["https://upload.gofile.io/uploadfile"]
    try:
        dt = _rem_budget(10)
        if dt >= 3:
            rc, srv_raw, _ = _run_bounded(["curl", "-s", "--max-time", str(dt), "https://api.gofile.io/servers"], dt, min_rem=3)
            if rc == 0 and srv_raw:
                srv = (json.loads(srv_raw).get("data", {}).get("servers") or [{}])[0].get("name")
                if srv:
                    endpoints.insert(0, f"https://{srv}.gofile.io/contents/uploadfile")
    except Exception:
        pass
    for url in endpoints:
        mt = _rem_budget(1200)
        if STOP_EVENT.is_set() and mt < 15:
            return None
        try:
            cmd = ["curl", "-s", "--connect-timeout", "20", "--max-time", str(mt)] + auth + ["-X", "POST", url, "-F", f"file=@{filepath}"]
            rc, out, err = _run_bounded(cmd, mt, min_rem=15)
            if rc is None:
                if err.startswith("shutdown_deadline"):
                    return None
                continue
            if rc == 0 and out:
                res = json.loads(out)
                if res.get("status") == "ok":
                    link = (res.get("data") or {}).get("downloadPage")
                    if link:
                        return link
        except Exception as e:
            log(f"gofile_err | {os.path.basename(filepath)} | {e}")
    return None


def upload_to_pixeldrain(filepath):
    if not PD_API_KEY:
        return None
    fname = os.path.basename(filepath)
    mt = _rem_budget(900)
    if STOP_EVENT.is_set() and mt < 15:
        return None
    try:
        cmd = [
            "curl", "-s", "--connect-timeout", "20", "--max-time", str(mt),
            "-u", f":{PD_API_KEY}", "-T", filepath, f"https://pixeldrain.com/api/file/{fname}",
        ]
        rc, out, err = _run_bounded(cmd, mt, min_rem=15)
        if rc is None:
            return None
        if rc == 0 and out:
            res = json.loads(out)
            if res.get("success") and res.get("id"):
                return f"https://pixeldrain.com/u/{res['id']}"
    except Exception as e:
        log(f"pixeldrain_err | {fname} | {e}")
    return None


def _is_401_err(err_text):
    low = (err_text or "").lower()
    return ("invalid_grant" in low) or ("error 401" in low) or ("invalid credentials" in low)


def upload_to_gdrive(filepath, handle):
    with REMOTE_LOCK:
        active_rems = [r for r in DRIVE_REMOTES if r not in DEAD_REMOTES]
    if not (active_rems and os.path.isfile(RCLONE_PATH)):
        return None, None
    fname = os.path.basename(filepath)
    if STOP_EVENT.is_set() and _rem_budget(1800) < 15:
        return None, None

    clean_ch = handle.lstrip("@")
    date_dir = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")
    local_size = os.path.getsize(filepath)

    ranked = []
    for rem in active_rems:
        at = _rem_budget(15)
        if STOP_EVENT.is_set() and at < 5:
            return None, None
        rc, out, err = _run_bounded(["rclone", "--config", RCLONE_PATH, "about", f"{rem}:", "--json"], at, min_rem=5)
        if rc == 0:
            _reset_401(rem)
            try:
                ab = json.loads(out)
                free_b = ab.get("free")
                if free_b is None or free_b >= (local_size + 300 * 1024 * 1024):
                    ranked.append((free_b if free_b is not None else 0, rem))
                else:
                    log(f"gdrive_skip_full | {rem} | free={free_b / 1073741824:.2f}GB")
            except Exception:
                ranked.append((-1, rem))
        elif rc is None:
            if err.startswith("shutdown_deadline"):
                return None, None
            _reset_401(rem)
            ranked.append((-1, rem))
        else:
            if _is_401_err(err):
                _record_401(rem, "about")
            else:
                _reset_401(rem)
                ranked.append((-1, rem))
    ranked.sort(reverse=True)

    for _, rem in ranked:
        dt = _rem_budget(1800)
        if STOP_EVENT.is_set() and dt < 15:
            return None, None
        remote_path = f"{rem}:{DRIVE_FOLDER}/{date_dir}/{clean_ch}/{fname}"
        rc, _, err = _run_bounded(
            [
                "rclone", "--config", RCLONE_PATH, "copyto", filepath, remote_path,
                "--drive-chunk-size", "64M", "--drive-upload-cutoff", "64M",
                "--transfers", "1", "--bwlimit", "80M", "--retries", "3",
            ],
            dt, min_rem=15,
        )
        if rc is None:
            if err.startswith("shutdown_deadline"):
                return None, None
            _reset_401(rem)
            continue
        if rc != 0:
            if _is_401_err(err):
                _record_401(rem, "copyto")
            else:
                _reset_401(rem)
                log(f"gdrive_err | {rem} | {fname} | {err.strip()[:200]}")
            continue
        _reset_401(rem)

        vt = _rem_budget(30)
        if STOP_EVENT.is_set() and vt < 5:
            return None, None
        vrc, stat_out, verr = _run_bounded(["rclone", "--config", RCLONE_PATH, "lsjson", remote_path, "--stat"], vt, min_rem=5)
        if vrc == 0:
            _reset_401(rem)
            try:
                st = json.loads(stat_out)
                if st.get("ID") and int(st.get("Size", -1)) == local_size:
                    return f"https://drive.google.com/file/d/{st['ID']}/view", rem
                log(f"gdrive_verify_mismatch | {rem} | {fname} | remote={st.get('Size')} local={local_size}")
            except Exception as e:
                log(f"gdrive_verify_parse_err | {rem} | {fname} | {e}")
        elif vrc is None:
            if verr.startswith("shutdown_deadline"):
                return None, None
            _reset_401(rem)
        else:
            if _is_401_err(verr):
                _record_401(rem, "lsjson")
            else:
                _reset_401(rem)
                log(f"gdrive_verify_err | {rem} | {fname} | {verr.strip()[:200]}")
    return None, None


def sync_links_to_drive(used_rem):
    with LINKS_SYNC_LOCK:
        st = _rem_budget(20)
        if STOP_EVENT.is_set() and st < 5:
            return
        try:
            d = datetime.now(timezone(timedelta(hours=5, minutes=30))).strftime("%Y-%m-%d")
            _run_bounded(
                [
                    "rclone", "--config", RCLONE_PATH, "copyto", LINKS_FILE,
                    f"{used_rem}:{DRIVE_FOLDER}/{d}/_links/{os.path.basename(LINKS_FILE)}",
                ],
                st, min_rem=5,
            )
        except Exception:
            pass


def queue_upload(filepath, handle):
    rp = os.path.realpath(filepath)
    with QUEUED_PATHS_LOCK:
        if rp in QUEUED_PATHS:
            log(f"duplicate_upload_skipped | {handle} | {os.path.basename(filepath)}")
            return False
        QUEUED_PATHS.add(rp)
    UPLOAD_QUEUE.put((filepath, handle, 1, set()))
    return True


def upload_worker():
    while True:
        try:
            filepath, handle, attempt, done_targets = UPLOAD_QUEUE.get(timeout=2)
        except Empty:
            if UPLOAD_DRAIN_EVENT.is_set() and UPLOAD_QUEUE.unfinished_tasks == 0:
                break
            continue

        requeued = False
        try:
            if not os.path.isfile(filepath):
                continue

            fname = os.path.basename(filepath)
            if attempt == 1 and not is_valid_media(filepath):
                try:
                    os.remove(filepath)
                except Exception:
                    pass
                continue

            size_mb = os.path.getsize(filepath) / 1048576.0
            log(f"upload_started (try {attempt}) | {handle} | {fname} ({size_mb:.1f} MB) | done={sorted(done_targets)}")

            need_gf = "gofile" not in done_targets
            need_pd = bool(PD_API_KEY and size_mb < 9500 and "pixeldrain" not in done_targets)
            with REMOTE_LOCK:
                alive_drives = [r for r in DRIVE_REMOTES if r not in DEAD_REMOTES]
            need_gd = bool(alive_drives and "gdrive" not in done_targets)

            with ThreadPoolExecutor(max_workers=3) as pool:
                f_gf = pool.submit(upload_to_gofile, filepath) if need_gf else None
                f_pd = pool.submit(upload_to_pixeldrain, filepath) if need_pd else None
                f_gd = pool.submit(upload_to_gdrive, filepath, handle) if need_gd else None

                if f_gf:
                    try:
                        gf_link = f_gf.result()
                    except Exception as e:
                        log(f"gofile_future_err | {handle} | {fname} | {e}")
                        gf_link = None
                    if gf_link:
                        done_targets.add("gofile")
                        with UPLOAD_STATS_LOCK:
                            UPLOAD_STATS["gofile"] += 1
                        log(f"UPLOAD_PASS (Gofile) | {handle} | {fname} ({size_mb:.1f} MB) -> {gf_link}")
                        save_link(handle, fname, size_mb, "Gofile", gf_link)
                        notify_tg(f"Recorded (Gofile)\nChannel: {handle}\nFile: {fname} ({size_mb:.1f} MB)\nLink: {gf_link}")

                if f_pd:
                    try:
                        pd_link = f_pd.result()
                    except Exception as e:
                        log(f"pixeldrain_future_err | {handle} | {fname} | {e}")
                        pd_link = None
                    if pd_link:
                        done_targets.add("pixeldrain")
                        with UPLOAD_STATS_LOCK:
                            UPLOAD_STATS["pixeldrain"] += 1
                        log(f"UPLOAD_PASS (Pixeldrain) | {handle} | {fname} ({size_mb:.1f} MB) -> {pd_link}")
                        save_link(handle, fname, size_mb, "Pixeldrain", pd_link)

                if f_gd:
                    try:
                        gd_link, used_rem = f_gd.result()
                    except Exception as e:
                        log(f"gdrive_future_err | {handle} | {fname} | {e}")
                        gd_link, used_rem = None, None
                    if gd_link:
                        done_targets.add("gdrive")
                        with UPLOAD_STATS_LOCK:
                            UPLOAD_STATS["gdrive"] += 1
                        log(f"UPLOAD_PASS (Google Drive: {used_rem}) | {handle} | {fname} ({size_mb:.1f} MB) -> {gd_link}")
                        save_link(handle, fname, size_mb, f"Google Drive ({used_rem})", gd_link)
                        notify_tg(f"Saved (Google Drive: {used_rem})\nChannel: {handle}\nFile: {fname} ({size_mb:.1f} MB)\nLink: {gd_link}")
                        sync_links_to_drive(used_rem)

            with REMOTE_LOCK:
                alive_after = [r for r in DRIVE_REMOTES if r not in DEAD_REMOTES]
            durable_ok = ("gdrive" in done_targets) if alive_after else bool(done_targets)
            if durable_ok:
                try:
                    os.remove(filepath)
                except Exception:
                    pass
            elif attempt < 3 and (not STOP_EVENT.is_set() or _rem_budget(999) >= 45) and shutil.disk_usage(WORK_DIR).free > MIN_FREE_DISK_BYTES:
                wait_s = 5 if STOP_EVENT.is_set() else 15
                log(f"UPLOAD_RETRY_NEEDED (try {attempt}) | {handle} | {fname} | retry in {wait_s}s")
                _t_end = time.time() + wait_s
                while time.time() < _t_end:
                    if STOP_EVENT.is_set() and _rem_budget(999) < 40:
                        break
                    time.sleep(min(1.0, max(0.05, _t_end - time.time())))
                requeued = True
                UPLOAD_QUEUE.put((filepath, handle, attempt + 1, done_targets))
            else:
                log(f"UPLOAD_EXHAUSTED | {handle} | {fname} | done={sorted(done_targets)}")
                with UNCONFIRMED_LOCK:
                    UNCONFIRMED_UPLOADS.append(f"{fname}(done={sorted(done_targets)})")
                if _rescue_to_working(filepath):
                    try:
                        os.remove(filepath)
                    except Exception:
                        pass
        except Exception as e:
            log(f"upload_worker_item_err | {handle} | {os.path.basename(filepath)} | {e}")
            with UNCONFIRMED_LOCK:
                UNCONFIRMED_UPLOADS.append(f"{os.path.basename(filepath)}(worker_err)")
            if os.path.isfile(filepath) and _rescue_to_working(filepath):
                try:
                    os.remove(filepath)
                except Exception:
                    pass
        finally:
            if not requeued:
                with QUEUED_PATHS_LOCK:
                    QUEUED_PATHS.discard(os.path.realpath(filepath))
            UPLOAD_QUEUE.task_done()


# ===================== 7. YOUTUBE DETECTOR & HYBRID RECORDER (v3.8.3) =====================
def extract_json_after(html, key, max_scan=200000):
    m = re.search(re.escape(key) + r"\s*:", html or "")
    if not m:
        return None
    start = html.find("{", m.end())
    if start == -1 or start - m.end() > 300:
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


def curl_fetch(url, cookie_path=None, proxy=None):
    cmd = [
        "curl", "-s", "-L", "--compressed", "--max-time", "12",
        "-H", f"User-Agent: {UA_CHROME}",
        "-H", "Accept-Language: en-US,en;q=0.9",
        url,
    ]
    if not proxy:
        cmd.insert(1, "-4")
    else:
        cmd[1:1] = ["--proxy", proxy]
    if cookie_path:
        cmd[1:1] = ["--cookie", cookie_path]
    try:
        return subprocess.check_output(cmd, text=True, encoding="utf-8", errors="replace", timeout=15)
    except Exception:
        return ""


def _fetch_yt_html(url, cookie_path=None):
    if cookie_path:
        px = WARP.current_proxy()
        html = curl_fetch(url, cookie_path=cookie_path, proxy=px)
        low = html.lower()
        if px and (len(html) < 20_000 or "not a bot" in low or "consent.youtube.com" in low or "ytinitialdata" not in low):
            direct_html = curl_fetch(url, cookie_path=cookie_path, proxy=None)
            if len(direct_html) > len(html):
                html = direct_html
        return html
    html = curl_fetch(url, proxy=None)
    low = html.lower()
    if len(html) < 20_000 or "not a bot" in low or "consent.youtube.com" in low or "ytinitialdata" not in low:
        px = WARP.current_proxy()
        if px:
            html = curl_fetch(url, proxy=px)
    return html


def _scan_streams_tab(handle, cid, cookie_path=None):
    html_streams = _fetch_yt_html(f"https://www.youtube.com/{handle}/streams", cookie_path=cookie_path)
    if not html_streams:
        return None
    checked = set()
    cands = []
    for m in re.finditer(r'"(?:videoId|contentId)"\s*:\s*"([A-Za-z0-9_-]{11})"', html_streams):
        cand = m.group(1)
        if cand not in checked:
            checked.add(cand)
            cands.append((cand, m.start(), m.end()))

    # Pass 1: check modern & legacy badges
    for cand, start_idx, end_idx in cands[:10]:
        ctx = html_streams[max(0, start_idx - 1200) : min(len(html_streams), end_idx + 2600)].lower()
        is_live_badge = any(
            k in ctx
            for k in (
                '"text":"live"', '"text": "live"',
                'thumbnail_overlay_badge_style_live',
                '"islivenow":true', '"style":"live"',
                "badge_style_type_live_now", '"imagename":"live"',
            )
        )
        is_upcoming = '"text":"upcoming"' in ctx or ('thumbnail_overlay_badge_style_default' in ctx and 'upcoming' in ctx)
        if is_live_badge and not is_upcoming:
            verified = parse_live_video_details(
                _fetch_yt_html(f"https://www.youtube.com/watch?v={cand}", cookie_path=cookie_path), cid
            )
            if verified:
                return verified

    # Pass 2: fallback verification of the newest stream candidate (guards against masked waiting rooms on /live)
    if cands:
        top_cand = cands[0][0]
        verified = parse_live_video_details(
            _fetch_yt_html(f"https://www.youtube.com/watch?v={top_cand}", cookie_path=cookie_path), cid
        )
        if verified:
            return verified

    return None


def check_yt_live(ch, scan_streams=True):
    handle = ch["handle"]
    cid = ch.get("channel_id", "")
    cpath = get_channel_cookie_path(ch)
    url = f"https://www.youtube.com/channel/{cid}/live" if cid else f"https://www.youtube.com/{handle}/live"
    vid = parse_live_video_details(_fetch_yt_html(url, cookie_path=cpath), cid)
    if vid:
        return vid, ("auth_live_url_warp" if cpath else "pub_live_url")
    if scan_streams:
        vid = _scan_streams_tab(handle, cid, cookie_path=cpath)
        if vid:
            return vid, ("auth_streams_tab_warp" if cpath else "pub_streams_tab")
    return None, None


def record_yt_continuous(ch, video_id, session_end):
    handle = ch["handle"]
    slug = handle.lstrip("@").replace(".", "_")
    watch_url = f"https://www.youtube.com/watch?v={video_id}"

    cookieless_clients = [("mweb", "always"), ("default,web_safari", "auto"), ("web", "always")]
    cookie_clients = [("mweb", "always"), ("web_safari", "always"), ("web_creator", "always"), ("default", "auto")]
    cpath = get_channel_cookie_path(ch)

    if cpath:
        with AUTH_LOCK:
            pref = AUTH_MODE_CACHE.get((handle, video_id))
        if pref == "cookie_only":
            auth_plan = [("cookie", cookie_clients)]
        elif pref == "cookie":
            auth_plan = [("cookie", cookie_clients), ("cookieless", cookieless_clients)]
        else:
            auth_plan = [("cookieless", cookieless_clients), ("cookie", cookie_clients)]
    else:
        auth_plan = [("cookieless", cookieless_clients)]

    err_reason = "ended"

    for auth_idx, (auth_mode, client_plan) in enumerate(auth_plan):
        use_cookies = (auth_mode == "cookie") and bool(cpath)
        has_next_auth = (auth_idx + 1) < len(auth_plan)
        switched_on_members = False

        for client, pot_mode in client_plan:
            if STOP_EVENT.is_set() or time.time() >= session_end:
                return False, "stopped"
            if shutil.disk_usage(WORK_DIR).free < MIN_FREE_DISK_BYTES:
                log("DISK_LOW | Waiting 20s for upload workers to clear space...")
                _sleep_stop(20)
                return False, "disk_low"

            px, warp_port = WARP.acquire_proxy()
            stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SUTC")
            seg_prefix = f"{CHUNKS_DIR}/{slug}_{video_id}_{stamp}_part"
            seg_pattern = f"{seg_prefix}%03d.ts"
            ff_log_path = f"{LOGS_DIR}/ffmpeg_{slug}.log"

            yt_cmd = [
                "yt-dlp", "--no-config", "--no-warnings", "--quiet", "--no-progress",
                "--no-playlist", "--no-live-from-start",
                "--match-filters", "is_live",
                "--hls-use-mpegts", "--downloader", "m3u8:native",
                "--downloader-args", "ffmpeg_i:-http_persistent 0 -reconnect 1 -reconnect_streamed 1 -reconnect_on_network_error 1 -reconnect_on_http_error 5xx,429,408 -reconnect_delay_max 5 -rw_timeout 30000000",
                "--retries", "20", "--fragment-retries", "15", "--retry-sleep", "fragment:1.5", "--skip-unavailable-fragments",
                "--impersonate", "chrome",
                "--extractor-args", f"youtube:player_client={client};fetch_pot={pot_mode}",
                "--extractor-args", "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416",
                "-f", "b[height=720][protocol*=m3u8]/b[width=720][protocol*=m3u8]/b[height<=720][protocol*=m3u8]/b[width<=720][protocol*=m3u8]/b[protocol*=m3u8]/bv*[height<=720]+ba/b[height<=720]/b",
                "-S", "res,fps,br",
                "-o", "-",
            ]
            if px:
                yt_cmd.extend(["--proxy", px])
            else:
                yt_cmd.append("--force-ipv4")
            if use_cookies:
                yt_cmd.extend(["--cookies", cpath])
            yt_cmd.extend(JS_RUNTIME_ARGS + [watch_url])

            ff_cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error",
                "-fflags", "+genpts+discardcorrupt",
                "-i", "pipe:0",
                "-c", "copy",
                "-f", "segment", "-segment_format", "mpegts",
                "-segment_time", str(SEGMENT_SECONDS),
                "-reset_timestamps", "1",
                seg_pattern,
            ]

            with EXTRACT_LOCK:
                time.sleep(random.uniform(1.0, 2.5))

            start_ts = time.time()
            log(f"yt_start | {handle} | vid={video_id} | auth={auth_mode} | client={client} | pot={pot_mode} | proxy={px or 'DIRECT'}")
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
                    if any(k in low for k in ("sign in to confirm", "page needs to be reloaded", "no video formats found")):
                        err_reason = "botcheck"
                    elif "members-only" in low or "join this channel" in low:
                        err_reason = "members_only"
                    elif "confirm your age" in low or "age-restricted" in low:
                        err_reason = "age_restricted"
                    elif "http error 403" in low or "403 forbidden" in low:
                        err_reason = "forbidden_403"
                    elif any(k in low for k in ("does not pass filter", "live event has ended", "not currently live", "technical difficulties", "video unavailable", "removed by the uploader")):
                        err_reason = "stream_ended"
                    elif "ffmpeg exited with code" in low:
                        if err_reason == "ended":
                            err_reason = "ffmpeg_error"
                        log(f"yt_dlp_err | {handle} | {line[:180]}")
                    elif "error:" in low:
                        log(f"yt_dlp_err | {handle} | {line[:180]}")

            t_err = threading.Thread(target=err_reader, args=(yt_proc.stderr,), daemon=True)
            t_err.start()

            queued_files = set()
            completed_hourly_chunks = 0
            last_active_seg = None
            last_active_size = 0
            last_growth = time.time()

            try:
                while (
                    yt_proc.poll() is None
                    and ff_proc.poll() is None
                    and not STOP_EVENT.is_set()
                    and time.time() < session_end
                ):
                    time.sleep(5)
                    segs = sorted(glob.glob(f"{seg_prefix}*.ts"))
                    if len(segs) >= 2:
                        for done_seg in segs[:-1]:
                            if done_seg not in queued_files and os.path.isfile(done_seg):
                                sz = os.path.getsize(done_seg)
                                if sz >= MIN_CHUNK_BYTES:
                                    queued_files.add(done_seg)
                                    completed_hourly_chunks += 1
                                    log(f"segment_ready | {handle} | {os.path.basename(done_seg)} ({sz / 1048576:.1f} MB) -> queue")
                                    queue_upload(done_seg, handle)

                    if segs:
                        cur_seg = segs[-1]
                        cur_sz = os.path.getsize(cur_seg) if os.path.isfile(cur_seg) else 0
                        if cur_seg != last_active_seg or cur_sz > last_active_size:
                            last_active_seg = cur_seg
                            last_active_size = cur_sz
                            last_growth = time.time()
                    if time.time() - last_growth > 150:
                        err_reason = "stalled"
                        log(f"yt_stalled | {handle} | active segment idle 150s -> reconnecting")
                        break
                    if shutil.disk_usage(WORK_DIR).free < MIN_FREE_DISK_BYTES:
                        err_reason = "disk_low"
                        log(f"yt_disk_low_midstream | {handle} | flushing active chunk & pausing")
                        break
            finally:
                stop_proc_group(yt_proc)
                stop_proc_group(ff_proc)
                t_err.join(timeout=3)
                ff_log_fh.close()
                with PROCS_LOCK:
                    ACTIVE_PROCS.discard(yt_proc)
                    ACTIVE_PROCS.discard(ff_proc)
                WARP.release_proxy(warp_port)

            elapsed = time.time() - start_ts
            clean_stop = STOP_EVENT.is_set() or time.time() >= session_end
            saved_final_ok = False
            saved_final_dur = 0.0
            legit_short_end = False
            was_short_chop = False

            for rem_seg in sorted(glob.glob(f"{seg_prefix}*.ts")):
                if rem_seg in queued_files or not os.path.isfile(rem_seg):
                    continue
                sz = os.path.getsize(rem_seg)
                if sz < MIN_CHUNK_BYTES:
                    try:
                        os.remove(rem_seg)
                    except Exception:
                        pass
                    continue

                dur = get_media_duration(rem_seg)
                if dur is not None and dur < MIN_MEDIA_DURATION_SEC:
                    log(f"corrupt_media_skip | {os.path.basename(rem_seg)} | dur={dur:.1f}s < {MIN_MEDIA_DURATION_SEC:.1f}s")
                    try:
                        os.remove(rem_seg)
                    except Exception:
                        pass
                    continue

                eff_dur = dur if dur is not None else elapsed
                is_auth_or_bot_err = err_reason in ("botcheck", "forbidden_403", "members_only", "age_restricted")

                keep_final = False
                if clean_stop or err_reason in ("stream_ended", "disk_low", "stopped"):
                    keep_final = True
                elif eff_dur >= MIN_PARTIAL_DURATION_SEC:
                    keep_final = True
                elif completed_hourly_chunks > 0 and not is_auth_or_bot_err:
                    keep_final = True
                elif is_auth_or_bot_err:
                    keep_final = False
                    was_short_chop = True
                    log(
                        f"chop_partial_discarded | {handle} | {os.path.basename(rem_seg)} "
                        f"({sz / 1048576:.1f} MB, dur={eff_dur:.1f}s < {MIN_PARTIAL_DURATION_SEC:.0f}s) | reason={err_reason}"
                    )
                else:
                    still_live_vid, _ = check_yt_live(ch, scan_streams=False)
                    if not still_live_vid:
                        keep_final = True
                        legit_short_end = True
                        err_reason = "stream_ended"
                    else:
                        keep_final = False
                        was_short_chop = True
                        log(
                            f"chop_partial_discarded | {handle} | {os.path.basename(rem_seg)} "
                            f"({sz / 1048576:.1f} MB, dur={eff_dur:.1f}s < {MIN_PARTIAL_DURATION_SEC:.0f}s) | reason={err_reason} | stream_still_live"
                        )

                if keep_final:
                    queued_files.add(rem_seg)
                    saved_final_ok = True
                    saved_final_dur = max(saved_final_dur, eff_dur)
                    log(f"final_segment_saved | {handle} | {os.path.basename(rem_seg)} ({sz / 1048576:.1f} MB, dur={eff_dur:.1f}s) -> queue")
                    queue_upload(rem_seg, handle)
                else:
                    try:
                        os.remove(rem_seg)
                    except Exception:
                        pass

            if err_reason == "disk_low":
                return False, "disk_low"

            healthy_save = (
                completed_hourly_chunks > 0
                or legit_short_end
                or (saved_final_ok and saved_final_dur >= MIN_PARTIAL_DURATION_SEC and err_reason not in ("botcheck", "forbidden_403", "members_only", "age_restricted"))
            )
            if healthy_save:
                if err_reason in ("botcheck", "forbidden_403", "ffmpeg_error"):
                    log(f"botcheck_trigger | {handle} | auth={auth_mode} | post-chunk WARP rotation ({err_reason})...")
                    WARP.start_or_rotate(rotate=True, force_if_dead=False, reason=f"{handle}_{auth_mode}_{err_reason}")
                if cpath and auth_mode == "cookie":
                    with AUTH_LOCK:
                        if AUTH_MODE_CACHE.get((handle, video_id)) != "cookie_only":
                            AUTH_MODE_CACHE[(handle, video_id)] = "cookie"
                return True, err_reason

            if err_reason == "stream_ended":
                return False, "stream_ended"

            if err_reason in ("members_only", "age_restricted"):
                if cpath and auth_mode == "cookieless" and has_next_auth:
                    with AUTH_LOCK:
                        AUTH_MODE_CACHE[(handle, video_id)] = "cookie_only"
                    switched_on_members = True
                    log(f"auth_switch | {handle} | vid={video_id} | cookieless ({err_reason}) -> cookie+WARP")
                    break
                key = f"{err_reason}:{video_id}"
                if key not in ALERTED_RESTRICTED:
                    ALERTED_RESTRICTED.add(key)
                    log(f"yt_restricted | {handle} | vid={video_id} | auth={auth_mode} | {err_reason}")
                    notify_tg(f"Alert ({err_reason})\n{handle} stream {video_id} requires valid YouTube cookies.")
                return False, err_reason

            if (
                err_reason in ("botcheck", "forbidden_403", "ffmpeg_error")
                or (err_reason == "stalled" and warp_port and not WARP.verify_port(warp_port, timeout=4, allow_ipify=False))
            ):
                log(f"botcheck_trigger | {handle} | auth={auth_mode} | requesting safe blue-green WARP rotation ({err_reason})...")
                WARP.start_or_rotate(
                    rotate=True,
                    force_if_dead=(err_reason == "stalled"),
                    reason=f"{handle}_{auth_mode}_{err_reason}",
                )

            log(f"client_retry | {handle} | auth={auth_mode} | client={client} ({err_reason}, {elapsed:.0f}s, chop={was_short_chop}) -> next client")
            _sleep_stop(random.uniform(2.0, 4.0))

        if cpath and has_next_auth and not switched_on_members and not STOP_EVENT.is_set():
            next_mode = auth_plan[auth_idx + 1][0]
            log(f"auth_fallback | {handle} | vid={video_id} | {auth_mode} exhausted ({err_reason}) -> switching to {next_mode}+WARP")

    return False, err_reason


def yt_channel_worker(ch, idx, session_end):
    _sleep_stop(min(idx * 4, 15))
    handle = ch["handle"]
    log(f"yt_monitor_active | {handle} ({ch.get('channel_id', '')})")
    cycle = 0
    fast_until = 0.0

    while not STOP_EVENT.is_set() and time.time() < session_end:
        cycle += 1
        do_scan = FAST_POLL_MODE or (cycle == 1) or (cycle % 3 == 0) or (time.time() < fast_until)
        vid, src_tag = check_yt_live(ch, scan_streams=do_scan)
        if vid:
            with AUTH_LOCK:
                for k in [k for k in list(AUTH_MODE_CACHE) if k[0] == handle and k[1] != vid]:
                    AUTH_MODE_CACHE.pop(k, None)
            with SUPPRESS_LOCK:
                for k in [k for k in list(SUPPRESSED_VIDS) if k[0] == handle and k[1] != vid]:
                    SUPPRESSED_VIDS.pop(k, None)
                sup_hit = next(((r, ts) for (h, v, r), ts in SUPPRESSED_VIDS.items() if h == handle and v == vid and time.time() < ts), None)
            if sup_hit:
                if cycle % 10 == 0:
                    log(f"yt_suppressed_skip | {handle} | vid={vid} | reason={sup_hit[0]} | rem={int(sup_hit[1]-time.time())}s")
                _sleep_stop(30)
                continue

            log(f"LIVE_FOUND | {handle} | vid={vid} | src={src_tag}")
            fail_streak = 0
            ok, reason = False, "ended"
            while not STOP_EVENT.is_set() and time.time() < session_end:
                ok, reason = record_yt_continuous(ch, vid, session_end)
                if reason == "disk_low":
                    break
                if ok:
                    fail_streak = 0
                    still_vid, _ = check_yt_live(ch, scan_streams=True)
                    if not still_vid:
                        _sleep_stop(3)
                        if STOP_EVENT.is_set():
                            break
                        still_vid, _ = check_yt_live(ch, scan_streams=True)
                    if still_vid:
                        vid = still_vid
                        _sleep_stop(2)
                        continue
                    break
                if reason in ("members_only", "age_restricted"):
                    with SUPPRESS_LOCK:
                        SUPPRESSED_VIDS[(handle, vid, reason)] = time.time() + 1800
                    log(f"yt_suppressed_30m | {handle} | vid={vid} | reason={reason}")
                    break
                if reason in ("stream_ended", "stopped"):
                    break
                fail_streak += 1
                if reason in ("botcheck", "forbidden_403"):
                    if fail_streak >= 2:
                        with SUPPRESS_LOCK:
                            SUPPRESSED_VIDS[(handle, vid, reason)] = time.time() + 180
                        log(f"yt_backoff_3m | {handle} | vid={vid} | reason={reason}")
                        break
                    _sleep_stop(12)
                    continue
                if fail_streak >= 2:
                    break
                still_vid, _ = check_yt_live(ch, scan_streams=True)
                if still_vid:
                    vid = still_vid
                    _sleep_stop(5)
                    continue
                break
            if STOP_EVENT.is_set():
                break
            if reason == "disk_low":
                fast_until, cool = 0.0, 30
            elif ok:
                fast_until, cool = time.time() + 90, 8
            elif reason == "stream_ended":
                fast_until, cool = time.time() + 60, 12
            else:
                fast_until, cool = 0.0, 60
            log(f"LIVE_ENDED | {handle} | ok={ok} | reason={reason} | cool={cool}s")
            _sleep_stop(cool)
        else:
            if cycle % 15 == 0:
                free_gb = shutil.disk_usage(WORK_DIR).free / (1024**3)
                log(f"yt_heartbeat | {handle} | cycles={cycle} | free_disk={free_gb:.1f}GB")
            if time.time() < fast_until:
                wait_s = 6 if FAST_POLL_MODE else 10
            else:
                wait_s = int(25 + random.uniform(0, 6)) if FAST_POLL_MODE else int(45 + random.uniform(0, 15))
            _sleep_stop(wait_s)
    log(f"yt_monitor_stopped | {handle}")


# ===================== 8. MAIN RUNNER =====================
def main():
    def _handle_sig(signum, _frame):
        log(f"Signal {signum} received -> stopping gracefully...")
        STOP_EVENT.set()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    install_tools()
    load_secrets_and_configs()
    assert start_bgutil(), "FAIL: bgutil PO-Token server failed to start"
    yt_ver = subprocess.check_output(["yt-dlp", "--version"], text=True).strip()
    WARP.start_or_rotate(rotate=False, reason="boot")

    log(
        f"[READY] {CORE_VERSION} | yt-dlp={yt_ver} | PO-Token=ACTIVE | WARP={WARP.current_proxy() or 'OFF'} | "
        f"Cookies={'ON' if HAS_COOKIES else 'OFF'} | Drives={DRIVE_REMOTES} | LinksFile={os.path.basename(LINKS_FILE)}"
    )
    if HAS_COOKIES:
        for ch in _VALID_CHANNELS:
            h = ch["handle"]
            px = WARP.current_proxy()
            html = curl_fetch(f"https://www.youtube.com/{h}/streams", cookie_path=get_channel_cookie_path(ch), proxy=px)
            logged = ('"LOGGED_IN":true' in html) or ('"loggedIn":true' in html)
            log(f"[COOKIE CHECK] {h} -> LoggedIn={logged}")

    session_end = PROCESS_START + int(MAX_RUNTIME_HOURS * 3600)
    log(f"=== STARTED | Channels={len(_VALID_CHANNELS)} | MaxRuntime={MAX_RUNTIME_HOURS}h ===")

    threading.Thread(target=daemon_watchdog, daemon=True).start()

    upload_threads = []
    for _ in range(UPLOAD_WORKERS):
        ut = threading.Thread(target=upload_worker, daemon=True)
        ut.start()
        upload_threads.append(ut)

    rec_threads = []
    for i, ch in enumerate(_VALID_CHANNELS):
        t = threading.Thread(target=yt_channel_worker, args=(ch, i, session_end), daemon=True)
        t.start()
        rec_threads.append(t)

    try:
        while not STOP_EVENT.is_set() and time.time() < session_end:
            time.sleep(15)
    except KeyboardInterrupt:
        log("KeyboardInterrupt -> shutting down cleanly...")
    finally:
        log("SHUTDOWN | 1/2 Stopping active recordings & queuing final chunks...")
        _set_shutdown_deadline()
        STOP_EVENT.set()
        with PROCS_LOCK:
            for p in list(ACTIVE_PROCS):
                stop_proc_group(p)

        deadline = _get_shutdown_deadline()
        for t in rec_threads:
            rem = max(0.0, min(deadline - time.time(), 45.0))
            if rem > 0 and t.is_alive():
                t.join(timeout=rem)

        recorders_alive = any(t.is_alive() for t in rec_threads)
        if not recorders_alive:
            log(f"SHUTDOWN | 2/2 Draining upload queue (pending={UPLOAD_QUEUE.unfinished_tasks})...")
            UPLOAD_DRAIN_EVENT.set()
            for ut in upload_threads:
                rem = max(0.0, deadline - time.time())
                if rem > 0:
                    ut.join(timeout=rem)

        with UPLOAD_PROCS_LOCK:
            for up in list(UPLOAD_PROCS):
                _abort_proc(up, grace_s=0.0)
        for ut in upload_threads:
            if ut.is_alive():
                ut.join(timeout=3)
        if BGUTIL_PROC:
            stop_proc_group(BGUTIL_PROC)
        WARP.stop_all()

        pending = UPLOAD_QUEUE.unfinished_tasks
        with UNCONFIRMED_LOCK:
            unconf = list(UNCONFIRMED_UPLOADS)
        with UPLOAD_STATS_LOCK:
            st = dict(UPLOAD_STATS)
        leftovers = [
            f for f in sorted(glob.glob(f"{CHUNKS_DIR}/*.ts"))
            if os.path.isfile(f) and os.path.getsize(f) >= MIN_CHUNK_BYTES
        ]
        if not recorders_alive and pending == 0 and not unconf and not leftovers:
            log(f"CLEAN EXIT ({CORE_VERSION}) | gdrive={st['gdrive']} | gofile={st['gofile']} | pixeldrain={st['pixeldrain']}")
        else:
            rescued = sum(1 for lf in leftovers if _rescue_to_working(lf))
            log(f"SHUTDOWN_INCOMPLETE ({CORE_VERSION}) | pending={pending} | unconfirmed={len(unconf)} | leftovers={len(leftovers)} | rescued={rescued}")


if __name__ == "__main__":
    main()
