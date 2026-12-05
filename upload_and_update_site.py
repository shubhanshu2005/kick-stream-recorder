import glob
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

LINKS_JSON = "docs/links.json"
RCLONE_CONF = "/tmp/rclone.conf"


def setup_rclone():
    rclone_conf = os.environ.get("RCLONE_CONFIG_SECRET", "").strip()
    if not rclone_conf:
        return None
    with open(RCLONE_CONF, "w", encoding="utf-8") as f:
        f.write(rclone_conf + "\n")
    os.chmod(RCLONE_CONF, 0o600)
    try:
        remotes = subprocess.check_output(
            ["rclone", "--config", RCLONE_CONF, "listremotes"],
            text=True,
            timeout=15,
        ).strip().splitlines()
        return remotes[0].strip() if remotes else None
    except Exception as e:
        print(f"[WARN] rclone listremotes error: {e}", flush=True)
        return None


def load_links():
    os.makedirs("docs", exist_ok=True)
    if os.path.isfile(LINKS_JSON):
        try:
            with open(LINKS_JSON, "r", encoding="utf-8") as f:
                data = json.load(f)
                return data if isinstance(data, list) else []
        except Exception:
            pass
    return []


def save_links(links_data):
    os.makedirs("docs", exist_ok=True)
    with open(LINKS_JSON, "w", encoding="utf-8") as f:
        json.dump(links_data[:100], f, indent=2)


def infer_channel_from_path(filepath):
    p = Path(filepath)
    parent = p.parent.name
    if parent not in ("output_streams", "output", "."):
        return parent
    name = p.name
    if name.startswith("kick_"):
        parts = name.split("_")
        if len(parts) >= 2:
            return parts[1]
    return name.split("_")[0]


def upload_file(filepath, remote=None, delete_on_success=True):
    if not os.path.isfile(filepath):
        return None
    size_bytes = os.path.getsize(filepath)
    if size_bytes < 500_000:
        return None

    if remote is None:
        remote = setup_rclone()
    if not remote:
        print(f"[WARN] No rclone remote configured; cannot upload {filepath}", flush=True)
        return None

    fname = os.path.basename(filepath)
    channel = infer_channel_from_path(filepath)
    d = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    dest = f"{remote}Kick/{d}/{channel}/{fname}"
    size_mb = size_bytes / (1024 * 1024)

    gdrive_link = None
    try:
        print(f"[UPLOAD] {fname} ({size_mb:.1f} MB) -> {dest}", flush=True)
        subprocess.run(
            [
                "rclone", "--config", RCLONE_CONF,
                "copyto", filepath, dest,
                "--drive-chunk-size", "64M",
                "--transfers", "1",
                "--retries", "3",
            ],
            check=True,
            timeout=1800,
        )
        info = subprocess.check_output(
            ["rclone", "--config", RCLONE_CONF, "lsjson", dest, "--stat"],
            text=True,
            timeout=30,
        )
        fid = json.loads(info).get("ID")
        if fid:
            gdrive_link = f"https://drive.google.com/file/d/{fid}/view"
        print(f"[UPLOAD OK] {fname} -> {gdrive_link or dest}", flush=True)
        if delete_on_success:
            try:
                os.remove(filepath)
            except Exception:
                pass
    except Exception as e:
        print(f"[WARN] Drive upload error for {fname}: {e}", flush=True)
        return None

    links_data = load_links()
    ts = datetime.now(timezone.utc).strftime("%d-%m-%Y %I:%M %p UTC")
    links_data.insert(0, {
        "name": fname,
        "channel": channel,
        "size_mb": round(size_mb, 1),
        "time": ts,
        "gdrive": gdrive_link,
        "gofile": None,
    })
    save_links(links_data)
    return gdrive_link


def sweep_and_upload():
    remote = setup_rclone()
    patterns = [
        "output_streams/**/*.ts",
        "output_streams/**/*.mp4",
        "output_streams/*.ts",
        "output_streams/*.mp4",
        "output/*.ts",
        "output/*.mp4",
    ]
    seen = set()
    files = []
    for pat in patterns:
        for f in sorted(glob.glob(pat, recursive=True)):
            ap = os.path.abspath(f)
            if ap not in seen and os.path.isfile(ap):
                seen.add(ap)
                files.append(f)

    print(f"[INFO] Found {len(files)} file(s) to upload.", flush=True)
    for f in files:
        upload_file(f, remote=remote, delete_on_success=True)
    print(f"[INFO] Upload sweep complete ({LINKS_JSON}).", flush=True)


if __name__ == "__main__":
    sweep_and_upload()
