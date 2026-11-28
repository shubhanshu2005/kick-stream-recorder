import os
import glob
import json
import subprocess
from datetime import datetime, timezone

LINKS_JSON = "docs/links.json"
os.makedirs("docs", exist_ok=True)

if os.path.isfile(LINKS_JSON):
    try:
        links_data = json.load(open(LINKS_JSON, "r", encoding="utf-8"))
    except Exception:
        links_data = []
else:
    links_data = []

rclone_conf = os.environ.get("RCLONE_CONFIG_SECRET", "").strip()
if rclone_conf:
    with open("/tmp/rclone.conf", "w", encoding="utf-8") as f:
        f.write(rclone_conf + "\n")
    os.chmod("/tmp/rclone.conf", 0o600)

files = sorted(glob.glob("output_streams/*.mp4") + glob.glob("output/*.mp4"))
print(f"[INFO] Found {len(files)} files to upload.")

for f in files:
    if os.path.getsize(f) < 1_000_000:
        continue
    fname = os.path.basename(f)
    size_mb = os.path.getsize(f) / (1024 * 1024)
    gdrive_link = None
    gofile_link = None

    # Upload to Google Drive via rclone
    if rclone_conf:
        try:
            rem = subprocess.check_output(["rclone", "--config", "/tmp/rclone.conf", "listremotes"], text=True).strip().splitlines()[0]
            d = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            dest = f"{rem}ConvertedStreams/{d}/{fname}"
            subprocess.run(["rclone", "--config", "/tmp/rclone.conf", "copyto", f, dest, "--drive-chunk-size", "64M"], check=True)
            info = subprocess.check_output(["rclone", "--config", "/tmp/rclone.conf", "lsjson", dest, "--stat"], text=True)
            fid = json.loads(info).get("ID")
            if fid:
                gdrive_link = f"https://drive.google.com/file/d/{fid}/view"
        except Exception as e:
            print(f"[WARN] Drive upload error: {e}")

    # Fallback / Parallel to Gofile
    try:
        res = subprocess.check_output(["curl", "-s", "-X", "POST", "https://upload.gofile.io/uploadfile", "-F", f"file=@{f}"], text=True)
        gofile_link = json.loads(res).get("data", {}).get("downloadPage")
    except Exception:
        pass

    if gdrive_link or gofile_link:
        ts = datetime.now(timezone.utc).strftime("%d-%m-%Y %I:%M %p UTC")
        links_data.insert(0, {
            "name": fname,
            "size_mb": round(size_mb, 1),
            "time": ts,
            "gdrive": gdrive_link,
            "gofile": gofile_link
        })

with open(LINKS_JSON, "w", encoding="utf-8") as f:
    json.dump(links_data[:50], f, indent=2)

print(f"[INFO] Updated {LINKS_JSON} with latest streams.")
