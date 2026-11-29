"""
Automated Post-Stream Chunk Merger & MP4 Compressor
Scans Google Drive (YouTubeRecordings & KickRecordings) for completed multi-part .ts streams,
merges all parts into 1 compact 360p MP4 (faststart), uploads it back to Drive,
and cleans up the old .ts chunk parts once verified.
"""
import json
import os
import re
import shutil
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone

RCLONE_CONF = "/tmp/rclone_merge.conf"
WORK_DIR = "/tmp/merge_work"
MIN_AGE_SEC = 2700  # Wait 45 min after last chunk update before merging (ensures stream ended)


def setup_rclone():
    raw = os.environ.get("RCLONE_CONFIG_SECRET", "").strip()
    if not raw:
        print("[SKIP] RCLONE_CONFIG_SECRET not set")
        sys.exit(0)
    with open(RCLONE_CONF, "w", encoding="utf-8") as f:
        f.write(raw + "\n")
    os.chmod(RCLONE_CONF, 0o600)


def process_root(root_folder):
    r = subprocess.run(
        ["rclone", "--config", RCLONE_CONF, "lsjson", f"gdrive:{root_folder}", "-R", "--files-only", "--include", "*.ts"],
        capture_output=True, text=True, timeout=60
    )
    if r.returncode != 0 or not r.stdout.strip():
        return

    files = json.loads(r.stdout)
    groups = defaultdict(list)
    for it in files:
        path = it["Path"]
        if "_links/" in path:
            continue
        m = re.match(r"^(.*?)_part(\d+)\.ts$", path)
        if m:
            prefix = m.group(1)
            part_num = int(m.group(2))
            mod_ts = datetime.fromisoformat(it["ModTime"].replace("Z", "+00:00")).timestamp()
            groups[prefix].append((part_num, path, mod_ts, it.get("Size", 0)))

    now = datetime.now(timezone.utc).timestamp()
    for prefix, parts in groups.items():
        if len(parts) < 2:
            continue
        newest_ts = max(p[2] for p in parts)
        if (now - newest_ts) < MIN_AGE_SEC:
            print(f"[WAIT] {prefix} still recent ({int((now - newest_ts)/60)}m old), skipping merge")
            continue

        parts.sort(key=lambda x: x[0])
        shutil.rmtree(WORK_DIR, ignore_errors=True)
        os.makedirs(WORK_DIR, exist_ok=True)
        concat_txt = os.path.join(WORK_DIR, "list.txt")

        ok = True
        with open(concat_txt, "w", encoding="utf-8") as cf:
            for idx, (_, rel_path, _, _) in enumerate(parts):
                local_ts = os.path.join(WORK_DIR, f"p{idx:03d}.ts")
                dl = subprocess.run(
                    ["rclone", "--config", RCLONE_CONF, "copyto", f"gdrive:{root_folder}/{rel_path}", local_ts],
                    capture_output=True, text=True, timeout=600
                )
                if dl.returncode != 0 or not os.path.isfile(local_ts):
                    ok = False
                    break
                cf.write(f"file '{local_ts}'\n")

        if not ok:
            print(f"[WARN] Download failed for {prefix}, skipping")
            continue

        out_mp4 = os.path.join(WORK_DIR, f"{os.path.basename(prefix)}_FULL_360p.mp4")
        ff = subprocess.run([
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "concat", "-safe", "0", "-i", concat_txt,
            "-vf", "scale=-2:360:flags=lanczos",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "24",
            "-c:a", "aac", "-b:a", "64k", "-movflags", "+faststart",
            out_mp4
        ], timeout=3600)

        if ff.returncode == 0 and os.path.isfile(out_mp4) and os.path.getsize(out_mp4) > 500_000:
            dest_mp4 = f"gdrive:{root_folder}/{prefix}_FULL_360p.mp4"
            up = subprocess.run(
                ["rclone", "--config", RCLONE_CONF, "copyto", out_mp4, dest_mp4, "--drive-chunk-size", "64M"],
                timeout=600
            )
            if up.returncode == 0:
                print(f"[MERGED] {dest_mp4} ({os.path.getsize(out_mp4)/1048576:.1f} MB) from {len(parts)} parts")
                for _, rel_path, _, _ in parts:
                    subprocess.run(["rclone", "--config", RCLONE_CONF, "deletefile", f"gdrive:{root_folder}/{rel_path}"])
        shutil.rmtree(WORK_DIR, ignore_errors=True)


if __name__ == "__main__":
    setup_rclone()
    process_root("YouTubeRecordings")
    process_root("KickRecordings")
