import json
import os
import sys
import subprocess
from curl_cffi import requests

CHANNEL = "uziilive"
url = f"https://kick.com/api/v2/channels/{CHANNEL}"

print(f"Checking VODs for {CHANNEL} via curl_cffi...")
headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

try:
    resp = requests.get(url, headers=headers, impersonate="chrome120", timeout=15)
    print("Kick API Status:", resp.status_code)
    if resp.status_code == 200:
        data = resp.json()
        vods = data.get("previous_livestreams", [])
        print(f"Total VODs found: {len(vods)}")
        for v in vods[:5]:
            vid_id = v.get("id")
            title = v.get("session_title")
            created = v.get("created_at")
            video_info = v.get("video")
            print(f"- VOD ID: {vid_id} | Created: {created} | Title: {title}")
            if video_info:
                print(f"  Video UUID: {video_info.get('uuid')}")
except Exception as e:
    print(f"Error checking Kick VODs: {e}")
