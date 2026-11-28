import json
import os
import re
import urllib.request
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

KICK_CREATORS = [
    "uziilive", "pb7live", "riktorrr", "rishuomelive", "us-tarun1",
    "kalkilive", "bagadbillagang", "rachitdhingra", "ac7ionman", "xqc", "adinross"
]

YT_CREATORS = [
    {"name": "Rz Is Live 00 (Priority)", "handle": "@rzislive00", "cid": "UC9h8oT8--WPY1R4z-OMDKNg", "tier": "YT Normal + VIP"},
    {"name": "Keyhhtt", "handle": "@keyhhtt", "cid": "UCIO9Yxrs9uAZgdrrZr-yc3A", "tier": "YT Normal"},
    {"name": "Anurag Pratap", "handle": "@anuragpratap7633", "cid": "UCMMSseLajKweHbkONabSIDw", "tier": "YT Normal"},
    {"name": "Uzii Live", "handle": "@UziiLive", "cid": "UCTAROT2c3_EvJCjP8o9R2Yw", "tier": "YT Normal"},
    {"name": "Lord Kaos Live", "handle": "@LordKaosLive", "cid": "UCXko2yIdrU5G9Mr_VSTFPKQ", "tier": "YT Normal"},
    {"name": "Floxiclip", "handle": "@floxiclip", "cid": "UCNty54b8Vzmk-9BRYfF0EVQ", "tier": "YT Normal"},
    {"name": "Itstarunk", "handle": "@itstarunk4179", "cid": "UCsSoPhasdbZAG4_7z2XunfQ", "tier": "YT Normal"},
    {"name": "Ujx Live 2.0", "handle": "@Ujxlivee2.0", "cid": "UCjAB47M8LiPXi61pQd_ii1Q", "tier": "YT Normal"},
    {"name": "Realzeal", "handle": "@Realzeal.official", "cid": "UCDxTnyiBjk-SI3ySaGjw9wA", "tier": "YT VIP"},
    {"name": "Roshan Echo", "handle": "@Roshanecho", "cid": "UCppBiGQ7ct83q8IcLKSF2vQ", "tier": "YT VIP"},
    {"name": "Rachit Dhingra", "handle": "@Rachitdhingra", "cid": "UCuMoWV3vfGWQ397CNTTbg0g", "tier": "YT VIP"},
    {"name": "Apka Aashu", "handle": "@Apka-aashu", "cid": "UCGFi8l9sf5ab4hVJf7byBZg", "tier": "YT VIP"},
    {"name": "Baskar Firoz", "handle": "@baskarfiroz15", "cid": "UCSuA9LrSsE4-GSaSYDUZhNw", "tier": "YT VIP"},
]

def check_kick(ch):
    url = f"https://kick.com/api/v2/channels/{ch}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
        data = json.loads(urllib.request.urlopen(req, timeout=10).read().decode("utf-8", errors="ignore"))
        ls = data.get("livestream")
        if ls:
            return {
                "name": ch,
                "platform": "Kick",
                "tier": "Kick 24/7",
                "url": f"https://kick.com/{ch}",
                "live": True,
                "recording": True,  # Monitored by active GitHub Actions 24h loop
                "title": ls.get("session_title") or "Live on Kick",
                "viewers": ls.get("viewer_count", 0)
            }
    except Exception:
        pass
    return {
        "name": ch,
        "platform": "Kick",
        "tier": "Kick 24/7",
        "url": f"https://kick.com/{ch}",
        "live": False,
        "recording": False,
        "title": "",
        "viewers": 0
    }

def check_yt(item):
    url = f"https://www.youtube.com/channel/{item['cid']}/live"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})
        html = urllib.request.urlopen(req, timeout=10).read().decode("utf-8", errors="ignore")
        is_live = '"isLive":true' in html or '"isLiveNow":true' in html
        title = ""
        if is_live:
            m = re.search(r'<title>(.*?)</title>', html)
            if m:
                title = m.group(1).replace(" - YouTube", "").strip()
        return {
            "name": item["name"],
            "handle": item["handle"],
            "platform": "YouTube",
            "tier": item["tier"],
            "url": f"https://www.youtube.com/{item['handle']}",
            "live": is_live,
            "recording": is_live,  # Monitored by active Kaggle YT notebooks
            "title": title,
            "viewers": 0
        }
    except Exception:
        pass
    return {
        "name": item["name"],
        "handle": item["handle"],
        "platform": "YouTube",
        "tier": item["tier"],
        "url": f"https://www.youtube.com/{item['handle']}",
        "live": False,
        "recording": False,
        "title": "",
        "viewers": 0
    }

def main():
    with ThreadPoolExecutor(max_workers=10) as ex:
        kick_res = list(ex.map(check_kick, KICK_CREATORS))
        yt_res = list(ex.map(check_yt, YT_CREATORS))

    all_streamers = kick_res + yt_res
    payload = {
        "updated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "live_count": sum(1 for s in all_streamers if s["live"]),
        "total_count": len(all_streamers),
        "streamers": all_streamers
    }
    os.makedirs("docs", exist_ok=True)
    with open("docs/status.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    print(f"Updated docs/status.json: {payload['live_count']}/{payload['total_count']} live")

if __name__ == "__main__":
    main()
