# Kick Stream Recorder (Manual / Safe Mode)

This repository runs a Kick.com stream recorder on GitHub Actions **manually on-demand** (`workflow_dispatch`).

## Safe Usage Guidelines (To Protect Your GitHub Account)
- **Do not run 24/7 loops:** GitHub Actions will flag accounts that run non-stop continuous 24/7 video downloads.
- **Run on-demand:** When a stream starts that you want to capture, trigger the workflow manually with the channel slug and desired duration (e.g. 1 to 2 hours).
- **Uploads:** Files are automatically uploaded to your private Google Drive under `KickRecordings/<channel>/<date>/`.

## How to Record
1. Go to **Actions** → **Kick Stream Recorder**.
2. Click **Run workflow**.
3. Enter the Kick channel username (e.g. `streamer_name`) and hours (e.g. `2.0`).
4. Click the green **Run workflow** button.
