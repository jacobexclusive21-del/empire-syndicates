# Empire Syndicates — Clip Finder backend (v2: Discord login + keys + multi-worker)

Real backend for the Clip Finder site. A buyer signs in with Discord,
enters their license key, pastes a YouTube link, and gets real 9:16
video clips back. Keys use the same rules as the main site's /paid/:
the key is tied to one Discord account, a wrong account gets an error,
and an expired key stops working.

## Auth + key rules (v2)

- Discord OAuth only (`identify` scope — username + ID only).
  `GET /auth/discord` → Discord → callback → redirect to the site
  with `?session=TOKEN`. The frontend stores the token and sends it as
  `Authorization: Bearer <token>` (or `?token=` for clip files).
- `POST /api/activate-key` `{key}` — binds/verifies the key:
  unknown key → 404 Invalid key · bound to another Discord account →
  403 "tied to another Discord account" · expired → 403 "Key expired" ·
  revoked → 403. First activation binds the key to that Discord
  account forever. Key format: 16 chars, `XXXX-XXXX-XXXX-XXXX`,
  never 0/1/I/O.
- `POST /api/find-clips` requires login + a valid, unexpired key
  (401 not logged in, 403 no active key). Every job belongs to one
  Discord user: `/api/my-jobs` and `/clips/<job>/<file>` only ever
  return that user's own work.
- Keys are imported by the admin (same keys as /paid/):
  `POST /api/admin/import-key` with header `X-Admin-Token`, body
  `{key, plan ("3d"|"1w"|"1m"|"1y"|"life"), expires_at?}`.
  When `expires_at` is set it is used as-is; otherwise the clock
  starts on first activation. `GET /api/admin/keys` lists them.

## Run locally

```bash
# yt-dlp binary (one-time)
curl -sL https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp \
  -o ~/workspace/bin/yt-dlp && chmod +x ~/workspace/bin/yt-dlp

python3 -m venv venv
venv/bin/pip install -r requirements.txt
PORT=5000 venv/bin/python server.py
```

Health check: `GET /` → `{"ok": true, "service": "empire-clip-finder-backend"}`

## API

- `POST /api/find-clips` — JSON `{url, clip_length ("30-60"), clip_count (max 10), topic, layout, captions}` → `202 {job_id, status:"queued", queue_position}`. Jobs queue; up to MAX_WORKERS (default 3) run at once. No more 503 Busy.
- `GET /api/jobs/<job_id>` — `{status: queued|processing|done|error, progress, message, queue_position, clips:[...], timings}`. Each clip: rank, score + sub-scores (hook/flow/value/topic), title, description, hashtags, start/end/duration, transcript, `video_url`, `srt_url`, `captions_burned`, `size_bytes`.
- `GET /api/my-jobs` — the logged-in user's own jobs, newest first.
- `GET /api/queue` — `{running, queued, max_workers}`.
- `GET /clips/<job_id>/<file>.mp4|.srt` — the cut clip / SRT (owner only, `?token=`).
- `GET /api/me` — `{discord_id, username, has_valid_key, plan, expires_at}`.

Only `youtube.com` / `youtu.be` URLs are accepted in v1. Max source
video: 60 minutes (longer = clear error). Scoring is the same formula
as the site: `Score = Hook×0.35 + Flow×0.20 + Value×0.25 + Topic×0.20`
(0–99, a shortlist, not a promise of views).

## Env vars

- `DISCORD_CLIENT_ID`, `DISCORD_CLIENT_SECRET` — Discord app (OAuth).
  Redirect URI to register: `<BACKEND_URL>/auth/discord/callback`.
- `BACKEND_URL` — public backend URL (default http://127.0.0.1:5000).
- `FRONTEND_URL` — Clip Finder site URL (default the pages.dev site).
- `SECRET_KEY` — session signing (auto-generated if unset; set a stable
  one in production or logins break on restart).
- `ADMIN_TOKEN` — required for `/api/admin/*` (import/list keys).
- `MAX_WORKERS` — concurrent jobs (default 3). `MAX_FFMPEG` — concurrent
  ffmpeg cuts server-wide (default 3).
- `DEV_LOGIN=1` — enables `POST /api/dev-login` for local testing
  WITHOUT Discord. NEVER set this on Render/production.

## Deploy on Render

1. Push this folder to GitHub (it will live in the repo as `clip-finder-backend/`).
2. Render dashboard → New → Web Service → pick the repo.
   - Build command: `pip install -r requirements.txt` (see `render.yaml`
     for the yt-dlp install line — add it, Render's image does not ship yt-dlp).
   - Start command: `python server.py`
   - Env var (if you used the yt-dlp install line): `YT_DLP=/usr/local/bin/yt-dlp`
   - Set the Discord + admin env vars above. Plan: **Standard 1c-2g
     ($25/mo) for 2 workers, 2c-4g ($85/mo) for 3–4** — the free tier
     (0.1 CPU / 512 MB, 1 instance, sleeps) cannot run 3 workers.
3. Set the site's backend URL to the Render URL (e.g.
   `https://empire-clip-finder-backend.onrender.com`).

## Honest limits

- **Render free sleeps after inactivity** — the first request after a
  sleep takes ~30–60s just to wake the service up.
- **Slow on free CPU.** Whisper tiny on a free shared CPU transcribes roughly
  2–5× slower than real time, and cutting is CPU-bound too. A 5-min
  video takes a few minutes; a 60-min video can take well over an hour.
  This is NOT Opus speed — Opus runs paid GPUs/APIs. 3 jobs at once
  share the same CPU, so each one is slower than running alone — the
  win is throughput + no one gets turned away, not 3× speed.
- **YouTube can block downloads** for some videos (age-restricted,
  private, or rate-limited). The job then fails with a clear error.
  NOTE (tested 2026-11-29): YouTube's default web player client is
  bot-blocked from datacenter IPs ("Sign in to confirm you're not a
  bot"); the server uses `--extractor-args youtube:player_client=android`
  which worked in testing. If YouTube blocks that too, downloads fail
  until a cookies-based auth is added — that is a real, known limit.
- Clips are stored on the server's disk under `jobs/<job_id>/` — Render
  free disk is ephemeral, so download clips promptly. Job records live
  in SQLite (`clipfinder.db`); on Render free the DB is ephemeral too —
  keys/jobs must be re-imported after a redeploy unless a paid disk
  or external DB is added.
