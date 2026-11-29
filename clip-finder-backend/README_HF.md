---
title: Empire Clip Finder Backend
emoji: 🎬
colorFrom: indigo
colorTo: blue
sdk: docker
app_port: 7860
pinned: false
---

# Empire Clip Finder — backend (API only)

This Space runs the Clip Finder API: Discord login + license-key check,
per-user jobs, and the yt-dlp + faster-whisper + ffmpeg pipeline that
turns a YouTube link into scored 9:16 clips.

There is no UI here on purpose — buyers use the Clip Finder site
(Empire Syndicates branding), which calls this API. No Hugging Face
branding ever reaches them.

## Secrets to set (Space Settings → Variables and secrets)

- `DISCORD_CLIENT_ID` — Discord app (identify scope only)
- `DISCORD_CLIENT_SECRET` — Discord app secret (never commit it)
- `SECRET_KEY` — session signing key
- `ADMIN_TOKEN` — for `POST /api/admin/import-key`
- `BACKEND_URL` — this Space's public URL, e.g.
  `https://<username>-empire-clip-finder-backend.hf.space`
- `FRONTEND_URL` — `https://empire-syndicates-clip-finder.pages.dev`

Discord redirect URI to register in the Developer Portal:

```
<BACKEND_URL>/auth/discord/callback
```

## Files

- `server.py` — the whole backend (Flask, SQLite, multi-worker queue)
- `requirements.txt` — Flask, faster-whisper, numpy, av, requests
  (yt-dlp is installed in the Dockerfile, same as the Render build)
- `Dockerfile` — python:3.11-slim + ffmpeg + libgomp1 + DejaVu font

## Notes

- Free CPU Basic: 2 vCPU / 16 GB. `MAX_WORKERS=2`, `MAX_FFMPEG=2`.
- The Space sleeps after 48 h without traffic; first request wakes it
  in about a minute.
- Disk is ephemeral: keys and jobs live in SQLite and reset when the
  Space rebuilds. Re-import keys with `/api/admin/import-key` after a
  rebuild (same as the Render free setup).
