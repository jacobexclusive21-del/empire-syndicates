#!/usr/bin/env python3
"""
Empire Syndicates — Clip Finder backend v2.

Discord login only + license-key check + per-user jobs + multi-worker queue.

Flow (same key rules as the main site's /paid/ page):
  1. Buyer signs in with Discord (OAuth, scope identify — username + ID only).
  2. Buyer enters the key from their purchase (XXXX-XXXX-XXXX-XXXX,
     letters+numbers, never 0/1/I/O).
  3. Server checks the key against the Discord account:
       - unknown key            -> 404 "Invalid key."
       - bound to another user  -> 403 "This key is tied to another Discord account."
       - expired                -> 403 "Key expired."
       - revoked                -> 403 "Key revoked."
     First activation binds the key to that Discord account, forever.
     A key never works for anyone else.
  4. Only a logged-in user with a valid, unexpired key can submit a
     YouTube link. Every job belongs to one Discord user; GET /api/my-jobs
     and /clips/... only ever return that user's own work (1-to-1).

Multi-worker: jobs queue in SQLite, a dispatcher feeds up to MAX_WORKERS
(default 3) workers; inside a job, clips are cut in parallel behind a
global ffmpeg semaphore (max 3 ffmpeg processes at once).

Stack: yt-dlp (download) + faster-whisper tiny/int8/CPU (transcribe)
+ ffmpeg (cut + 9:16 reframe + burned captions).
"""
import json
import os
import re
import secrets
import sqlite3
import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
from flask import Flask, jsonify, redirect, request, send_from_directory

BASE = Path(__file__).resolve().parent
JOBS_DIR = BASE / "jobs"
JOBS_DIR.mkdir(exist_ok=True)
DB_PATH = BASE / "clipfinder.db"
YT_DLP = os.environ.get("YT_DLP", str(Path.home() / "workspace" / "bin" / "yt-dlp"))
PORT = int(os.environ.get("PORT", "5000"))

# --- config (all secrets come from env, never from code) --------------
DISCORD_CLIENT_ID = os.environ.get("DISCORD_CLIENT_ID", "")
DISCORD_CLIENT_SECRET = os.environ.get("DISCORD_CLIENT_SECRET", "")
# Public backend URL, e.g. https://empire-clip-finder-backend.onrender.com
BACKEND_URL = os.environ.get("BACKEND_URL", f"http://127.0.0.1:{PORT}")
# Where the site lives, e.g. https://empire-syndicates-clip-finder.pages.dev
FRONTEND_URL = os.environ.get("FRONTEND_URL",
                              "https://empire-syndicates-clip-finder.pages.dev")
SECRET_KEY = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")  # for /api/admin/* only
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "3"))
MAX_FFMPEG = int(os.environ.get("MAX_FFMPEG", "3"))
# DEV_LOGIN=1 enables POST /api/dev-login (local testing WITHOUT Discord).
# NEVER set this on Render / production — it bypasses Discord login.
DEV_LOGIN = os.environ.get("DEV_LOGIN", "") == "1"

DISCORD_AUTH_URL = "https://discord.com/oauth2/authorize"
DISCORD_TOKEN_URL = "https://discord.com/api/oauth2/token"
DISCORD_ME_URL = "https://discord.com/api/users/@me"

app = Flask(__name__)
app.secret_key = SECRET_KEY

# ---- in-memory live job state (progress/messages); DB is the record --
jobs = {}          # job_id -> dict(status, progress, message, clips, ...)
_jobs_lock = threading.Lock()
_ffmpeg_sem = threading.Semaphore(MAX_FFMPEG)
_model_load_lock = threading.Lock()
_thread_local = threading.local()

LENGTH_TARGETS = {"15-30": 22, "30-60": 45, "60-90": 75, "1-3": 120}
HOOK_WORDS = ["secret", "shocking", "insane", "never", "always", "worst",
              "best", "nobody", "everyone", "stop", "warning", "mistake",
              "truth", "lies", "free", "million", "billion", "hack"]
VALUE_WORDS = ["step", "how to", "tips", "mistake", "avoid", "first",
               "second", "third", "money", "dollar", "percent", "profit",
               "earn", "grow", "learn", "secret", "strategy", "rule"]
STOP = set("the a an and or of to in on for with is are was were it this that".split())
# Key charset per /paid/: letters+numbers, never 0, 1, I or O.
KEY_FORBIDDEN = set("01IO")


# ---- database --------------------------------------------------------
_db_lock = threading.Lock()


def db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with _db_lock, db() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS users(
          discord_id TEXT PRIMARY KEY, username TEXT, avatar TEXT,
          created_at REAL);
        CREATE TABLE IF NOT EXISTS keys(
          key TEXT PRIMARY KEY, plan TEXT, expires_at REAL,
          bound_discord_id TEXT, bound_at REAL, revoked INTEGER DEFAULT 0,
          created_at REAL);
        CREATE TABLE IF NOT EXISTS sessions(
          token TEXT PRIMARY KEY, discord_id TEXT, created_at REAL,
          expires_at REAL);
        CREATE TABLE IF NOT EXISTS jobs(
          job_id TEXT PRIMARY KEY, owner_discord_id TEXT, url TEXT,
          status TEXT, progress INTEGER, message TEXT, clips_json TEXT,
          timings_json TEXT, source_title TEXT, source_duration REAL,
          created_at REAL, updated_at REAL);
        """)
        conn.commit()


init_db()


def db_job_get(job_id):
    with _db_lock, db() as conn:
        row = conn.execute("SELECT * FROM jobs WHERE job_id=?",
                           (job_id,)).fetchone()
    return dict(row) if row else None


def db_job_update(job_id, **kw):
    kw["updated_at"] = time.time()
    cols = ", ".join(f"{k}=?" for k in kw)
    with _db_lock, db() as conn:
        conn.execute(f"UPDATE jobs SET {cols} WHERE job_id=?",
                     (*kw.values(), job_id))
        conn.commit()


def set_job(job_id, **kw):
    with _jobs_lock:
        jobs.setdefault(job_id, {}).update(kw)
        jobs[job_id]["updated_at"] = time.time()
    db_kw = {}
    if "status" in kw:
        db_kw["status"] = kw["status"]
    if "progress" in kw:
        db_kw["progress"] = kw["progress"]
    if "message" in kw:
        db_kw["message"] = kw["message"]
    if "clips" in kw:
        db_kw["clips_json"] = json.dumps(kw["clips"])
    if "timings" in kw:
        db_kw["timings_json"] = json.dumps(kw["timings"])
    if "source_title" in kw:
        db_kw["source_title"] = kw["source_title"]
    if "source_duration" in kw:
        db_kw["source_duration"] = kw["source_duration"]
    if db_kw:
        try:
            db_job_update(job_id, **db_kw)
        except Exception:
            pass


def get_model():
    """One Whisper model per worker thread (faster-whisper is not
    thread-safe to share across concurrent transcriptions). Construction
    is serialised: loading 3 models at the same instant can trip over
    the native libs' loader."""
    if getattr(_thread_local, "model", None) is None:
        from faster_whisper import WhisperModel
        with _model_load_lock:
            _thread_local.model = WhisperModel("tiny", device="cpu",
                                               compute_type="int8")
    return _thread_local.model


# ---- keys ------------------------------------------------------------
def norm_key(raw):
    """XXXX-XXXX-XXXX-XXXX, case-insensitive, dashes/spaces ignored."""
    if not raw:
        return ""
    k = re.sub(r"[^A-Za-z0-9]", "", str(raw)).upper()
    return k


def key_display(norm):
    return "-".join(norm[i:i + 4] for i in range(0, len(norm), 4))


def lookup_key(norm):
    with _db_lock, db() as conn:
        row = conn.execute("SELECT * FROM keys WHERE key=?",
                           (norm,)).fetchone()
    return dict(row) if row else None


def user_has_valid_key(discord_id):
    """True + (plan, expires_at) if this Discord user owns a live key."""
    with _db_lock, db() as conn:
        row = conn.execute(
            "SELECT plan, expires_at FROM keys WHERE bound_discord_id=? "
            "AND revoked=0 AND (expires_at IS NULL OR expires_at > ?) "
            "ORDER BY expires_at DESC LIMIT 1",
            (discord_id, time.time())).fetchone()
    if not row:
        return False, None, None
    return True, row["plan"], row["expires_at"]


# ---- auth (Bearer session tokens) ------------------------------------
def current_user():
    """Returns (discord_id, username) from Bearer token or ?token=, else None."""
    token = None
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        token = auth[7:].strip()
    if not token:
        token = request.args.get("token") or ""
    if not token:
        return None
    with _db_lock, db() as conn:
        row = conn.execute(
            "SELECT discord_id FROM sessions WHERE token=? AND expires_at>?",
            (token, time.time())).fetchone()
    if not row:
        return None
    with _db_lock, db() as conn:
        u = conn.execute("SELECT discord_id, username FROM users WHERE "
                         "discord_id=?", (row["discord_id"],)).fetchone()
    if not u:
        return None
    return u["discord_id"], u["username"]


def new_session(discord_id):
    token = secrets.token_urlsafe(32)
    exp = time.time() + 30 * 86400
    with _db_lock, db() as conn:
        conn.execute("INSERT INTO sessions VALUES (?,?,?,?)",
                     (token, discord_id, time.time(), exp))
        conn.commit()
    return token, exp


def require_user():
    """(user, error_response) — error_response is None when logged in."""
    user = current_user()
    if not user:
        return None, (jsonify({"error": "Sign in with Discord first."}), 401)
    return user, None


def require_key(user):
    """(key_info, error_response) — valid bound key for this Discord user."""
    ok, plan, expires_at = user_has_valid_key(user[0])
    if not ok:
        return None, (jsonify(
            {"error": "No active key for this Discord account. "
                      "Enter the key from your purchase — it only works "
                      "for the Discord account it was issued to."}), 403)
    return {"plan": plan, "expires_at": expires_at}, None

# ---- scoring (same formula as the site) ------------------------------
def split_sentences(text):
    parts = re.split(r"(?<=[.!?])\s+", text.strip())
    return [p.strip() for p in parts if p.strip()]


def score_chunk(text, topic):
    sents = split_sentences(text)
    first = sents[0].lower() if sents else ""
    hook = 30
    if "?" in first:
        hook += 35
    if any(w in first for w in ("how", "why", "what")):
        hook += 15
    if re.search(r"\d", first):
        hook += 15
    if any(w in first for w in HOOK_WORDS):
        hook += 15
    if any(w in first for w in ("you", "your")):
        hook += 10
    hook = min(100, hook)
    lens = [len(s.split()) for s in sents] or [0]
    mean = sum(lens) / len(lens)
    var = sum((x - mean) ** 2 for x in lens) / len(lens)
    flow = 50 + min(30, int(var ** 0.5 * 6))
    if mean > 30:
        flow -= 25
    if 2 <= len(sents) <= 6:
        flow += 15
    flow = max(0, min(100, flow))
    low = text.lower()
    hits = sum(1 for w in VALUE_WORDS if w in low) + len(re.findall(r"\d+", text))
    value = min(100, 25 + hits * 12)
    if not topic:
        topic_s = 100
    else:
        toks = [t for t in re.findall(r"[a-z0-9]+", topic.lower()) if len(t) > 2]
        if not toks:
            topic_s = 100
        else:
            hit = sum(1 for t in toks if t in low)
            topic_s = int(100 * hit / len(toks)) if hit else 15
    score = int(round(hook * 0.35 + flow * 0.20 + value * 0.25 + topic_s * 0.20))
    return score, {"hook": hook, "flow": flow, "value": value, "topic": topic_s}


def make_title(text):
    sents = split_sentences(text)
    first = sents[0] if sents else text
    words = re.sub(r"[^A-Za-z0-9' ]", "", first).split()[:8]
    title = " ".join(w.capitalize() for w in words) or "Viral Clip"
    return title


def make_hashtags(text, topic):
    tags = ["#clipping", "#shorts"]
    for w in re.findall(r"[a-z]+", (topic or "").lower()):
        if len(w) > 3 and w not in STOP:
            tags.append("#" + w)
    for w in ("money", "podcast", "business", "viral"):
        if w in text.lower() and ("#" + w) not in tags:
            tags.append("#" + w)
    return tags[:5]


def read_wav_array(path):
    """Read our 16kHz mono wav into a float32 numpy array.

    faster-whisper 1.2.1 decodes files via av.open(..., metadata_errors=...)
    but the PyAV version available here (19.0.2) rejects that kwarg, so
    file-path transcription always crashes. Passing an ndarray skips
    faster-whisper's av-based decode entirely.
    """
    import wave

    import numpy as np
    with wave.open(str(path), "rb") as wf:
        frames = wf.readframes(wf.getnframes())
        data = np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0
    return data


def fmt_ass_time(sec):
    cs = int(round(sec * 100))
    h, cs = divmod(cs, 360000)
    m, cs = divmod(cs, 6000)
    s, cs = divmod(cs, 100)
    return f"{h}:{m:02d}:{s:02d}.{cs:02d}"


def words_to_ass(words, start, end):
    """ASS file for burning captions, with PlayRes set to the real
    1080x1920 frame size. (Burning from SRT lets ffmpeg invent
    PlayRes 384x288, which scales Fontsize/MarginV ~6.7x — captions
    came out huge and vertically centred. ASS with explicit PlayRes
    gives exact sizing: ~72px bold, bottom-centre, 180px margin.)
    """
    lines, cur, cur_start = [], [], None
    for w in words:
        if w["end"] < start or w["start"] > end:
            continue
        if cur_start is None:
            cur_start = max(start, w["start"])
        cur.append(w)
        if len(cur) >= 6 or (cur and w["end"] - cur_start > 2.0):
            lines.append((cur_start, cur[-1]["end"], " ".join(x["text"] for x in cur)))
            cur, cur_start = [], None
    if cur:
        lines.append((cur_start, cur[-1]["end"], " ".join(x["text"] for x in cur)))
    head = ("[Script Info]\nScriptType: v4.00+\nPlayResX: 1080\nPlayResY: 1920\n"
            "[V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, "
            "SecondaryColour, OutlineColour, BackColour, Bold, Italic, "
            "Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, "
            "BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, "
            "MarginV, Encoding\n"
            "Style: Default,DejaVu Sans,72,&H00FFFFFF,&H000000FF,&H00000000,"
            "&H00000000,-1,0,0,0,100,100,0,0,1,3,0,2,60,60,180,1\n"
            "[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, "
            "MarginR, MarginV, Effect, Text\n")
    body = "".join(
        f"Dialogue: 0,{fmt_ass_time(s - start)},{fmt_ass_time(e - start)},"
        f"Default,,0,0,0,,{t}\n" for s, e, t in lines)
    return head + body


def fmt_srt_time(sec):
    ms = int(round(sec * 1000))
    h, ms = divmod(ms, 3600000)
    m, ms = divmod(ms, 60000)
    s, ms = divmod(ms, 1000)
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


def fmt_clock(sec):
    sec = int(sec)
    return f"{sec // 60:02d}:{sec % 60:02d}"


def words_to_srt(words, start, end):
    """words: [{start,end,text}] clipped to [start,end]. Group ~6 words."""
    lines, cur, cur_start = [], [], None
    for w in words:
        if w["end"] < start or w["start"] > end:
            continue
        if cur_start is None:
            cur_start = max(start, w["start"])
        cur.append(w)
        if len(cur) >= 6 or (cur and w["end"] - cur_start > 2.0):
            lines.append((cur_start, cur[-1]["end"], " ".join(x["text"] for x in cur)))
            cur, cur_start = [], None
    if cur:
        lines.append((cur_start, cur[-1]["end"], " ".join(x["text"] for x in cur)))
    out = []
    for i, (s, e, t) in enumerate(lines, 1):
        out.append(f"{i}\n{fmt_srt_time(s - start)} --> {fmt_srt_time(e - start)}\n{t}\n")
    return "\n".join(out)

# ---- pipeline --------------------------------------------------------
def cut_one(job_dir, src, c, i):
    """Cut one clip (runs inside the per-job cut pool). The global
    ffmpeg semaphore caps concurrent ffmpeg processes server-wide."""
    fname = f"clip{i}.mp4"
    srt_name = f"clip{i}.srt"
    ass_name = f"clip{i}.ass"
    (job_dir / srt_name).write_text(
        words_to_srt(c["words"], c["start"], c["end"]), encoding="utf-8")
    (job_dir / ass_name).write_text(
        words_to_ass(c["words"], c["start"], c["end"]), encoding="utf-8")
    out = job_dir / fname
    vf = ("scale=1080:1920:force_original_aspect_ratio=increase,"
          "crop=1080:1920,fps=30,format=yuv420p")
    burned = False
    for attempt in range(2):
        vf2 = vf + f",subtitles='{ass_name}'" if attempt == 0 else vf
        with _ffmpeg_sem:
            r = subprocess.run(
                ["ffmpeg", "-y", "-ss", str(c["start"]), "-to", str(c["end"]),
                 "-i", str(src), "-vf", vf2, "-c:v", "libx264",
                 "-preset", "veryfast", "-crf", "23", "-c:a", "aac",
                 str(out)],
                capture_output=True, text=True, timeout=900,
                cwd=str(job_dir))
        if r.returncode == 0 and out.exists() and out.stat().st_size > 0:
            burned = (attempt == 0)
            break
    if not out.exists() or out.stat().st_size == 0:
        return None
    title = make_title(c["text"])
    return {
        "rank": i, "score": c["score"], "subscores": c["subscores"],
        "hook": split_sentences(c["text"])[0] if split_sentences(c["text"]) else "",
        "title": title,
        "description": " ".join(split_sentences(c["text"])[:2])[:220],
        "hashtags": make_hashtags(c["text"], ""),
        "start": round(c["start"], 1), "end": round(c["end"], 1),
        "duration": c["duration"], "transcript": c["text"],
        "video_url": f"/clips/{job_id_of(job_dir)}/{fname}",
        "srt_url": f"/clips/{job_id_of(job_dir)}/{srt_name}",
        "captions_burned": burned,
        "size_bytes": out.stat().st_size,
    }


def job_id_of(job_dir):
    return job_dir.name


def run_job(job_id, url, clip_length, clip_count, topic, layout, captions):
    job_dir = JOBS_DIR / job_id
    job_dir.mkdir(exist_ok=True)
    t0 = time.time()
    timings = {}
    try:
        set_job(job_id, status="processing", progress=5,
                message="Checking video…")
        probe = subprocess.run(
            [YT_DLP, "--extractor-args", "youtube:player_client=android",
             "-j", "--no-playlist", url],
            capture_output=True, text=True, timeout=120)
        if probe.returncode != 0:
            raise RuntimeError("Could not read that YouTube link. "
                               "Make sure it is public or unlisted. "
                               f"(yt-dlp: {(probe.stderr or '')[:200]})")
        info = json.loads(probe.stdout.strip().splitlines()[0])
        duration = info.get("duration") or 0
        title_src = info.get("title") or "video"
        if duration and duration > 3600:
            raise RuntimeError("Video too long for free processing — max 60 min.")
        set_job(job_id, progress=10,
                message=f"Downloading: {title_src[:60]} ({fmt_clock(duration)})…")
        dl = subprocess.run(
            [YT_DLP, "--extractor-args", "youtube:player_client=android",
             "-f",
             "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best[height<=720][ext=mp4]/best",
             "--merge-output-format", "mp4", "--no-playlist",
             "-o", str(job_dir / "source.%(ext)s"), url],
            capture_output=True, text=True, timeout=1800)
        src = next(job_dir.glob("source.*"), None)
        if dl.returncode != 0 or src is None or src.suffix not in (".mp4", ".mkv", ".webm"):
            raise RuntimeError("Download failed. The video may be private, "
                               "age-restricted or blocked. "
                               f"({(dl.stderr or '')[-200:]})")
        timings["download"] = round(time.time() - t0, 1)
        set_job(job_id, progress=30, message="Extracting audio…")
        subprocess.run(["ffmpeg", "-y", "-i", str(src), "-vn", "-ac", "1",
                        "-ar", "16000", str(job_dir / "audio.wav")],
                       capture_output=True, timeout=900, check=True)
        set_job(job_id, progress=40, message="Transcribing (free CPU — this is the slow part)…")
        t_tr = time.time()
        model = get_model()
        audio = read_wav_array(job_dir / "audio.wav")
        segments, _ = model.transcribe(
            audio, word_timestamps=True,
            beam_size=1, vad_filter=False)
        words = []
        full_text_parts = []
        for seg in segments:
            full_text_parts.append(seg.text.strip())
            for w in (seg.words or []):
                words.append({"start": float(w.start), "end": float(w.end),
                              "text": w.word.strip()})
        if not words:
            raise RuntimeError("No speech found in this video.")
        timings["transcribe"] = round(time.time() - t_tr, 1)
        target = LENGTH_TARGETS.get(clip_length, 45)
        chunks = []
        cur, cur_start = [], None
        for w in words:
            if cur_start is None:
                cur_start = w["start"]
            cur.append(w)
            elapsed = w["end"] - cur_start
            ends_sentence = w["text"] and w["text"][-1] in ".!?"
            if elapsed >= target and (ends_sentence or elapsed >= target + 12):
                chunks.append((cur_start, w["end"], cur))
                cur, cur_start = [], None
        if cur and (cur[-1]["end"] - cur_start) >= 8:
            chunks.append((cur_start, cur[-1]["end"], cur))
        set_job(job_id, progress=70, message="Scoring clips…")
        scored = []
        for s, e, ws in chunks:
            text = " ".join(x["text"] for x in ws)
            text = re.sub(r"\s+([,.!?])", r"\1", text)
            sc, subs = score_chunk(text, topic)
            scored.append({"start": s, "end": e, "duration": round(e - s, 1),
                           "score": sc, "subscores": subs, "text": text,
                           "words": ws})
        scored.sort(key=lambda c: c["score"], reverse=True)
        top = scored[:max(1, min(clip_count, 10))]
        set_job(job_id, progress=78, message="Cutting 9:16 clips…")
        t_cut = time.time()
        # Cut clips in parallel (per-job pool, ffmpeg capped globally).
        clips_out = []
        with ThreadPoolExecutor(max_workers=3) as pool:
            futs = {pool.submit(cut_one, job_dir, src, c, i): i
                    for i, c in enumerate(top, 1)}
            done_n = 0
            for fut in futs:
                res = fut.result()
                done_n += 1
                if res:
                    # fix hashtags with the real topic (cut_one has none)
                    res["hashtags"] = make_hashtags(res["transcript"], topic)
                    clips_out.append(res)
                set_job(job_id, progress=78 + int(20 * done_n / max(1, len(top))),
                        message=f"Cut clip {done_n}/{len(top)}…")
        clips_out.sort(key=lambda c: c["rank"])
        timings["cut"] = round(time.time() - t_cut, 1)
        timings["total"] = round(time.time() - t0, 1)
        (job_dir / "clips.json").write_text(
            json.dumps({"job_id": job_id, "source_title": title_src,
                        "source_duration": duration, "timings": timings,
                        "clips": clips_out}, indent=2), encoding="utf-8")
        if not clips_out:
            raise RuntimeError("Cutting failed — no clips produced.")
        set_job(job_id, status="done", progress=100,
                message=f"Done — {len(clips_out)} clips ready.",
                clips=clips_out, timings=timings,
                source_title=title_src, source_duration=duration)
    except Exception as exc:  # noqa: BLE001 - surface as job error
        set_job(job_id, status="error", progress=100,
                message=str(exc), error=str(exc),
                timings={**timings, "total": round(time.time() - t0, 1)})


# ---- queue + worker pool ---------------------------------------------
_pool = ThreadPoolExecutor(max_workers=MAX_WORKERS,
                           thread_name_prefix="clipworker")
_dispatcher_stop = threading.Event()


def queue_position(job_id):
    with _db_lock, db() as conn:
        rows = conn.execute(
            "SELECT job_id FROM jobs WHERE status='queued' "
            "ORDER BY created_at").fetchall()
    ids = [r["job_id"] for r in rows]
    return ids.index(job_id) + 1 if job_id in ids else 0


def queue_counts():
    with _db_lock, db() as conn:
        q = conn.execute("SELECT COUNT(*) c FROM jobs WHERE status='queued'").fetchone()["c"]
        r = conn.execute("SELECT COUNT(*) c FROM jobs WHERE status='processing'").fetchone()["c"]
    return {"running": r, "queued": q, "max_workers": MAX_WORKERS}


def dispatcher():
    """Feed queued jobs (oldest first) into the worker pool.
    Params come from the DB row, so a queued job survives a restart."""
    while not _dispatcher_stop.is_set():
        job = None
        with _db_lock, db() as conn:
            row = conn.execute(
                "SELECT job_id, url, params_json FROM jobs "
                "WHERE status='queued' ORDER BY created_at LIMIT 1").fetchone()
            if row:
                conn.execute("UPDATE jobs SET status='processing' "
                             "WHERE job_id=?", (row["job_id"],))
                conn.commit()
                job = dict(row)
        if job:
            try:
                params = json.loads(job.get("params_json") or "{}")
            except Exception:
                params = {}
            _pool.submit(run_job, job["job_id"], job["url"],
                         params.get("clip_length", "30-60"),
                         params.get("clip_count", 10),
                         params.get("topic", ""), params.get("layout", "fill"),
                         params.get("captions", {}))
        else:
            time.sleep(1)


threading.Thread(target=dispatcher, daemon=True).start()

# ---- routes ----------------------------------------------------------
# Migration: older v1 DBs have no params_json on jobs.
try:
    with _db_lock, db() as _c:
        _c.execute("ALTER TABLE jobs ADD COLUMN params_json TEXT")
        _c.commit()
except Exception:
    pass


@app.after_request
def cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return resp


@app.route("/")
def health():
    return jsonify({"ok": True, "service": "empire-clip-finder-backend",
                    "version": "v2-discord-key",
                    "auth": "discord",
                    "max_workers": MAX_WORKERS,
                    "discord_configured": bool(DISCORD_CLIENT_ID and DISCORD_CLIENT_SECRET),
                    "dev_login": DEV_LOGIN})


@app.route("/auth/discord")
def auth_discord():
    if not DISCORD_CLIENT_ID:
        return jsonify({"error": "Discord login is not configured yet."}), 503
    state = secrets.token_urlsafe(16)
    params = {
        "client_id": DISCORD_CLIENT_ID,
        "redirect_uri": f"{BACKEND_URL}/auth/discord/callback",
        "response_type": "code",
        "scope": "identify",
        "state": state,
    }
    qs = "&".join(f"{k}={requests.utils.quote(v)}" for k, v in params.items())
    return redirect(f"{DISCORD_AUTH_URL}?{qs}")


@app.route("/auth/discord/callback")
def auth_callback():
    code = request.args.get("code", "")
    if not code:
        return jsonify({"error": "Discord sign-in was cancelled."}), 400
    if not DISCORD_CLIENT_SECRET:
        return jsonify({"error": "Discord login is not configured yet."}), 503
    try:
        tok = requests.post(DISCORD_TOKEN_URL, data={
            "client_id": DISCORD_CLIENT_ID,
            "client_secret": DISCORD_CLIENT_SECRET,
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": f"{BACKEND_URL}/auth/discord/callback",
        }, headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=30)
        tok.raise_for_status()
        access = tok.json()["access_token"]
        me = requests.get(DISCORD_ME_URL,
                          headers={"Authorization": f"Bearer {access}"},
                          timeout=30)
        me.raise_for_status()
        u = me.json()
    except Exception as exc:  # noqa: BLE001
        return jsonify({"error": f"Discord sign-in failed: {exc}"}), 400
    discord_id = str(u["id"])
    username = u.get("username") or "discord-user"
    avatar = u.get("avatar")
    with _db_lock, db() as conn:
        conn.execute("INSERT OR REPLACE INTO users VALUES (?,?,?,?)",
                     (discord_id, username, avatar, time.time()))
        conn.commit()
    token, _exp = new_session(discord_id)
    return redirect(f"{FRONTEND_URL}/?session={token}")


@app.route("/api/dev-login", methods=["POST"])
def dev_login():
    """Local testing only. Disabled unless DEV_LOGIN=1."""
    if not DEV_LOGIN:
        return jsonify({"error": "Dev login is disabled."}), 403
    data = request.get_json(silent=True) or {}
    discord_id = str(data.get("discord_id") or "dev-user-1")
    username = data.get("username") or "dev-user"
    with _db_lock, db() as conn:
        conn.execute("INSERT OR REPLACE INTO users VALUES (?,?,?,?)",
                     (discord_id, username, None, time.time()))
        conn.commit()
    token, _exp = new_session(discord_id)
    return jsonify({"token": token, "discord_id": discord_id,
                    "username": username})


@app.route("/api/logout", methods=["POST"])
def logout():
    user = current_user()
    auth = request.headers.get("Authorization", "")
    token = auth[7:].strip() if auth.startswith("Bearer ") else request.args.get("token") or ""
    if token:
        with _db_lock, db() as conn:
            conn.execute("DELETE FROM sessions WHERE token=?", (token,))
            conn.commit()
    return jsonify({"ok": True})


@app.route("/api/me")
def me():
    user, err = require_user()
    if err:
        return err
    ok, plan, expires_at = user_has_valid_key(user[0])
    with _db_lock, db() as conn:
        row = conn.execute("SELECT avatar FROM users WHERE discord_id=?",
                           (user[0],)).fetchone()
    av_hash = row["avatar"] if row else None
    if av_hash:
        avatar_url = (f"https://cdn.discordapp.com/avatars/{user[0]}/"
                      f"{av_hash}.png")
    else:
        avatar_url = "https://cdn.discordapp.com/embed/avatars/0.png"
    return jsonify({"discord_id": user[0], "username": user[1],
                    "avatar": avatar_url,
                    "has_valid_key": ok, "plan": plan,
                    "expires_at": expires_at})


@app.route("/api/activate-key", methods=["POST"])
def activate_key():
    """Bind/verify a license key for the logged-in Discord account.
    Mismatch or expiry = error, exactly like /paid/."""
    user, err = require_user()
    if err:
        return err
    data = request.get_json(silent=True) or {}
    norm = norm_key(data.get("key"))
    if not norm or len(norm) != 16:
        return jsonify({"error": "Invalid key. Keys look like "
                                 "XXXX-XXXX-XXXX-XXXX."}), 400
    if any(ch in KEY_FORBIDDEN for ch in norm):
        return jsonify({"error": "Invalid key. Keys never contain 0, 1, I or O."}), 400
    rec = lookup_key(norm)
    if not rec:
        return jsonify({"error": "Invalid key. Copy it straight from the "
                                 "DM and ask staff to check it."}), 404
    if rec["revoked"]:
        return jsonify({"error": "Key revoked. Open a ticket and staff "
                                 "can issue a new one."}), 403
    if rec["expires_at"] and rec["expires_at"] <= time.time():
        return jsonify({"error": "Key expired. Buy another key and your "
                                 "access returns."}), 403
    if rec["bound_discord_id"] and rec["bound_discord_id"] != user[0]:
        return jsonify({"error": "This key is tied to another Discord "
                                 "account. It only works for the account "
                                 "it was issued to."}), 403
    now = time.time()
    with _db_lock, db() as conn:
        if not rec["bound_discord_id"]:
            # First activation binds the key to this Discord account.
            # If the plan carries a duration and no fixed expiry was set,
            # the clock starts now (same as /paid/).
            expires_at = rec["expires_at"]
            if expires_at is None and rec["plan"]:
                days = {"3d": 3, "1w": 7, "1m": 30, "1y": 365,
                        "1year": 365}.get(rec["plan"].lower())
                if days:
                    expires_at = now + days * 86400
            conn.execute("UPDATE keys SET bound_discord_id=?, bound_at=?, "
                         "expires_at=? WHERE key=?",
                         (user[0], now, expires_at, norm))
            conn.commit()
            rec["expires_at"] = expires_at
        else:
            expires_at = rec["expires_at"]
    return jsonify({"ok": True, "plan": rec["plan"],
                    "expires_at": rec["expires_at"],
                    "key": key_display(norm)})


@app.route("/api/find-clips", methods=["POST", "OPTIONS"])
def find_clips():
    if request.method == "OPTIONS":
        return jsonify({}), 200
    user, err = require_user()
    if err:
        return err
    _key, err = require_key(user)
    if err:
        return err
    data = request.get_json(silent=True) or {}
    url = (data.get("url") or "").strip()
    if not url:
        return jsonify({"error": "Paste a YouTube link first."}), 400
    if not re.match(r"^https?://(www\.|m\.)?(youtube\.com|youtu\.be)/", url):
        return jsonify({"error": "v1 only accepts YouTube links "
                                 "(youtube.com / youtu.be)."}), 400
    clip_length = data.get("clip_length") or "30-60"
    if clip_length not in LENGTH_TARGETS:
        clip_length = "30-60"
    try:
        clip_count = max(1, min(10, int(data.get("clip_count") or 10)))
    except (TypeError, ValueError):
        clip_count = 10
    params = {"clip_length": clip_length, "clip_count": clip_count,
              "topic": (data.get("topic") or "").strip(),
              "layout": data.get("layout") or "fill",
              "captions": data.get("captions") or {}}
    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    with _db_lock, db() as conn:
        conn.execute(
            "INSERT INTO jobs (job_id, owner_discord_id, url, status, "
            "progress, message, clips_json, timings_json, source_title, "
            "source_duration, created_at, updated_at, params_json) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (job_id, user[0], url, "queued", 0, "Queued…", "[]", "{}",
             None, None, now, now, json.dumps(params)))
        conn.commit()
    with _jobs_lock:
        jobs[job_id] = {"job_id": job_id, "status": "queued", "progress": 0,
                        "message": "Queued…", "clips": [], "url": url,
                        **params}
    pos = queue_position(job_id)
    return jsonify({"job_id": job_id, "status": "queued",
                    "queue_position": pos}), 202


@app.route("/api/jobs/<job_id>")
def job_status(job_id):
    user, err = require_user()
    if err:
        return err
    row = db_job_get(job_id)
    if not row:
        return jsonify({"error": "Job not found."}), 404
    if row["owner_discord_id"] != user[0]:
        return jsonify({"error": "Job not found."}), 404
    with _jobs_lock:
        live = jobs.get(job_id, {})
    clips = json.loads(row["clips_json"] or "[]") or live.get("clips", [])
    return jsonify({"job_id": job_id, "status": row["status"],
                    "progress": live.get("progress", row["progress"]),
                    "message": live.get("message", row["message"]),
                    "clips": clips,
                    "timings": json.loads(row["timings_json"] or "{}"),
                    "source_title": row["source_title"],
                    "source_duration": row["source_duration"],
                    "queue_position": queue_position(job_id)
                    if row["status"] == "queued" else 0})


@app.route("/api/my-jobs")
def my_jobs():
    user, err = require_user()
    if err:
        return err
    with _db_lock, db() as conn:
        rows = conn.execute(
            "SELECT job_id, url, status, progress, message, clips_json, "
            "source_title, source_duration, created_at FROM jobs "
            "WHERE owner_discord_id=? ORDER BY created_at DESC LIMIT 50",
            (user[0],)).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["clips"] = json.loads(d.pop("clips_json") or "[]")
        out.append(d)
    return jsonify({"jobs": out})


@app.route("/api/queue")
def queue():
    return jsonify(queue_counts())


@app.route("/clips/<job_id>/<path:fname>")
def serve_clip(job_id, fname):
    user, err = require_user()
    if err:
        return err
    if not re.fullmatch(r"[A-Za-z0-9._-]+", fname) or ".." in fname:
        return jsonify({"error": "Bad file name."}), 400
    if not fname.endswith((".mp4", ".srt", ".json")):
        return jsonify({"error": "Bad file type."}), 400
    row = db_job_get(job_id)
    if not row or row["owner_discord_id"] != user[0]:
        return jsonify({"error": "Clip not found."}), 404
    return send_from_directory(JOBS_DIR / job_id, fname)


@app.route("/api/admin/import-key", methods=["POST"])
def admin_import_key():
    """Add keys issued on the main site (same keys as /paid/).
    Header: X-Admin-Token: <ADMIN_TOKEN>. Body: {key, plan, expires_at?}
    plan: '3d' | '1w' | '1m' | '1y' | 'life'. expires_at: unix seconds
    (optional — when set, it is used as-is; otherwise the clock starts
    on first activation)."""
    if not ADMIN_TOKEN or request.headers.get("X-Admin-Token") != ADMIN_TOKEN:
        return jsonify({"error": "Admin only."}), 403
    data = request.get_json(silent=True) or {}
    norm = norm_key(data.get("key"))
    if not norm or len(norm) != 16:
        return jsonify({"error": "Key must be 16 characters."}), 400
    plan = (data.get("plan") or "1m").lower()
    expires_at = data.get("expires_at")
    with _db_lock, db() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO keys VALUES (?,?,?,?,?,?,?)",
            (norm, plan, expires_at, None, None, 0, time.time()))
        conn.commit()
    return jsonify({"ok": True, "key": key_display(norm), "plan": plan,
                    "expires_at": expires_at})


@app.route("/api/admin/keys")
def admin_keys():
    if not ADMIN_TOKEN or request.headers.get("X-Admin-Token") != ADMIN_TOKEN:
        return jsonify({"error": "Admin only."}), 403
    with _db_lock, db() as conn:
        rows = conn.execute(
            "SELECT key, plan, expires_at, bound_discord_id, bound_at, "
            "revoked FROM keys ORDER BY created_at DESC").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["key"] = key_display(d["key"])
        if d["bound_discord_id"]:
            u = conn.execute("SELECT username FROM users WHERE discord_id=?",
                             (d["bound_discord_id"],)).fetchone()
            d["bound_username"] = u["username"] if u else None
        out.append(d)
    return jsonify({"keys": out})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, threaded=True)
