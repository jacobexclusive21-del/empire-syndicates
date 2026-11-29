# Empire Syndicates — Clip Finder backend, Hugging Face Spaces (Docker SDK).
# Free CPU Basic: 2 vCPU / 16 GB, no credit card. HF sets PORT=7860.
# server.py already reads PORT from env and serves / as a health check,
# so no code changes are needed for HF — only this image.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    YT_DLP=/usr/local/bin/yt-dlp \
    MAX_WORKERS=2 \
    MAX_FFMPEG=2

WORKDIR /app

# ffmpeg (cut + 9:16 reframe + burned captions), libgomp1 (ctranslate2,
# needed by faster-whisper), fonts-dejavu-core (ASS caption font),
# curl (handy for debugging the health endpoint).
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg libgomp1 fonts-dejavu-core curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt yt-dlp

COPY server.py .
# jobs/ + clipfinder.db are written at runtime; keep /app writable
# whichever user HF runs the container as.
RUN mkdir -p /app/jobs && chmod -R a+rwX /app

EXPOSE 7860
CMD ["python", "server.py"]
