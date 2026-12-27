# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "fastapi>=0.115.0",
#   "uvicorn>=0.32.0",
#   "edge-tts>=7.0.0",
# ]
# ///
"""
Study Reader — Local Markdown TTS Reader with Word-by-Word Highlighting & Multi-Color Annotations.
Designed for CachyOS Linux (runs with `uv run server.py`).
"""

import asyncio
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import edge_tts
import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel

APP_DIR = Path(__file__).resolve().parent
DEFAULT_NOTES_DIR = Path(
    os.environ.get(
        "STUDY_NOTES_DIR",
        str(APP_DIR.parent / "Study_Notes"),
    )
)
CACHE_DIR = APP_DIR / ".tts_cache"
HIGHLIGHTS_DIR = APP_DIR / ".highlights"
CACHE_DIR.mkdir(parents=True, exist_ok=True)
HIGHLIGHTS_DIR.mkdir(parents=True, exist_ok=True)

VOICES = [
    {"id": "en-US-AndrewNeural", "label": "Andrew (US Male · Natural)"},
    {"id": "en-US-AriaNeural", "label": "Aria (US Female · Clear)"},
    {"id": "en-US-BrianNeural", "label": "Brian (US Male · Calm)"},
    {"id": "en-US-EmmaNeural", "label": "Emma (US Female · Warm)"},
    {"id": "en-GB-RyanNeural", "label": "Ryan (UK Male)"},
    {"id": "en-GB-SoniaNeural", "label": "Sonia (UK Female)"},
    {"id": "fr-FR-HenriNeural", "label": "Henri (French Male)"},
    {"id": "fr-FR-DeniseNeural", "label": "Denise (French Female)"},
]

app = FastAPI(title="Study Reader")
_synth_locks: dict[str, asyncio.Lock] = {}


def get_notes_dir(custom_dir: str | None = None) -> Path:
    if custom_dir:
        p = Path(custom_dir).expanduser().resolve()
        if p.is_dir():
            return p
    if DEFAULT_NOTES_DIR.is_dir():
        return DEFAULT_NOTES_DIR
    return APP_DIR


def safe_file_path(name: str, folder: str | None = None) -> Path:
    base = get_notes_dir(folder)
    candidate = (base / name).resolve()
    # Allow direct absolute path if it's an existing .md file
    if Path(name).is_absolute():
        candidate = Path(name).resolve()
    if not candidate.is_file() or candidate.suffix.lower() != ".md":
        raise HTTPException(status_code=404, detail="Markdown file not found")
    return candidate


def highlights_path_for(md_path: Path) -> Path:
    key = hashlib.sha256(str(md_path).encode()).hexdigest()[:16]
    return HIGHLIGHTS_DIR / f"{md_path.stem}_{key}.json"


@app.get("/", response_class=HTMLResponse)
async def index():
    html_file = APP_DIR / "index.html"
    return HTMLResponse(html_file.read_text(encoding="utf-8"))


@app.get("/api/voices")
async def list_voices():
    return {"voices": VOICES}


@app.get("/api/files")
async def list_files(folder: str | None = Query(default=None)):
    base = get_notes_dir(folder)
    files = []
    for p in sorted(base.rglob("*.md")):
        if any(part.startswith(".") for part in p.parts):
            continue
        rel = str(p.relative_to(base))
        files.append(
            {
                "name": rel,
                "path": str(p),
                "size": p.stat().st_size,
            }
        )
    return {"folder": str(base), "files": files}


@app.get("/api/file")
async def read_md_file(name: str = Query(...), folder: str | None = Query(default=None)):
    md_path = safe_file_path(name, folder)
    content = md_path.read_text(encoding="utf-8", errors="replace")
    hl_path = highlights_path_for(md_path)
    highlights: dict[str, Any] = {}
    if hl_path.is_file():
        try:
            highlights = json.loads(hl_path.read_text(encoding="utf-8"))
        except Exception:
            highlights = {}
    return {
        "name": md_path.name,
        "path": str(md_path),
        "content": content,
        "highlights": highlights,
    }


class SaveHighlightsReq(BaseModel):
    path: str
    highlights: dict[str, Any]


@app.post("/api/highlights")
async def save_highlights(req: SaveHighlightsReq):
    md_path = Path(req.path).resolve()
    if not md_path.is_file():
        raise HTTPException(status_code=404, detail="File not found")
    hl_path = highlights_path_for(md_path)
    hl_path.write_text(json.dumps(req.highlights, indent=2), encoding="utf-8")
    return {"ok": True}


class TTSReq(BaseModel):
    text: str
    voice: str = "en-US-AndrewNeural"


def clean_text_for_tts(text: str) -> str:
    # Normalize whitespace and make common math/symbols speakable
    t = re.sub(r"\s+", " ", text).strip()
    t = t.replace("×", " times ").replace("≤", " less than or equal to ").replace("≥", " greater than or equal to ").replace("≠", " not equal to ").replace("→", ", ").replace("⇒", ", therefore, ")
    t = re.sub(r"\\text\{([^}]*)\}", r"\1", t)
    t = re.sub(r"\\dfrac\{([^}]*)\}\{([^}]*)\}", r"\1 divided by \2", t)
    t = re.sub(r"\\frac\{([^}]*)\}\{([^}]*)\}", r"\1 divided by \2", t)
    t = t.replace("$", "").replace("\\times", " times ").replace("\\le", " less than or equal to ").replace("\\ge", " greater than or equal to ").replace("\\implies", " implies ")
    t = re.sub(r"\s+", " ", t).strip()
    # Skip blocks with no speakable alphanumeric characters (e.g. "—", "---", emojis only)
    if not re.search(r"[A-Za-z0-9\u00c0-\u024f]", t):
        return ""
    return t


@app.post("/api/tts")
async def synthesize_block(req: TTSReq):
    text = clean_text_for_tts(req.text)
    if not text:
        return {"audio_url": None, "boundaries": []}

    voice = req.voice or "en-US-AndrewNeural"
    key = hashlib.sha256(f"{voice}::{text}".encode("utf-8")).hexdigest()[:24]
    mp3_path = CACHE_DIR / f"{key}.mp3"
    meta_path = CACHE_DIR / f"{key}.json"

    if key not in _synth_locks:
        _synth_locks[key] = asyncio.Lock()

    async with _synth_locks[key]:
        if mp3_path.is_file() and meta_path.is_file() and mp3_path.stat().st_size > 0:
            boundaries = json.loads(meta_path.read_text(encoding="utf-8"))
            return {"audio_url": f"/api/audio/{key}.mp3", "boundaries": boundaries}

        last_err: Exception | None = None
        for attempt in range(4):
            try:
                comm = edge_tts.Communicate(text, voice, boundary="WordBoundary")
                audio_buf = bytearray()
                boundaries = []
                async for msg in comm.stream():
                    if msg["type"] == "audio":
                        audio_buf.extend(msg["data"])
                    elif msg["type"] == "WordBoundary":
                        start_s = msg["offset"] / 10_000_000.0
                        dur_s = msg["duration"] / 10_000_000.0
                        boundaries.append(
                            {
                                "text": msg["text"],
                                "start": round(start_s, 4),
                                "end": round(start_s + dur_s, 4),
                            }
                        )
                if len(audio_buf) == 0:
                    raise RuntimeError("Empty audio received from TTS")
                mp3_path.write_bytes(bytes(audio_buf))
                meta_path.write_text(json.dumps(boundaries), encoding="utf-8")
                return {"audio_url": f"/api/audio/{key}.mp3", "boundaries": boundaries}
            except Exception as e:
                last_err = e
                await asyncio.sleep(0.8 * (attempt + 1))

        raise HTTPException(status_code=502, detail=f"TTS synthesis failed: {last_err}")


@app.get("/api/audio/{filename}")
async def get_audio(filename: str):
    if not re.fullmatch(r"[0-9a-f]{24}\.mp3", filename):
        raise HTTPException(status_code=400, detail="Invalid audio filename")
    p = CACHE_DIR / filename
    if not p.is_file():
        raise HTTPException(status_code=404, detail="Audio not found")
    return FileResponse(p, media_type="audio/mpeg")


if __name__ == "__main__":
    port = int(os.environ.get("STUDY_READER_PORT", "8765"))
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")
