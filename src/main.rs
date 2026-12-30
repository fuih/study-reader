mod drm;
mod tts;

use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{header, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse,
    },
    routing::{get, post},
    Json, Router,
};
use futures_util::stream::Stream;
use rand::Rng;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    env,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, Instant, UNIX_EPOCH},
};
use tokio::sync::{broadcast, Mutex, Semaphore};
use tokio_stream::{wrappers::BroadcastStream, StreamExt as TokioStreamExt};
use walkdir::WalkDir;

#[derive(Clone)]
struct AppState {
    base_dir: PathBuf,
    default_notes_dir: PathBuf,
    courses_root: PathBuf,
    html_path: PathBuf,
    assets_dir: PathBuf,
    cache_dir: PathBuf,
    slide_cache_dir: PathBuf,
    highlights_dir: PathBuf,
    locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    pdf_pages_cache: Arc<Mutex<HashMap<String, usize>>>,
    pdfs_cache: Arc<Mutex<Option<(Instant, Vec<PdfEntry>)>>>,
    foreground_active: Arc<AtomicUsize>,
    prefetch_paused: Arc<AtomicBool>,
    prefetch_sem: Arc<Semaphore>,
    prefetch_in_flight: Arc<Mutex<HashSet<String>>>,
    prefetch_gen: Arc<AtomicUsize>,
    degraded_voices: Arc<Mutex<HashMap<String, Instant>>>,
    events_tx: broadcast::Sender<String>,
}

struct ForegroundGuard(Arc<AtomicUsize>);
impl ForegroundGuard {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(counter)
    }
}
impl Drop for ForegroundGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Serialize)]
struct Voice {
    id: &'static str,
    label: &'static str,
}

const VOICES: &[Voice] = &[
    Voice { id: "en-US-BrianNeural", label: "Brian (US Male · Natural)" },
    Voice { id: "en-US-AriaNeural", label: "Aria (US Female · Clear)" },
    Voice { id: "en-US-EmmaNeural", label: "Emma (US Female · Warm)" },
    Voice { id: "en-US-GuyNeural", label: "Guy (US Male · News)" },
    Voice { id: "en-US-ChristopherNeural", label: "Christopher (US Male · Calm)" },
    Voice { id: "en-US-AndrewNeural", label: "Andrew (US Male · Classic)" },
    Voice { id: "en-GB-RyanNeural", label: "Ryan (UK Male)" },
    Voice { id: "en-GB-SoniaNeural", label: "Sonia (UK Female)" },
    Voice { id: "fr-FR-HenriNeural", label: "Henri (French Male)" },
    Voice { id: "fr-FR-DeniseNeural", label: "Denise (French Female)" },
];

const VOICE_COOLDOWN: Duration = Duration::from_secs(120);

fn fallback_voices_for(voice: &str) -> &'static [&'static str] {
    match voice {
        "en-US-AndrewNeural" => &["en-US-BrianNeural", "en-US-GuyNeural", "en-US-AriaNeural"],
        "en-US-BrianNeural" => &["en-US-GuyNeural", "en-US-ChristopherNeural", "en-US-AriaNeural"],
        "en-US-GuyNeural" => &["en-US-BrianNeural", "en-US-ChristopherNeural", "en-US-AriaNeural"],
        "en-US-ChristopherNeural" => &["en-US-BrianNeural", "en-US-GuyNeural", "en-US-AriaNeural"],
        "en-US-AriaNeural" => &["en-US-EmmaNeural", "en-US-BrianNeural"],
        "en-US-EmmaNeural" => &["en-US-AriaNeural", "en-US-BrianNeural"],
        "en-GB-RyanNeural" => &["en-US-BrianNeural", "en-GB-SoniaNeural"],
        "en-GB-SoniaNeural" => &["en-US-AriaNeural", "en-GB-RyanNeural"],
        "fr-FR-HenriNeural" => &["fr-FR-DeniseNeural"],
        "fr-FR-DeniseNeural" => &["fr-FR-HenriNeural"],
        _ => &["en-US-BrianNeural", "en-US-AriaNeural"],
    }
}

async fn is_voice_degraded(state: &AppState, voice: &str) -> bool {
    let mut map = state.degraded_voices.lock().await;
    if let Some(&since) = map.get(voice) {
        if since.elapsed() < VOICE_COOLDOWN {
            return true;
        }
        map.remove(voice);
    }
    false
}

async fn mark_voice_degraded(state: &AppState, voice: &str) {
    let mut map = state.degraded_voices.lock().await;
    map.insert(voice.to_string(), Instant::now());
}

async fn clear_voice_degraded(state: &AppState, voice: &str) {
    let mut map = state.degraded_voices.lock().await;
    map.remove(voice);
}

fn sha256_hex(input: &str, len: usize) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    hex::encode(h.finalize())[..len].to_string()
}

fn clean_text_for_tts(text: &str) -> String {
    static RE_WS: OnceLock<Regex> = OnceLock::new();
    static RE_TEXT: OnceLock<Regex> = OnceLock::new();
    static RE_FRAC: OnceLock<Regex> = OnceLock::new();
    static RE_ALNUM: OnceLock<Regex> = OnceLock::new();

    let re_ws = RE_WS.get_or_init(|| Regex::new(r"\s+").unwrap());
    let re_text = RE_TEXT.get_or_init(|| Regex::new(r"\\text\{([^}]*)\}").unwrap());
    let re_frac = RE_FRAC.get_or_init(|| Regex::new(r"\\d?frac\{([^}]*)\}\{([^}]*)\}").unwrap());
    let re_alnum = RE_ALNUM.get_or_init(|| Regex::new(r"[A-Za-z0-9\u00c0-\u024f]").unwrap());

    let mut t = re_ws.replace_all(text, " ").trim().to_string();
    t = t
        .replace('×', " times ")
        .replace('≤', " less than or equal to ")
        .replace('≥', " greater than or equal to ")
        .replace('≠', " not equal to ")
        .replace('→', ", ")
        .replace('⇒', ", therefore, ");
    t = re_text.replace_all(&t, "$1").to_string();
    t = re_frac.replace_all(&t, "$1 divided by $2").to_string();
    t = t
        .replace('$', "")
        .replace("\\times", " times ")
        .replace("\\le", " less than or equal to ")
        .replace("\\ge", " greater than or equal to ")
        .replace("\\implies", " implies ");
    t = re_ws.replace_all(&t, " ").trim().to_string();

    if !re_alnum.is_match(&t) {
        return String::new();
    }
    t
}

fn cache_key(voice: &str, cleaned_text: &str) -> String {
    sha256_hex(&format!("{voice}::{cleaned_text}"), 24)
}

fn is_cached_sync(cache_dir: &Path, key: &str) -> bool {
    let mp3 = cache_dir.join(format!("{key}.mp3"));
    let meta = cache_dir.join(format!("{key}.json"));
    mp3.metadata().map(|m| m.len() > 0).unwrap_or(false) && meta.is_file()
}

async fn write_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension(format!(
        "{}.tmp",
        path.extension().and_then(|e| e.to_str()).unwrap_or("bin")
    ));
    tokio::fs::write(&tmp, data).await?;
    tokio::fs::rename(&tmp, path).await?;
    Ok(())
}

async fn try_read_cached(
    state: &AppState,
    voice: &str,
    cleaned_text: &str,
) -> Option<(String, Vec<tts::WordBoundary>)> {
    let key = cache_key(voice, cleaned_text);
    let mp3_path = state.cache_dir.join(format!("{key}.mp3"));
    let meta_path = state.cache_dir.join(format!("{key}.json"));
    if let (Ok(mp3_meta), Ok(meta_str)) = (
        tokio::fs::metadata(&mp3_path).await,
        tokio::fs::read_to_string(&meta_path).await,
    ) {
        if mp3_meta.len() > 0 {
            if let Ok(boundaries) = serde_json::from_str::<Vec<tts::WordBoundary>>(&meta_str) {
                return Some((key, boundaries));
            }
        }
    }
    None
}

async fn synthesize_single_voice(
    state: &AppState,
    cleaned_text: &str,
    voice: &str,
    attempts: u64,
) -> Result<(String, Vec<tts::WordBoundary>), String> {
    let key = cache_key(voice, cleaned_text);
    let mp3_path = state.cache_dir.join(format!("{key}.mp3"));
    let meta_path = state.cache_dir.join(format!("{key}.json"));

    let key_lock = {
        let mut map = state.locks.lock().await;
        map.entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    };
    let _guard = key_lock.lock().await;

    if let Some(hit) = try_read_cached(state, voice, cleaned_text).await {
        return Ok(hit);
    }

    let mut last_err = String::new();
    for attempt in 0..attempts {
        match tts::synthesize_edge_tts(cleaned_text, voice).await {
            Ok((audio, boundaries)) => {
                let _ = write_atomic(&mp3_path, &audio).await;
                if let Ok(j) = serde_json::to_string(&boundaries) {
                    let _ = write_atomic(&meta_path, j.as_bytes()).await;
                }
                clear_voice_degraded(state, voice).await;
                return Ok((key, boundaries));
            }
            Err(e) => {
                last_err = e;
                if attempt + 1 < attempts {
                    let jitter_ms: u64 = rand::thread_rng().gen_range(120..350);
                    let backoff = 450u64.saturating_mul(1 << attempt) + jitter_ms;
                    tokio::time::sleep(Duration::from_millis(backoff)).await;
                }
            }
        }
    }

    Err(format!("TTS synthesis failed ({voice}): {last_err}"))
}

async fn ensure_synthesized(
    state: &AppState,
    cleaned_text: &str,
    voice: &str,
    allow_fallback: bool,
) -> Result<(String, Vec<tts::WordBoundary>, Option<String>), String> {
    // 1. Always check disk cache for requested voice first (0ms offline playback!)
    if let Some((key, boundaries)) = try_read_cached(state, voice, cleaned_text).await {
        return Ok((key, boundaries, None));
    }

    // 2. Try requested voice unless temporarily marked degraded by circuit breaker
    let mut last_err = if !is_voice_degraded(state, voice).await {
        match synthesize_single_voice(state, cleaned_text, voice, 2).await {
            Ok((key, boundaries)) => return Ok((key, boundaries, None)),
            Err(e) => {
                mark_voice_degraded(state, voice).await;
                e
            }
        }
    } else {
        format!("voice {voice} temporarily degraded on Edge TTS")
    };

    // 3. Automatic transparent fallback to healthy sibling voice for foreground playback
    if allow_fallback {
        for &fb in fallback_voices_for(voice) {
            if is_voice_degraded(state, fb).await {
                continue;
            }
            match synthesize_single_voice(state, cleaned_text, fb, 2).await {
                Ok((key, boundaries)) => return Ok((key, boundaries, Some(fb.to_string()))),
                Err(e) => {
                    last_err = e;
                    mark_voice_degraded(state, fb).await;
                }
            }
        }
    }

    Err(last_err)
}

fn resolve_notes_dir(state: &AppState, custom: Option<&str>) -> PathBuf {
    if let Some(dir) = custom {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if p.is_dir() {
                return p;
            }
        }
    }
    state.default_notes_dir.clone()
}

fn highlights_path_for(state: &AppState, md_path: &Path) -> PathBuf {
    let key = sha256_hex(&md_path.to_string_lossy(), 16);
    let stem = md_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("note");
    state.highlights_dir.join(format!("{stem}_{key}.json"))
}

fn emit_event(tx: &broadcast::Sender<String>, payload: serde_json::Value) {
    let _ = tx.send(payload.to_string());
}

async fn index_handler(State(state): State<AppState>) -> impl IntoResponse {
    match tokio::fs::read_to_string(&state.html_path).await {
        Ok(html) => ([(header::CACHE_CONTROL, "no-store")], Html(html)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("UI missing: {e}")).into_response(),
    }
}

async fn voices_handler() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "voices": VOICES }))
}

#[derive(Deserialize)]
struct FolderQuery {
    folder: Option<String>,
}

#[derive(Serialize)]
struct FileEntry {
    name: String,
    path: String,
    size: u64,
}

fn should_descend(entry: &walkdir::DirEntry, skip_dir: Option<&Path>) -> bool {
    if entry.depth() == 0 {
        return true;
    }
    if let Some(skip) = skip_dir {
        if entry.path() == skip {
            return false;
        }
    }
    let name = entry.file_name().to_string_lossy();
    if name.starts_with('.') {
        return false;
    }
    if entry.file_type().is_dir()
        && matches!(name.as_ref(), "target" | "node_modules" | "__pycache__")
    {
        return false;
    }
    true
}

fn scan_md_files(base: &Path) -> Vec<FileEntry> {
    let mut files: Vec<FileEntry> = Vec::new();
    for entry in WalkDir::new(base)
        .into_iter()
        .filter_entry(|e| should_descend(e, None))
        .filter_map(Result::ok)
    {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let lower_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.to_ascii_lowercase())
            .unwrap_or_default();
        if lower_name.ends_with(".md") && !lower_name.ends_with(".mm.md") {
            if let Ok(rel) = path.strip_prefix(base) {
                let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                files.push(FileEntry {
                    name: rel.to_string_lossy().to_string(),
                    path: path.to_string_lossy().to_string(),
                    size,
                });
            }
        }
    }
    files.sort_by(|a, b| a.name.cmp(&b.name));
    files
}

async fn files_handler(
    State(state): State<AppState>,
    Query(q): Query<FolderQuery>,
) -> Json<serde_json::Value> {
    let base = resolve_notes_dir(&state, q.folder.as_deref());
    let files = scan_md_files(&base);
    Json(serde_json::json!({
        "folder": base.to_string_lossy(),
        "files": files
    }))
}

#[derive(Deserialize)]
struct FileQuery {
    name: String,
    folder: Option<String>,
}

async fn file_handler(
    State(state): State<AppState>,
    Query(q): Query<FileQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let base = resolve_notes_dir(&state, q.folder.as_deref());
    let base_canon = tokio::fs::canonicalize(&base)
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, "Notes folder not found".into()))?;
    let candidate = if Path::new(&q.name).is_absolute() {
        PathBuf::from(&q.name)
    } else {
        base.join(&q.name)
    };
    let canonical = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, "Markdown file not found".into()))?;
    if !canonical.starts_with(&base_canon)
        || !canonical.is_file()
        || canonical
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| !e.eq_ignore_ascii_case("md"))
            .unwrap_or(true)
    {
        return Err((StatusCode::NOT_FOUND, "Markdown file not found".into()));
    }

    let content = tokio::fs::read_to_string(&canonical)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let hl_path = highlights_path_for(&state, &canonical);
    let highlights: serde_json::Value = match tokio::fs::read_to_string(&hl_path).await {
        Ok(s) => serde_json::from_str(&s).unwrap_or_else(|_| serde_json::json!({})),
        Err(_) => serde_json::json!({}),
    };

    Ok(Json(serde_json::json!({
        "name": canonical.file_name().and_then(|n| n.to_str()).unwrap_or(""),
        "path": canonical.to_string_lossy(),
        "content": content,
        "highlights": highlights
    })))
}

#[derive(Deserialize)]
struct SaveHighlightsReq {
    path: String,
    highlights: serde_json::Value,
}

async fn save_highlights_handler(
    State(state): State<AppState>,
    Json(req): Json<SaveHighlightsReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let canonical = tokio::fs::canonicalize(&req.path)
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, "File not found".into()))?;
    if !canonical.is_file()
        || canonical
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| !e.eq_ignore_ascii_case("md"))
            .unwrap_or(true)
    {
        return Err((StatusCode::BAD_REQUEST, "Not a Markdown file".into()));
    }
    let hl_path = highlights_path_for(&state, &canonical);
    let serialized = serde_json::to_string_pretty(&req.highlights)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    write_atomic(&hl_path, serialized.as_bytes())
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(serde_json::json!({ "ok": true })))
}

#[derive(Deserialize)]
struct TtsReq {
    text: String,
    voice: Option<String>,
}

async fn tts_handler(
    State(state): State<AppState>,
    Json(req): Json<TtsReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let text = clean_text_for_tts(&req.text);
    if text.is_empty() {
        return Ok(Json(serde_json::json!({
            "audio_url": serde_json::Value::Null,
            "boundaries": []
        })));
    }
    let voice = req
        .voice
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "en-US-BrianNeural".to_string());

    // Mark foreground TTS active so background prefetch yields bandwidth immediately
    let _fg = ForegroundGuard::new(state.foreground_active.clone());

    match ensure_synthesized(&state, &text, &voice, true).await {
        Ok((key, boundaries, fallback_voice)) => Ok(Json(serde_json::json!({
            "audio_url": format!("/api/audio/{key}.mp3"),
            "boundaries": boundaries,
            "fallback_voice": fallback_voice
        }))),
        Err(e) => Err((StatusCode::BAD_GATEWAY, e)),
    }
}

#[derive(Deserialize)]
struct CacheStatusReq {
    voice: Option<String>,
    blocks: Vec<String>,
}

async fn cache_status_handler(
    State(state): State<AppState>,
    Json(req): Json<CacheStatusReq>,
) -> Json<serde_json::Value> {
    let voice = req
        .voice
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "en-US-BrianNeural".to_string());

    let mut total = 0usize;
    let mut cached = 0usize;
    let mut missing_indices: Vec<usize> = Vec::new();

    for (idx, raw) in req.blocks.iter().enumerate() {
        let cleaned = clean_text_for_tts(raw);
        if cleaned.is_empty() {
            continue;
        }
        total += 1;
        let key = cache_key(&voice, &cleaned);
        if is_cached_sync(&state.cache_dir, &key) {
            cached += 1;
        } else {
            missing_indices.push(idx);
        }
    }

    Json(serde_json::json!({
        "cached": cached,
        "total": total,
        "missing_indices": missing_indices,
        "paused": state.prefetch_paused.load(Ordering::Relaxed)
    }))
}

#[derive(Deserialize)]
struct PrefetchReq {
    voice: Option<String>,
    file_name: Option<String>,
    blocks: Vec<String>,
    replace: Option<bool>,
}

async fn prefetch_handler(
    State(state): State<AppState>,
    Json(req): Json<PrefetchReq>,
) -> Json<serde_json::Value> {
    let voice = req
        .voice
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "en-US-BrianNeural".to_string());
    let file_name = req.file_name.unwrap_or_else(|| "document".to_string());
    let replace = req.replace.unwrap_or(true);

    let mut items: Vec<(String, String, usize)> = Vec::new();
    let mut index_by_key: HashMap<String, usize> = HashMap::new();
    let mut total = 0usize;
    let mut already_cached = 0usize;

    for raw in req.blocks {
        let cleaned = clean_text_for_tts(&raw);
        if cleaned.is_empty() {
            continue;
        }
        total += 1;
        let key = cache_key(&voice, &cleaned);
        if is_cached_sync(&state.cache_dir, &key) {
            already_cached += 1;
        } else if let Some(&pos) = index_by_key.get(&key) {
            // Duplicate block text in the same document: synthesize once, credit all occurrences
            items[pos].2 += 1;
        } else {
            index_by_key.insert(key.clone(), items.len());
            items.push((key, cleaned, 1));
        }
    }

    let my_gen = if replace {
        state.prefetch_gen.fetch_add(1, Ordering::SeqCst) + 1
    } else {
        state.prefetch_gen.load(Ordering::SeqCst)
    };

    let queued = items.len();
    if queued == 0 {
        emit_event(
            &state.events_tx,
            serde_json::json!({
                "type": "prefetch_progress",
                "file": file_name,
                "voice": voice,
                "cached": already_cached,
                "total": total,
                "running": false,
                "paused": state.prefetch_paused.load(Ordering::Relaxed)
            }),
        );
        return Json(serde_json::json!({
            "queued": 0,
            "cached": already_cached,
            "total": total
        }));
    }

    let state_bg = state.clone();
    let voice_bg = voice.clone();
    let file_bg = file_name.clone();
    let done_counter = Arc::new(AtomicUsize::new(already_cached));

    tokio::spawn(async move {
        emit_event(
            &state_bg.events_tx,
            serde_json::json!({
                "type": "prefetch_progress",
                "file": file_bg,
                "voice": voice_bg,
                "cached": done_counter.load(Ordering::Relaxed),
                "total": total,
                "running": true,
                "paused": state_bg.prefetch_paused.load(Ordering::Relaxed)
            }),
        );

        let mut consecutive_failures = 0usize;
        let mut degraded_stop = false;
        for (key, cleaned, weight) in items {
            if state_bg.prefetch_gen.load(Ordering::Relaxed) != my_gen {
                break;
            }

            {
                let mut inflight = state_bg.prefetch_in_flight.lock().await;
                if inflight.contains(&key) {
                    continue;
                }
                inflight.insert(key.clone());
            }

            loop {
                if state_bg.prefetch_gen.load(Ordering::Relaxed) != my_gen {
                    break;
                }
                let paused = state_bg.prefetch_paused.load(Ordering::Relaxed);
                let fg = state_bg.foreground_active.load(Ordering::Relaxed);
                if !paused && fg == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }

            if state_bg.prefetch_gen.load(Ordering::Relaxed) != my_gen {
                let mut inflight = state_bg.prefetch_in_flight.lock().await;
                inflight.remove(&key);
                break;
            }

            let _permit = state_bg.prefetch_sem.acquire().await.ok();
            let was_cached = is_cached_sync(&state_bg.cache_dir, &key);

            let ok = ensure_synthesized(&state_bg, &cleaned, &voice_bg, false)
                .await
                .is_ok();
            {
                let mut inflight = state_bg.prefetch_in_flight.lock().await;
                inflight.remove(&key);
            }

            if ok {
                consecutive_failures = 0;
                let cur = done_counter.fetch_add(weight, Ordering::SeqCst) + weight;
                emit_event(
                    &state_bg.events_tx,
                    serde_json::json!({
                        "type": "prefetch_progress",
                        "file": file_bg,
                        "voice": voice_bg,
                        "cached": cur.min(total),
                        "total": total,
                        "running": cur < total,
                        "paused": state_bg.prefetch_paused.load(Ordering::Relaxed)
                    }),
                );
                if !was_cached {
                    // Gentle pacing only on real network calls so Edge TTS never rate-limits
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            } else {
                consecutive_failures += 1;
                if consecutive_failures >= 2 {
                    degraded_stop = true;
                    emit_event(
                        &state_bg.events_tx,
                        serde_json::json!({
                            "type": "voice_degraded",
                            "voice": voice_bg,
                            "suggested": fallback_voices_for(&voice_bg).first().copied().unwrap_or("en-US-BrianNeural"),
                            "cached": done_counter.load(Ordering::Relaxed).min(total),
                            "total": total
                        }),
                    );
                    break;
                }
            }
        }

        if !degraded_stop && state_bg.prefetch_gen.load(Ordering::Relaxed) == my_gen {
            let final_count = done_counter.load(Ordering::Relaxed).min(total);
            emit_event(
                &state_bg.events_tx,
                serde_json::json!({
                    "type": "prefetch_progress",
                    "file": file_bg,
                    "voice": voice_bg,
                    "cached": final_count,
                    "total": total,
                    "running": false,
                    "paused": state_bg.prefetch_paused.load(Ordering::Relaxed)
                }),
            );
        }
    });

    Json(serde_json::json!({
        "queued": queued,
        "cached": already_cached,
        "total": total
    }))
}

async fn prefetch_pause_handler(State(state): State<AppState>) -> Json<serde_json::Value> {
    state.prefetch_paused.store(true, Ordering::SeqCst);
    emit_event(
        &state.events_tx,
        serde_json::json!({ "type": "prefetch_paused", "paused": true }),
    );
    Json(serde_json::json!({ "paused": true }))
}

async fn prefetch_resume_handler(State(state): State<AppState>) -> Json<serde_json::Value> {
    state.prefetch_paused.store(false, Ordering::SeqCst);
    emit_event(
        &state.events_tx,
        serde_json::json!({ "type": "prefetch_paused", "paused": false }),
    );
    Json(serde_json::json!({ "paused": false }))
}

async fn events_handler(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.events_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(data) => Some(Ok(Event::default().data(data))),
        Err(_) => None,
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

async fn asset_handler(
    State(state): State<AppState>,
    AxumPath(filename): AxumPath<String>,
) -> impl IntoResponse {
    static RE_ASSET: OnceLock<Regex> = OnceLock::new();
    let re = RE_ASSET.get_or_init(|| Regex::new(r"^[0-9a-zA-Z_-]+\.(svg|png)$").unwrap());
    if !re.is_match(&filename) {
        return (StatusCode::BAD_REQUEST, "Invalid asset filename").into_response();
    }
    let path = state.assets_dir.join(&filename);
    let content_type = if filename.ends_with(".svg") {
        "image/svg+xml"
    } else {
        "image/png"
    };
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "public, max-age=86400"),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "Asset not found").into_response(),
    }
}

async fn audio_handler(
    State(state): State<AppState>,
    AxumPath(filename): AxumPath<String>,
) -> impl IntoResponse {
    static RE_MP3: OnceLock<Regex> = OnceLock::new();
    let re = RE_MP3.get_or_init(|| Regex::new(r"^[0-9a-f]{24}\.mp3$").unwrap());
    if !re.is_match(&filename) {
        return (StatusCode::BAD_REQUEST, "Invalid audio filename").into_response();
    }
    let path = state.cache_dir.join(&filename);
    match tokio::fs::read(&path).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, "audio/mpeg")], bytes).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "Audio not found").into_response(),
    }
}

// --- Synchronized PDF Course Slide Viewer API ---

async fn resolve_pdf_path(state: &AppState, raw_path: &str) -> Result<PathBuf, (StatusCode, String)> {
    let trimmed = raw_path.trim().trim_start_matches('/');
    let candidate = if Path::new(raw_path.trim()).is_absolute() {
        PathBuf::from(raw_path.trim())
    } else {
        state.courses_root.join(trimmed)
    };
    let root_canon = tokio::fs::canonicalize(&state.courses_root)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let canon = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(|_| (StatusCode::NOT_FOUND, format!("PDF not found: {raw_path}")))?;
    if !canon.starts_with(&root_canon) || !canon.is_file() {
        return Err((StatusCode::FORBIDDEN, "PDF path outside courses root".into()));
    }
    if canon
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| !e.eq_ignore_ascii_case("pdf"))
        .unwrap_or(true)
    {
        return Err((StatusCode::BAD_REQUEST, "Not a PDF file".into()));
    }
    Ok(canon)
}

#[derive(Clone, Serialize)]
struct PdfEntry {
    name: String,
    path: String,
    folder: String,
}

const PDFS_CACHE_TTL: Duration = Duration::from_secs(60);

async fn get_pdfs_cached(state: &AppState) -> Vec<PdfEntry> {
    let mut guard = state.pdfs_cache.lock().await;
    if let Some((at, ref list)) = *guard {
        if at.elapsed() < PDFS_CACHE_TTL {
            return list.clone();
        }
    }
    let root = state.courses_root.clone();
    let skip_dir = (state.base_dir != state.courses_root).then(|| state.base_dir.clone());
    let pdfs = tokio::task::spawn_blocking(move || {
        let mut list: Vec<PdfEntry> = Vec::new();
        for entry in WalkDir::new(&root)
            .into_iter()
            .filter_entry(|e| should_descend(e, skip_dir.as_deref()))
            .filter_map(Result::ok)
        {
            let p = entry.path();
            if !p.is_file() {
                continue;
            }
            if p.extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case("pdf"))
                == Some(true)
            {
                if let Ok(rel) = p.strip_prefix(&root) {
                    let rel_str = rel.to_string_lossy().to_string();
                    let name = p
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or(&rel_str)
                        .to_string();
                    let folder = rel
                        .parent()
                        .map(|d| d.to_string_lossy().to_string())
                        .unwrap_or_default();
                    list.push(PdfEntry {
                        name,
                        path: rel_str,
                        folder,
                    });
                }
            }
        }
        list.sort_by(|a, b| a.path.cmp(&b.path));
        list
    })
    .await
    .unwrap_or_default();

    *guard = Some((Instant::now(), pdfs.clone()));
    pdfs
}

async fn pdfs_handler(State(state): State<AppState>) -> Json<serde_json::Value> {
    let pdfs = get_pdfs_cached(&state).await;
    Json(serde_json::json!({ "pdfs": pdfs }))
}

#[derive(Deserialize)]
struct PdfInfoQuery {
    path: String,
}

async fn get_pdf_page_count(state: &AppState, canon: &Path) -> Result<usize, String> {
    let key = canon.to_string_lossy().to_string();
    {
        let cache = state.pdf_pages_cache.lock().await;
        if let Some(&n) = cache.get(&key) {
            return Ok(n);
        }
    }
    let out = tokio::process::Command::new("pdfinfo")
        .arg(canon)
        .output()
        .await
        .map_err(|e| format!("pdfinfo failed: {e}"))?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    let pages = stdout
        .lines()
        .find(|l| l.starts_with("Pages:"))
        .and_then(|l| l.split(':').nth(1))
        .and_then(|v| v.trim().parse::<usize>().ok())
        .ok_or_else(|| "Could not parse PDF page count".to_string())?;
    {
        let mut cache = state.pdf_pages_cache.lock().await;
        cache.insert(key, pages);
    }
    Ok(pages)
}

async fn pdf_info_handler(
    State(state): State<AppState>,
    Query(q): Query<PdfInfoQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let canon = resolve_pdf_path(&state, &q.path).await?;
    let pages = get_pdf_page_count(&state, &canon)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let name = canon
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string();
    Ok(Json(serde_json::json!({
        "path": q.path,
        "name": name,
        "pages": pages
    })))
}

async fn render_slide_cached(state: &AppState, canon: &Path, page: usize) -> Result<PathBuf, String> {
    let mtime = tokio::fs::metadata(canon)
        .await
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let key = sha256_hex(&format!("slide::{}::{mtime}::{page}", canon.to_string_lossy()), 24);
    let out_png = state.slide_cache_dir.join(format!("{key}.png"));

    let lock = {
        let mut map = state.locks.lock().await;
        map.entry(format!("slide:{key}"))
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    };
    let _guard = lock.lock().await;

    if tokio::fs::metadata(&out_png)
        .await
        .map(|m| m.len() > 0)
        .unwrap_or(false)
    {
        return Ok(out_png);
    }

    let tmp_prefix = state.slide_cache_dir.join(format!("{key}_tmp"));
    let p_str = page.to_string();
    let status = tokio::process::Command::new("pdftoppm")
        .args(["-png", "-r", "140", "-singlefile", "-f", &p_str, "-l", &p_str])
        .arg(canon)
        .arg(&tmp_prefix)
        .status()
        .await
        .map_err(|e| format!("pdftoppm failed: {e}"))?;

    if !status.success() {
        return Err(format!("pdftoppm exited with {status}"));
    }
    let produced = state.slide_cache_dir.join(format!("{key}_tmp.png"));
    tokio::fs::rename(&produced, &out_png)
        .await
        .map_err(|e| format!("rename slide failed: {e}"))?;
    Ok(out_png)
}

#[derive(Deserialize)]
struct SlideQuery {
    path: String,
    page: usize,
}

async fn slide_handler(
    State(state): State<AppState>,
    Query(q): Query<SlideQuery>,
) -> impl IntoResponse {
    let canon = match resolve_pdf_path(&state, &q.path).await {
        Ok(p) => p,
        Err((code, msg)) => return (code, msg).into_response(),
    };
    let total = match get_pdf_page_count(&state, &canon).await {
        Ok(n) if n > 0 => n,
        Ok(_) => return (StatusCode::NOT_FOUND, "Empty PDF").into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
    };
    let page = q.page.clamp(1, total);

    match render_slide_cached(&state, &canon, page).await {
        Ok(png_path) => {
            // Pre-render immediate neighbors (page+1, page-1) in background for 0ms transitions
            let st_bg = state.clone();
            let c_bg = canon.clone();
            tokio::spawn(async move {
                if page < total {
                    let _ = render_slide_cached(&st_bg, &c_bg, page + 1).await;
                }
                if page > 1 {
                    let _ = render_slide_cached(&st_bg, &c_bg, page - 1).await;
                }
            });

            match tokio::fs::read(&png_path).await {
                Ok(bytes) => (
                    [
                        (header::CONTENT_TYPE, "image/png"),
                        (header::CACHE_CONTROL, "public, max-age=86400"),
                    ],
                    bytes,
                )
                    .into_response(),
                Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
            }
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
    }
}

// --- Mind Maps API (Data-only JSON & Markdown Outline formats) ---

#[derive(Clone, Serialize)]
struct MindMapEntry {
    name: String,
    filename: String,
    path: String,
    format: String,
    size: u64,
}

#[derive(Deserialize)]
struct MindMapQuery {
    path: String,
    folder: Option<String>,
}

fn is_in_mindmaps_subdir(path: &Path) -> bool {
    path.components().any(|c| {
        let s = c.as_os_str().to_string_lossy().to_ascii_lowercase();
        matches!(s.as_str(), "mindmaps" | "mind_maps" | "mind-maps")
    })
}

fn mindmap_format(path: &Path, dedicated_root: bool) -> Option<&'static str> {
    let fname = path.file_name()?.to_str()?.to_ascii_lowercase();
    if fname.ends_with(".mindmap.json") || fname.ends_with(".mm.json") {
        return Some("json");
    }
    if fname.ends_with(".mm.md") {
        return Some("markdown");
    }
    if (dedicated_root || is_in_mindmaps_subdir(path)) && fname.ends_with(".json") {
        return Some("json");
    }
    None
}

fn pretty_mindmap_name(path: &Path, format: &str) -> String {
    if format == "json" {
        if let Ok(raw) = std::fs::read_to_string(path) {
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) {
                if let Some(title) = val.get("title").and_then(|t| t.as_str()) {
                    let trimmed = title.trim();
                    if !trimmed.is_empty() {
                        return trimmed.to_string();
                    }
                }
            }
        }
    }
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("Mind Map");
    let lower = fname.to_ascii_lowercase();
    let stem = if lower.ends_with(".mindmap.json") {
        &fname[..fname.len() - ".mindmap.json".len()]
    } else if lower.ends_with(".mm.json") {
        &fname[..fname.len() - ".mm.json".len()]
    } else if lower.ends_with(".mm.md") {
        &fname[..fname.len() - ".mm.md".len()]
    } else if lower.ends_with(".json") {
        &fname[..fname.len() - ".json".len()]
    } else {
        fname
    };
    stem.replace(['_', '-'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn resolve_mindmap_roots(state: &AppState, custom_folder: Option<&str>) -> Vec<(PathBuf, bool)> {
    let mut roots: Vec<(PathBuf, bool)> = Vec::new();
    let notes_dir = resolve_notes_dir(state, custom_folder);
    if notes_dir.is_dir() {
        roots.push((notes_dir, false));
    }
    if let Ok(env_dir) = env::var("STUDY_MINDMAPS_DIR") {
        let p = PathBuf::from(env_dir.trim());
        if p.is_dir() && !roots.iter().any(|(r, _)| r == &p) {
            roots.push((p, true));
        }
    }
    for name in ["MindMaps", "Mind_Maps", "mindmaps"] {
        let sib = state.courses_root.join(name);
        if sib.is_dir() && !roots.iter().any(|(r, _)| r == &sib) {
            roots.push((sib, true));
        }
    }
    roots
}

async fn mindmaps_handler(
    State(state): State<AppState>,
    Query(q): Query<FolderQuery>,
) -> Json<serde_json::Value> {
    let roots = resolve_mindmap_roots(&state, q.folder.as_deref());
    let base_dir = state.base_dir.clone();

    let mindmaps = tokio::task::spawn_blocking(move || {
        let mut seen: HashSet<PathBuf> = HashSet::new();
        let mut list: Vec<MindMapEntry> = Vec::new();
        for (root_idx, (root, dedicated)) in roots.iter().enumerate() {
            let skip_dir = (*root != base_dir).then(|| base_dir.as_path());
            for entry in WalkDir::new(root)
                .into_iter()
                .filter_entry(|e| should_descend(e, skip_dir))
                .filter_map(Result::ok)
            {
                let p = entry.path();
                if !p.is_file() {
                    continue;
                }
                let Some(fmt) = mindmap_format(p, *dedicated) else {
                    continue;
                };
                let Ok(canon) = std::fs::canonicalize(p) else {
                    continue;
                };
                if !seen.insert(canon.clone()) {
                    continue;
                }
                let rel = p
                    .strip_prefix(root)
                    .map(|r| r.to_string_lossy().to_string())
                    .unwrap_or_else(|_| p.to_string_lossy().to_string());
                let path_id = if root_idx == 0 {
                    rel.clone()
                } else {
                    canon.to_string_lossy().to_string()
                };
                let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                list.push(MindMapEntry {
                    name: pretty_mindmap_name(p, fmt),
                    filename: rel,
                    path: path_id,
                    format: fmt.to_string(),
                    size,
                });
            }
        }
        list.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        list
    })
    .await
    .unwrap_or_default();

    Json(serde_json::json!({ "mindmaps": mindmaps }))
}

async fn mindmap_handler(
    State(state): State<AppState>,
    Query(q): Query<MindMapQuery>,
) -> impl IntoResponse {
    let roots = resolve_mindmap_roots(&state, q.folder.as_deref());
    let raw = q.path.trim();
    if raw.is_empty() {
        return (StatusCode::BAD_REQUEST, "Missing mind map path").into_response();
    }

    let mut resolved: Option<(PathBuf, &'static str)> = None;
    for (root, dedicated) in &roots {
        let Ok(root_canon) = tokio::fs::canonicalize(root).await else {
            continue;
        };
        let candidate = if Path::new(raw).is_absolute() {
            PathBuf::from(raw)
        } else {
            root.join(raw)
        };
        if let Ok(canon) = tokio::fs::canonicalize(&candidate).await {
            if canon.starts_with(&root_canon) && canon.is_file() {
                if let Some(fmt) = mindmap_format(&canon, *dedicated) {
                    resolved = Some((canon, fmt));
                    break;
                }
            }
        }
    }

    let Some((canon, fmt)) = resolved else {
        return (StatusCode::NOT_FOUND, "Mind map not found").into_response();
    };

    match tokio::fs::read_to_string(&canon).await {
        Ok(content) => {
            if fmt == "json" {
                match serde_json::from_str::<serde_json::Value>(&content) {
                    Ok(data) => (
                        [(header::CACHE_CONTROL, "no-store")],
                        Json(serde_json::json!({
                            "format": "json",
                            "name": pretty_mindmap_name(&canon, fmt),
                            "path": raw,
                            "data": data
                        })),
                    )
                        .into_response(),
                    Err(e) => (
                        StatusCode::BAD_REQUEST,
                        format!("Invalid mind map JSON: {e}"),
                    )
                        .into_response(),
                }
            } else {
                (
                    [(header::CACHE_CONTROL, "no-store")],
                    Json(serde_json::json!({
                        "format": "markdown",
                        "name": pretty_mindmap_name(&canon, fmt),
                        "path": raw,
                        "content": content
                    })),
                )
                    .into_response()
            }
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

fn snapshot_folder(base: &Path) -> (HashMap<String, (u64, u64)>, HashMap<String, (u64, u64)>) {
    let mut md_map = HashMap::new();
    let mut mm_map = HashMap::new();
    if !base.is_dir() {
        return (md_map, mm_map);
    }
    for entry in WalkDir::new(base)
        .into_iter()
        .filter_entry(|e| should_descend(e, None))
        .filter_map(Result::ok)
    {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let lower_name = p
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.to_ascii_lowercase())
            .unwrap_or_default();
        let is_mm = mindmap_format(p, false).is_some();
        let is_md = lower_name.ends_with(".md") && !lower_name.ends_with(".mm.md");
        if !is_md && !is_mm {
            continue;
        }
        if let (Ok(rel), Ok(meta)) = (p.strip_prefix(base), entry.metadata()) {
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let key = rel.to_string_lossy().to_string();
            let sig = (meta.len(), mtime);
            if is_md {
                md_map.insert(key, sig);
            } else {
                mm_map.insert(key, sig);
            }
        }
    }
    (md_map, mm_map)
}

fn diff_snapshot(
    prev: &HashMap<String, (u64, u64)>,
    curr: &HashMap<String, (u64, u64)>,
) -> (Vec<String>, Vec<String>, Vec<String>) {
    let mut added = Vec::new();
    let mut changed = Vec::new();
    let mut removed = Vec::new();
    for (name, sig) in curr {
        match prev.get(name) {
            None => added.push(name.clone()),
            Some(old) if old != sig => changed.push(name.clone()),
            _ => {}
        }
    }
    for name in prev.keys() {
        if !curr.contains_key(name) {
            removed.push(name.clone());
        }
    }
    (added, changed, removed)
}

fn spawn_file_watcher(notes_dir: PathBuf, tx: broadcast::Sender<String>) {
    tokio::spawn(async move {
        let (mut prev_md, mut prev_mm) = snapshot_folder(&notes_dir);
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            interval.tick().await;
            let (curr_md, curr_mm) = snapshot_folder(&notes_dir);
            let (added, changed, removed) = diff_snapshot(&prev_md, &curr_md);
            if !added.is_empty() || !changed.is_empty() || !removed.is_empty() {
                emit_event(
                    &tx,
                    serde_json::json!({
                        "type": "files_changed",
                        "added": added,
                        "changed": changed,
                        "removed": removed
                    }),
                );
            }
            let (mm_added, mm_changed, mm_removed) = diff_snapshot(&prev_mm, &curr_mm);
            if !mm_added.is_empty() || !mm_changed.is_empty() || !mm_removed.is_empty() {
                emit_event(
                    &tx,
                    serde_json::json!({
                        "type": "mindmaps_changed",
                        "added": mm_added,
                        "changed": mm_changed,
                        "removed": mm_removed
                    }),
                );
            }
            prev_md = curr_md;
            prev_mm = curr_mm;
        }
    });
}

fn detect_base_dir() -> PathBuf {
    if let Ok(dir) = env::var("STUDY_READER_DIR") {
        let p = PathBuf::from(dir.trim());
        if p.is_dir() {
            return p;
        }
    }
    if let Ok(exe) = env::current_exe() {
        if let Some(parent) = exe.parent() {
            if parent.join("index.html").is_file() {
                return parent.to_path_buf();
            }
        }
    }
    env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let base_dir = detect_base_dir();
    let courses_root = env::var("STUDY_COURSES_DIR")
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| {
            base_dir
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| base_dir.clone())
        });
    let default_notes_dir = env::var("STUDY_NOTES_DIR")
        .ok()
        .map(|s| PathBuf::from(s.trim()))
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| {
            let sibling = courses_root.join("Study_Notes");
            if sibling.is_dir() {
                sibling
            } else {
                base_dir.clone()
            }
        });
    let cache_dir = base_dir.join(".tts_cache");
    let slide_cache_dir = base_dir.join(".slide_cache");
    let highlights_dir = base_dir.join(".highlights");
    let _ = std::fs::create_dir_all(&cache_dir);
    let _ = std::fs::create_dir_all(&slide_cache_dir);
    let _ = std::fs::create_dir_all(&highlights_dir);

    let (events_tx, _) = broadcast::channel::<String>(256);
    spawn_file_watcher(default_notes_dir.clone(), events_tx.clone());

    let state = AppState {
        base_dir: base_dir.clone(),
        default_notes_dir,
        courses_root,
        html_path: base_dir.join("index.html"),
        assets_dir: base_dir.join("assets"),
        cache_dir,
        slide_cache_dir,
        highlights_dir,
        locks: Arc::new(Mutex::new(HashMap::new())),
        pdf_pages_cache: Arc::new(Mutex::new(HashMap::new())),
        pdfs_cache: Arc::new(Mutex::new(None)),
        foreground_active: Arc::new(AtomicUsize::new(0)),
        prefetch_paused: Arc::new(AtomicBool::new(false)),
        prefetch_sem: Arc::new(Semaphore::new(1)),
        prefetch_in_flight: Arc::new(Mutex::new(HashSet::new())),
        prefetch_gen: Arc::new(AtomicUsize::new(0)),
        degraded_voices: Arc::new(Mutex::new(HashMap::new())),
        events_tx,
    };

    // Warm the PDF index in the background so the first /api/pdfs request never stalls startup
    let warm_state = state.clone();
    tokio::spawn(async move {
        let _ = get_pdfs_cached(&warm_state).await;
    });

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/assets/{filename}", get(asset_handler))
        .route("/api/voices", get(voices_handler))
        .route("/api/files", get(files_handler))
        .route("/api/file", get(file_handler))
        .route("/api/highlights", post(save_highlights_handler))
        .route("/api/tts", post(tts_handler))
        .route("/api/cache-status", post(cache_status_handler))
        .route("/api/prefetch", post(prefetch_handler))
        .route("/api/prefetch/pause", post(prefetch_pause_handler))
        .route("/api/prefetch/resume", post(prefetch_resume_handler))
        .route("/api/events", get(events_handler))
        .route("/api/audio/{filename}", get(audio_handler))
        .route("/api/pdfs", get(pdfs_handler))
        .route("/api/pdf-info", get(pdf_info_handler))
        .route("/api/slide", get(slide_handler))
        .route("/api/mindmaps", get(mindmaps_handler))
        .route("/api/mindmap", get(mindmap_handler))
        .with_state(state);

    let port: u16 = env::var("STUDY_READER_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8765);
    let addr = format!("127.0.0.1:{port}");
    println!("Study Reader (Rust) listening on http://{addr}");
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
