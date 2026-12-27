#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PORT="${STUDY_READER_PORT:-8765}"
URL="http://127.0.0.1:${PORT}"

# Start Rust server if not already listening
if ! curl -sf "${URL}/api/voices" >/dev/null 2>&1; then
  nohup "${APP_DIR}/study_reader" >/tmp/study_reader.log 2>&1 &
  for _ in $(seq 1 40); do
    if curl -sf "${URL}/api/voices" >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done
fi

# Open in standalone desktop app window (Brave --app), fallback to default browser
if command -v brave >/dev/null 2>&1; then
  nohup brave --app="${URL}" --window-size=1280,860 >/dev/null 2>&1 &
else
  xdg-open "${URL}" >/dev/null 2>&1 &
fi
