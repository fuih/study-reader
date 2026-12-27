<div align="center">

# Study Reader

A local study app that puts your Markdown notes, PDF lecture slides, and edge neural speech in one window.

<br>

<p align="center">
  <img alt="Rust" src="https://img.shields.io/badge/Rust-000000.svg?logo=rust&logoColor=white" />
  <img alt="JavaScript" src="https://img.shields.io/badge/JavaScript-F7DF1E.svg?logo=javascript&logoColor=black" />
  <img alt="HTML" src="https://img.shields.io/badge/HTML-E34F26.svg?logo=html5&logoColor=white" />
  <img alt="Markdown" src="https://img.shields.io/badge/Markdown-000000.svg?logo=markdown&logoColor=white" />
  <img alt="Linux" src="https://img.shields.io/badge/Linux-FCC624.svg?logo=linux&logoColor=black" />
</p>

<br>

[Overview](#overview) · [Screenshots](#screenshots) · [Features](#features) · [Shortcuts](#keyboard-shortcuts) · [Build and run](#build-and-run)

<br>

<img src="docs/screenshots/reading-workspace.png" alt="Study Reader workspace with synchronized course slides" width="100%">

<br>

Synchronized slides &nbsp;·&nbsp; Edge neural speech &nbsp;·&nbsp; Local highlights &nbsp;·&nbsp; Offline audio cache

</div>

---

## Overview

Study Reader opens a folder of Markdown notes alongside the PDF slide decks they reference. As you scroll or listen to text-to-speech, the reader highlights the spoken word and switches the right pane to the matching slide.

The server runs locally in Rust with Axum and Tokio. The frontend is plain HTML, CSS, and JavaScript.

> [!TIP]
> Use the offline download button in the sidebar to cache speech audio for a folder before going offline.

## Screenshots

### Reading workspace

Markdown notes on the left, synced PDF slides on the right, and the floating audio bar along the bottom.

<p align="center">
  <img src="docs/screenshots/reading-workspace.png" alt="Reading workspace and synchronized PDF slides" width="100%">
</p>

### Highlights and annotations

Saved highlights listed in the sidebar with color filters, the selection popover above the text, and the file update notice at the bottom right.

<p align="center">
  <img src="docs/screenshots/highlights-selection.png" alt="Highlights sidebar, text selection toolbar and live file update notification" width="100%">
</p>

---

## Features

### Synchronized course slides

- Side-by-side Markdown and PDF panes with a draggable divider and a swap button.
- Automatic slide switching on scroll and during playback using `<!-- slide: path.pdf#start-end -->` comments in your notes.
- Section slide chips, page input, previous and next buttons, and zoom presets.
- Local PNG slide cache via `pdftoppm` with pre-rendering of adjacent pages.

### Neural text-to-speech

- Microsoft Edge neural voices streamed over WebSocket from the Rust server.
- Word-by-word highlighting synced to word boundaries.
- Playback speed control, voice picker, auto-scroll toggle, and paragraph stepping.
- Background audio caching and automatic fallback to another voice if a voice stops responding.

### Persistent highlights

Select any text to open the floating toolbar. Highlights save locally per file and show up in the Highlights tab with jump links back to the passage.

| Color | Suggested use |
| :--- | :--- |
| Yellow | Definitions and concepts |
| Green | Facts and formulas |
| Pink | Exam questions and mistakes |
| Blue | Examples and explanations |
| Orange | Topics to review again |

### Live file updates

- Watches your Markdown folder for changes on disk.
- Pushes updates to the browser over Server-Sent Events (SSE).
- Reloads automatically when idle, or shows a reload toast while audio is playing.

### Dark reading layout

- Dark charcoal surfaces with collapsible Notes and Highlights tabs.
- Live table of contents built from document headings.
- Adjustable reading font size.
- Rounded Markdown tables, callout boxes, and code cards with a copy button.
- Floating audio bar with block progress.

---

## How it works

| Step | Action |
| :---: | :--- |
| 01 | Open your Markdown notes folder from the sidebar. |
| 02 | Pick a note; linked PDF slides open automatically in the right pane. |
| 03 | Choose a voice and playback speed in the bottom bar. |
| 04 | Press Space to listen with synced word and slide tracking. |
| 05 | Select text to save highlights and filter them in the sidebar. |

---

## Keyboard shortcuts

| Shortcut | Action |
| :--- | :--- |
| <kbd>Space</kbd> | Play or pause speech |
| <kbd>←</kbd> | Previous paragraph |
| <kbd>→</kbd> | Next paragraph |
| <kbd>1</kbd> | Highlight yellow |
| <kbd>2</kbd> | Highlight green |
| <kbd>3</kbd> | Highlight pink |
| <kbd>4</kbd> | Highlight blue |
| <kbd>5</kbd> | Highlight orange |
| <kbd>[</kbd> | Previous slide |
| <kbd>]</kbd> | Next slide |

---

## Tech stack

| Layer | Technology |
| :--- | :--- |
| Backend | Rust |
| Web framework | Axum |
| Async runtime | Tokio |
| Frontend | HTML, CSS, JavaScript |
| Text-to-speech | Microsoft Edge Neural TTS |
| Live updates | Server-Sent Events (SSE) |
| Documents | Markdown and PDF (`poppler` / `pdftoppm`) |
| Storage | Local JSON highlights and disk cache |

---

## Build and run

Requires Rust (`cargo`) and `poppler` (`pdfinfo`, `pdftoppm`) for rendering PDF slides.

```bash
cargo build --release
cp target/release/study_reader ./study_reader
STUDY_NOTES_DIR=/path/to/Study_Notes STUDY_READER_PORT=8765 ./study_reader
```

To open Study Reader in a standalone app window:

```bash
./launch_study_reader.sh
```
