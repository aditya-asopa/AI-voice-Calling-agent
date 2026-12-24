# AI Voice Calling Agent

A concurrent outbound AI voice calling system for **Hindi** and **Kannada**, built on **Plivo** (cloud Voice API + bidirectional WebSockets), **Sarvam AI** (STT, LLM, and TTS with `edge-tts` fallback), **FastAPI**, and **Excel** batch management.

It supports up to **50 parallel dialer channels**, **block-level disk TTS caching with background pre-warming**, **Cloudflare/ngrok tunneling**, a **live web dashboard**, **3-hour delayed retries for unanswered calls**, and optional **daily email reports**.

---

## Features

- **Dual-language callers:** Dedicated Hindi and Kannada scripts sharing the same Plivo streaming engine, Excel writer, cost tracker, and dashboard.
- **High-concurrency Plivo streaming:** Default `50` parallel call slots (`--concurrency`) with CPS-paced dialing, per-call isolated contexts, and bidirectional audio WebSockets.
- **Sarvam AI pipeline:**
  - **STT:** `saaras:v3`
  - **LLM:** `sarvam-105b-conversations` (hybrid rule-engine + LLM classifier with pre-approved script templates)
  - **TTS:** Hindi uses `bulbul:v3` (voice `ritu`, pace `0.9`); Kannada uses `bulbul:v4-flash` (voice `chaitra_kn_conversation`, pace `0.9`), with `edge-tts` as automatic fallback.
- **Smart TTS Caching & Pre-warming:**
  - Shared disk cache in `AutoCaller/tts_cache/` keyed by SHA-1 of `{voice}|{model}|{pace}|{text}`.
  - Per-key locking deduplicates concurrent synthesis across active calls, with atomic `.tmp` + `os.replace()` writes and retry backoff on HTTP 429/5xx.
  - **Block-level composition** (`TTS_BLOCKS` / `TTS_COMPOSITIONS`) splits customer-facing lines into reusable static audio blocks + bare customer name blocks so only unseen names are billed fresh.
  - **Background pre-warming** generates missing template, block, and filler audio before the call connects.
- **Live Command Center Dashboard:** Served at `/dashboard` (polling `/api/dashboard`) showing dialer slots, call outcomes, converts, TTS/cost counters, and CSV exports.
- **3-Hour Delayed Retry Dialer:** Standalone `retry_no_answer_plivo.py` re-dials `No Answer` rows after a configurable cooldown (default `3.0` hours) without modifying the main scripts.
- **Auto-tunneling:** Built-in Cloudflare Quick Tunnel (default) or ngrok support via `--tunnel`, or bring your own `--public-url`.
- **Daily Email Reports:** Optional Gmail SMTP summary email with the updated `.xlsx` workbook attached at auto-stop (`--stop-at`) or completion.

---

## Repository Structure

```text
Auto-Caller-SIP/
├── AutoCaller/
│   ├── auto_caller_dynamic_plivo_UAT.py          # Hindi outbound caller
│   ├── auto_caller_dynamic_plivo_kannada_UAT.py  # Kannada outbound caller
│   ├── retry_no_answer_plivo.py                  # Standalone delayed "No Answer" retry dialer
│   └── dashboard.html                            # Live web dashboard UI
├── .gitignore
└── README.md
```

Runtime artifacts such as `tts_cache/`, `call_audio/`, `logs/`, `*.xlsx`, `*.csv`, `*.wav`, `*.mp3`, `daily_cost_log.json`, and `.env` are gitignored.

---

## Prerequisites

- **Python 3.10+** (note: Python 3.13+ requires `audioop-lts` for `pydub`)
- **ffmpeg** available on `PATH` (for audio transcoding via `pydub`)
- **Plivo** account & outbound phone number (for `--plivo` mode)
- **Sarvam AI** API key
- **cloudflared** (default tunnel) or **ngrok**, unless passing `--public-url`

### Install Python Dependencies

```bash
pip install numpy openpyxl pydub sounddevice edge-tts openai requests fastapi uvicorn websockets
```

*(Add `audioop-lts` if running on Python 3.13+.)*

---

## Environment Variables

| Variable | Required | Description |
| :--- | :--- | :--- |
| `SARVAM_API_KEY` | Yes | API key for Sarvam STT, LLM, and TTS |
| `PLIVO_AUTH_ID` | For Plivo | Plivo Auth ID |
| `PLIVO_AUTH_TOKEN` | For Plivo | Plivo Auth Token |
| `PLIVO_FROM_NUMBER` | For Plivo | Caller ID / Plivo phone number |
| `PLIVO_API_BASE` | Optional | Override Plivo API base URL |
| `CARE_NUMBER` | Optional | Customer-care number read out on escalation lines |
| `GMAIL_APP_PASSWORD` | Optional | 16-char Gmail App Password for report emails (`SMTP_PASSWORD` also checked) |
| `CLOUDFLARED_PATH` | Optional | Path to `cloudflared` binary if not on `PATH` |
| `NGROK_AUTHTOKEN` | Optional | Auth token when using `--tunnel ngrok` |
| `ADB_PATH` | Optional | Path to `adb` (only for legacy non-Plivo phone-bridge mode) |

---

## Quick Start

### 1. Run a Batch from Excel (Plivo)

**Kannada:**
```bash
python AutoCaller/auto_caller_dynamic_plivo_kannada_UAT.py \
  --plivo --excel --excel-file path/to/leads.xlsx \
  --concurrency 50 --no-email
```

**Hindi:**
```bash
python AutoCaller/auto_caller_dynamic_plivo_UAT.py \
  --plivo --excel --excel-file path/to/leads.xlsx \
  --concurrency 50 --no-email
```

Once running, open the live dashboard at:
```text
http://127.0.0.1:8000/dashboard
```

### 2. Run a Single Test Call (Plivo)

```bash
python AutoCaller/auto_caller_dynamic_plivo_UAT.py \
  --plivo --to "+91XXXXXXXXXX" --name "Customer" --no-email
```

### 3. Run the Delayed "No Answer" Retry Dialer

Preview eligible rows without placing calls:
```bash
python AutoCaller/retry_no_answer_plivo.py \
  --lang kannada --excel-file path/to/leads.xlsx --dry-run
```

Continuously retry today's `No Answer` rows older than 3 hours (runs on port `8001` by default to avoid conflicting with `8000`):
```bash
python AutoCaller/retry_no_answer_plivo.py \
  --lang kannada --excel-file path/to/leads.xlsx \
  --today-only --delay-hours 3.0 --max-retries 1 --no-email
```

One-shot pass for Hindi:
```bash
python AutoCaller/retry_no_answer_plivo.py \
  --lang hindi --excel-file path/to/leads.xlsx --once --no-email
```

> **Note:** Avoid pointing the retry dialer and a main `--excel` batch at the exact same `.xlsx` file simultaneously to prevent write races.

---

## Common CLI Flags

### Main Callers (`auto_caller_dynamic_plivo_*.py`)

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--plivo` | `false` | Use Plivo cloud Voice API + WebSocket streaming |
| `--excel` | `false` | Dial rows from an Excel workbook and write back statuses/outcomes |
| `--excel-file` | auto-detect | Path to the `.xlsx` workbook |
| `--start-row` | `None` | Starting Excel row number |
| `--concurrency` | `50` | Maximum simultaneous Plivo calls |
| `--port` | `8000` | Local FastAPI server port |
| `--tunnel` | `cloudflare` | Tunnel provider (`cloudflare` or `ngrok`) |
| `--public-url` | `None` | Public HTTPS URL if already exposed externally |
| `--pace` | `0.9` | Sarvam TTS speaking pace override (`0.5`–`2.0`) |
| `--stop-at` | `17:00` | Graceful daily auto-stop cutoff (`HH:MM`, e.g. `17:00`, or `none`) |
| `--email-from` / `--email-to` | `""` | Sender/recipient for daily SMTP report emails |
| `--no-email` | `false` | Disable report emails |
| `--save-audio` | `false` | Save per-turn WAV recordings under `call_audio/` |
| `--retry-channels` | `0` | Dedicated channels reserved for inline retries |
| `--retry-delay-hours` | `3.0` | Cooldown before retrying `No Answer` rows |
| `--max-retries` | `0` | Max inline retries per row |
| `--debug` | `false` | Enable verbose diagnostic logging (including `[TTS-DEBUG]`) |

### Retry Dialer (`retry_no_answer_plivo.py`)

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--lang` | `kannada` | Caller module to reuse (`kannada` or `hindi`) |
| `--delay-hours` | `3.0` | Minimum wait since last attempt before re-dialing |
| `--max-retries` | `1` | Maximum retry attempts per row |
| `--today-only` | `false` | Only consider rows attempted today |
| `--since` | `None` | Only consider rows attempted on/after a given timestamp |
| `--order` | `oldest` | Retry queue ordering (`oldest`, `newest`, or `row`) |
| `--once` | `false` | Run one pass and exit instead of polling |
| `--poll-seconds` | `60` | Poll interval when watching continuously |
| `--dry-run` | `false` | Print eligible vs. waiting counts without dialing |
| `--port` | `8001` | Local FastAPI port |

---

## API & Dashboard Endpoints

When running in `--plivo` mode, the embedded FastAPI server exposes:

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | Health check |
| `GET` | `/dashboard` | Live web command center UI |
| `GET` | `/api/dashboard` | JSON stats polled by the dashboard |
| `POST` | `/answer` / `/answer/{token}` | Plivo answer webhook returning stream XML |
| `POST` | `/stream-status` / `/stream-status/{token}` | Plivo stream status callbacks |
| `WS` | `/stream` / `/stream/{token}` | Bidirectional call audio WebSocket |

---

## TTS Caching Details

- **Location:** `AutoCaller/tts_cache/` (shared across both language scripts).
- **Cache key:** `SHA1("{SARVAM_TTS_VOICE}|{SARVAM_TTS_MODEL}|{SARVAM_TTS_PACE}|{text}")` stored as `{hash}.wav`.
- **Changing voice, model, or pace** automatically writes to new cache keys without colliding with old audio files.
- **Usage accounting:** Logs `TTS_CACHE_HIT`, `TTS_GENERATED`, and `TTS_FAILED` events alongside estimated daily cost tracking in `daily_cost_log.json`.
- **No STT audio caching:** Audio is always transcribed live; only usage/cost metrics are logged.

---

## Excel Workbook Columns

The report summarizer reads standard columns (case-insensitive header match, with positional fallbacks):

- `Mobile Number` (fallback column index `1`)
- `Call Status` (fallback column index `2` — e.g. `Pending`, `Calling`, `Completed`, `No Answer`)
- `Outcome` (fallback column index `6`)
