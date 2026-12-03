# Google ADK + Azure Voice Live (`azure-realtime-mini`)

A live, browser-based conversational voice agent built with **Google ADK** (`Runner.run_live()` + `LiveRequestQueue`) connected to **Azure Voice Live** in **South India** via the official **`azure-ai-voicelive`** Python SDK and **`azure-realtime-mini`** (with `azure-realtime-native` voices `diya` and `ava`).

Modeled after [microsoft/voice-agent (`samples/adk_voice_agent`)](https://github.com/microsoft/voice-agent/tree/main/samples/adk_voice_agent).

---

## Architecture

```text
Browser UI (24 kHz PCM16 mic + AudioWorklet playback)
  │  WebSocket (/web/ws)
  ▼
Quart Server (voicelive_direct.py)
  │  LiveRequestQueue (audio Blob / text Content)
  ▼
Google ADK (Agent + Runner.run_live + InMemorySessionService)
  │  BaseLlm / BaseLlmConnection
  ▼
AzureVoiceLive Adapter (voicelive_adk.py)
  │  azure-ai-voicelive SDK (connect + RequestSession)
  ▼
Azure Voice Live (South India Foundry Resource)
  └── model: azure-realtime-mini | voice: diya / ava (azure-realtime-native)
```

## Key Features

- **Google ADK compatible**: Implements `BaseLlm` (`AzureVoiceLive`) and `BaseLlmConnection` (`VoiceLiveConnection`) for `Runner.run_live()`.
- **Official Azure VoiceLive SDK**: Uses `azure.ai.voicelive.aio.connect`, `models.RequestSession`, and `models.AzureRealtimeNativeVoice`.
- **Real-time voice conversation**:
  - 24 kHz mono PCM16 bidirectional audio (also supports 16 kHz ADK audio via `soxr` resampling).
  - Server VAD (`ServerVad`) with automatic barge-in (`interrupt_response=True`, `auto_truncate=True`) and instant browser playback clearing.
  - Built-in `azure_deep_noise_suppression`, `server_echo_cancellation`, and `mai-transcribe-2` user input transcription.
- **Pre-generated opening greeting**: Speaks the configured greeting verbatim as soon as the session is ready, while preserving the full system prompt for all subsequent turns.
- **Entra ID (keyless) or API key auth**: Uses `DefaultAzureCredential` by default (works with `az login`), with optional `AZURE_VOICELIVE_API_KEY` fallback.

---

## Project Structure

| File | Description |
|---|---|
| `voicelive_adk.py` | Reusable Google ADK `BaseLlm` + `BaseLlmConnection` adapter backed by `azure-ai-voicelive`. |
| `voicelive_direct.py` | Quart web server + Google ADK `Agent`/`Runner` live session bridge, system prompt, and greeting config. |
| `static/index.html` | Browser UI with voice selector (`diya` / `ava`), mic streaming, session ID badge, and live transcript. |
| `static/audio-processor.js` | `AudioWorkletProcessor` ring buffer for smooth 24 kHz PCM16 playback and instant barge-in stop. |
| `requirements.txt` | Python dependencies. |
| `.env.example` | Environment variable template. |

---

## Prerequisites

1. **Python 3.12+**
2. **Azure AI Foundry / Cognitive Services resource** in **South India** (where `azure-realtime-mini` is available).
3. **RBAC role** on the resource (for keyless Entra ID auth):
   - Assign **Cognitive Services User** (and/or **Azure AI User**) to your account.
4. **Azure CLI** (`az`) logged into the tenant that owns the Foundry resource (or an API key in `.env`).

---

## Quickstart (Repro Steps)

### 1. Clone the repository

```bash
git clone https://github.com/ViruGuptaAI/voicelive-adk-realtime-mini.git
cd voicelive-adk-realtime-mini
```

### 2. Create a virtual environment and install dependencies

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt
```

### 3. Configure environment variables

Copy `.env.example` to `.env` and set your South India Foundry resource endpoint:

```bash
cp .env.example .env
```

Edit `.env`:

```env
AZURE_VOICELIVE_ENDPOINT=https://<your-southindia-resource>.services.ai.azure.com
AZURE_VOICELIVE_MODEL=azure-realtime-mini
AZURE_VOICELIVE_VOICE=diya
# Optional: leave blank to use Entra ID (az login)
AZURE_VOICELIVE_API_KEY=
```

### 4. Authenticate with Azure (if using Entra ID)

Make sure Azure CLI is signed into the **same tenant** as your Foundry resource:

```bash
az login --tenant <your-tenant-id> --scope https://cognitiveservices.azure.com/.default
```

### 5. Run the server

```bash
python voicelive_direct.py
```

### 6. Start talking

Open **`http://127.0.0.1:8000`** in Chrome or Edge:
1. Pick a voice (**Diya** or **Ava**).
2. Click **Start Talking** and allow microphone access.
3. Wait for the greeting and speak naturally — you can interrupt (barge in) at any time.

---

## Customization

- **System prompt & greeting**: Edit `SYSTEM_PROMPT` and `GREETING_TEXT` in `voicelive_direct.py`, or set `VOICE_LIVE_INSTRUCTIONS` / `VOICE_LIVE_GREETING` in `.env`.
- **Voices**: `azure-realtime-mini` supports native voices `diya` and `ava` (`AzureRealtimeNativeVoice`). Passing a full Azure Speech voice name (e.g. `en-IN-Diya:DragonHDLatestNeural`) automatically switches to `AzureStandardVoice`.
- **ADK Function Tools**: Pass Python functions to `Agent(..., tools=[my_tool])` in `voicelive_direct.py`; `AzureVoiceLive` automatically registers their JSON schemas with Voice Live and handles tool call/result round-trips.

---

## Troubleshooting

- **`Tenant provided in token does not match resource token` (HTTP 400)**:
  Your `az login` session is in a different Entra tenant than your Foundry resource. Run:
  ```bash
  az login --tenant <resource-tenant-id> --scope https://cognitiveservices.azure.com/.default
  ```
- **No microphone prompt / audio blocked**:
  Use `http://127.0.0.1:8000` or `http://localhost:8000` (browsers require a secure context for `getUserMedia`).
- **Windows `python` not recognized**:
  Use `py voicelive_direct.py` or add your Python installation and `Scripts` directory to User `PATH`.
