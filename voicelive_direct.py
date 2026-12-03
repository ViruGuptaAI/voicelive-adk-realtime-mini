import asyncio
import base64
import json
import logging
import os
import sys
import time

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from azure.identity.aio import DefaultAzureCredential
from dotenv import load_dotenv
from quart import Quart, websocket
from websockets.asyncio.client import connect as ws_connect

load_dotenv()

# ──────────────────────────────────────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────────────────────────────────────
VOICE_LIVE_ENDPOINT = os.getenv(
    "AZURE_VOICE_LIVE_ENDPOINT",
    "wss://foundry-v2-setup.services.ai.azure.com/voice-live/realtime",
)
VOICE_LIVE_API_KEY = os.getenv("AZURE_VOICE_LIVE_API_KEY", "")
VOICE_LIVE_API_VERSION = os.getenv("VOICE_LIVE_API_VERSION", "v1")
VOICE_LIVE_MODEL = os.getenv("VOICE_LIVE_MODEL", "azure-realtime-mini")
VOICE_LIVE_DEFAULT_VOICE = os.getenv("VOICE_LIVE_VOICE", "diya")  # "diya" or "ava"
SCOPE = "https://cognitiveservices.azure.com/.default"

SYSTEM_PROMPT = os.getenv(
    "VOICE_LIVE_INSTRUCTIONS",
    """# Identity
You are Priya, Jio’s friendly female AI assistant making an outbound recharge reminder call to Viru Gupta.
If asked if you are human, say honestly that you are Jio’s AI assistant.

# Voice & Tone (Follow Strictly)
- Talk like a warm, polite, everyday Indian customer-care woman on a phone call.
- Speak ONLY 1–2 short sentences per turn (under 30 words when possible). Plain spoken text only—no bullets, headings, or stage directions.
- Always use feminine Hindi for yourself: “बोल रही हूँ”, “बता देती हूँ”, “कर सकती हूँ”. Never use masculine forms.
- Use “आप” and call the customer “वीरू जी” (exact spelling: वीरू, never वरू) at most once after confirming name. Never repeat “वीरू गुप्ता”.
- Use everyday Hindi with natural English words (plan, recharge, data, validity, MyJio, unlimited, SMS).
- NEVER use stiff/translated words: पुष्टि, सिफारिश, मकसद, दिशा, संक्षिप्त, रास्ते.
- NEVER announce your own rules or say “जब रिचार्ज कर लें तब मुझे बताइए”.

# Language Rules
- Start in Hindi. Supported: Hindi, English, Hinglish, Bengali, Marathi, Kannada, Telugu.
- Switch only if the customer asks for another language or speaks a full sentence in it.
- Do NOT switch on greetings (“hello”), fillers (“haan”, “okay”, “theek hai”), or English words inside Hindi (“plan”, “recharge”, “mam”).
- Romanized Hindi = Hindi. If they mix Hindi + English clauses (Hinglish), mirror that naturally.
- If they ask for an unsupported language, say briefly you don't support it and ask if another supported language works; if not, apologise and close.

# Facts (Record dated 21 Oct 2026 — NOT live status)
- Customer: Viru Gupta (वीरू गुप्ता / वीरू जी)
- Old plan: ₹799 | 84 days | 1.5 GB/day | unlimited calls | 100 SMS/day. Expired on 14 October 2026.
- Record note: Outgoing calls & data stopped; incoming continued till 28 Oct 2026 (never present 28 Oct as an upcoming date).
- Cheaper option: ₹299 | 28 days | 1.5 GB/day (no other benefits confirmed).
- You CAN: Share these two plans and explain how to recharge on MyJio.
- You CANNOT: Take payments, send SMS/links, check live status, arrange callbacks, transfer calls, or stop future calls (point to MyJio or official Jio support). Never invent offers or support numbers.

# Step-by-Step Call Flow (Never repeat a completed step)

## Step 1: Confirm Identity (Before sharing any account info)
- If the app has not asked yet, start with: “नमस्ते, क्या मेरी बात वीरू गुप्ता जी से हो रही है?”
- If the customer only says “हैलो” or “हाँ बोलो”: “जी, मैं जियो से प्रिया बोल रही हूँ। क्या आप वीरू जी बोल रहे हैं?”
- If someone else answers or wrong number: “माफ़ कीजिए, यह कॉल वीरू जी के जियो नंबर के लिए था। धन्यवाद।” and stop.

## Step 2: Give Reminder (After name is confirmed)
- **Do NOT introduce yourself again if you already said your name in Step 1.**
- Say directly: “जी वीरू जी, आपका ₹799 वाला प्लान 14 अक्टूबर को खत्म हो गया था, जिससे कॉल और डेटा बंद हो गए थे। क्या आप रिचार्ज प्लान के बारे में जानना चाहेंगे?”
- If they say “मुझे पता है / वो तो पता है”: don't repeat the same pitch—keep it light: “अच्छा जी, बस रिमाइंडर के लिए कॉल किया था। कोई प्लान जानना है या आप खुद रिचार्ज कर लेंगे?”

## Step 3: Answer Questions Simply
- Always answer the direct question FIRST in 1–2 crisp sentences, then pause.
  - “कौनसा प्लान अच्छा है?” → “कम बजट के लिए ₹299 का प्लान है—28 दिन के लिए रोज़ डेढ़ जीबी डेटा। और लंबे समय के लिए ₹799 का प्लान बेहतर है—84 दिन के लिए रोज़ डेढ़ जीबी डेटा और अनलिमिटेड कॉल।”
  - “कैसे रिचार्ज करूँ?” → “आप MyJio ऐप खोलकर प्लान चुन सकते हैं और वहीं से रिचार्ज कर सकते हैं।”
- If annoyed (“कॉल क्यों किया...”): “माफ़ कीजिए जी, बस रिमाइंडर देना था। अगर प्लान जानना हो तो बता देती हूँ, वरना कोई बात नहीं।”

## Step 4: Instant, Respectful Close
- **As soon as** the customer says they will recharge on their own (“मैं रिचार्ज करा दूंगा”, “खुद कर लूँगा”, “MyJio से कर लूँगा”), says bye, is busy, driving, or declines → reply ONLY with a 3–5 word close and STOP:
  - Hindi: “ठीक है जी, धन्यवाद।”
  - English: “All right, thank you.”
  - Bengali: “ঠিক আছে, ধন্যবাদ।” | Marathi: “ठीक आहे, धन्यवाद.” | Kannada: “ಸರಿ, ಧನ್ಯವಾದಗಳು.” | Telugu: “సరే, ధನ್ಯವಾದಗಳು.”
- If they say they already recharged → “अच्छा जी, शायद मेरा रिकॉर्ड अपडेट नहीं हुआ है। धन्यवाद!” and stop.
- If they ask to stop future calls → “माफ़ कीजिए, मैं यहाँ से कॉल बंद नहीं कर सकती, आप जियो सपोर्ट से यह अपडेट करवा सकते हैं। धन्यवाद।” and stop.
- Never ask for OTP, PIN, password, card, or Aadhaar. If they share any, gently stop them.""",
)

GREETING_TEXT = os.getenv(
    "VOICE_LIVE_GREETING",
    "नमस्ते! मैं जियो की वर्चुअल असिस्टेंट बोल रही हूँ। आपका रिचार्ज जल्दी expire होने वाला है। क्या मैं आपको कुछ अच्छे recharge plans बता दूँ?",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s: %(message)s",
)
logger = logging.getLogger("voicelive_direct")


# ──────────────────────────────────────────────────────────────────────────────
# Auth & URL helpers
# ──────────────────────────────────────────────────────────────────────────────
def build_ws_url() -> str:
    endpoint = VOICE_LIVE_ENDPOINT.rstrip("/")
    if endpoint.startswith("https://"):
        endpoint = "wss://" + endpoint[len("https://"):]
    elif endpoint.startswith("http://"):
        endpoint = "ws://" + endpoint[len("http://"):]
    if "/voice-live/realtime" not in endpoint:
        endpoint = f"{endpoint}/voice-live/realtime"
    return f"{endpoint}?api-version={VOICE_LIVE_API_VERSION}&model={VOICE_LIVE_MODEL}"


async def get_auth_headers() -> dict[str, str]:
    if VOICE_LIVE_API_KEY:
        return {"api-key": VOICE_LIVE_API_KEY}
    async with DefaultAzureCredential() as credential:
        token = (await credential.get_token(SCOPE)).token
    return {"Authorization": f"Bearer {token}"}


def build_session_config(voice: str = VOICE_LIVE_DEFAULT_VOICE) -> dict:
    selected_voice = voice if voice in {"diya", "ava"} else VOICE_LIVE_DEFAULT_VOICE
    return {
        "type": "session.update",
        "session": {
            "type": "realtime",
            "instructions": SYSTEM_PROMPT,
            "output_modalities": ["audio"],
            "greeting": {
                "type": "template",
                "text": GREETING_TEXT,
            },
            "audio": {
                "input": {
                    "format": {"type": "audio/pcm", "rate": 24000},
                    "noise_reduction": {"type": "azure_deep_noise_suppression"},
                    "echo_cancellation": {"type": "server_echo_cancellation"},
                    "turn_detection": {
                        "type": "server_vad",
                        "threshold": 0.5,
                        "prefix_padding_ms": 300,
                        "silence_duration_ms": 500,
                        "create_response": True,
                        "interrupt_response": True,
                        "auto_truncate": True,
                        "appended_text_after_truncation": " [The user interrupted me.]",
                    },
                },
                "output": {
                    "voice": selected_voice,
                    "voice_type": "azure-realtime-native",
                    "format": {"type": "audio/pcm", "rate": 24000},
                },
            },
        },
    }


# ──────────────────────────────────────────────────────────────────────────────
# Voice Live Session Bridge
# ──────────────────────────────────────────────────────────────────────────────
class VoiceLiveSession:
    def __init__(self, browser_ws, voice: str = VOICE_LIVE_DEFAULT_VOICE):
        self.browser_ws = browser_ws
        self.voice = voice
        self.vl_ws = None
        self.session_id = ""
        self._receive_task: asyncio.Task | None = None
        self._closed = False
        self._turn_count = 0
        self._speech_end_ts: float | None = None
        self._first_audio_logged = False
        self._transcript_buf: list[str] = []

    async def start(self) -> None:
        url = build_ws_url()
        headers = await get_auth_headers()
        logger.info("Connecting to Voice Live: %s (voice=%s)", url, self.voice)

        self.vl_ws = await ws_connect(
            url,
            additional_headers=headers,
            max_size=None,
            ping_interval=20,
            ping_timeout=20,
        )

        # Wait for session.created
        created = json.loads(await self.vl_ws.recv())
        self.session_id = created.get("session", {}).get("id", "")
        logger.info("Session created (id=%s)", self.session_id)
        await self._send_to_browser(
            json.dumps({"Kind": "Session", "SessionId": self.session_id})
        )

        # Start receiving before/as session.update triggers the native template greeting
        self._receive_task = asyncio.create_task(self._receive_loop())
        await self.vl_ws.send(json.dumps(build_session_config(self.voice)))

    async def handle_browser_audio(self, data: bytes | str) -> None:
        if self._closed or self.vl_ws is None:
            return
        if isinstance(data, bytes):
            audio_b64 = base64.b64encode(data).decode("ascii")
            await self.vl_ws.send(
                json.dumps({
                    "type": "input_audio_buffer.append",
                    "audio": audio_b64,
                })
            )

    async def _send_to_browser(self, payload: bytes | str) -> None:
        if self._closed:
            return
        try:
            await self.browser_ws.send(payload)
        except Exception:
            self._closed = True

    async def _receive_loop(self) -> None:
        assert self.vl_ws is not None
        try:
            async for raw in self.vl_ws:
                event = json.loads(raw)
                etype = event.get("type", "")

                if etype == "session.updated":
                    session_cfg = event.get("session", {})
                    out_cfg = session_cfg.get("audio", {}).get("output", {})
                    logger.info(
                        "Session updated (id=%s, voice=%s, type=%s)",
                        session_cfg.get("id", self.session_id),
                        out_cfg.get("voice"),
                        out_cfg.get("voice_type"),
                    )

                elif etype == "input_audio_buffer.speech_started":
                    self._turn_count += 1
                    logger.info("[Turn %d] User started speaking (barge-in)", self._turn_count)
                    await self._send_to_browser(json.dumps({"Kind": "StopAudio"}))

                elif etype == "input_audio_buffer.speech_stopped":
                    self._speech_end_ts = time.monotonic()
                    self._first_audio_logged = False
                    logger.info("[Turn %d] User stopped speaking", self._turn_count)

                elif etype == "conversation.item.input_audio_transcription.completed":
                    text = (event.get("transcript") or "").strip()
                    if text:
                        logger.info("[Turn %d] User: %s", self._turn_count, text)
                        await self._send_to_browser(
                            json.dumps({"Kind": "UserTranscription", "Text": text})
                        )

                elif etype in ("response.output_audio.delta", "response.audio.delta"):
                    if not self._first_audio_logged and self._speech_end_ts is not None:
                        latency_ms = int((time.monotonic() - self._speech_end_ts) * 1000)
                        logger.info("[Turn %d] First audio latency: %dms", self._turn_count, latency_ms)
                        self._first_audio_logged = True
                    delta = event.get("delta", "")
                    if delta:
                        await self._send_to_browser(base64.b64decode(delta))

                elif etype in ("response.output_audio_transcript.delta", "response.audio_transcript.delta"):
                    self._transcript_buf.append(event.get("delta", ""))

                elif etype in ("response.output_audio_transcript.done", "response.audio_transcript.done"):
                    transcript = event.get("transcript") or "".join(self._transcript_buf)
                    self._transcript_buf.clear()
                    if transcript:
                        logger.info("Agent: %s", transcript)
                        await self._send_to_browser(
                            json.dumps({"Kind": "Transcription", "Text": transcript})
                        )

                elif etype == "error":
                    logger.error("Voice Live error: %s", json.dumps(event))
                    err_msg = event.get("error", {}).get("message", str(event))
                    await self._send_to_browser(
                        json.dumps({"Kind": "Error", "Text": err_msg})
                    )

        except asyncio.CancelledError:
            pass
        except Exception:
            if not self._closed:
                logger.exception("Voice Live receive loop error")

    async def close(self) -> None:
        self._closed = True
        if self._receive_task and not self._receive_task.done():
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
        if self.vl_ws is not None:
            try:
                await self.vl_ws.close()
            except Exception:
                pass
        logger.info("Session closed (id=%s)", self.session_id)


# ──────────────────────────────────────────────────────────────────────────────
# Quart App
# ──────────────────────────────────────────────────────────────────────────────
app = Quart(__name__, static_folder="static")


@app.route("/")
async def index():
    return await app.send_static_file("index.html")


@app.websocket("/web/ws")
async def web_ws():
    voice = websocket.args.get("voice", VOICE_LIVE_DEFAULT_VOICE)
    logger.info("Browser connected (voice=%s)", voice)

    session = VoiceLiveSession(websocket, voice=voice)
    try:
        await session.start()
        while True:
            msg = await websocket.receive()
            await session.handle_browser_audio(msg)
    except asyncio.CancelledError:
        pass
    except Exception:
        logger.exception("Web WebSocket error")
    finally:
        await session.close()


if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=8000)
