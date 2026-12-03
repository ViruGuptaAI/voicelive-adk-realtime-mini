"""Google ADK client -> Azure VoiceLive SDK (South India) -> azure-realtime-mini."""

import asyncio
import json
import logging
import os
import sys
from uuid import uuid4

from dotenv import load_dotenv
from google.adk.agents import Agent, LiveRequestQueue, RunConfig
from google.adk.agents.run_config import StreamingMode
from google.adk.runners import Runner
from google.adk.sessions import InMemorySessionService
from google.genai import types
from quart import Quart, websocket

from voicelive_adk import AzureVoiceLive, PCM_MIME_24K

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

load_dotenv()

# ──────────────────────────────────────────────────────────────────────────────
# Configuration (South India Foundry resource -> Voice Live -> azure-realtime-mini)
# ──────────────────────────────────────────────────────────────────────────────
VOICE_LIVE_ENDPOINT = os.getenv(
    "AZURE_VOICELIVE_ENDPOINT",
    "https://foundry-v2-setup.services.ai.azure.com",
)
VOICE_LIVE_API_KEY = os.getenv("AZURE_VOICELIVE_API_KEY", "")
VOICE_LIVE_MODEL = os.getenv("AZURE_VOICELIVE_MODEL", "azure-realtime-mini")
VOICE_LIVE_DEFAULT_VOICE = os.getenv("AZURE_VOICELIVE_VOICE", "diya")  # "diya" or "ava"
VOICE_LIVE_TRANSCRIPTION_MODEL = os.getenv(
    "AZURE_VOICELIVE_TRANSCRIPTION_MODEL", "mai-transcribe-2"
)
APP_NAME = "voicelive_adk_app"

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
# Google ADK Live Session Bridge
# ──────────────────────────────────────────────────────────────────────────────
class VoiceLiveAdkSession:
    """Bridges browser PCM16 WebSocket <-> Google ADK Runner.run_live() <-> Azure VoiceLive SDK."""

    def __init__(self, browser_ws, voice: str = VOICE_LIVE_DEFAULT_VOICE):
        self.browser_ws = browser_ws
        self.voice = voice if voice in {"diya", "ava"} else VOICE_LIVE_DEFAULT_VOICE
        self.user_id = f"user_{uuid4().hex[:8]}"
        self.adk_session_id = f"adk_{uuid4().hex[:8]}"
        self.azure_session_id = ""
        self.live_queue = LiveRequestQueue()
        self._event_task: asyncio.Task | None = None
        self._closed = False
        self._session_announced = False

    async def start(self) -> None:
        session_service = InMemorySessionService()
        await session_service.create_session(
            app_name=APP_NAME,
            user_id=self.user_id,
            session_id=self.adk_session_id,
        )

        llm = AzureVoiceLive(
            model=VOICE_LIVE_MODEL,
            endpoint=VOICE_LIVE_ENDPOINT,
            voice=self.voice,
            transcription_model=VOICE_LIVE_TRANSCRIPTION_MODEL,
            greeting_text=GREETING_TEXT,
            api_key=VOICE_LIVE_API_KEY,
            adk_session_id=self.adk_session_id,
            adk_user_id=self.user_id,
        )
        agent = Agent(
            name="priya_jio_voice_agent",
            model=llm,
            instruction=SYSTEM_PROMPT,
        )
        runner = Runner(
            app_name=APP_NAME,
            agent=agent,
            session_service=session_service,
        )
        run_config = RunConfig(
            streaming_mode=StreamingMode.BIDI,
            response_modalities=["AUDIO"],
        )

        logger.info(
            "Starting Google ADK live session (adk_session=%s, model=%s, voice=%s, endpoint=%s)",
            self.adk_session_id,
            VOICE_LIVE_MODEL,
            self.voice,
            VOICE_LIVE_ENDPOINT,
        )
        self._event_task = asyncio.create_task(self._consume_adk_events(runner, run_config))

    async def handle_browser_message(self, data: bytes | str) -> None:
        if self._closed:
            return
        if isinstance(data, bytes):
            self.live_queue.send_realtime(
                types.Blob(data=data, mime_type=PCM_MIME_24K)
            )
        elif isinstance(data, str) and data.strip():
            self.live_queue.send_content(
                types.Content(role="user", parts=[types.Part(text=data.strip())])
            )

    async def _send_to_browser(self, payload: bytes | str) -> None:
        if self._closed:
            return
        try:
            await self.browser_ws.send(payload)
        except Exception:
            self._closed = True

    async def _consume_adk_events(self, runner: Runner, run_config: RunConfig) -> None:
        try:
            async for event in runner.run_live(
                user_id=self.user_id,
                session_id=self.adk_session_id,
                live_request_queue=self.live_queue,
                run_config=run_config,
            ):
                if self._closed:
                    break

                meta = event.custom_metadata or {}
                azure_sid = meta.get("azure_session_id", "")
                if azure_sid and not self._session_announced:
                    self.azure_session_id = azure_sid
                    self._session_announced = True
                    logger.info(
                        "Voice Live ready via ADK (azure_session=%s, adk_session=%s)",
                        azure_sid,
                        self.adk_session_id,
                    )
                    await self._send_to_browser(
                        json.dumps({
                            "Kind": "Session",
                            "SessionId": f"{azure_sid} (ADK: {self.adk_session_id})",
                        })
                    )

                if event.interrupted:
                    logger.info("Barge-in detected — clearing browser playback")
                    await self._send_to_browser(json.dumps({"Kind": "StopAudio"}))

                if event.input_transcription and event.input_transcription.text:
                    user_text = event.input_transcription.text.strip()
                    if user_text:
                        logger.info("User: %s", user_text)
                        await self._send_to_browser(
                            json.dumps({"Kind": "UserTranscription", "Text": user_text})
                        )

                if event.output_transcription and event.output_transcription.text:
                    agent_text = event.output_transcription.text.strip()
                    if agent_text:
                        logger.info("Agent: %s", agent_text)
                        await self._send_to_browser(
                            json.dumps({"Kind": "Transcription", "Text": agent_text})
                        )

                if event.content and event.content.parts:
                    for part in event.content.parts:
                        if part.inline_data and part.inline_data.data:
                            await self._send_to_browser(part.inline_data.data)

        except asyncio.CancelledError:
            pass
        except Exception as err:
            if not self._closed:
                logger.exception("ADK Voice Live session error")
                await self._send_to_browser(
                    json.dumps({"Kind": "Error", "Text": str(err)})
                )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.live_queue.close()
        if self._event_task and not self._event_task.done():
            self._event_task.cancel()
            try:
                await self._event_task
            except asyncio.CancelledError:
                pass
        logger.info(
            "ADK session closed (adk_session=%s, azure_session=%s)",
            self.adk_session_id,
            self.azure_session_id,
        )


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

    session = VoiceLiveAdkSession(websocket, voice=voice)
    try:
        await session.start()
        while True:
            msg = await websocket.receive()
            await session.handle_browser_message(msg)
    except asyncio.CancelledError:
        pass
    except Exception:
        logger.exception("Web WebSocket error")
    finally:
        await session.close()


if __name__ == "__main__":
    app.run(debug=False, host="127.0.0.1", port=8000)
