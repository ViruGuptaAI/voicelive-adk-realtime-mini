"""Google ADK live-model integration using the official Azure VoiceLive SDK."""

from __future__ import annotations

import asyncio
import base64
from contextlib import AsyncExitStack, asynccontextmanager
import json
from typing import AsyncGenerator
from urllib.parse import urlsplit

import numpy as np
import soxr
from azure.ai.voicelive import models
from azure.ai.voicelive.aio import connect
from azure.core.credentials import AzureKeyCredential
from azure.identity.aio import DefaultAzureCredential
from google.adk.models.base_llm import BaseLlm
from google.adk.models.base_llm_connection import BaseLlmConnection
from google.adk.models.llm_request import LlmRequest
from google.adk.models.llm_response import LlmResponse
from google.genai import types

INPUT_RATE_16K = 16000
PCM_RATE = 24000
INPUT_MIME_16K = "audio/pcm;rate=16000"
PCM_MIME_24K = "audio/pcm;rate=24000"
NATIVE_VOICES = {"diya", "ava"}


class AzureVoiceError(RuntimeError):
    """An Azure VoiceLive service, protocol, or unsupported-feature failure."""


class PcmResampler:
    """Stateful mono signed little-endian PCM16 resampler."""

    def __init__(self, source_rate: int, target_rate: int):
        self.source_rate = source_rate
        self.target_rate = target_rate
        self.stream = (
            soxr.ResampleStream(source_rate, target_rate, 1, dtype="float32", quality="HQ")
            if source_rate != target_rate
            else None
        )

    def convert(self, audio: bytes, *, last: bool = False) -> bytes:
        if len(audio) % 2:
            raise ValueError("PCM16 audio must contain whole two-byte samples")
        if self.stream is None:
            return audio
        samples = np.frombuffer(audio, dtype="<i2").astype(np.float32)
        converted = self.stream.resample_chunk(samples, last=last)
        return np.clip(np.rint(converted), -32768, 32767).astype("<i2").tobytes()


class AzureVoiceLive(BaseLlm):
    """Google ADK BaseLlm backed by the standalone Azure VoiceLive SDK."""

    model: str = "azure-realtime-mini"
    endpoint: str
    voice: str = "diya"
    transcription_model: str = "mai-transcribe-2"
    instructions: str = ""
    greeting_text: str = ""
    api_key: str = ""
    adk_session_id: str = ""
    adk_user_id: str = ""
    ready_timeout: float = 60.0

    async def generate_content_async(
        self, llm_request: LlmRequest, stream: bool = False
    ) -> AsyncGenerator[LlmResponse, None]:
        raise NotImplementedError("AzureVoiceLive supports Runner.run_live() only")
        yield LlmResponse()

    def _build_voice(self) -> models.AzureVoice:
        if self.voice.lower() in NATIVE_VOICES:
            return models.AzureRealtimeNativeVoice(name=self.voice.lower())
        return models.AzureStandardVoice(name=self.voice)

    def session_config(self, llm_request: LlmRequest) -> models.RequestSession:
        live_config = llm_request.live_connect_config
        if live_config and live_config.session_resumption is not None:
            raise ValueError("Voice Live session resumption is not supported by this adapter")
        if live_config and live_config.speech_config is not None:
            raise ValueError("Configure AZURE_VOICELIVE_VOICE, not RunConfig.speech_config")

        instruction = llm_request.config.system_instruction if llm_request.config else None
        if isinstance(instruction, types.Content):
            if any(part.text is None for part in instruction.parts or []):
                raise ValueError("Voice Live supports text-only system instructions")
            instruction = "\n".join(part.text for part in instruction.parts or [])
        if instruction is not None and not isinstance(instruction, str):
            raise ValueError("Voice Live supports string or text Content system instructions")

        tools = []
        names: set[str] = set()
        for tool in (llm_request.config.tools if llm_request.config else None) or []:
            if not isinstance(tool, types.Tool) or not tool.function_declarations:
                raise ValueError("Only ADK function tools are supported")
            for declaration in tool.function_declarations:
                name = declaration.name
                if not name or name not in llm_request.tools_dict or name in names:
                    raise ValueError("Every function declaration needs one matching ADK executor")
                if declaration.parameters is not None:
                    raise ValueError(
                        "Voice Live requires parameters_json_schema function declarations"
                    )
                tools.append(
                    models.FunctionTool(
                        name=name,
                        description=declaration.description,
                        parameters=declaration.parameters_json_schema
                        if declaration.parameters_json_schema is not None
                        else {"type": "object", "properties": {}},
                    )
                )
                names.add(name)
        if names != set(llm_request.tools_dict):
            raise ValueError("Every ADK function executor needs a matching function declaration")

        combined_instructions = "\n\n".join(
            text.strip() for text in (self.instructions, instruction) if text and text.strip()
        )
        return models.RequestSession(
            modalities=[models.Modality.TEXT, models.Modality.AUDIO],
            instructions=combined_instructions or "You are a helpful voice assistant.",
            voice=self._build_voice(),
            input_audio_format=models.InputAudioFormat.PCM16,
            input_audio_sampling_rate=PCM_RATE,
            output_audio_format=models.OutputAudioFormat.PCM16,
            input_audio_transcription=models.AudioInputTranscriptionOptions(
                model=self.transcription_model
            ),
            input_audio_noise_reduction=models.AudioNoiseReduction(
                type="azure_deep_noise_suppression"
            ),
            input_audio_echo_cancellation=models.AudioEchoCancellation(),
            turn_detection=models.ServerVad(
                threshold=0.5,
                prefix_padding_ms=300,
                silence_duration_ms=500,
                create_response=True,
                interrupt_response=True,
                auto_truncate=True,
            ),
            tools=tools,
        )

    @asynccontextmanager
    async def connect(self, llm_request: LlmRequest):
        parsed = urlsplit(self.endpoint)
        if parsed.scheme != "https" or not parsed.netloc:
            raise ValueError("AZURE_VOICELIVE_ENDPOINT must be an HTTPS resource endpoint")

        session = self.session_config(llm_request)
        primary_error: BaseException | None = None
        try:
            async with AsyncExitStack() as stack:
                try:
                    if self.api_key:
                        credential = AzureKeyCredential(self.api_key)
                    else:
                        credential = await stack.enter_async_context(DefaultAzureCredential())

                    raw = await stack.enter_async_context(
                        connect(
                            endpoint=self.endpoint,
                            credential=credential,
                            model=self.model,
                        )
                    )
                    connection = VoiceLiveConnection(
                        raw,
                        {
                            "provider": "voicelive",
                            "model": self.model,
                            "adk_session_id": self.adk_session_id,
                            "adk_user_id": self.adk_user_id,
                        },
                        tool_names=set(llm_request.tools_dict),
                    )
                    stack.push_async_callback(connection.close)

                    await raw.session.update(session=session)
                    await asyncio.wait_for(connection.wait_ready(), self.ready_timeout)

                    if self.greeting_text.strip():
                        await raw.response.create(
                            response=models.ResponseCreateParams(
                                modalities=[models.Modality.TEXT, models.Modality.AUDIO],
                                instructions=(
                                    "Speak this exact greeting verbatim and nothing else: "
                                    f"{self.greeting_text.strip()}"
                                ),
                            )
                        )

                    yield connection
                except BaseException as error:
                    primary_error = error
                    raise
        except BaseException as cleanup_error:
            if primary_error is not None and cleanup_error is not primary_error:
                raise primary_error from cleanup_error
            raise


class VoiceLiveConnection(BaseLlmConnection):
    """ADK BaseLlmConnection translating Azure VoiceLive SDK events to LlmResponse."""

    def __init__(self, raw, correlation: dict[str, str], *, tool_names: set[str] | None = None):
        self.raw = raw
        self.correlation = dict(correlation)
        self.closed = False
        self.failure: Exception | None = None
        self.pending: list[LlmResponse] = []
        self.resamplers: dict[int, PcmResampler] = {}
        self.active_response_id: str | None = None
        self.interrupted_response_ids: set[str] = set()
        self.tool_names = set(tool_names or ())
        self.function_calls: dict[str, list[types.Part]] = {}
        self.pending_calls: dict[str, str] = {}
        self._ready = False

    def response(self, **kwargs) -> LlmResponse:
        return LlmResponse(custom_metadata=dict(self.correlation), **kwargs)

    @staticmethod
    def payload(event) -> dict:
        return event.as_dict() if hasattr(event, "as_dict") else dict(event)

    def configure_audio(self, session: dict) -> None:
        if (
            session.get("input_audio_format") != "pcm16"
            or session.get("output_audio_format") != "pcm16"
            or session.get("input_audio_sampling_rate", PCM_RATE) != PCM_RATE
        ):
            raise AzureVoiceError("Voice Live requires mono PCM16 at 24 kHz in both directions")
        vad = session.get("turn_detection") or {}
        if vad.get("type") != "server_vad":
            raise AzureVoiceError("Voice Live must enable server VAD")
        if vad.get("create_response") is False or vad.get("interrupt_response") is False:
            raise AzureVoiceError("Voice Live must enable automatic responses and interruption")
        functions = {
            tool["name"] for tool in session.get("tools") or [] if tool.get("type") == "function"
        }
        if functions != self.tool_names:
            raise AzureVoiceError("Voice Live session function tools must match ADK function tools")
        self.correlation["azure_session_id"] = session.get("id", "")
        self._ready = True

    async def wait_ready(self) -> None:
        while not self._ready:
            event = await self.raw.recv()
            self.pending.extend(self.translate(event))

    async def send_history(self, history: list[types.Content]) -> None:
        if history:
            raise ValueError(
                "History replay/resumption is unsupported; start a fresh ADK session"
            )

    async def _send_operation(self, operation) -> None:
        if self.closed:
            raise ConnectionError("Azure VoiceLive connection is closed")
        try:
            await operation()
        except Exception as error:
            self.failure = error
            try:
                await self.raw.close()
            except Exception as cleanup_error:
                raise error from cleanup_error
            raise

    async def send_content(self, content: types.Content) -> None:
        await self._send_operation(lambda: self._send_text(content))

    async def _send_text(self, content: types.Content) -> None:
        if content.parts and all(part.function_response for part in content.parts):
            await self._send_tool_results(content)
            return
        if content.role not in (None, "user") or not content.parts:
            raise ValueError("Only nonempty user text content is supported")
        if any(part.text is None for part in content.parts):
            raise ValueError("Mixed tool results and non-text content are unsupported")
        await self.raw.conversation.item.create(
            item=models.UserMessageItem(
                content=[models.InputTextContentPart(text=part.text) for part in content.parts]
            )
        )
        await self.raw.response.create()

    async def _send_tool_results(self, content: types.Content) -> None:
        results = [part.function_response for part in content.parts if part.function_response]
        result_ids = [result.id for result in results]
        if len(set(result_ids)) != len(result_ids) or any(
            not result.id or self.pending_calls.get(result.id) != result.name
            for result in results
        ):
            raise ValueError("Tool results must match pending function call IDs and names")
        for result in results:
            assert result.id is not None
            await self.raw.conversation.item.create(
                item=models.FunctionCallOutputItem(
                    call_id=result.id,
                    output=json.dumps(result.response, allow_nan=False),
                )
            )
            del self.pending_calls[result.id]
        if not self.pending_calls:
            await self.raw.response.create()

    async def send_realtime(self, blob: types.Blob) -> None:
        await self._send_operation(lambda: self._send_audio(blob))

    async def _send_audio(self, blob: types.Blob) -> None:
        if not isinstance(blob, types.Blob):
            raise ValueError("Expected types.Blob for realtime audio")
        mime = (blob.mime_type or "").lower().replace(" ", "")
        if mime == PCM_MIME_24K:
            src_rate = PCM_RATE
        elif mime == INPUT_MIME_16K:
            src_rate = INPUT_RATE_16K
        else:
            raise ValueError(
                f"Expected mono PCM16 Blob with MIME {INPUT_MIME_16K} or {PCM_MIME_24K}, got {blob.mime_type!r}"
            )
        resampler = self.resamplers.get(src_rate)
        if resampler is None:
            resampler = PcmResampler(src_rate, PCM_RATE)
            self.resamplers[src_rate] = resampler
        audio = resampler.convert(blob.data or b"")
        if audio:
            await self.raw.input_audio_buffer.append(
                audio=base64.b64encode(audio).decode("ascii")
            )

    def _audio_delta(self, event) -> bytes:
        if isinstance(event, models.ServerEventResponseAudioDelta):
            return event.delta
        payload = self.payload(event)
        delta = payload.get("delta")
        if isinstance(delta, bytes):
            return delta
        if isinstance(delta, str):
            return base64.b64decode(delta)
        raise AzureVoiceError("Expected VoiceLive SDK-decoded audio event")

    def translate(self, event) -> list[LlmResponse]:
        payload = self.payload(event)
        event_type = payload.get("type", "")
        conversation_id = payload.get("conversation_id") or (
            payload.get("response") or {}
        ).get("conversation_id")
        if conversation_id:
            self.correlation["azure_conversation_id"] = conversation_id

        if event_type == "error":
            error = payload.get("error") or {}
            raise AzureVoiceError(
                f"{error.get('code', 'service_error')}: {error.get('message', '')}"
            )
        if event_type.endswith("input_audio_transcription.failed"):
            raise AzureVoiceError(f"Azure input transcription failed: {payload.get('error')}")

        if event_type in {"session.created", "session.updated"}:
            if event_type == "session.updated":
                self.configure_audio(payload["session"])
            return [self.response()]

        if event_type == "response.created":
            self.active_response_id = payload["response"]["id"]
            return []

        if event_type == "input_audio_buffer.speech_started":
            if self.active_response_id:
                self.interrupted_response_ids.add(self.active_response_id)
            return [self.response(interrupted=True)]

        response_id = payload.get("response_id")
        if response_id in self.interrupted_response_ids:
            return []

        if event_type in {"response.audio.delta", "response.output_audio.delta"}:
            audio = self._audio_delta(event)
            return [
                self.response(
                    partial=True,
                    content=types.Content(
                        role="model",
                        parts=[
                            types.Part(
                                inline_data=types.Blob(data=audio, mime_type=PCM_MIME_24K)
                            )
                        ],
                    ),
                )
            ]

        if event_type == "conversation.item.input_audio_transcription.completed":
            return [
                self.response(
                    input_transcription=types.Transcription(
                        text=payload.get("transcript", ""), finished=True
                    )
                )
            ]

        if event_type in {"response.audio_transcript.done", "response.output_audio_transcript.done"}:
            return [
                self.response(
                    output_transcription=types.Transcription(
                        text=payload.get("transcript", ""), finished=True
                    )
                )
            ]

        if event_type in {"response.text.delta", "response.output_text.delta"}:
            return [
                self.response(
                    partial=True,
                    content=types.Content(
                        role="model", parts=[types.Part(text=payload.get("delta", ""))]
                    ),
                )
            ]

        if event_type == "response.function_call_arguments.done":
            name, call_id = payload.get("name"), payload.get("call_id")
            if name not in self.tool_names or not call_id or not response_id:
                raise AzureVoiceError("Unknown function or missing function call identity")
            try:
                arguments = json.loads(payload["arguments"])
            except (KeyError, TypeError, ValueError) as error:
                raise AzureVoiceError("Invalid function call arguments") from error
            if not isinstance(arguments, dict):
                raise AzureVoiceError("Function call arguments must be a JSON object")
            calls = self.function_calls.setdefault(response_id, [])
            calls.append(
                types.Part(
                    function_call=types.FunctionCall(id=call_id, name=name, args=arguments)
                )
            )
            return []

        if event_type == "response.done":
            response = payload["response"]
            calls = self.function_calls.pop(response["id"], [])
            status = response.get("status")
            if response["id"] == self.active_response_id:
                self.active_response_id = None
            interrupted = response["id"] in self.interrupted_response_ids
            self.interrupted_response_ids.discard(response["id"])
            if status not in ("completed", "cancelled"):
                raise AzureVoiceError(
                    f"Azure response {status}: {response.get('status_details')}"
                )
            if interrupted:
                return []
            if status == "cancelled":
                return [self.response(interrupted=True)]
            if calls:
                self.pending_calls.update(
                    {
                        part.function_call.id: part.function_call.name
                        for part in calls
                        if part.function_call and part.function_call.id and part.function_call.name
                    }
                )
                return [self.response(content=types.Content(role="model", parts=calls))]
            return [self.response(turn_complete=True)]

        return []

    async def receive(self) -> AsyncGenerator[LlmResponse, None]:
        pending, self.pending = self.pending, []
        for response in pending:
            yield response
        while not self.closed:
            try:
                event = await self.raw.recv()
            except Exception:
                if self.failure is not None:
                    raise self.failure
                if self.closed:
                    return
                raise
            for response in self.translate(event):
                yield response

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            await self.raw.close()
