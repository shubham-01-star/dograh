import asyncio
import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any

import aiohttp
from loguru import logger

from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    HeartbeatFrame,
    StartFrame,
    TTSAudioRawFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.settings import NOT_GIVEN, NotGiven, TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.utils.tracing.service_decorators import traced_tts


@dataclass
class RumikTTSSettings(TTSSettings):
    """Runtime-updatable settings for Rumik TTS service."""

    description: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    persistent_session: bool | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    speaker: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    f0_up_key: int | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    temperature: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    top_p: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    top_k: int | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    repetition_penalty: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    max_new_tokens: int | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)


def _extract_rumik_error_message(msg_json: dict) -> str:
    """Extract a user-friendly error message from a Rumik WS or HTTP error response."""
    detail = (
        msg_json.get("message")
        or msg_json.get("detail")
        or msg_json.get("reason")
        or msg_json.get("error_message")
    )
    code = msg_json.get("code")

    if not detail or detail is True:
        raw_error = msg_json.get("error")
        if isinstance(raw_error, str):
            detail = raw_error
        else:
            detail = "Insufficient credits or account quota exceeded."

    detail_str = str(detail)

    if (
        code == "insufficient_credits"
        or "credit" in detail_str.lower()
        or "balance" in detail_str.lower()
        or "quota" in detail_str.lower()
        or "payment" in detail_str.lower()
    ):
        return f"Rumik TTS Error: Credits exhausted. Please top up your balance. ({detail_str})"

    return f"Rumik WS error: {detail_str}"


class RumikTTSService(TTSService):
    """Rumik TTS service that streams synthesized audio over a WebSocket.

    Supports two modes controlled by the `persistent_session` setting:
    - **Persistent** (default): Opens a single WebSocket at call start and
      processes queued utterances sequentially in a background worker so
      ``run_tts`` never blocks ``process_frame`` / ``HeartbeatFrame``s.
    - **One-shot**: Mints a new WebSocket session per utterance.
    """

    Settings = RumikTTSSettings
    _settings: Settings

    _CONNECT_TIMEOUT_S = 10.0
    _RECONNECT_TIMEOUT_S = 4.0
    _RECONNECT_ATTEMPTS = 2
    _RECONNECT_BACKOFF_S = 0.25
    _CANCEL_WAIT_TIMEOUT_S = 0.75
    _STOP_DRAIN_TIMEOUT_S = 10.0
    _CHUNK_TIMEOUT_S = 15.0
    _KEEPALIVE_INTERVAL_S = 1.5
    _MAX_INTERRUPTED_CONTEXTS = 256

    def __init__(
        self,
        *,
        api_key: str,
        aiohttp_session: aiohttp.ClientSession | None = None,
        settings: Settings | None = None,
        base_url: str = "https://silk-api.rumik.ai",
        **kwargs,
    ):
        default_settings = self.Settings(
            model="muga",
            voice=None,
            language=None,
            persistent_session=True,
            description=None,
            speaker=None,
            f0_up_key=0,
            temperature=0.6,
            top_p=0.95,
            top_k=50,
            repetition_penalty=1.2,
            max_new_tokens=2048,
        )

        if settings is not None:
            default_settings.apply_update(settings)

        super().__init__(
            sample_rate=24000,
            push_stop_frames=True,
            push_start_frame=True,
            settings=default_settings,
            **kwargs,
        )

        self._api_key = api_key
        self._session = aiohttp_session
        self._owns_session = aiohttp_session is None
        self._base_url = base_url
        self._persistent_ws = None
        self._receive_task: asyncio.Task | None = None
        self._current_queue: asyncio.Queue[bytes | None] | None = None
        self._persistent_ws_broken = False
        self._persistent_ws_fatal = False
        self._utterance_in_flight = False
        self._pending_cancels = 0
        self._cancelled_event = asyncio.Event()
        self._cancelled_event.set()
        self._last_error: str | None = None

        # Non-blocking background synthesis queue & worker for persistent mode
        self._synthesis_queue: asyncio.Queue[tuple[str, str] | None] = asyncio.Queue()
        self._synthesis_worker_task: asyncio.Task | None = None
        self._active_synthesis_context_id: str | None = None
        self._pending_utterance_counts: dict[str, int] = {}
        self._completed_contexts: set[str] = set()
        self._interrupted_contexts: dict[str, None] = {}

    def _mark_interrupted(self, context_id: str) -> None:
        self._interrupted_contexts[context_id] = None
        while len(self._interrupted_contexts) > self._MAX_INTERRUPTED_CONTEXTS:
            oldest = next(iter(self._interrupted_contexts))
            del self._interrupted_contexts[oldest]

    @staticmethod
    def _is_fatal_error(status_code: int | None, message: str) -> bool:
        if status_code in (401, 402, 403):
            return True
        lower = message.lower()
        return any(k in lower for k in ("credit", "balance", "quota", "payment", "unauthorized"))

    def can_generate_metrics(self) -> bool:
        return True

    def _ensure_session(self) -> None:
        if self._session is None or getattr(self._session, "closed", False) is True:
            self._session = aiohttp.ClientSession()
            self._owns_session = True

    async def _close_persistent_ws(self) -> None:
        if self._receive_task:
            if not self._receive_task.done():
                self._receive_task.cancel()
                try:
                    await self._receive_task
                except asyncio.CancelledError:
                    pass
                except Exception:
                    pass
            self._receive_task = None

        if self._persistent_ws and not getattr(self._persistent_ws, "closed", True):
            try:
                await self._persistent_ws.close()
            except Exception as e:
                logger.debug(f"Error closing Rumik persistent WS: {e}")
        self._persistent_ws = None

    async def _connect_persistent_ws(self, *, timeout_s: float | None = None) -> None:
        await self._close_persistent_ws()
        self._ensure_session()
        self._persistent_ws_broken = False
        self._persistent_ws_fatal = False
        self._utterance_in_flight = False
        self._pending_cancels = 0
        self._cancelled_event.set()
        self._last_error = None

        url = f"{self._base_url}/v1/tts/ws-connect"
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        model = self._settings.model or "muga"
        payload = {"model": model, "text": "."}
        try:
            async with asyncio.timeout(timeout_s or self._CONNECT_TIMEOUT_S):
                async with self._session.post(url, headers=headers, json=payload) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        self._last_error = f"HTTP {response.status}: {error_text}"
                        self._persistent_ws_broken = True
                        self._persistent_ws_fatal = self._is_fatal_error(
                            response.status, error_text
                        )
                        logger.error(
                            f"Failed to open persistent WS: HTTP {response.status}: {error_text}"
                        )
                        return
                    resp_data = await response.json()
                    ws_url = resp_data.get("ws_url")
                    token = resp_data.get("token")

                if ws_url and token:
                    ws_endpoint = f"{ws_url}?token={token}"
                    self._persistent_ws = await self._session.ws_connect(ws_endpoint)
                    self._receive_task = asyncio.create_task(self._receive_loop())
                else:
                    self._persistent_ws_broken = True
                    self._last_error = "Missing ws_url or token in ws-connect response"
        except Exception as e:
            self._persistent_ws_broken = True
            self._last_error = str(e)
            logger.error(f"Exception connecting persistent WS: {e}")

    async def _wait_for_cancel_barrier(self) -> bool:
        """Wait for any in-flight cancel confirmation before sending the next utterance.

        Returns True if clear to reuse the socket, False if it timed out and must reconnect.
        """
        if self._pending_cancels <= 0:
            return True
        try:
            await asyncio.wait_for(
                self._cancelled_event.wait(), timeout=self._CANCEL_WAIT_TIMEOUT_S
            )
            return True
        except TimeoutError:
            logger.warning(
                f"Timed out waiting {self._CANCEL_WAIT_TIMEOUT_S}s for Rumik cancel ack; reopening WS"
            )
            self._persistent_ws_broken = True
            await self._close_persistent_ws()
            self._pending_cancels = 0
            self._utterance_in_flight = False
            self._cancelled_event.set()
            return False

    async def _receive_loop(self) -> None:
        try:
            async for msg in self._persistent_ws:
                if msg.type == aiohttp.WSMsgType.BINARY:
                    if self._pending_cancels > 0:
                        # Discard stale audio chunks belonging to an interrupted utterance.
                        logger.debug("Discarding stale Rumik WS binary chunk awaiting cancel ack")
                        continue
                    if self._current_queue is not None:
                        await self._current_queue.put(msg.data)
                    else:
                        logger.debug("Rumik WS binary received while no queue active")
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        msg_json = json.loads(msg.data)
                        msg_type = msg_json.get("type")
                        if msg_type in ("done", "cancelled"):
                            self._utterance_in_flight = False
                            if self._pending_cancels > 0:
                                self._pending_cancels -= 1
                                if self._pending_cancels == 0:
                                    self._cancelled_event.set()
                                logger.debug(
                                    f"Consumed stale Rumik '{msg_type}' awaiting cancel ack "
                                    f"(remaining={self._pending_cancels})"
                                )
                                continue
                            if self._current_queue is not None:
                                await self._current_queue.put(None)
                        elif msg_type == "timeout":
                            # Idle timeout is transient; allow persistent WS reconnect on next turn.
                            logger.warning("Rumik persistent WS idle timeout")
                            self._persistent_ws_broken = True
                            break
                        elif msg_json.get("error"):
                            logger.error(f"Rumik WS error (full response): {json.dumps(msg_json)}")
                            err_msg = _extract_rumik_error_message(msg_json)
                            self._persistent_ws_broken = True
                            self._persistent_ws_fatal = self._is_fatal_error(None, err_msg)
                            self._last_error = err_msg
                            break
                    except Exception as e:
                        logger.error(f"Error parsing Rumik text message: {e}")
                elif msg.type in (
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                    aiohttp.WSMsgType.ERROR,
                ):
                    logger.warning(f"Rumik WS closed/error in receive loop (type={msg.type})")
                    self._persistent_ws_broken = True
                    break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Rumik receive loop error: {e}")
            self._persistent_ws_broken = True
        finally:
            # Always mark broken and wake any active waiter so run_tts/worker never deadlocks
            # on a clean server-side WS close or unexpected disconnect.
            self._persistent_ws_broken = True
            self._utterance_in_flight = False
            self._pending_cancels = 0
            self._cancelled_event.set()
            if self._current_queue is not None:
                self._current_queue.put_nowait(None)

    def _get_ws_payload(self, text: str, model: str) -> dict[str, Any]:
        synthesized_text = text
        if model == "muga":
            # If text doesn't already start with a tone tag, prepend one.
            # Use the voice setting as tone if set, otherwise default to [neutral].
            if not text.lstrip().startswith("["):
                tone = self._settings.voice
                if tone:
                    tone_clean = tone.strip("[]").lower()
                    if tone_clean in ["neutral", "happy", "sad", "excited", "angry", "whisper"]:
                        synthesized_text = f"[{tone_clean}] {text}"
                    else:
                        synthesized_text = f"[neutral] {text}"
                else:
                    synthesized_text = f"[neutral] {text}"

        ws_payload: dict[str, Any] = {
            "text": synthesized_text,
        }

        if model == "mulberry":
            voice_str = (self._settings.voice or "").strip()
            speaker_str = (self._settings.speaker or "").strip()
            selected_speaker = (
                voice_str
                if voice_str and voice_str != "custom"
                else (speaker_str or None)
            )
            if selected_speaker:
                ws_payload["speaker"] = selected_speaker
                if self._settings.f0_up_key is not None:
                    ws_payload["f0_up_key"] = self._settings.f0_up_key

            # Per Rumik docs (mulberry.md / streaming.md / pipecat.md), always send
            # `description` alongside `speaker`; omitting it causes fallback/EOS bugs.
            desc_str = (self._settings.description or "").strip()
            if desc_str:
                ws_payload["description"] = desc_str
            else:
                gender = (
                    "male"
                    if selected_speaker
                    and selected_speaker.lower() in {"lucas", "noah", "theo", "adam"}
                    else "female"
                )
                ws_payload["description"] = (
                    f"warm {gender} hindi voice, smooth timbre, conversational pacing"
                )

        if self._settings.temperature is not None:
            ws_payload["temperature"] = self._settings.temperature
        if self._settings.top_p is not None:
            ws_payload["top_p"] = self._settings.top_p
        if self._settings.top_k is not None:
            ws_payload["top_k"] = self._settings.top_k
        if self._settings.repetition_penalty is not None:
            ws_payload["repetition_penalty"] = self._settings.repetition_penalty
        if self._settings.max_new_tokens is not None:
            ws_payload["max_new_tokens"] = self._settings.max_new_tokens

        return ws_payload

    async def _next_chunk_with_keepalive(
        self, queue: asyncio.Queue[bytes | None], context_id: str | None
    ) -> bytes | None:
        """Read next WS chunk with bounded timeout while keeping Pipecat audio context alive."""
        elapsed = 0.0
        while elapsed < self._CHUNK_TIMEOUT_S:
            step = min(self._KEEPALIVE_INTERVAL_S, self._CHUNK_TIMEOUT_S - elapsed)
            try:
                return await asyncio.wait_for(queue.get(), timeout=step)
            except TimeoutError:
                elapsed += step
                if context_id and self.audio_context_available(context_id):
                    self._refresh_audio_context(context_id)
        raise TimeoutError(
            f"Rumik TTS timed out after {self._CHUNK_TIMEOUT_S}s waiting for audio"
        )

    async def _maybe_finalize_audio_context(self, context_id: str) -> None:
        if (
            self._pending_utterance_counts.get(context_id, 0) <= 0
            and context_id in self._completed_contexts
            and self._active_synthesis_context_id != context_id
        ):
            self._completed_contexts.discard(context_id)
            self._pending_utterance_counts.pop(context_id, None)
            if self.audio_context_available(context_id):
                await self.remove_audio_context(context_id)

    async def on_turn_context_completed(self) -> None:
        context_id = self._turn_context_id
        if context_id:
            self._completed_contexts.add(context_id)
            await self._maybe_finalize_audio_context(context_id)
        await super().on_turn_context_completed()

    async def on_audio_context_interrupted(self, context_id: str) -> None:
        if context_id:
            self._mark_interrupted(context_id)
            self._completed_contexts.discard(context_id)
            self._pending_utterance_counts.pop(context_id, None)

            # Drop any queued unsent utterances belonging to the interrupted context
            retained: list[tuple[str, str] | None] = []
            while not self._synthesis_queue.empty():
                item = self._synthesis_queue.get_nowait()
                if item is None or item[1] != context_id:
                    retained.append(item)
                self._synthesis_queue.task_done()
            for item in retained:
                self._synthesis_queue.put_nowait(item)

            if self._active_synthesis_context_id == context_id:
                if (
                    self._utterance_in_flight
                    and self._persistent_ws
                    and not getattr(self._persistent_ws, "closed", True)
                ):
                    self._pending_cancels += 1
                    self._cancelled_event.clear()
                    try:
                        await self._persistent_ws.send_str(json.dumps({"type": "cancel"}))
                    except Exception:
                        self._pending_cancels = max(0, self._pending_cancels - 1)
                        if self._pending_cancels == 0:
                            self._cancelled_event.set()
                        self._persistent_ws_broken = True
                if self._current_queue is not None:
                    self._current_queue.put_nowait(None)

        await super().on_audio_context_interrupted(context_id)

    async def _synthesize_one_shot_frames(
        self, text: str, context_id: str
    ) -> AsyncGenerator[Frame | None, None]:
        """Synthesize a single utterance via a dedicated HTTP ws-connect + WS stream."""
        self._ensure_session()
        model = self._settings.model or "muga"
        ws_payload = self._get_ws_payload(text, model)

        url = f"{self._base_url}/v1/tts/ws-connect"
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        payload = {
            "model": model,
            "text": text,
        }

        try:
            await self.start_ttfb_metrics()
            async with asyncio.timeout(self._CONNECT_TIMEOUT_S):
                async with self._session.post(url, headers=headers, json=payload) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        raise Exception(f"HTTP {response.status}: {error_text}")

                    resp_data = await response.json()
                    ws_url = resp_data.get("ws_url")
                    token = resp_data.get("token")

            if not ws_url or not token:
                raise Exception("Missing ws_url or token in ws-connect response")

            ws_endpoint = f"{ws_url}?token={token}"
            await self.start_tts_usage_metrics(text)

            async with self._session.ws_connect(ws_endpoint) as ws:
                await ws.send_str(json.dumps(ws_payload))

                loop = asyncio.get_running_loop()
                async with asyncio.timeout(self._CHUNK_TIMEOUT_S) as chunk_timeout:
                    async for msg in ws:
                        chunk_timeout.reschedule(loop.time() + self._CHUNK_TIMEOUT_S)
                        if context_id in self._interrupted_contexts:
                            break
                        if msg.type == aiohttp.WSMsgType.BINARY:
                            await self.stop_ttfb_metrics()
                            yield TTSAudioRawFrame(
                                audio=msg.data,
                                sample_rate=24000,
                                num_channels=1,
                                context_id=context_id,
                            )
                        elif msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                msg_json = json.loads(msg.data)
                                if msg_json.get("type") in ("done", "cancelled"):
                                    break
                                elif msg_json.get("error"):
                                    err_msg = _extract_rumik_error_message(msg_json)
                                    yield ErrorFrame(error=err_msg)
                                    break
                            except Exception as e:
                                logger.error(f"Error parsing Rumik text message: {e}")
                        elif msg.type in (
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSING,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        ):
                            yield ErrorFrame(error="Rumik WS connection error")
                            break
        except Exception as e:
            err_str = str(e)
            if any(k in err_str.lower() for k in ["credit", "balance", "quota", "402", "429"]):
                yield ErrorFrame(
                    error=f"Rumik TTS Error: Credits exhausted. Please top up your account balance ({err_str})"
                )
            else:
                yield ErrorFrame(error=f"Error during Rumik TTS: {err_str}")
        finally:
            await self.stop_ttfb_metrics()

    async def _synthesize_persistent_to_context(self, text: str, context_id: str) -> None:
        """Synthesize a single utterance in background worker and push to audio context."""
        if context_id in self._interrupted_contexts:
            return

        model = self._settings.model or "muga"
        ws_payload = self._get_ws_payload(text, model)

        use_persistent = (
            bool(self._settings.persistent_session) and not self._persistent_ws_fatal
        )

        if use_persistent:
            if (
                self._persistent_ws is not None
                and not getattr(self._persistent_ws, "closed", True)
                and not self._persistent_ws_broken
            ):
                # Ensure any prior barge-in cancellation completed before reusing this socket.
                await self._wait_for_cancel_barrier()
                if context_id in self._interrupted_contexts:
                    return

            if (
                self._persistent_ws is None
                or getattr(self._persistent_ws, "closed", True)
                or self._persistent_ws_broken
            ):
                for attempt in range(self._RECONNECT_ATTEMPTS):
                    if context_id in self._interrupted_contexts:
                        return
                    await self._connect_persistent_ws(timeout_s=self._RECONNECT_TIMEOUT_S)
                    if self._persistent_ws_fatal:
                        break
                    if (
                        self._persistent_ws
                        and not getattr(self._persistent_ws, "closed", True)
                        and not self._persistent_ws_broken
                    ):
                        break
                    if attempt < self._RECONNECT_ATTEMPTS - 1:
                        wait = self._RECONNECT_BACKOFF_S * (2**attempt)
                        logger.warning(
                            f"Rumik persistent WS reconnect attempt {attempt + 1}/{self._RECONNECT_ATTEMPTS} "
                            f"failed, retrying in {wait}s"
                        )
                        await asyncio.sleep(wait)

            if (
                not self._persistent_ws_fatal
                and self._persistent_ws
                and not getattr(self._persistent_ws, "closed", True)
                and not self._persistent_ws_broken
            ):
                queue: asyncio.Queue[bytes | None] = asyncio.Queue()
                self._current_queue = queue
                self._utterance_in_flight = True
                got_audio = False
                try:
                    await self.start_ttfb_metrics()
                    await self.start_tts_usage_metrics(text)
                    await self._persistent_ws.send_str(json.dumps(ws_payload))

                    while True:
                        if context_id in self._interrupted_contexts:
                            break
                        chunk = await self._next_chunk_with_keepalive(queue, context_id)
                        if chunk is None:
                            break
                        got_audio = True
                        await self.stop_ttfb_metrics()
                        if self.audio_context_available(context_id):
                            await self.append_to_audio_context(
                                context_id,
                                TTSAudioRawFrame(
                                    audio=chunk,
                                    sample_rate=24000,
                                    num_channels=1,
                                    context_id=context_id,
                                ),
                            )
                except asyncio.CancelledError:
                    if (
                        self._utterance_in_flight
                        and self._persistent_ws
                        and not getattr(self._persistent_ws, "closed", True)
                    ):
                        self._pending_cancels += 1
                        self._cancelled_event.clear()
                        try:
                            await self._persistent_ws.send_str(json.dumps({"type": "cancel"}))
                        except Exception:
                            self._pending_cancels = max(0, self._pending_cancels - 1)
                            if self._pending_cancels == 0:
                                self._cancelled_event.set()
                            self._persistent_ws_broken = True
                    raise
                except Exception as e:
                    logger.warning(f"Persistent WS error, falling back to one-shot: {e}")
                    self._persistent_ws_broken = True
                    self._utterance_in_flight = False
                    use_persistent = False
                finally:
                    await self.stop_ttfb_metrics()
                    self._current_queue = None

                if context_id in self._interrupted_contexts:
                    return

                if not got_audio and self._persistent_ws_fatal:
                    err_msg = (
                        self._last_error
                        or "Rumik TTS Error: Credits exhausted or WS authentication failed."
                    )
                    logger.warning(f"Persistent WS returned fatal error without audio: {err_msg}")
                    if self.audio_context_available(context_id):
                        await self.append_to_audio_context(context_id, ErrorFrame(error=err_msg))
                    return

                if not got_audio and self._persistent_ws_broken:
                    logger.warning("Persistent WS broke before delivering audio; falling back to one-shot")
                    use_persistent = False
                else:
                    return
            elif self._persistent_ws_fatal:
                err_msg = (
                    self._last_error
                    or "Rumik TTS Error: Credits exhausted or WS authentication failed."
                )
                if self.audio_context_available(context_id):
                    await self.append_to_audio_context(context_id, ErrorFrame(error=err_msg))
                return
            else:
                logger.warning("Persistent WS unavailable, falling back to one-shot mode")
                use_persistent = False

        if not use_persistent:
            async for frame in self._synthesize_one_shot_frames(text, context_id):
                if frame and self.audio_context_available(context_id):
                    await self.append_to_audio_context(context_id, frame)

    async def _synthesis_worker(self) -> None:
        """Process queued utterances sequentially without blocking pipeline frame processing."""
        try:
            while True:
                item = await self._synthesis_queue.get()
                if item is None:
                    self._synthesis_queue.task_done()
                    break

                text, context_id = item
                self._active_synthesis_context_id = context_id
                try:
                    await self._synthesize_persistent_to_context(text, context_id)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"Rumik synthesis worker error: {e}")
                    if self.audio_context_available(context_id):
                        await self.append_to_audio_context(
                            context_id, ErrorFrame(error=f"Error during Rumik TTS: {e}")
                        )
                finally:
                    self._active_synthesis_context_id = None
                    if context_id in self._pending_utterance_counts:
                        self._pending_utterance_counts[context_id] = max(
                            0, self._pending_utterance_counts[context_id] - 1
                        )
                    await self._maybe_finalize_audio_context(context_id)
                    self._synthesis_queue.task_done()
        except asyncio.CancelledError:
            raise

    def _ensure_synthesis_worker(self) -> None:
        if self._synthesis_worker_task is None or self._synthesis_worker_task.done():
            self._synthesis_worker_task = self.create_task(
                self._synthesis_worker(), "rumik_synthesis_worker"
            )

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        if isinstance(frame, HeartbeatFrame):
            # Bypass TTSService._serialization_queue so slow/queued TTS audio
            # never delays downstream HeartbeatFrames beyond the monitor threshold.
            await super(TTSService, self).process_frame(frame, direction)
            await self.push_frame(frame, direction)
            return
        await super().process_frame(frame, direction)

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        self._ensure_session()
        self._ensure_synthesis_worker()
        if self._settings.persistent_session:
            await self._connect_persistent_ws()

    async def stop(self, frame: EndFrame) -> None:
        if self._synthesis_worker_task and not self._synthesis_worker_task.done():
            await self._synthesis_queue.put(None)
            try:
                await asyncio.wait_for(
                    self._synthesis_worker_task, timeout=self._STOP_DRAIN_TIMEOUT_S
                )
            except TimeoutError:
                logger.warning("Timed out waiting for Rumik synthesis worker on stop")
                self._synthesis_worker_task.cancel()
        await super().stop(frame)
        await self._close_persistent_ws()

    async def cancel(self, frame: CancelFrame) -> None:
        while not self._synthesis_queue.empty():
            self._synthesis_queue.get_nowait()
            self._synthesis_queue.task_done()
        if self._current_queue is not None:
            self._current_queue.put_nowait(None)
        if self._synthesis_worker_task and not self._synthesis_worker_task.done():
            self._synthesis_worker_task.cancel()
            try:
                await self._synthesis_worker_task
            except asyncio.CancelledError:
                pass
        self._synthesis_worker_task = None
        await self._close_persistent_ws()
        await super().cancel(frame)

    async def cleanup(self) -> None:
        if self._current_queue is not None:
            self._current_queue.put_nowait(None)
        if self._synthesis_worker_task and not self._synthesis_worker_task.done():
            self._synthesis_worker_task.cancel()
            try:
                await self._synthesis_worker_task
            except asyncio.CancelledError:
                pass
        self._synthesis_worker_task = None

        await self._close_persistent_ws()
        self._interrupted_contexts.clear()
        self._completed_contexts.clear()
        self._pending_utterance_counts.clear()
        await super().cleanup()
        if self._owns_session and self._session and getattr(self._session, "closed", False) is not True:
            await self._session.close()
            self._session = None

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame | None, None]:
        logger.debug(f"{self}: Generating TTS [{text}]")
        self._ensure_session()

        # Non-blocking background delivery when running inside a Pipecat pipeline
        # audio context: return None immediately so HeartbeatFrames are never blocked.
        if self._settings.persistent_session and self.audio_context_available(context_id):
            self._interrupted_contexts.pop(context_id, None)
            self._pending_utterance_counts[context_id] = (
                self._pending_utterance_counts.get(context_id, 0) + 1
            )
            self._ensure_synthesis_worker()
            await self._synthesis_queue.put((text, context_id))
            yield None
            return

        # Direct generator fallback (one-shot mode or standalone direct run_tts calls)
        async for frame in self._synthesize_one_shot_frames(text, context_id):
            yield frame
