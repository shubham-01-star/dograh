"""Tests for Rumik TTS integration into Dograh.

Covers:
- RumikTTSConfiguration model (defaults, custom values, JSON schema)
- Service factory Rumik branch
- API key validation
- Pipeline integration (mocked)
- Error handling
"""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from pydantic import ValidationError

from api.services.configuration.check_validity import UserConfigurationValidator
from api.services.configuration.registry import (
    REGISTRY,
    RUMIK_TTS_MODELS,
    RumikTTSConfiguration,
    ServiceProviders,
    ServiceType,
)
from api.services.pipecat.rumik_tts import RumikTTSService, RumikTTSSettings
from pipecat.frames.frames import (
    EndFrame,
    ErrorFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    TTSAudioRawFrame,
    TextFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.frame_processor import FrameProcessor
from pipecat.services.tts_service import TTSService


# ---------------------------------------------------------------------------
# 1. RumikTTSConfiguration model tests
# ---------------------------------------------------------------------------


class TestRumikTTSConfiguration:
    def test_defaults(self):
        cfg = RumikTTSConfiguration(api_key="test-key")
        assert cfg.provider == ServiceProviders.RUMIK
        assert cfg.model == "muga"
        assert cfg.voice is None
        assert cfg.description is None
        assert cfg.speaker is None
        assert cfg.f0_up_key == 0
        assert cfg.temperature == 0.6
        assert cfg.top_p == 0.95
        assert cfg.top_k == 50
        assert cfg.repetition_penalty == 1.2
        assert cfg.max_new_tokens == 2048
        assert cfg.persistent_session is True

    def test_custom_values(self):
        cfg = RumikTTSConfiguration(
            api_key="k",
            model="mulberry",
            voice="siya",
            description="A happy voice",
            speaker="siya",
            f0_up_key=2,
            temperature=0.58,
            top_p=0.9,
            top_k=40,
            repetition_penalty=1.0,
            max_new_tokens=1024,
        )
        assert cfg.model == "mulberry"
        assert cfg.voice == "siya"
        assert cfg.description == "A happy voice"
        assert cfg.speaker == "siya"
        assert cfg.f0_up_key == 2
        assert cfg.temperature == 0.58
        assert cfg.top_p == 0.9
        assert cfg.top_k == 40
        assert cfg.repetition_penalty == 1.0
        assert cfg.max_new_tokens == 1024

    def test_json_schema_has_model_examples(self):
        schema = RumikTTSConfiguration.model_json_schema()
        model_field = schema["properties"]["model"]
        assert model_field["examples"] == RUMIK_TTS_MODELS

    def test_registered_in_tts_registry(self):
        assert ServiceProviders.RUMIK in REGISTRY[ServiceType.TTS]
        assert REGISTRY[ServiceType.TTS][ServiceProviders.RUMIK] is RumikTTSConfiguration

    def test_api_key_required(self):
        with pytest.raises(ValidationError):
            RumikTTSConfiguration()


# ---------------------------------------------------------------------------
# 2. Service factory tests
# ---------------------------------------------------------------------------


class TestServiceFactoryRumik:
    def test_create_tts_service_rumik(self):
        import sys

        # Mock missing modules (custom pipecat fork modules, etc.)
        dograh_modules = [
            "pipecat.services.dograh",
            "pipecat.services.dograh.llm",
            "pipecat.services.dograh.stt",
            "pipecat.services.dograh.tts",
            "pipecat.utils.text.xml_function_tag_filter",
        ]
        mocks = {}
        for mod in dograh_modules:
            if mod not in sys.modules:
                mocks[mod] = MagicMock()

        with patch.dict(sys.modules, mocks):
            import importlib

            if "api.services.pipecat.service_factory" in sys.modules:
                importlib.reload(sys.modules["api.services.pipecat.service_factory"])
            from api.services.pipecat.service_factory import create_tts_service

            user_config = SimpleNamespace(
                tts=SimpleNamespace(
                    provider=ServiceProviders.RUMIK.value,
                    api_key="test-api-key",
                    model="muga",
                    voice=None,
                    description=None,
                    speaker=None,
                    f0_up_key=0,
                    temperature=0.6,
                    top_p=0.95,
                    top_k=50,
                    repetition_penalty=1.2,
                    max_new_tokens=2048,
                    persistent_session=True,
                )
            )
            audio_config = SimpleNamespace(
                transport_out_sample_rate=24000,
                transport_in_sample_rate=16000,
            )

            tts = create_tts_service(user_config, audio_config)
            assert isinstance(tts, RumikTTSService)
            assert tts._api_key == "test-api-key"
            assert tts._settings.model == "muga"
            assert tts._settings.voice is None


# ---------------------------------------------------------------------------
# 3. API key validation tests
# ---------------------------------------------------------------------------


class TestRumikAPIKeyValidation:
    def test_rumik_validator_returns_true(self):
        validator = UserConfigurationValidator()
        assert validator._check_rumik_api_key("muga", "any-key") is True

    def test_rumik_in_validator_map(self):
        validator = UserConfigurationValidator()
        assert ServiceProviders.RUMIK.value in validator._validator_map

    def test_check_api_key_delegates_to_rumik(self):
        validator = UserConfigurationValidator()
        assert validator._check_api_key(ServiceProviders.RUMIK.value, "test-key") is True


# ---------------------------------------------------------------------------
# 4. Pipeline integration tests (mocking aiohttp session and websocket)
# ---------------------------------------------------------------------------


class TestRumikPipelineIntegration:
    @pytest.mark.asyncio
    async def test_run_tts_success(self):
        # Setup mocks
        mock_ws = AsyncMock()

        # Prepare mock binary messages and text done message
        msg_binary = MagicMock()
        msg_binary.type = aiohttp.WSMsgType.BINARY
        msg_binary.data = b"audio_chunk"

        msg_text = MagicMock()
        msg_text.type = aiohttp.WSMsgType.TEXT
        msg_text.data = '{"type": "done"}'

        # Make the async for loop over ws yield binary, then text
        mock_ws.__aiter__.return_value = [msg_binary, msg_text]

        mock_session = MagicMock()

        # Mock ws_connect context manager
        mock_session.ws_connect.return_value.__aenter__.return_value = mock_ws

        # Mock post context manager for ws-connect
        mock_response = AsyncMock()
        mock_response.status = 200
        mock_response.json.return_value = {"ws_url": "wss://test-ws", "token": "test-token"}
        mock_session.post.return_value.__aenter__.return_value = mock_response

        # Instantiate service
        service = RumikTTSService(api_key="rk_test", aiohttp_session=mock_session)
        service._settings.voice = "[happy]"
        service._settings.persistent_session = False

        # Set metrics mock to avoid real tracking side-effects
        service.start_ttfb_metrics = AsyncMock()
        service.stop_ttfb_metrics = AsyncMock()
        service.start_tts_usage_metrics = AsyncMock()

        # Run
        frames = []
        async for frame in service.run_tts("Hello world", "context_1"):
            if frame:
                frames.append(frame)

        # Asserts
        assert len(frames) == 1
        assert isinstance(frames[0], TTSAudioRawFrame)
        assert frames[0].audio == b"audio_chunk"
        assert frames[0].sample_rate == 24000
        assert frames[0].num_channels == 1

        # Verify request parameters
        mock_session.post.assert_called_once_with(
            "https://silk-api.rumik.ai/v1/tts/ws-connect",
            headers={"Authorization": "Bearer rk_test", "Content-Type": "application/json"},
            json={"model": "muga", "text": "Hello world"},
        )
        # Verify we prepended tone tag because we chose [happy] tone and model is muga
        mock_ws.send_str.assert_called_once()
        sent_payload = json.loads(mock_ws.send_str.call_args[0][0])
        assert sent_payload["text"] == "[happy] Hello world"

    @pytest.mark.asyncio
    async def test_run_tts_post_error(self):
        mock_session = MagicMock()
        mock_response = AsyncMock()
        mock_response.status = 401
        mock_response.text.return_value = "Unauthorized API Key"
        mock_session.post.return_value.__aenter__.return_value = mock_response

        service = RumikTTSService(api_key="bad_key", aiohttp_session=mock_session)
        service._settings.persistent_session = False
        service.start_ttfb_metrics = AsyncMock()
        service.stop_ttfb_metrics = AsyncMock()

        frames = []
        async for frame in service.run_tts("Hello", "context_1"):
            if frame:
                frames.append(frame)

        assert len(frames) == 1
        assert isinstance(frames[0], ErrorFrame)
        assert "HTTP 401: Unauthorized API Key" in frames[0].error

    @pytest.mark.asyncio
    async def test_receive_loop_finally_wakes_queue_on_clean_ws_close(self):
        mock_ws = AsyncMock()
        # Simulate clean server-side close (async for exits without "done" or error)
        mock_ws.__aiter__.return_value = []

        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._persistent_ws = mock_ws
        service._current_queue = asyncio.Queue()

        await service._receive_loop()

        assert service._persistent_ws_broken is True
        assert await asyncio.wait_for(service._current_queue.get(), timeout=1.0) is None

    @pytest.mark.asyncio
    async def test_next_chunk_with_keepalive_times_out_and_sends_keepalive(self):
        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._KEEPALIVE_INTERVAL_S = 0.02
        service._CHUNK_TIMEOUT_S = 0.05
        service.audio_context_available = MagicMock(return_value=True)
        service._refresh_audio_context = MagicMock()

        empty_queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        with pytest.raises(TimeoutError):
            await service._next_chunk_with_keepalive(empty_queue, "ctx-timeout")

        assert service._refresh_audio_context.call_count >= 1
        assert service._refresh_audio_context.call_args_list[0].args == ("ctx-timeout",)

    @pytest.mark.asyncio
    async def test_persistent_run_tts_is_non_blocking_and_delivers_in_background(self):
        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._settings.persistent_session = True
        service.audio_context_available = MagicMock(return_value=True)
        service.append_to_audio_context = AsyncMock()
        service.remove_audio_context = AsyncMock()
        service.start_ttfb_metrics = AsyncMock()
        service.stop_ttfb_metrics = AsyncMock()
        service.start_tts_usage_metrics = AsyncMock()

        created_tasks = []

        def fake_create_task(coro, name=None):
            t = asyncio.create_task(coro, name=name)
            created_tasks.append(t)
            return t

        service.create_task = fake_create_task

        mock_ws = AsyncMock()
        mock_ws.closed = False

        async def send_str_side_effect(payload_str):
            # Simulate Rumik streaming binary audio then "done" asynchronously
            await service._current_queue.put(b"chunk-1")
            await service._current_queue.put(None)

        mock_ws.send_str = AsyncMock(side_effect=send_str_side_effect)
        service._persistent_ws = mock_ws
        service._persistent_ws_broken = False

        # run_tts must yield None immediately without blocking
        frames = []
        async for f in service.run_tts("Namaste!", "ctx-bg"):
            if f is not None:
                frames.append(f)
        assert frames == []

        service._completed_contexts.add("ctx-bg")
        await asyncio.wait_for(service._synthesis_queue.join(), timeout=2.0)
        await asyncio.sleep(0.01)

        service.append_to_audio_context.assert_awaited()
        delivered = [
            call.args[1]
            for call in service.append_to_audio_context.await_args_list
            if isinstance(call.args[1], TTSAudioRawFrame)
        ]
        assert len(delivered) == 1
        assert delivered[0].audio == b"chunk-1"
        assert delivered[0].context_id == "ctx-bg"
        service.remove_audio_context.assert_awaited_once_with("ctx-bg")

        for t in created_tasks:
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass

    @pytest.mark.asyncio
    async def test_pipeline_heartbeat_never_blocked(self):
        """Verify PipelineWorker heartbeat does not time out while Rumik TTS takes >1.5s."""
        mock_ws = AsyncMock()
        mock_ws.closed = False

        service = RumikTTSService(
            api_key="rk_test",
            aiohttp_session=MagicMock(closed=False),
            settings=RumikTTSSettings(model="muga", voice="siya", persistent_session=True),
        )

        async def slow_rumik_send(payload_str):
            await asyncio.sleep(1.5)
            await service._current_queue.put(b"\x01\x02" * 160)
            await service._current_queue.put(None)

        mock_ws.send_str = AsyncMock(side_effect=slow_rumik_send)
        service._connect_persistent_ws = AsyncMock()
        service._persistent_ws = mock_ws
        service._persistent_ws_broken = False

        audio_frames = []

        class CaptureProcessor(FrameProcessor):
            async def process_frame(self, frame, direction):
                await super().process_frame(frame, direction)
                if isinstance(frame, TTSAudioRawFrame):
                    audio_frames.append(frame)
                await self.push_frame(frame, direction)

        pipeline = Pipeline([service, CaptureProcessor()])
        heartbeat_timeouts = []

        task = PipelineTask(
            pipeline,
            params=PipelineParams(
                enable_heartbeats=True,
                heartbeats_period_secs=0.2,
                heartbeats_monitor_secs=0.6,
            ),
        )

        @task.event_handler("on_heartbeat_timeout")
        async def on_hb(t):
            heartbeat_timeouts.append(True)

        async def drive():
            await asyncio.sleep(0.1)
            await task.queue_frames(
                [
                    LLMFullResponseStartFrame(),
                    TextFrame("Namaste! "),
                    TextFrame("Main Priya bol rahi hoon."),
                    LLMFullResponseEndFrame(),
                ]
            )
            await asyncio.sleep(3.5)
            await task.queue_frames([EndFrame()])

        runner = PipelineRunner(handle_sigint=False)
        await asyncio.gather(runner.run(task), drive())

        assert heartbeat_timeouts == [], f"Unexpected heartbeat timeouts: {heartbeat_timeouts}"
        assert len(audio_frames) == 2, f"Expected 2 audio frames, got {len(audio_frames)}"

    @pytest.mark.asyncio
    async def test_cancel_barrier_discards_stale_audio_and_done(self):
        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._pending_cancels = 1
        service._cancelled_event.clear()

        next_queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        service._current_queue = next_queue

        stale_audio = MagicMock(type=aiohttp.WSMsgType.BINARY, data=b"stale_old_turn")
        stale_cancel = MagicMock(type=aiohttp.WSMsgType.TEXT, data='{"type": "cancelled"}')
        fresh_audio = MagicMock(type=aiohttp.WSMsgType.BINARY, data=b"fresh_new_turn")
        fresh_done = MagicMock(type=aiohttp.WSMsgType.TEXT, data='{"type": "done"}')

        mock_ws = AsyncMock()
        mock_ws.__aiter__.return_value = [stale_audio, stale_cancel, fresh_audio, fresh_done]
        service._persistent_ws = mock_ws

        await service._receive_loop()

        received = []
        while not next_queue.empty():
            received.append(next_queue.get_nowait())

        assert b"stale_old_turn" not in received
        # fresh_done pushes None, and finally pushes a wake-up None when the mock stream exits.
        assert received[:2] == [b"fresh_new_turn", None]
        assert service._cancelled_event.is_set()

    @pytest.mark.asyncio
    async def test_idle_timeout_is_transient_and_allows_reconnect(self):
        timeout_msg = MagicMock(type=aiohttp.WSMsgType.TEXT, data='{"type": "timeout"}')
        mock_ws = AsyncMock()
        mock_ws.__aiter__.return_value = [timeout_msg]

        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._persistent_ws = mock_ws
        service._current_queue = asyncio.Queue()

        await service._receive_loop()

        assert service._persistent_ws_broken is True
        assert service._persistent_ws_fatal is False

    @pytest.mark.asyncio
    async def test_credit_error_marks_persistent_ws_fatal(self):
        err_msg = MagicMock(
            type=aiohttp.WSMsgType.TEXT,
            data='{"error": true, "code": "insufficient_credits", "message": "No credits"}',
        )
        mock_ws = AsyncMock()
        mock_ws.__aiter__.return_value = [err_msg]

        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._persistent_ws = mock_ws
        service._current_queue = asyncio.Queue()

        await service._receive_loop()

        assert service._persistent_ws_broken is True
        assert service._persistent_ws_fatal is True
        assert "Credits exhausted" in (service._last_error or "")

    @pytest.mark.asyncio
    async def test_cancel_barrier_timeout_closes_ws_for_clean_reconnect(self):
        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        service._CANCEL_WAIT_TIMEOUT_S = 0.05
        service._pending_cancels = 1
        service._cancelled_event.clear()
        service._close_persistent_ws = AsyncMock()

        ok = await service._wait_for_cancel_barrier()

        assert ok is False
        assert service._persistent_ws_broken is True
        assert service._pending_cancels == 0
        assert service._cancelled_event.is_set()
        service._close_persistent_ws.assert_awaited_once()

    def test_mulberry_payload_omits_description_when_speaker_selected(self):
        service = RumikTTSService(
            api_key="rk_test",
            settings=RumikTTSSettings(
                model="mulberry",
                voice="siya",
                description="should be omitted",
                f0_up_key=2,
            ),
        )
        payload = service._get_ws_payload("Namaste", "mulberry")
        assert payload["speaker"] == "siya"
        assert payload["f0_up_key"] == 2
        assert "description" not in payload

    def test_mulberry_payload_keeps_description_for_custom_voice(self):
        service = RumikTTSService(
            api_key="rk_test",
            settings=RumikTTSSettings(
                model="mulberry",
                voice="custom",
                description="warm conversational female voice",
                f0_up_key=1,
            ),
        )
        payload = service._get_ws_payload("Namaste", "mulberry")
        assert payload["description"] == "warm conversational female voice"
        assert "speaker" not in payload
        assert "f0_up_key" not in payload

    def test_persistent_reconnect_uses_short_retry_and_respects_fatal_stop(self):
        service = RumikTTSService(api_key="rk_test", aiohttp_session=MagicMock())
        assert service._RECONNECT_ATTEMPTS == 2
        assert service._RECONNECT_TIMEOUT_S <= 5.0
        assert service._RECONNECT_BACKOFF_S <= 0.5
