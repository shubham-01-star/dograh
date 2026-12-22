"""Dograh's agent model adapter; MPS owns inference and provider routing."""

import asyncio
import json

import httpx
from fastapi import HTTPException
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, convert_to_openai_messages
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool

from api.constants import (
    BUILDER_PROMPT_CACHE_ENABLED,
    DEPLOYMENT_MODE,
    is_prompt_cache_disabled,
)
from api.errors.failure import extract_http_status, log_failure
from api.errors.mps import MPSUnavailableError
from api.services.mps_service_key_client import mps_service_key_client

from .errors import BuilderModelError, classify_builder_failure
from .tracing import builder_trace_metadata, record_usage

BUILDER_USAGE_CONTEXT = "workflow_builder"
_CACHE_MARK = {"type": "ephemeral"}


def mark_cache_boundaries(wire: list[dict]) -> list[dict]:
    """Mark the stable parts of the prompt so the provider can cache them.

    Three boundaries, in prompt order: the system prompt (the same for every
    conversation), the conversation's opening (written once), and the newest
    user message (everything before it was sent on an earlier call). Messages
    are appended and never rewritten, so each call reads the prefix the
    previous one wrote.
    """

    def mark(message: dict) -> None:
        content = message.get("content")
        if isinstance(content, str) and content:
            message["content"] = [
                {"type": "text", "text": content, "cache_control": _CACHE_MARK}
            ]
        elif isinstance(content, list) and content and isinstance(content[-1], dict):
            content[-1] = {**content[-1], "cache_control": _CACHE_MARK}

    users = [message for message in wire if message.get("role") == "user"]
    targets = []
    if wire and wire[0].get("role") == "system":
        targets.append(wire[0])
    if users:
        targets.append(users[0])
        if users[-1] is not users[0]:
            targets.append(users[-1])
    for message in targets:
        mark(message)
    return wire


def builder_requires_dograh_message() -> str:
    if DEPLOYMENT_MODE == "oss":
        return (
            "Agent builder runs on Dograh models. Connect your Dograh account "
            "on the Models page to use it."
        )
    return (
        "Agent builder runs on Dograh models. Add a Dograh connection on the "
        "Models page to use it."
    )


async def _resolve_builder_openai_provider(organization_id: int) -> tuple[str, str, str]:
    """Resolve (base_url, api_key, model_name) from the org's own OpenAI connection."""
    from sqlalchemy import text

    from api.db import db_client

    async with db_client.async_session() as session:
        result = await session.execute(
            text(
                """
                SELECT uuid, credentials, connection_settings
                FROM provider_connections
                WHERE organization_id = :org_id
                  AND provider = 'openai'
                  AND is_active = true
                ORDER BY id
                LIMIT 1
                """
            ),
            {"org_id": organization_id},
        )
        row = result.fetchone()
        if not row:
            raise HTTPException(
                400,
                "Agent builder requires an active OpenAI provider connection. Add one on the Provider Connections page.",
            )
        conn_uuid, creds, settings = row
        api_key = ""
        if isinstance(creds, dict):
            raw_key = creds.get("api_key")
            if isinstance(raw_key, str):
                api_key = raw_key.strip()
        if not api_key:
            raise HTTPException(
                400,
                "The active OpenAI provider connection is missing an API key.",
            )
        base_url = "https://api.openai.com/v1"
        if isinstance(settings, dict) and settings.get("base_url"):
            base_url = str(settings["base_url"]).rstrip("/")

        model_name = "gpt-4.1"
        cfg_res = await session.execute(
            text(
                """
                SELECT configuration
                FROM model_configurations
                WHERE organization_id = :org_id
                  AND is_active = true
                ORDER BY id
                LIMIT 5
                """
            ),
            {"org_id": organization_id},
        )
        for (cfg,) in cfg_res.fetchall():
            if not isinstance(cfg, dict):
                continue
            llm_cfg = cfg.get("llm") or {}
            if llm_cfg.get("provider_connection_uuid") == conn_uuid:
                candidate = (llm_cfg.get("settings") or {}).get("model")
                if isinstance(candidate, str) and candidate.strip():
                    model_name = candidate.strip()
                    break

    return base_url, api_key, model_name


async def builder_service_key(organization_id: int) -> str:
    """Resolve the org's own OpenAI API key for the agent builder (self-hosted)."""
    _, api_key, _ = await _resolve_builder_openai_provider(organization_id)
    return api_key


async def _completion_with_retry(
    *,
    base_url: str,
    api_key: str,
    model_name: str,
    messages: list[dict],
    max_tokens: int,
    tools: list[dict] | None = None,
    tool_choice: str | dict | None = None,
):
    """Call OpenAI Chat Completions directly using the org's configured provider key."""
    payload: dict = {
        "model": model_name,
        "messages": messages,
        "max_completion_tokens": min(max_tokens, 16384),
    }
    if tools:
        payload["tools"] = tools
        if model_name.startswith(("gpt-5", "gpt-6")):
            payload["reasoning_effort"] = "none"
    if tool_choice is not None:
        payload["tool_choice"] = tool_choice

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    endpoint = f"{base_url.rstrip('/')}/chat/completions"

    # Only inference is retried here; tool mutations have separate durable receipts.
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(290, connect=10)) as client:
                response = await client.post(endpoint, headers=headers, json=payload)
                response.raise_for_status()
                return response.json()
        except (httpx.HTTPError, MPSUnavailableError) as exc:
            status = extract_http_status(exc)
            transient = isinstance(exc, httpx.TransportError) or status in {
                408,
                429,
                500,
                502,
                503,
                504,
            }
            if not transient or attempt == 2:
                raise
            await asyncio.sleep(0.5 * (2**attempt))


class BuilderChatModel(BaseChatModel):
    # A tracing label. MPS's Agent Builder endpoint owns model selection.
    model_name: str = BUILDER_USAGE_CONTEXT
    max_output_tokens: int = 32000
    organization_id: int
    user_id: str

    @property
    def _llm_type(self) -> str:
        return "dograh_builder"

    def _get_ls_params(self, **kwargs):
        return {**super()._get_ls_params(**kwargs), "ls_provider": "dograh_builder"}

    def bind_tools(self, tools, **kwargs):
        return self.bind(
            tools=[convert_to_openai_tool(tool) for tool in tools], **kwargs
        )

    def _generate(self, *args, **kwargs):
        raise NotImplementedError("The builder uses async model calls")

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        # Resolve on inference from the org's own active OpenAI provider connection.
        base_url, api_key, model_name = await _resolve_builder_openai_provider(
            self.organization_id
        )
        wire = convert_to_openai_messages(messages)
        for original, converted in zip(messages, wire):
            if original.type == "ai":
                # Preserve tool_calls metadata across tool turns without non-OpenAI fields.
                saved = original.additional_kwargs.get("mps_message", {})
                if isinstance(saved, dict) and saved.get("tool_calls"):
                    converted["tool_calls"] = saved["tool_calls"]
        try:
            response = await _completion_with_retry(
                base_url=base_url,
                api_key=api_key,
                model_name=model_name,
                messages=wire,
                max_tokens=self.max_output_tokens,
                tools=kwargs.get("tools"),
                tool_choice=kwargs.get("tool_choice"),
            )
        except (httpx.HTTPError, MPSUnavailableError) as exc:
            failure = classify_builder_failure(exc)
            log_failure(
                failure,
                organization_id=self.organization_id,
                operation="workflow_builder.create_agent_builder_completion",
                **builder_trace_metadata(),
            )
            # Keep the shared code/status, but never expose upstream response
            # bodies, which can contain prompts or provider credentials.
            raise BuilderModelError(
                failure, upstream_status_code=extract_http_status(exc)
            ) from exc
        record_usage(response.get("usage"))
        choice = response["choices"][0]
        raw = choice["message"]
        if choice.get("finish_reason") == "length":
            return ChatResult(
                generations=[
                    ChatGeneration(
                        message=AIMessage(
                            content="",
                            additional_kwargs={
                                "builder_repair": "The response reached its output limit. No tools from that response executed. Use smaller exact edits instead of resending full source, and reissue complete tool arguments."
                            },
                        )
                    )
                ],
                llm_output={"usage": response.get("usage", {})},
            )
        calls = []
        for call in raw.get("tool_calls") or []:
            try:
                arguments = json.loads(call["function"]["arguments"])
                if not isinstance(arguments, dict):
                    raise TypeError("Tool arguments must be an object")
            except (ValueError, TypeError):
                return ChatResult(
                    generations=[
                        ChatGeneration(
                            message=AIMessage(
                                content="",
                                additional_kwargs={
                                    "builder_repair": "The previous tool arguments were not a valid JSON object. No tools from that response executed. Reissue the call with complete JSON arguments."
                                },
                            )
                        )
                    ],
                    llm_output={"usage": response.get("usage", {})},
                )
            calls.append(
                {
                    "id": call["id"],
                    "name": call["function"]["name"],
                    "args": arguments,
                    "type": "tool_call",
                }
            )
        extras = {
            k: v
            for k, v in raw.items()
            if k in ("tool_calls", "refusal") and v is not None
        }
        message = AIMessage(
            content=raw.get("content") or "",
            tool_calls=calls,
            additional_kwargs={"mps_message": extras},
            response_metadata={"model_name": response.get("model", self.model_name)},
        )
        return ChatResult(
            generations=[ChatGeneration(message=message)],
            llm_output={"usage": response.get("usage", {})},
        )
