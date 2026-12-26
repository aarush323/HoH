"""Async singleton LLM gateway (docs/LLD.md §6.2).

- Structured outputs only: `.with_structured_output(PydanticModel)` — zero
  `clean_json` string-splitting anywhere.
- Timeout/retry/backoff and model ids come from canonical ``Settings``.
- Deterministic failover chain: Groq -> Cerebras -> deterministic template
  fallback tagged `provider="template_fallback"`.
- Clients are built only when the matching API key is configured; with no
  keys the gateway never crashes — it goes straight to the template fallback.
- Real chat-model clients (or fakes exposing `with_structured_output`) can be
  injected via `clients={...}` for tests.
"""

from __future__ import annotations

import asyncio
import importlib
import random
import time
from typing import Any, Callable, Optional, Sequence

from pydantic import BaseModel

from src.core.config import get_settings
from src.core.logging import get_logger
from src.core.metrics import record_llm_call, record_llm_fallback
from src.core.resilience import CircuitBreaker, CircuitOpenError

logger = get_logger(__name__)

TEMPLATE_FALLBACK_PROVIDER = "template_fallback"


class _Unset:
    pass


_UNSET = _Unset()


class LLMUnavailableError(RuntimeError):
    """Raised only when every provider fails AND no template fallback exists."""


class LLMGateway:
    """Async gateway producing Pydantic-validated structured results.

    Usage::

        gw = LLMGateway()
        draft, provider = await gw.structured(
            DraftOutreach,
            prompt="...",
            system="You are a bank risk-ops assistant.",
            fallback=lambda: template_draft(context),
        )
    """

    def __init__(
        self,
        *,
        groq_api_key: Optional[str] | _Unset = _UNSET,
        cerebras_api_key: Optional[str] | _Unset = _UNSET,
        timeout_seconds: Optional[float] = None,
        max_retries: Optional[int] = None,
        backoff_base_seconds: Optional[float] = None,
        clients: Optional[dict[str, Any]] = None,
        breakers: Optional[dict[str, CircuitBreaker]] = None,
    ) -> None:
        settings = get_settings()
        self._circuit_config = {
            "failure_threshold": settings.circuit_breaker_failure_threshold,
            "recovery_timeout_seconds": settings.circuit_breaker_recovery_timeout_seconds,
            "half_open_max_calls": settings.circuit_breaker_half_open_max_calls,
        }
        self._breakers: dict[str, CircuitBreaker] = dict(breakers or {})
        self.timeout_seconds = (
            settings.llm_timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        self.max_retries = (
            settings.llm_max_retries if max_retries is None else max_retries
        )
        self.backoff_base_seconds = (
            settings.llm_backoff_base_seconds
            if backoff_base_seconds is None
            else backoff_base_seconds
        )
        self._temperature = settings.llm_temperature
        self._max_tokens = settings.llm_max_tokens
        self._keys = {
            "groq": settings.groq_api_key if groq_api_key is _UNSET else groq_api_key,
            "cerebras": (
                settings.cerebras_api_key if cerebras_api_key is _UNSET else cerebras_api_key
            ),
        }
        self._providers: tuple[tuple[str, str, str, str], ...] = (
            ("groq", settings.groq_model, "langchain_groq", "ChatGroq"),
            ("cerebras", settings.cerebras_model, "langchain_cerebras", "ChatCerebras"),
        )
        # Pre-injected clients (real or fake) take precedence over lazy builds.
        self._injected = dict(clients or {})
        self._clients: dict[str, Any] = {}
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Singleton access
    # ------------------------------------------------------------------
    _instance: Optional["LLMGateway"] = None

    @classmethod
    def get_instance(cls, **kwargs: Any) -> "LLMGateway":
        """Process-wide singleton (idempotent; first call wins for settings)."""
        if cls._instance is None:
            cls._instance = cls(**kwargs)
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    # ------------------------------------------------------------------
    # Client construction (lazy, guarded, only when a key is configured)
    # ------------------------------------------------------------------
    def _available_providers(self) -> list[str]:
        return [name for name, _model, _mod, _cls in self._providers if self._keys.get(name)]

    def _build_client(self, provider: str) -> Any:
        """Instantiate the provider chat client; import failures are terminal
        for that provider (logged, never raised to callers)."""
        if provider in self._injected:
            return self._injected[provider]
        if provider in self._clients:
            return self._clients[provider]
        spec = next((s for s in self._providers if s[0] == provider), None)
        if spec is None or not self._keys.get(provider):
            return None
        _name, model_id, module_path, class_name = spec
        try:
            module = importlib.import_module(module_path)
            chat_cls = getattr(module, class_name)
        except (ImportError, AttributeError) as exc:
            logger.warning(
                "llm_client_unavailable", provider=provider, error=str(exc)
            )
            self._clients[provider] = None
            return None
        try:
            client = chat_cls(
                model=model_id,
                api_key=self._keys[provider],
                timeout=self.timeout_seconds,
                max_retries=0,  # retries handled here (jittered backoff)
                temperature=self._temperature,
                max_tokens=self._max_tokens,
            )
        except (TypeError, ValueError) as exc:
            logger.warning(
                "llm_client_unavailable", provider=provider, error=str(exc)
            )
            self._clients[provider] = None
            return None
        self._clients[provider] = client
        return client

    # ------------------------------------------------------------------
    # Structured output
    # ------------------------------------------------------------------
    def _breaker_for(self, provider: str) -> CircuitBreaker:
        breaker = self._breakers.get(provider)
        if breaker is None:
            breaker = CircuitBreaker(f"llm:{provider}", **self._circuit_config)
            self._breakers[provider] = breaker
        return breaker

    async def _invoke_provider(
        self, provider: str, schema: type[BaseModel], messages: list[tuple[str, str]]
    ) -> BaseModel:
        client = await self._client_for(provider)
        if client is None:
            raise LLMUnavailableError(f"provider {provider} unavailable")
        breaker = self._breaker_for(provider)
        chain = client.with_structured_output(schema)
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            try:
                breaker.before_call()
            except CircuitOpenError:
                raise
            started = time.perf_counter()
            try:
                raw = await asyncio.wait_for(
                    chain.ainvoke(messages), timeout=self.timeout_seconds
                )
                result = raw if isinstance(raw, schema) else schema.model_validate(raw)
            except asyncio.CancelledError:
                breaker.release_probe()
                raise
            except Exception as exc:  # transient/timeouts/validation -> retry
                last_exc = exc
                breaker.record_failure()
                outcome = "timeout" if isinstance(exc, TimeoutError) else "error"
                record_llm_call(
                    provider=provider,
                    outcome=outcome,
                    seconds=time.perf_counter() - started,
                )
                if attempt < self.max_retries:
                    if breaker.state == "open":
                        breaker.before_call()
                    delay = self.backoff_base_seconds * (2**attempt) + random.uniform(0, 0.25)
                    logger.warning(
                        "llm_attempt_failed",
                        provider=provider,
                        attempt=attempt + 1,
                        outcome=outcome,
                        error=str(exc),
                        retry_delay_s=round(delay, 3),
                    )
                    await asyncio.sleep(delay)
                continue
            breaker.record_success()
            record_llm_call(
                provider=provider,
                outcome="success",
                seconds=time.perf_counter() - started,
            )
            return result
        raise LLMUnavailableError(f"provider {provider} exhausted retries: {last_exc}")

    async def _client_for(self, provider: str) -> Any:
        async with self._lock:
            return self._build_client(provider)

    async def structured(
        self,
        schema: type[BaseModel],
        prompt: str,
        *,
        system: Optional[str] = None,
        fallback: Optional[Callable[[], BaseModel] | BaseModel] = None,
        providers: Optional[Sequence[str]] = None,
    ) -> tuple[BaseModel, str]:
        """Return `(validated_pydantic_result, provider_tag)`.

        Failover: Groq -> Cerebras -> template fallback. Never raises when a
        `fallback` is supplied — the fallback is deterministic and tagged
        `template_fallback`.
        """
        messages = ([("system", system)] if system else []) + [("human", prompt)]
        chain = list(providers or self._available_providers())
        for provider in chain:
            try:
                result = await self._invoke_provider(provider, schema, messages)
                return result, provider
            except CircuitOpenError as exc:
                reason = "circuit_open"
                record_llm_fallback(provider=provider, reason=reason)
                logger.warning(
                    "llm_failover",
                    provider=provider,
                    reason=reason,
                    error=str(exc),
                    retry_after_s=round(exc.retry_after_seconds, 3),
                )
            except Exception as exc:
                reason = "timeout" if isinstance(exc, TimeoutError) else "error"
                record_llm_fallback(provider=provider, reason=reason)
                logger.warning(
                    "llm_failover",
                    provider=provider,
                    reason=reason,
                    error=str(exc),
                )
        if fallback is None:
            raise LLMUnavailableError(
                f"no LLM provider succeeded and no template fallback defined "
                f"(tried: {chain or 'none configured'})"
            )
        model = fallback if isinstance(fallback, BaseModel) else fallback()
        record_llm_call(provider=TEMPLATE_FALLBACK_PROVIDER, outcome="fallback")
        record_llm_fallback(
            provider=TEMPLATE_FALLBACK_PROVIDER,
            reason="no_provider" if not chain else "providers_failed",
        )
        logger.info(
            "llm_template_fallback",
            schema=schema.__name__,
            attempted_providers=chain,
        )
        return model, TEMPLATE_FALLBACK_PROVIDER

    def with_structured_output(
        self,
        schema: type[BaseModel],
        *,
        system: Optional[str] = None,
        fallback: Optional[Callable[[], BaseModel] | BaseModel] = None,
    ) -> Callable:
        """Return an async callable `prompt -> (result, provider)` bound to a schema."""

        async def _run(prompt: str, **kw: Any) -> tuple[BaseModel, str]:
            return await self.structured(
                schema,
                prompt,
                system=system,
                fallback=fallback,
                **kw,
            )

        return _run


def get_llm_gateway(**kwargs: Any) -> LLMGateway:
    """Module-level convenience accessor for the singleton gateway."""
    return LLMGateway.get_instance(**kwargs)
