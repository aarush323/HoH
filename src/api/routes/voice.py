"""``/api/voice/*`` + ``WS /ws/voice/{session_id}`` (LLD §7).

Lifecycle contract enforced here:

1. ``POST /api/voice/sessions`` (APPROVER+) performs an **atomic**
   ``APPROVED -> IN_PROGRESS`` transition in Postgres.  A case that is not
   ``APPROVED`` fails with ``409`` — the database, not the API process, is the
   lock, so this is correct across pods.
2. Only then is the ``voice_sessions`` row inserted and a short-lived,
   session-scoped ``ws_token`` (5m) minted.
3. ``WS /ws/voice/{session_id}?token=...`` validates the token, builds one
   isolated :class:`src.voice.session.VoiceSession` bound to that socket's
   ``send`` callback, and feeds raw frames into it.  The session object is
   never shared between connections.
"""

from __future__ import annotations

import asyncio
import calendar
import json
from datetime import date
from typing import Any, Mapping

from fastapi import APIRouter, Depends, Query, Request, WebSocket, WebSocketDisconnect

from .._compat import (
    get_logger,
    import_optional,
    is_awaitable,
    jsonify,
    setting,
    status_value,
    to_dict,
)
from ..auth import Principal, create_ws_token, decode_token, principal_from_claims, require_role
from ..deps import (
    get_app_settings,
    get_interventions_repo,
    get_voice_repo,
    get_voice_session_factory,
    resolve,
)
from ..errors import ApiError, Conflict, NotFound, ServiceUnavailable
from ..metrics import WS_VOICE_SESSIONS
from ..schemas import VoiceEndResponse, VoiceSessionCreate, VoiceSessionResponse
from ..scoring import call_method

router = APIRouter(prefix="/api/voice", tags=["voice"])
ws_router = APIRouter(tags=["voice"])

_log = get_logger("src.api.voice")

DEFAULT_MAX_TURNS = 6


def _resolve_collaborator(websocket: WebSocket, name: str) -> Any:
    """Resolve a lazily-wired collaborator the same way HTTP routes do."""

    state = websocket.app.state
    existing = getattr(state, name, None)
    if existing is not None:
        return existing
    try:
        return resolve(websocket, name)
    except Exception:  # noqa: BLE001 - context is best effort
        return None


# ---------------------------------------------------------------------------
# lifecycle endpoints
# ---------------------------------------------------------------------------


async def _load_intervention(repo: Any, intervention_id: int) -> dict[str, Any]:
    try:
        result, _ = await call_method(
            repo,
            ("get", "get_by_id", "fetch", "get_intervention"),
            intervention_id=intervention_id,
            id=intervention_id,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention lookup failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    row = to_dict(result)
    if not row:
        raise NotFound("Intervention not found", detail={"intervention_id": intervention_id})
    return row


async def _transition(
    repo: Any,
    intervention_id: int,
    *,
    from_status: list[str],
    to_status: str,
    principal: Principal,
) -> dict[str, Any] | None:
    """Atomic conditional transition; ``None`` == lost the race."""

    available = {
        "intervention_id": intervention_id,
        "id": intervention_id,
        "from_status": list(from_status),
        "from_statuses": list(from_status),
        "allowed_from": list(from_status),
        "allowed": list(from_status),
        "to_status": to_status,
        "new_status": to_status,
        "target_status": to_status,
        "actor_id": principal.user_id,
        "actor": principal.user_id,
        "actor_role": principal.role,
        "role": principal.role,
    }
    try:
        result, _ = await call_method(
            repo,
            ("transition", "atomic_transition", "transition_status", "update_status"),
            **available,
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Intervention state transition failed",
            detail={"intervention_id": intervention_id, "error": repr(exc)},
        ) from exc
    if result is None or result is False:
        return None
    return to_dict(result) or None


@router.post("/sessions", status_code=201, response_model=VoiceSessionResponse)
async def create_voice_session(
    body: VoiceSessionCreate,
    request: Request,
    interventions_repo: Any = Depends(get_interventions_repo),
    voice_repo: Any = Depends(get_voice_repo),
    principal: Principal = Depends(require_role("APPROVER")),
) -> VoiceSessionResponse:
    """Atomically claim an APPROVED case and mint a scoped voice token."""

    settings = get_app_settings(request)
    intervention = await _load_intervention(interventions_repo, body.intervention_id)
    current_status = status_value(intervention.get("status"))

    if current_status != "APPROVED":
        raise Conflict(
            "Only APPROVED interventions can start a voice session",
            detail={
                "intervention_id": body.intervention_id,
                "current_status": current_status,
            },
        )

    claimed = await _transition(
        interventions_repo,
        body.intervention_id,
        from_status=["APPROVED"],
        to_status="IN_PROGRESS",
        principal=principal,
    )
    if claimed is None:
        raise Conflict(
            "Intervention was already claimed by another operator",
            detail={"intervention_id": body.intervention_id},
        )

    customer_id = str(
        claimed.get("customer_id") or intervention.get("customer_id") or ""
    ) or None

    try:
        created, _ = await call_method(
            voice_repo,
            ("create_session", "create", "insert_session", "start_session"),
            intervention_id=body.intervention_id,
            customer_id=customer_id,
            status="ACTIVE",
            max_turns=body.max_turns,
        )
    except Exception as exc:  # noqa: BLE001 - roll the claim back, then 503
        await _release_claim(interventions_repo, body.intervention_id, principal)
        raise ServiceUnavailable(
            "Voice session could not be persisted", detail={"error": repr(exc)}
        ) from exc

    row = to_dict(created)
    session_id = str(row.get("session_id") or row.get("id") or "")
    if not session_id:
        await _release_claim(interventions_repo, body.intervention_id, principal)
        raise ServiceUnavailable("Voice repository returned no session_id")

    ttl = int(
        setting(
            settings,
            "ws_token_expire_seconds",
            "ws_token_ttl_seconds",
            default=300,
        )
        or 300
    )
    ws_token = create_ws_token(
        session_id,
        principal.user_id,
        principal.role,
        settings=settings,
        ttl_seconds=ttl,
    )

    _log.info(
        "voice_session_created",
        session_id=session_id,
        intervention_id=body.intervention_id,
        actor=principal.user_id,
    )
    return VoiceSessionResponse(
        session_id=session_id,
        intervention_id=body.intervention_id,
        customer_id=customer_id,
        status=str(row.get("status") or "ACTIVE"),
        ws_token=ws_token,
        expires_in=ttl,
        ws_path=f"/ws/voice/{session_id}",
        max_turns=int(row.get("max_turns") or body.max_turns or DEFAULT_MAX_TURNS),
        started_at=row.get("started_at"),
    )


async def _release_claim(repo: Any, intervention_id: int, principal: Principal) -> None:
    try:
        await _transition(
            repo,
            intervention_id,
            from_status=["IN_PROGRESS"],
            to_status="APPROVED",
            principal=principal,
        )
    except Exception:  # noqa: BLE001 - best-effort compensation
        _log.warning("voice_claim_rollback_failed", intervention_id=intervention_id)


@router.post("/sessions/{session_id}/end", response_model=VoiceEndResponse)
async def end_voice_session(
    session_id: str,
    request: Request,
    voice_repo: Any = Depends(get_voice_repo),
    interventions_repo: Any = Depends(get_interventions_repo),
    principal: Principal = Depends(require_role("APPROVER")),
) -> VoiceEndResponse:
    """Terminate an active call and settle the intervention to EXECUTED."""

    try:
        ended, _ = await call_method(
            voice_repo,
            ("end_session", "complete_session", "finish_session", "update_session"),
            session_id=session_id,
            status="COMPLETED",
        )
    except ServiceUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001
        raise ServiceUnavailable(
            "Voice session could not be closed",
            detail={"session_id": session_id, "error": repr(exc)},
        ) from exc

    row = to_dict(ended)
    if not row:
        raise NotFound("Voice session not found", detail={"session_id": session_id})

    intervention_id = row.get("intervention_id")
    intervention_status = None
    if intervention_id is not None:
        try:
            settled = await _transition(
                interventions_repo,
                int(intervention_id),
                from_status=["IN_PROGRESS"],
                to_status="EXECUTED",
                principal=principal,
            )
            if settled is not None:
                intervention_status = status_value(settled.get("status")) or "EXECUTED"
        except Exception:  # noqa: BLE001 - call already closed; report honestly
            intervention_status = None

    return VoiceEndResponse(
        session_id=str(row.get("session_id") or session_id),
        status=str(row.get("status") or "COMPLETED"),
        intervention_status=intervention_status,
        outcome=row.get("outcome"),
        duration_sec=row.get("duration_sec"),
        turns_taken=row.get("turns_taken"),
        ended_at=row.get("ended_at"),
    )


# ---------------------------------------------------------------------------
# WebSocket bridge
# ---------------------------------------------------------------------------


class _VoiceSessionBridge:
    """Normalises the real ``VoiceSession`` (and test doubles) for the socket."""

    _TEXT_HANDLERS = ("handle_text_turn", "handle_text", "text_turn", "process_text", "respond")
    _AUDIO_HANDLERS = ("handle_binary_frame", "handle_audio", "audio_chunk", "process_audio")
    _BARGE_HANDLERS = ("handle_barge_in", "barge_in", "interrupt")
    _HANGUP_HANDLERS = ("handle_hangup", "hangup", "close", "stop")

    def __init__(self, session: Any) -> None:
        self.session = session

    @property
    def ended(self) -> bool:
        return bool(getattr(self.session, "ended", False))

    async def _invoke(self, names: tuple[str, ...], *args: Any) -> bool:
        for name in names:
            method = getattr(self.session, name, None)
            if not callable(method):
                continue
            try:
                result = method(*args) if args else method()
                if is_awaitable(result):
                    await result
            except Exception as exc:  # noqa: BLE001 - one bad turn must not kill the call
                _log.warning("voice_bridge_call_failed", method=name, error=repr(exc))
            return True
        return False

    async def start(self) -> None:
        await self._invoke(("start", "open", "greeting", "begin"))

    async def feed(self, raw: Any) -> None:
        """Feed one raw WebSocket message (bytes PCM or JSON text)."""

        dispatcher = getattr(self.session, "handle_message", None)
        if callable(dispatcher):
            result = dispatcher(raw)
            if is_awaitable(result):
                await result
            return

        if isinstance(raw, (bytes, bytearray)):
            await self._invoke(self._AUDIO_HANDLERS, bytes(raw))
            return

        frame: dict[str, Any] = {}
        if isinstance(raw, str):
            try:
                parsed = json.loads(raw)
                frame = parsed if isinstance(parsed, dict) else {}
            except json.JSONDecodeError:
                frame = {"type": "text_turn", "text": raw}

        kind = str(frame.get("type") or "")
        if kind in {"text_turn", "text", "user_text"}:
            await self._invoke(self._TEXT_HANDLERS, str(frame.get("text") or ""))
        elif kind == "barge_in":
            await self._invoke(self._BARGE_HANDLERS)
        elif kind == "hangup":
            await self.hangup()

    async def hangup(self) -> None:
        await self._invoke(self._HANGUP_HANDLERS)

    async def finish(self, *, reason: str = "client") -> dict[str, Any]:
        end = getattr(self.session, "end", None)
        if callable(end):
            try:
                try:
                    result = end(reason=reason)
                except TypeError:
                    result = end()
                if is_awaitable(result):
                    result = await result
                if isinstance(result, Mapping):
                    return dict(result)
            except Exception as exc:  # noqa: BLE001
                _log.warning("voice_bridge_end_failed", error=repr(exc))
        return self.summary()

    def summary(self) -> dict[str, Any]:
        summariser = getattr(self.session, "summary", None)
        if callable(summariser):
            try:
                value = summariser()
                if isinstance(value, Mapping):
                    return dict(value)
            except Exception:  # noqa: BLE001
                pass
        return {}


def _spoken_date(value: Any) -> str | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = date.fromisoformat(raw[:10])
    except ValueError:
        return raw
    return f"{parsed.day} {calendar.month_name[parsed.month]} {parsed.year}"


def _build_context(
    *,
    session_id: str,
    session_row: dict[str, Any],
    intervention: dict[str, Any],
    customer: dict[str, Any],
    max_turns: int,
) -> Any:
    """Build the ``CallContext`` the voice engine needs (LLD §7.3)."""

    module = import_optional("src.voice.state_machine")
    if module is None or not hasattr(module, "CallContext"):
        raise ServiceUnavailable("src.voice.state_machine is not available")

    method = str(
        intervention.get("recommended_method")
        or session_row.get("recommended_method")
        or "payment_holiday"
    )
    describe = getattr(module, "default_offer_detail", None)
    detail = (
        str(describe(method))
        if callable(describe)
        else "a plan to help you manage your upcoming payment"
    )
    if len(detail) > 400:
        detail = detail[:400].rsplit(" ", 1)[0] + "..."

    intervention_id = intervention.get("id") or session_row.get("intervention_id")

    return module.CallContext(
        customer_name=str(customer.get("full_name") or "there"),
        offer_method=method,
        offer_detail=detail,
        offer_facts=(),
        payment_date=_spoken_date(intervention.get("observation_week")),
        max_turns=int(max_turns),
        intervention_id=str(intervention_id) if intervention_id is not None else None,
    )


def _send_json_event(payload: Any) -> dict[str, Any]:
    if hasattr(payload, "model_dump"):
        try:
            return dict(payload.model_dump(mode="json"))
        except TypeError:  # pragma: no cover - pydantic v1 style
            return dict(payload.model_dump())
    if isinstance(payload, Mapping):
        return dict(payload)
    return {"type": "agent_text", "text": str(payload)}


@ws_router.websocket("/ws/voice/{session_id}")
async def voice_websocket(
    websocket: WebSocket,
    session_id: str,
    token: str | None = Query(default=None),
) -> None:
    """Bidirectional streaming voice session validated by a scoped ``ws_token``."""

    state = websocket.app.state
    settings = getattr(state, "settings", None) or get_app_settings(websocket)

    if not token:
        await websocket.close(code=4401)
        return

    try:
        claims = decode_token(
            token,
            settings=settings,
            expected_type="ws",
            session_id=session_id,
        )
        principal = principal_from_claims(claims)
    except ApiError as exc:
        await websocket.close(code=4401 if exc.status_code == 401 else 4403)
        return
    except Exception:  # noqa: BLE001
        await websocket.close(code=4401)
        return

    voice_repo = _resolve_collaborator(websocket, "voice_repo")
    session_row: dict[str, Any] = {}
    intervention: dict[str, Any] = {}
    customer: dict[str, Any] = {}
    max_turns = int(setting(settings, "voice_max_turns", default=DEFAULT_MAX_TURNS) or DEFAULT_MAX_TURNS)

    if voice_repo is not None:
        getter = getattr(voice_repo, "get_session", None) or getattr(voice_repo, "get", None)
        if callable(getter):
            try:
                row = getter(session_id)
                if is_awaitable(row):
                    row = await row
                session_row = to_dict(row)
            except Exception:  # noqa: BLE001 - lookup failure is not an auth failure
                session_row = {}
            if not session_row:
                await websocket.close(code=4404)
                return
            max_turns = int(session_row.get("max_turns") or max_turns)

    intervention_id = session_row.get("intervention_id")
    interventions_repo = _resolve_collaborator(websocket, "interventions_repo")
    if intervention_id is not None and interventions_repo is not None:
        try:
            loaded = await _load_intervention(interventions_repo, int(intervention_id))
            intervention = loaded
        except Exception:  # noqa: BLE001 - context is best effort
            intervention = {}

    customer_id = session_row.get("customer_id") or intervention.get("customer_id")
    customers_repo = _resolve_collaborator(websocket, "customers_repo")
    if customer_id and customers_repo is not None:
        try:
            fetched = customers_repo.get(customer_id=customer_id)
            if is_awaitable(fetched):
                fetched = await fetched
            customer = to_dict(fetched)
        except Exception:  # noqa: BLE001
            customer = {}

    factory = get_voice_session_factory(websocket)
    if factory is None:
        _log.error("voice_session_factory_unavailable", session_id=session_id)
        await websocket.close(code=1011)
        return

    try:
        context = _build_context(
            session_id=session_id,
            session_row=session_row,
            intervention=intervention,
            customer=customer,
            max_turns=max_turns,
        )
    except Exception as exc:  # noqa: BLE001
        _log.error("voice_context_build_failed", session_id=session_id, error=repr(exc))
        await websocket.close(code=1011)
        return

    send_lock = asyncio.Lock()
    closed = False
    call_ended_sent = False

    async def _send(payload: Any) -> None:
        nonlocal closed, call_ended_sent
        if closed:
            return
        try:
            async with send_lock:
                if isinstance(payload, (bytes, bytearray)):
                    await websocket.send_bytes(bytes(payload))
                    return
                event = _send_json_event(payload)
                if event.get("type") == "call_ended":
                    call_ended_sent = True
                await websocket.send_json(jsonify(event))
        except Exception:  # noqa: BLE001 - client vanished mid-stream
            closed = True

    from ..scoring import call_supported

    try:
        session = call_supported(
            factory,
            session_id=session_id,
            context=context,
            send=_send,
            max_turns=max_turns,
            intervention=intervention or None,
            customer=customer or None,
            customer_id=customer_id,
        )
    except Exception as exc:  # noqa: BLE001
        _log.error("voice_session_construct_failed", session_id=session_id, error=repr(exc))
        await websocket.close(code=1011)
        return

    bridge = _VoiceSessionBridge(session)
    await websocket.accept()

    if WS_VOICE_SESSIONS is not None:  # pragma: no cover - metric only
        WS_VOICE_SESSIONS.inc()

    summary: dict[str, Any] = {}
    try:
        await bridge.start()
        while not closed:
            if bridge.ended:
                break
            message = await websocket.receive()
            if message.get("type") == "websocket.disconnect":
                break
            raw = message.get("text")
            if raw is None:
                raw = message.get("bytes")
            if raw is None:
                continue
            await bridge.feed(raw)
    except WebSocketDisconnect:
        pass
    except asyncio.CancelledError:  # pragma: no cover - server shutdown
        raise
    except Exception as exc:  # noqa: BLE001 - never leak a stack trace to the client
        _log.warning("voice_ws_error", session_id=session_id, error=repr(exc))
        await _send(
            {
                "type": "error",
                "code": "internal_error",
                "message": "voice session failed",
                "recoverable": False,
            }
        )
    finally:
        summary = await bridge.finish(reason="hangup" if bridge.ended else "disconnect")
        if not call_ended_sent and bridge.ended and not closed:
            await _send({"type": "call_ended", **jsonify(summary)})
        closed = True
        await _persist_session(state, session_id, summary, principal)
        if WS_VOICE_SESSIONS is not None:  # pragma: no cover - metric only
            WS_VOICE_SESSIONS.dec()


async def _persist_session(
    state: Any, session_id: str, summary: dict[str, Any], principal: Principal
) -> None:
    """Persist transcript/outcome and settle the intervention after a call."""

    voice_repo = getattr(state, "voice_repo", None)
    if voice_repo is None:
        return

    latency = summary.get("avg_latency_ms") or {}
    payload = {
        "session_id": session_id,
        "status": "COMPLETED" if summary else "CANCELLED",
        "outcome": summary.get("outcome"),
        "escalate": summary.get("escalate"),
        "turns_taken": summary.get("turns_taken"),
        "duration_sec": summary.get("duration_sec"),
        "avg_asr_ms": latency.get("asr_ms") or summary.get("avg_asr_ms"),
        "avg_llm_ms": latency.get("llm_ms") or summary.get("avg_llm_ms"),
        "avg_tts_ms": latency.get("tts_first_byte_ms") or summary.get("avg_tts_ms"),
        "transcript": summary.get("transcript") or summary.get("history"),
    }
    payload = {key: value for key, value in payload.items() if value is not None}

    try:
        ended, _ = await call_method(
            voice_repo,
            ("end_session", "complete_session", "finish_session", "update_session"),
            **payload,
        )
        row = to_dict(ended)
    except Exception as exc:  # noqa: BLE001
        _log.warning("voice_session_persist_failed", session_id=session_id, error=repr(exc))
        return

    intervention_id = row.get("intervention_id")
    interventions_repo = getattr(state, "interventions_repo", None)
    if intervention_id is None or interventions_repo is None:
        return
    try:
        await _transition(
            interventions_repo,
            int(intervention_id),
            from_status=["IN_PROGRESS"],
            to_status="EXECUTED",
            principal=principal,
        )
    except Exception as exc:  # noqa: BLE001
        _log.warning(
            "voice_intervention_settle_failed",
            intervention_id=intervention_id,
            error=repr(exc),
        )
