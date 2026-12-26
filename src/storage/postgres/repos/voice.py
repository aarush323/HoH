"""Voice sessions repo (LLD §4.1 voice_sessions, §7.1 lifecycle)."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.postgres.tables import voice_sessions

ACTIVE = "ACTIVE"
COMPLETED = "COMPLETED"
FAILED = "FAILED"
CANCELLED = "CANCELLED"


async def create_session(
    session: AsyncSession,
    customer_id: str,
    intervention_id: int | None = None,
    *,
    session_id: uuid.UUID | None = None,
    max_turns: int = 6,
    commit: bool = True,
) -> Any:
    """Insert a new ACTIVE voice session (call start). Caller must have already
    claimed the intervention APPROVED -> IN_PROGRESS atomically."""
    stmt = (
        voice_sessions.insert()
        .values(
            session_id=session_id or uuid.uuid4(),
            intervention_id=intervention_id,
            customer_id=str(customer_id),
            status=ACTIVE,
            escalate=False,
            turns_taken=0,
            max_turns=int(max_turns),
            transcript=[],
        )
        .returning(voice_sessions)
    )
    row = (await session.execute(stmt)).mappings().one()
    if commit:
        await session.commit()
    return row


async def get(session: AsyncSession, session_id: uuid.UUID | str, commit: bool = True) -> Any | None:
    return (await session.execute(
        select(voice_sessions).where(voice_sessions.c.session_id == session_id)
    )).mappings().first()


async def get_active_by_intervention(session: AsyncSession, intervention_id: int,
                                     commit: bool = True) -> Any | None:
    """The ACTIVE session for an intervention, if any (409 guard for double-start)."""
    return (await session.execute(
        select(voice_sessions)
        .where(voice_sessions.c.intervention_id == int(intervention_id))
        .where(voice_sessions.c.status == ACTIVE)
        .order_by(voice_sessions.c.started_at.desc())
        .limit(1)
    )).mappings().first()


async def update_progress(
    session: AsyncSession,
    session_id: uuid.UUID | str,
    *,
    turns_taken: int | None = None,
    avg_asr_ms: float | None = None,
    avg_llm_ms: float | None = None,
    avg_tts_ms: float | None = None,
    transcript: list | dict | None = None,
    commit: bool = True,
) -> Any | None:
    """Persist rolling per-turn metrics / transcript (used after each turn)."""
    changes: dict[str, Any] = {}
    if turns_taken is not None:
        changes["turns_taken"] = int(turns_taken)
    if avg_asr_ms is not None:
        changes["avg_asr_ms"] = float(avg_asr_ms)
    if avg_llm_ms is not None:
        changes["avg_llm_ms"] = float(avg_llm_ms)
    if avg_tts_ms is not None:
        changes["avg_tts_ms"] = float(avg_tts_ms)
    if transcript is not None:
        changes["transcript"] = transcript
    if not changes:
        return await get(session, session_id)
    stmt = (
        voice_sessions.update()
        .where(voice_sessions.c.session_id == session_id)
        .values(**changes)
        .returning(voice_sessions)
    )
    row = (await session.execute(stmt)).mappings().first()
    if commit:
        await session.commit()
    return row


async def end_session(
    session: AsyncSession,
    session_id: uuid.UUID | str,
    *,
    status: str = COMPLETED,
    outcome: str | None = None,
    escalate: bool | None = None,
    turns_taken: int | None = None,
    duration_sec: float | None = None,
    avg_asr_ms: float | None = None,
    avg_llm_ms: float | None = None,
    avg_tts_ms: float | None = None,
    transcript: list | dict | None = None,
    commit: bool = True,
) -> Any | None:
    """Terminate a call cleanly (status COMPLETED/FAILED/CANCELLED + metrics)."""
    changes: dict[str, Any] = {
        "status": status,
        "ended_at": func.now(),
    }
    if outcome is not None:
        changes["outcome"] = outcome
    if escalate is not None:
        changes["escalate"] = bool(escalate)
    if turns_taken is not None:
        changes["turns_taken"] = int(turns_taken)
    if duration_sec is not None:
        changes["duration_sec"] = float(duration_sec)
    if avg_asr_ms is not None:
        changes["avg_asr_ms"] = float(avg_asr_ms)
    if avg_llm_ms is not None:
        changes["avg_llm_ms"] = float(avg_llm_ms)
    if avg_tts_ms is not None:
        changes["avg_tts_ms"] = float(avg_tts_ms)
    if transcript is not None:
        changes["transcript"] = transcript

    stmt = (
        voice_sessions.update()
        .where(voice_sessions.c.session_id == session_id)
        .values(**changes)
        .returning(voice_sessions)
    )
    row = (await session.execute(stmt)).mappings().first()
    if commit:
        await session.commit()
    return row


async def list_sessions(
    session: AsyncSession,
    *,
    customer_id: str | None = None,
    status: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> list[Any]:
    stmt = select(voice_sessions)
    if customer_id:
        stmt = stmt.where(voice_sessions.c.customer_id == str(customer_id))
    if status:
        stmt = stmt.where(voice_sessions.c.status == str(status).upper())
    rows = (await session.execute(
        stmt.order_by(voice_sessions.c.started_at.desc()).limit(int(limit)).offset(int(offset))
    )).mappings().all()
    return list(rows)
