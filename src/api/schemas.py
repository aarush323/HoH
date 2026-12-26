"""Strict request/response schemas for the Early Signal REST + WS gateway.

Response models intentionally keep an ``extra="allow"`` escape hatch on
pass-through repo/ML payloads (customer rows, KPIs, SHAP factors) so the API
never silently drops a column the storage/ML tiers add — while every field the
API *itself* promises is typed and required.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

__all__ = [
    "ApproveRequest",
    "ApprovalActionResponse",
    "ApprovalListResponse",
    "AuditListResponse",
    "CustomerDetailResponse",
    "CustomerListResponse",
    "DashboardShocksResponse",
    "HealthResponse",
    "IngestAcceptedResponse",
    "JourneyResponse",
    "LoginRequest",
    "MeResponse",
    "ReadyResponse",
    "RefreshRequest",
    "RejectRequest",
    "ReplayRequest",
    "ReplayResponse",
    "TokenResponse",
    "TxnAnalyzeRequest",
    "TxnAnalyzeResponse",
    "UserOut",
    "VoiceEndResponse",
    "VoiceSessionCreate",
    "VoiceSessionResponse",
    "WhatIfRequest",
    "WhatIfResponse",
]

PASSTHROUGH = ConfigDict(extra="allow", populate_by_name=True)


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=256)

    @field_validator("email")
    @classmethod
    def _normalise_email(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if "@" not in cleaned or cleaned.startswith("@") or cleaned.endswith("@"):
            raise ValueError("must be a valid email address")
        return cleaned


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    refresh_token: str = Field(min_length=8)


class UserOut(BaseModel):
    model_config = PASSTHROUGH

    id: str
    email: str
    full_name: str | None = None
    role: str
    is_active: bool = True


class MeResponse(BaseModel):
    model_config = PASSTHROUGH

    user: UserOut
    permissions: list[str] = Field(default_factory=list)


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int
    user: UserOut


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


class HealthResponse(BaseModel):
    status: Literal["ok"] = "ok"
    service: str
    version: str
    demo_mode: bool


class ReadyResponse(BaseModel):
    status: Literal["ready", "degraded"]
    checks: dict[str, Any]


# ---------------------------------------------------------------------------
# Ingest / replay
# ---------------------------------------------------------------------------


class IngestAcceptedResponse(BaseModel):
    status: Literal["accepted"] = "accepted"
    event_id: str
    correlation_id: str
    customer_id: str
    topic: str = "telemetry.weekly.raw"


class ReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["start", "stop"]
    rate: float = Field(default=5.0, gt=0, le=500)
    limit: int = Field(default=25, ge=1, le=5000)
    customer_ids: list[str] | None = None


class ReplayResponse(BaseModel):
    running: bool
    status: str
    rate: float | None = None
    limit: int | None = None
    processed: int = 0
    started_at: str | None = None
    detail: str | None = None


# ---------------------------------------------------------------------------
# Dashboard / models
# ---------------------------------------------------------------------------


class DashboardShocksResponse(BaseModel):
    model_config = PASSTHROUGH

    shocks: list[dict[str, Any]] = Field(default_factory=list)
    total_shocked_customers: int | None = None
    by_geography: list[dict[str, Any]] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Customers
# ---------------------------------------------------------------------------


class CustomerListResponse(BaseModel):
    model_config = PASSTHROUGH

    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int


class CustomerDetailResponse(BaseModel):
    model_config = PASSTHROUGH

    customer: dict[str, Any]
    compliance: dict[str, Any]
    history: list[dict[str, Any]] = Field(default_factory=list)
    latest_prediction: dict[str, Any] | None = None
    score: dict[str, Any] | None = None
    shap: list[dict[str, Any]] = Field(default_factory=list)
    attention: list[Any] = Field(default_factory=list)


class JourneyResponse(BaseModel):
    model_config = PASSTHROUGH

    customer_id: str
    read_only: bool = True
    timeline: list[dict[str, Any]] = Field(default_factory=list)
    traces: list[dict[str, Any]] = Field(default_factory=list)
    interventions: list[dict[str, Any]] = Field(default_factory=list)


class WhatIfRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    overrides: dict[str, float] = Field(default_factory=dict)
    explain_seq: bool = False
    observation_week: str | None = None

    @field_validator("overrides")
    @classmethod
    def _finite_overrides(cls, value: dict[str, float]) -> dict[str, float]:
        cleaned: dict[str, float] = {}
        for key, raw in value.items():
            name = str(key).strip()
            if not name:
                raise ValueError("override keys must be non-empty")
            try:
                number = float(raw)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"override {name!r} must be numeric") from exc
            if number != number or number in (float("inf"), float("-inf")):
                raise ValueError(f"override {name!r} must be finite")
            cleaned[name] = number
        return cleaned


class WhatIfResponse(BaseModel):
    model_config = PASSTHROUGH

    customer_id: str
    risk_before: float
    risk_after: float
    risk_delta_pct: float
    new_tier: str
    previous_tier: str | None = None
    model_version: str | None = None
    latency_ms: float
    scoring_latency_ms: float | None = None
    overrides_applied: dict[str, float] = Field(default_factory=dict)
    driver_changes: list[dict[str, Any]] = Field(default_factory=list)


class TxnAnalyzeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transactions: list[dict[str, Any]] = Field(min_length=1, max_length=5000)
    apply_to_score: bool = True
    explain_seq: bool = False
    observation_week: str | None = None


class TxnAnalyzeResponse(BaseModel):
    model_config = PASSTHROUGH

    customer_id: str
    transaction_count: int
    transactions: list[dict[str, Any]] = Field(default_factory=list)
    overrides: dict[str, float] = Field(default_factory=dict)
    score: WhatIfResponse | None = None
    latency_ms: float


# ---------------------------------------------------------------------------
# Approvals / audit
# ---------------------------------------------------------------------------


class ApprovalListResponse(BaseModel):
    model_config = PASSTHROUGH

    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int
    summary: dict[str, int] = Field(default_factory=dict)


class ApproveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    edited_message: str | None = Field(default=None, max_length=4000)
    edited_method: str | None = Field(default=None, max_length=64)
    note: str | None = Field(default=None, max_length=2000)


class RejectRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = Field(min_length=1, max_length=2000)

    @field_validator("reason")
    @classmethod
    def _require_reason(cls, value: str) -> str:
        cleaned = (value or "").strip()
        if not cleaned:
            raise ValueError("reason is required")
        return cleaned


class ApprovalActionResponse(BaseModel):
    model_config = PASSTHROUGH

    id: int | str
    status: str
    previous_status: str | None = None
    actor_id: str
    actor_role: str
    resumed: bool = False
    resume_error: str | None = None
    dispatched: bool = False
    intervention: dict[str, Any] | None = None


class AuditListResponse(BaseModel):
    model_config = PASSTHROUGH

    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int
    outcomes: dict[str, Any] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# Voice
# ---------------------------------------------------------------------------


class VoiceSessionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    intervention_id: int = Field(ge=1)
    max_turns: int = Field(default=6, ge=1, le=20)


class VoiceSessionResponse(BaseModel):
    model_config = PASSTHROUGH

    session_id: str
    intervention_id: int | str
    customer_id: str | None = None
    status: str = "ACTIVE"
    ws_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int
    ws_path: str
    max_turns: int = 6


class VoiceEndResponse(BaseModel):
    model_config = PASSTHROUGH

    session_id: str
    status: str
    intervention_status: str | None = None
    outcome: str | None = None
    duration_sec: float | None = None
