"""Canonical Pydantic v2 schemas shared by every Early Signal tier.

Contracts implemented here (LLD §2, §6):
  * :class:`TelemetryRecord46` — the exact 46-column canonical row (45 telemetry
    columns + optional training/replay label) accepted by ``/api/ingest``, Kafka
    ``telemetry.weekly.raw`` and the Cassandra feature store.
  * Scoring contracts — :class:`Attribution`, :class:`FiredRule`,
    :class:`StageTrace`, :class:`ScoreResult`.
  * Agentic/HITL contracts — :class:`CaseBrief`.
  * Voice contracts — :class:`VoiceTurn`, :class:`VoiceSummary`.
  * Policy inputs — :class:`ComplianceFlags`, :class:`PolicyRequest`.
  * What-If contracts — :class:`WhatIfRequest`, :class:`WhatIfResponse`.

Every model is strict about unknown keys (``extra="forbid"``) so schema drift is
a loud failure rather than a silently dropped feature.  Bounds are wide enough
to accept every row of ``pipeline/pre_delinquency_dataset.csv`` while still
rejecting impossible values (negative balances/amounts, flags outside ``{0,1}``,
probabilities outside ``[0, 1]``, unknown enum members).
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Annotated, Any, Literal, Mapping

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from src.domain.enums import (
    DEFAULT_MAX_VOICE_TURNS,
    DEFAULT_SEQUENCE_WEEKS,
    HARD_STOP_RULES,
    Channel,
    CustomerSegment,
    GeographyZone,
    InterventionMethod,
    ProductType,
    RiskTier,
    ScoringStage,
    Severity,
    ShockType,
    StageStatus,
    StressType,
    VoiceOutcome,
    VoiceRole,
    VoiceSessionStatus,
)

__all__ = [
    # Telemetry contract
    "TelemetryRecord46",
    "TELEMETRY_COLUMNS",
    "TELEMETRY_NUMERIC_COLUMNS",
    "STATIC_COLUMNS",
    "BEHAVIOURAL_NUMERIC_COLUMNS",
    "SHOCK_COLUMNS",
    "LABEL_COLUMN",
    "NUMERIC_FEATURES",
    "WHATIF_FEATURE_NAMES",
    # Scoring contracts
    "Attribution",
    "FiredRule",
    "StageTrace",
    "ScoreResult",
    # Customer / policy contracts
    "ComplianceFlags",
    "PolicyRequest",
    # Agentic contracts
    "CaseBrief",
    # Voice contracts
    "VoiceTurn",
    "VoiceSummary",
    # What-If contracts
    "WhatIfRequest",
    "WhatIfResponse",
]


# ---------------------------------------------------------------------------
# Canonical 46-column telemetry contract
# ---------------------------------------------------------------------------

#: 10 identity/static columns, in CSV order.
STATIC_COLUMNS: tuple[str, ...] = (
    "customer_id",
    "observation_week",
    "age",
    "customer_segment",
    "geography_zone",
    "product_type",
    "account_vintage_months",
    "emi_to_income_ratio",
    "monthly_income_inr",
    "emi_amount_inr",
)

#: The 34 behavioural numeric columns (src/ml/ews/config.BEHAVIOURAL), CSV order.
BEHAVIOURAL_NUMERIC_COLUMNS: tuple[str, ...] = (
    "salary_delay_days",
    "salary_drop_pct",
    "avg_daily_balance_inr",
    "balance_trend_pct",
    "net_cashflow_ratio",
    "savings_drawdown_pct",
    "savings_withdrawal_count",
    "utility_payment_delay_days",
    "num_bills_paid_late_last_4w",
    "discretionary_spend_inr",
    "discretionary_vs_4w_avg_pct",
    "gambling_lottery_spend_inr",
    "gambling_4w_change_pct",
    "upi_to_lending_apps_count",
    "upi_to_lending_apps_amount_inr",
    "atm_vs_4w_avg_pct",
    "auto_debit_failures",
    "credit_card_utilization_pct",
    "credit_inquiries_last_30d",
    "paying_minimum_only_flag",
    "mobile_app_logins",
    "financial_stress_queries",
    "customer_service_calls",
    "emi_due_this_week",
    "available_funds_inr",
    "emi_paid_flag",
    "emi_bounced_flag",
    "missed_emi_count_rolling",
    "balance_velocity",
    "salary_delay_delta",
    "discretionary_velocity",
    "upi_lending_delta",
    "savings_drawdown_velocity",
    "external_shock_flag",
)

#: Shock annotation columns.
SHOCK_COLUMNS: tuple[str, ...] = ("shock_type",)

#: Label column — present for training/replay, absent on live ingest.
LABEL_COLUMN: str = "will_default_next_2_4_weeks"

#: The 45 canonical telemetry columns sent on the wire (everything but label).
TELEMETRY_COLUMNS: tuple[str, ...] = STATIC_COLUMNS + BEHAVIOURAL_NUMERIC_COLUMNS + SHOCK_COLUMNS

#: Every numeric model input (static numerics + the 34 behavioural numerics).
TELEMETRY_NUMERIC_COLUMNS: tuple[str, ...] = (
    "age",
    "account_vintage_months",
    "emi_to_income_ratio",
    "monthly_income_inr",
    "emi_amount_inr",
) + BEHAVIOURAL_NUMERIC_COLUMNS

#: Feature levers a What-If request may override (numeric telemetry minus flags
#: and target-encoded week indices).
WHATIF_FEATURE_NAMES: frozenset[str] = (
    frozenset(TELEMETRY_NUMERIC_COLUMNS)
    - {
        "paying_minimum_only_flag",
        "emi_paid_flag",
        "emi_bounced_flag",
        "external_shock_flag",
    }
)

#: Backwards/forwards compatible alias used by the ML wave.
NUMERIC_FEATURES: tuple[str, ...] = TELEMETRY_NUMERIC_COLUMNS

_CUSTOMER_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$"
_EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

_IntFlag = Annotated[int, Field(ge=0, le=1, description="Binary {0,1} flag.")]
_NonNegInt = Annotated[int, Field(ge=0)]
_NonNegFloat = Annotated[float, Field(ge=0)]
_Probability = Annotated[float, Field(ge=0.0, le=1.0)]
_Percent = Annotated[float, Field(ge=0.0, le=100.0)]


class TelemetryRecord46(BaseModel):
    """One customer-week of canonical telemetry (exact CSV/LLD §3.1 contract).

    Field order is the CSV header order; :attr:`contract_columns` returns the 45
    wire columns and :attr:`model_columns` the 46 persisted columns including the
    optional training label.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    # --- Identity & static contract snapshot (10 columns) -------------------
    customer_id: str = Field(
        min_length=1,
        max_length=32,
        pattern=_CUSTOMER_ID_PATTERN,
        description="Opaque customer identifier; Kafka partition key.",
    )
    observation_week: date = Field(description="ISO week anchor date (Mondays in the EWS dataset).")
    age: Annotated[int, Field(ge=18, le=100)]
    customer_segment: CustomerSegment
    geography_zone: GeographyZone
    product_type: ProductType
    account_vintage_months: Annotated[int, Field(ge=0, le=720)]
    emi_to_income_ratio: Annotated[float, Field(ge=0.0, le=5.0)]
    monthly_income_inr: _NonNegFloat
    emi_amount_inr: _NonNegFloat

    # --- 34 behavioural telemetry columns ----------------------------------
    salary_delay_days: Annotated[float, Field(ge=-30.0, le=365.0)]
    salary_drop_pct: Annotated[float, Field(ge=-100.0, le=100.0)]
    avg_daily_balance_inr: _NonNegFloat
    balance_trend_pct: Annotated[float, Field(ge=-100.0, le=1000.0)]
    net_cashflow_ratio: Annotated[float, Field(ge=-10.0, le=10.0)]
    savings_drawdown_pct: Annotated[float, Field(ge=-100.0, le=100.0)]
    savings_withdrawal_count: Annotated[int, Field(ge=0, le=100)]
    utility_payment_delay_days: Annotated[float, Field(ge=-30.0, le=365.0)]
    num_bills_paid_late_last_4w: Annotated[int, Field(ge=0, le=20)]
    discretionary_spend_inr: _NonNegFloat
    discretionary_vs_4w_avg_pct: Annotated[float, Field(ge=-100.0, le=10_000.0)]
    gambling_lottery_spend_inr: _NonNegFloat
    gambling_4w_change_pct: Annotated[float, Field(ge=-100.0, le=10_000.0)]
    upi_to_lending_apps_count: Annotated[int, Field(ge=0, le=100)]
    upi_to_lending_apps_amount_inr: _NonNegFloat
    atm_vs_4w_avg_pct: Annotated[float, Field(ge=-100.0, le=1000.0)]
    auto_debit_failures: Annotated[int, Field(ge=0, le=50)]
    credit_card_utilization_pct: _Percent
    credit_inquiries_last_30d: Annotated[int, Field(ge=0, le=50)]
    paying_minimum_only_flag: _IntFlag
    mobile_app_logins: Annotated[int, Field(ge=0, le=1000)]
    financial_stress_queries: Annotated[int, Field(ge=0, le=100)]
    customer_service_calls: Annotated[int, Field(ge=0, le=100)]
    emi_due_this_week: _IntFlag
    available_funds_inr: _NonNegFloat
    emi_paid_flag: _IntFlag
    emi_bounced_flag: _IntFlag
    missed_emi_count_rolling: Annotated[int, Field(ge=0, le=12)]
    balance_velocity: Annotated[float, Field(ge=-1_000_000.0, le=1_000_000.0)]
    salary_delay_delta: Annotated[float, Field(ge=-365.0, le=365.0)]
    discretionary_velocity: Annotated[float, Field(ge=-1_000_000.0, le=1_000_000.0)]
    upi_lending_delta: Annotated[int, Field(ge=-100, le=100)]
    savings_drawdown_velocity: Annotated[float, Field(ge=-1000.0, le=1000.0)]
    external_shock_flag: _IntFlag

    # --- Shock annotation ---------------------------------------------------
    shock_type: ShockType = ShockType.NONE

    # --- Optional training/replay label ------------------------------------
    will_default_next_2_4_weeks: _IntFlag | None = Field(
        default=None,
        description="Supervised label; present in training/replay rows only.",
    )

    # -- contract helpers ---------------------------------------------------
    @classmethod
    def contract_columns(cls) -> tuple[str, ...]:
        """The 45 wire columns, in canonical order."""
        return TELEMETRY_COLUMNS

    @classmethod
    def model_columns(cls) -> tuple[str, ...]:
        """The 46 persisted columns (canonical order + optional label last)."""
        return TELEMETRY_COLUMNS + (LABEL_COLUMN,)

    @model_validator(mode="after")
    def _payment_flags_are_mutually_exclusive(self) -> "TelemetryRecord46":
        if self.emi_paid_flag == 1 and self.emi_bounced_flag == 1:
            raise ValueError("emi_paid_flag and emi_bounced_flag cannot both be 1")
        return self

    def to_flat_dict(self) -> dict[str, Any]:
        """Return a JSON-safe, flat mapping in canonical column order."""
        return self.model_dump(mode="json")

    def to_storage_dict(self) -> dict[str, Any]:
        """Return a Python-native mapping suitable for Cassandra/Postgres binding."""
        return self.model_dump(mode="python")

    @classmethod
    def example_row(cls) -> dict[str, Any]:
        """A complete, valid row mirroring the first CSV record (used in tests)."""
        return _example_row()


def _example_row() -> dict[str, Any]:
    """A complete, valid row mirroring the first CSV record (used in tests)."""
    return {
        "customer_id": "C00001",
        "observation_week": "2023-01-02",
        "age": 53,
        "customer_segment": "Retail",
        "geography_zone": "Semi_Urban",
        "product_type": "Auto_Loan",
        "account_vintage_months": 66,
        "emi_to_income_ratio": 0.1321,
        "monthly_income_inr": 93273.56,
        "emi_amount_inr": 12321.44,
        "salary_delay_days": 1,
        "salary_drop_pct": 4.44,
        "avg_daily_balance_inr": 197523.85,
        "balance_trend_pct": 0.0,
        "net_cashflow_ratio": 0.4374,
        "savings_drawdown_pct": 0.34,
        "savings_withdrawal_count": 1,
        "utility_payment_delay_days": 0,
        "num_bills_paid_late_last_4w": 0,
        "discretionary_spend_inr": 5945.93,
        "discretionary_vs_4w_avg_pct": 0.0,
        "gambling_lottery_spend_inr": 0.0,
        "gambling_4w_change_pct": 0.0,
        "upi_to_lending_apps_count": 0,
        "upi_to_lending_apps_amount_inr": 0.0,
        "atm_vs_4w_avg_pct": 34.46,
        "auto_debit_failures": 0,
        "credit_card_utilization_pct": 29.6,
        "credit_inquiries_last_30d": 0,
        "paying_minimum_only_flag": 0,
        "mobile_app_logins": 8,
        "financial_stress_queries": 0,
        "customer_service_calls": 0,
        "emi_due_this_week": 0,
        "available_funds_inr": 290797.41,
        "emi_paid_flag": 0,
        "emi_bounced_flag": 0,
        "missed_emi_count_rolling": 0,
        "balance_velocity": 0.0,
        "salary_delay_delta": 1,
        "discretionary_velocity": 0.0,
        "upi_lending_delta": 0,
        "savings_drawdown_velocity": 0.0,
        "external_shock_flag": 0,
        "shock_type": "none",
        "will_default_next_2_4_weeks": 0,
    }


# ---------------------------------------------------------------------------
# Compliance & policy inputs
# ---------------------------------------------------------------------------


class ComplianceFlags(BaseModel):
    """Real compliance state read from ``customers`` (never LLM-derived)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    fraud_flag: bool = False
    legal_npa_flag: bool = False
    existing_restructuring: bool = False
    kyc_lapsed: bool = False

    @classmethod
    def from_mapping(cls, row: Mapping[str, Any] | None) -> "ComplianceFlags":
        """Build flags from a DB row / dict, tolerating missing columns."""

        def as_bool(value: Any) -> bool:
            if isinstance(value, str):
                return value.strip().lower() in {"1", "true", "t", "yes", "y"}
            return bool(value)

        if not row:
            return cls()
        return cls(
            fraud_flag=as_bool(row.get("fraud_flag", False)),
            legal_npa_flag=as_bool(row.get("legal_npa_flag", False)),
            existing_restructuring=as_bool(row.get("existing_restructuring", False)),
            kyc_lapsed=as_bool(row.get("kyc_lapsed", False)),
        )

    def active_flags(self) -> tuple[str, ...]:
        """Active flag names in canonical precedence order (LLD §6.1)."""
        return tuple(name for name in HARD_STOP_RULES if getattr(self, name))

    @property
    def hard_stop_reasons(self) -> tuple[str, ...]:
        """Human-readable hard-stop reasons, in precedence order."""
        return tuple(HARD_STOP_RULES[name] for name in self.active_flags())

    @property
    def first_hard_stop_reason(self) -> str | None:
        """The deterministic reason persisted when a hard-stop fires."""
        reasons = self.hard_stop_reasons
        return reasons[0] if reasons else None

    @property
    def has_hard_stop(self) -> bool:
        """True when any compliance flag blocks outreach."""
        return bool(self.active_flags())


class PolicyRequest(BaseModel):
    """Everything the deterministic policy engine is allowed to read."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    customer_id: str = Field(min_length=1, max_length=32, pattern=_CUSTOMER_ID_PATTERN)
    observation_week: date | None = None
    risk_tier: RiskTier
    risk_score: _Probability
    product_type: ProductType
    account_vintage_months: Annotated[int, Field(ge=0, le=720)]
    missed_emi_count_rolling: Annotated[int, Field(ge=0, le=24)] = 0
    compliance: ComplianceFlags = Field(default_factory=ComplianceFlags)
    fired_rules: list["FiredRule"] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Scoring contracts
# ---------------------------------------------------------------------------


class Attribution(BaseModel):
    """One additive log-odds driver (merged TreeSHAP + Integrated Gradients)."""

    model_config = ConfigDict(extra="forbid")

    feature: str = Field(min_length=1, max_length=64)
    display_name: str | None = Field(default=None, max_length=128)
    feature_value: float | None = None
    shap_value: float | None = Field(
        default=None, description="Raw TreeSHAP contribution for the tabular model."
    )
    ig_value: float | None = Field(
        default=None, description="Integrated Gradients contribution for the AttnGRU."
    )
    log_odds_contribution: float = Field(
        description="Merged additive contribution in log-odds (positive = risk increasing)."
    )
    direction: Literal["increases_risk", "decreases_risk", "neutral"] = Field(
        default="neutral",
        description="Derived deterministically from log_odds_contribution.",
    )
    rank: Annotated[int, Field(ge=1)] | None = None

    @model_validator(mode="after")
    def _derive_direction(self) -> "Attribution":
        if self.log_odds_contribution > 0:
            self.direction = "increases_risk"
        elif self.log_odds_contribution < 0:
            self.direction = "decreases_risk"
        else:
            self.direction = "neutral"
        return self

    @property
    def abs_log_odds(self) -> float:
        """Absolute contribution, used for waterfall sizing."""
        return abs(self.log_odds_contribution)


class FiredRule(BaseModel):
    """A deterministic RBI/EWS early-warning rule that fired for this week."""

    model_config = ConfigDict(extra="forbid")

    rule_id: str = Field(min_length=1, max_length=64)
    rule_name: str = Field(min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=500)
    severity: Severity = Severity.MEDIUM
    feature: str | None = Field(default=None, max_length=64)
    observed_value: float | None = None
    threshold: float | None = None


class StageTrace(BaseModel):
    """Timing/status record for one of the 11 canonical pipeline stages."""

    model_config = ConfigDict(extra="forbid")

    stage: ScoringStage
    duration_ms: Annotated[float, Field(ge=0.0, le=600_000.0)]
    status: StageStatus = StageStatus.OK
    detail: str | None = Field(default=None, max_length=500)

    @property
    def label(self) -> str:
        """Human-readable stage caption (presentation helper, not serialized)."""
        return self.stage.label

    @property
    def position(self) -> int:
        """1-based pipeline ordering (presentation helper, not serialized)."""
        return self.stage.position


class ScoreResult(BaseModel):
    """Calibrated EWS output for one customer-week (LLD §5.1)."""

    model_config = ConfigDict(extra="forbid")

    customer_id: str = Field(min_length=1, max_length=32, pattern=_CUSTOMER_ID_PATTERN)
    observation_week: date
    week_idx: Annotated[int, Field(ge=0)] | None = None
    model_version: str = Field(min_length=1, max_length=64)
    risk_score: _Probability
    risk_tier: RiskTier
    lgb_prob: _Probability
    gru_prob: _Probability
    meta_raw_prob: _Probability | None = None
    top_factors: list[Attribution] = Field(default_factory=list)
    fired_rules: list[FiredRule] = Field(default_factory=list)
    attention_weights: list[_Probability] = Field(
        default_factory=list,
        max_length=DEFAULT_SEQUENCE_WEEKS,
        description="Per-week AttnGRU attention, chronological order.",
    )
    stages: list[StageTrace] = Field(default_factory=list)
    total_ms: float = Field(
        default=0.0,
        ge=0.0,
        description="Deterministically derived sum of stage durations.",
    )
    scored_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("scored_at")
    @classmethod
    def _require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("scored_at must be timezone-aware (UTC)")
        return value

    @model_validator(mode="after")
    def _finalise_trace(self) -> "ScoreResult":
        seen = [trace.stage for trace in self.stages]
        if len(seen) != len(set(seen)):
            raise ValueError("stages must not repeat a pipeline stage")
        self.total_ms = round(sum(trace.duration_ms for trace in self.stages), 3)
        return self


# ---------------------------------------------------------------------------
# Agentic / HITL contract
# ---------------------------------------------------------------------------


class CaseBrief(BaseModel):
    """The case summary persisted with ``PENDING_APPROVAL`` and passed to
    LangGraph ``interrupt()`` for operator review (LLD §6.3)."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    graph_thread_id: str = Field(min_length=1, max_length=128)
    customer_id: str = Field(min_length=1, max_length=32, pattern=_CUSTOMER_ID_PATTERN)
    customer_name: str | None = Field(default=None, max_length=200)
    phone_e164: str | None = Field(default=None, max_length=20, pattern=r"^\+[1-9]\d{6,14}$")
    email: str | None = Field(default=None, max_length=254, pattern=_EMAIL_PATTERN)
    observation_week: date
    risk_score: _Probability
    risk_tier: RiskTier
    model_version: str = Field(min_length=1, max_length=64)

    hard_stop: bool
    hard_stop_reason: str | None = None
    compliance: ComplianceFlags

    eligible_methods: list[InterventionMethod] = Field(default_factory=list)
    recommended_method: InterventionMethod | None = None
    channel: Channel
    severity: Severity

    stress_type: StressType | None = None
    stress_narrative: str | None = Field(default=None, max_length=4000)
    recommended_offer: str | None = Field(default=None, max_length=2000)
    outreach_message: str | None = Field(default=None, max_length=4000)
    message_tone: str | None = Field(default=None, max_length=32)

    counterfactual_risk_before: _Probability | None = None
    counterfactual_risk_after: _Probability | None = None
    counterfactual_summary: str | None = Field(default=None, max_length=2000)

    top_factors: list[Attribution] = Field(default_factory=list)
    fired_rules: list[FiredRule] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @model_validator(mode="after")
    def _hard_stop_consistency(self) -> "CaseBrief":
        if self.hard_stop and not self.hard_stop_reason:
            raise ValueError("hard_stop=True requires hard_stop_reason")
        if not self.hard_stop and self.hard_stop_reason:
            raise ValueError("hard_stop_reason provided without hard_stop=True")
        return self


# ---------------------------------------------------------------------------
# Voice contracts
# ---------------------------------------------------------------------------


class VoiceTurn(BaseModel):
    """One persisted dialogue turn with per-stage latency telemetry."""

    model_config = ConfigDict(extra="forbid")

    turn: Annotated[int, Field(ge=1, le=DEFAULT_MAX_VOICE_TURNS)]
    role: VoiceRole
    text: str = Field(min_length=1, max_length=4000)
    intent: str | None = Field(default=None, max_length=64)
    stage: str | None = Field(default=None, max_length=32)
    asr_ms: Annotated[float, Field(ge=0.0)] | None = None
    llm_ms: Annotated[float, Field(ge=0.0)] | None = None
    tts_first_byte_ms: Annotated[float, Field(ge=0.0)] | None = None
    at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class VoiceSummary(BaseModel):
    """Post-call summary written to ``voice_sessions`` (LLD §4.1, §7.2)."""

    model_config = ConfigDict(extra="forbid")

    session_id: str = Field(min_length=1, max_length=64)
    intervention_id: Annotated[int, Field(ge=1)]
    customer_id: str = Field(min_length=1, max_length=32, pattern=_CUSTOMER_ID_PATTERN)
    status: VoiceSessionStatus
    outcome: VoiceOutcome | None = None
    escalate: bool = False
    turns_taken: Annotated[int, Field(ge=0, le=DEFAULT_MAX_VOICE_TURNS)] = 0
    duration_sec: Annotated[float, Field(ge=0.0)] = 0.0
    avg_asr_ms: Annotated[float, Field(ge=0.0)] | None = None
    avg_llm_ms: Annotated[float, Field(ge=0.0)] | None = None
    avg_tts_ms: Annotated[float, Field(ge=0.0)] | None = None
    transcript: list[VoiceTurn] = Field(default_factory=list)
    started_at: datetime | None = None
    ended_at: datetime | None = None

    @model_validator(mode="after")
    def _chronology_and_escalation(self) -> "VoiceSummary":
        if self.started_at and self.ended_at and self.ended_at < self.started_at:
            raise ValueError("ended_at must not precede started_at")
        if self.outcome is VoiceOutcome.ESCALATED and not self.escalate:
            raise ValueError("outcome=escalated requires escalate=True")
        if self.turns_taken < len({turn.turn for turn in self.transcript}):
            raise ValueError("turns_taken cannot be lower than distinct transcript turns")
        return self


# ---------------------------------------------------------------------------
# What-If contracts (LLD §5.1)
# ---------------------------------------------------------------------------


class WhatIfRequest(BaseModel):
    """Editable behavioural overrides for a live counterfactual re-score."""

    model_config = ConfigDict(extra="forbid")

    overrides: dict[str, float] = Field(
        default_factory=dict,
        description="EWS feature -> replacement value. Unknown features are rejected.",
    )
    preset: InterventionMethod | None = Field(
        default=None,
        description="Optional relief preset expanded server-side by ScorerService.",
    )
    explain_seq: bool = Field(
        default=True,
        description="Include AttnGRU Integrated Gradients (disable for the <45ms path).",
    )

    @field_validator("overrides")
    @classmethod
    def _validate_overrides(cls, value: dict[str, float]) -> dict[str, float]:
        unknown = sorted(set(value) - WHATIF_FEATURE_NAMES)
        if unknown:
            raise ValueError(
                f"unknown or non-overridable feature(s): {', '.join(unknown)}"
            )
        for feature, number in value.items():
            if number != number or number in (float("inf"), float("-inf")):
                raise ValueError(f"override for {feature!r} must be a finite number")
        return value

    @model_validator(mode="after")
    def _preset_must_be_relief_or_monitor(self) -> "WhatIfRequest":
        if self.preset is InterventionMethod.RM_CALL:
            raise ValueError("rm_call is a human contact, not a What-If relief preset")
        return self


class WhatIfResponse(BaseModel):
    """Counterfactual result returned by ``POST /api/customers/{id}/score/what-if``."""

    model_config = ConfigDict(extra="forbid")

    customer_id: str = Field(min_length=1, max_length=32, pattern=_CUSTOMER_ID_PATTERN)
    observation_week: date
    risk_before: _Probability
    risk_after: _Probability
    risk_delta_pct: float | None = Field(
        default=None,
        description="Relative change in percent: (after-before)/before*100.",
    )
    tier_before: RiskTier
    tier_after: RiskTier
    applied_overrides: dict[str, float] = Field(default_factory=dict)
    top_factors: list[Attribution] = Field(default_factory=list)
    latency_ms: Annotated[float, Field(ge=0.0)] | None = None

    @model_validator(mode="after")
    def _fill_delta(self) -> "WhatIfResponse":
        if self.risk_delta_pct is None:
            if self.risk_before > 0:
                self.risk_delta_pct = round(
                    (self.risk_after - self.risk_before) / self.risk_before * 100.0, 4
                )
            else:
                self.risk_delta_pct = 0.0 if self.risk_after == 0 else None
        return self

    @property
    def improved(self) -> bool:
        """True when the simulated intervention lowers calibrated risk."""
        return self.risk_after < self.risk_before


# ``PolicyRequest`` is declared with a forward reference to ``FiredRule`` (a
# scoring contract defined later in this module); resolve it once at import.
PolicyRequest.model_rebuild()
