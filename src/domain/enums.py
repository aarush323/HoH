"""Canonical domain enums and immutable domain constants.

This module is the **single source of truth** for every closed vocabulary shared
across the Early Signal platform (LLD §2.1).  Nothing in here may import from
``src.core``, ``src.storage``, ``src.ml``, ``src.api`` or any heavy third-party
package: it is imported by API routes, workers, ML bundle loading and tests
alike.

All enums subclass ``str`` so they serialize natively to JSON, compare equal to
their raw string values (``RiskTier.HIGH == "High"``) and bind directly into
PostgreSQL ``VARCHAR`` / Cassandra ``text`` columns.
"""

from __future__ import annotations

from enum import Enum

__all__ = [
    # Canonical LLD §2.1 enums
    "RiskTier",
    "Channel",
    "InterventionStatus",
    "StressType",
    "InterventionMethod",
    "Role",
    "ROLE_LEVELS",
    "role_value",
    "role_level",
    "status_value",
    "intervention_statuses",
    # Supporting closed vocabularies used by the same contracts
    "Severity",
    "ProductType",
    "CustomerSegment",
    "GeographyZone",
    "ShockType",
    "ScoringStage",
    "StageStatus",
    "VoiceSessionStatus",
    "VoiceOutcome",
    "VoiceStage",
    "VoiceRole",
    # Constants
    "PRODUCT_TYPES",
    "CUSTOMER_SEGMENTS",
    "GEOGRAPHY_ZONES",
    "SHOCK_TYPES",
    "HARD_STOP_RULES",
    "INTERVENTION_TRANSITIONS",
    "TERMINAL_INTERVENTION_STATUSES",
    "ACTIVE_INTERVENTION_STATUSES",
    "DEFAULT_SEQUENCE_WEEKS",
    "DEFAULT_MAX_VOICE_TURNS",
    "VALID_SINGLE_WORD_INTENTS",
    "ESCALATION_INTENTS",
    "ACCEPTANCE_INTENTS",
]


class RiskTier(str, Enum):
    """Cost-optimised calibrated-probability tier (LLD §5.1 / §6.1)."""

    HIGH = "High"
    MEDIUM = "Medium"
    LOW = "Low"

    @property
    def rank(self) -> int:
        """1 = Low, 2 = Medium, 3 = High (monotonic ordering helper)."""
        return _RISK_TIER_RANK[self]

    @property
    def severity(self) -> "Severity":
        """Map a risk tier onto the intervention severity vocabulary."""
        return {
            RiskTier.HIGH: Severity.HIGH,
            RiskTier.MEDIUM: Severity.MEDIUM,
            RiskTier.LOW: Severity.LOW,
        }[self]

    @classmethod
    def from_score(
        cls,
        risk_score: float,
        *,
        medium_threshold: float,
        high_threshold: float,
    ) -> "RiskTier":
        """Assign a tier from a calibrated probability using bundle thresholds.

        ``high_threshold`` is inclusive (``score >= high_thr``) and
        ``medium_threshold`` is inclusive (``score >= medium_thr``); thresholds
        are cost-based and loaded from the EWS bundle at startup, never
        hardcoded in business logic.
        """
        if not 0.0 <= medium_threshold <= high_threshold <= 1.0:
            raise ValueError(
                "expected 0 <= medium_threshold <= high_threshold <= 1, "
                f"got {medium_threshold=} {high_threshold=}"
            )
        if risk_score >= high_threshold:
            return cls.HIGH
        if risk_score >= medium_threshold:
            return cls.MEDIUM
        return cls.LOW


_RISK_TIER_RANK: dict[RiskTier, int] = {
    RiskTier.LOW: 1,
    RiskTier.MEDIUM: 2,
    RiskTier.HIGH: 3,
}


class Channel(str, Enum):
    """Outreach channel selected by the deterministic policy engine."""

    VOICE = "voice"
    WHATSAPP = "whatsapp"
    EMAIL = "email"
    NONE = "none"

    @property
    def is_dispatchable(self) -> bool:
        """True when an approved intervention can be delivered out of band."""
        return self in _DISPATCHABLE_CHANNELS

    @property
    def is_messaging(self) -> bool:
        """True for asynchronous text channels handled by the dispatch worker."""
        return self in {Channel.WHATSAPP, Channel.EMAIL}

    @property
    def requires_live_agent(self) -> bool:
        """True when the channel is a governed real-time voice session."""
        return self is Channel.VOICE


_DISPATCHABLE_CHANNELS: frozenset[Channel] = frozenset(
    {Channel.VOICE, Channel.WHATSAPP, Channel.EMAIL}
)


class InterventionStatus(str, Enum):
    """Single intervention state machine (LLD §4.2)."""

    PENDING_APPROVAL = "PENDING_APPROVAL"
    APPROVED = "APPROVED"
    IN_PROGRESS = "IN_PROGRESS"
    EXECUTED = "EXECUTED"
    FAILED = "FAILED"
    REJECTED = "REJECTED"
    HARD_STOPPED = "HARD_STOPPED"


#: Allowed atomic transitions enforced by the Postgres repository layer.
#: ``FAILED -> APPROVED`` is the explicit operator retry path; everything else
#: is forward-only so re-scoring can never resurrect a closed case.
INTERVENTION_TRANSITIONS: dict[InterventionStatus, frozenset[InterventionStatus]] = {
    InterventionStatus.PENDING_APPROVAL: frozenset(
        {InterventionStatus.APPROVED, InterventionStatus.REJECTED}
    ),
    InterventionStatus.APPROVED: frozenset({InterventionStatus.IN_PROGRESS}),
    InterventionStatus.IN_PROGRESS: frozenset(
        {InterventionStatus.EXECUTED, InterventionStatus.FAILED}
    ),
    InterventionStatus.FAILED: frozenset({InterventionStatus.APPROVED}),
    InterventionStatus.EXECUTED: frozenset(),
    InterventionStatus.REJECTED: frozenset(),
    InterventionStatus.HARD_STOPPED: frozenset(),
}

#: Statuses after which no further transition is legal.
TERMINAL_INTERVENTION_STATUSES: frozenset[InterventionStatus] = frozenset(
    status for status, allowed in INTERVENTION_TRANSITIONS.items() if not allowed
)

#: Statuses that still own an open operator workflow.
ACTIVE_INTERVENTION_STATUSES: frozenset[InterventionStatus] = frozenset(
    {
        InterventionStatus.PENDING_APPROVAL,
        InterventionStatus.APPROVED,
        InterventionStatus.IN_PROGRESS,
        InterventionStatus.FAILED,
    }
)


class StressType(str, Enum):
    """Root-cause diagnosis produced by the agentic strategist (LLD §6.3)."""

    INCOME_SHOCK = "income_shock"
    OVERSPENDING = "overspending"
    STRUCTURAL = "structural"
    DEBT_OVERLOAD = "debt_overload"


class InterventionMethod(str, Enum):
    """Relief instruments and non-relief follow-ups offered to a customer."""

    PAYMENT_HOLIDAY = "payment_holiday"
    RESTRUCTURING = "restructuring"
    FINANCIAL_COUNSELING = "financial_counseling"
    RM_CALL = "rm_call"
    MONITOR_ONLY = "monitor_only"

    @property
    def is_relief_option(self) -> bool:
        """True for methods the What-If tool can simulate as a risk reduction."""
        return self in _RELIEF_METHODS

    @property
    def is_human_contact(self) -> bool:
        """True when the method requires a live relationship manager."""
        return self is InterventionMethod.RM_CALL


_RELIEF_METHODS: frozenset[InterventionMethod] = frozenset(
    {
        InterventionMethod.PAYMENT_HOLIDAY,
        InterventionMethod.RESTRUCTURING,
        InterventionMethod.FINANCIAL_COUNSELING,
    }
)


class Role(str, Enum):
    """RBAC roles (HLD §5)."""

    ANALYST = "ANALYST"
    APPROVER = "APPROVER"
    ADMIN = "ADMIN"

    @property
    def can_approve(self) -> bool:
        """Approve / reject / retry interventions and launch voice sessions."""
        return self in {Role.APPROVER, Role.ADMIN}

    @property
    def can_replay(self) -> bool:
        """Trigger controlled telemetry replay (all authenticated roles)."""
        return True

    @property
    def can_manage_policy(self) -> bool:
        """Edit policy config, user roles, and inspect the DLQ."""
        return self is Role.ADMIN


class Severity(str, Enum):
    """Intervention urgency persisted in ``interventions.severity``."""

    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class ProductType(str, Enum):
    """Retail lending products present in the canonical telemetry dataset."""

    AUTO_LOAN = "Auto_Loan"
    BNPL = "BNPL"
    HOME_LOAN = "Home_Loan"
    PERSONAL_LOAN = "Personal_Loan"
    CREDIT_CARD = "Credit_Card"


class CustomerSegment(str, Enum):
    """Banking segment of the borrowing customer."""

    RETAIL = "Retail"
    SME = "SME"
    PREMIUM = "Premium"
    STUDENT = "Student"


class GeographyZone(str, Enum):
    """Coarse geography used by the shock-breakdown dashboard."""

    METRO = "Metro"
    URBAN = "Urban"
    SEMI_URBAN = "Semi_Urban"
    RURAL = "Rural"


class ShockType(str, Enum):
    """Externally observed life event attached to a telemetry week."""

    NONE = "none"
    MEDICAL_EMERGENCY = "medical_emergency"
    FAMILY_EMERGENCY = "family_emergency"
    JOB_LOSS = "job_loss"
    NATURAL_DISASTER = "natural_disaster"


class ScoringStage(str, Enum):
    """The 11 observable stages of the Early Signal scoring pipeline.

    Values are stable machine keys (persisted in Cassandra
    ``score_traces_by_customer.stages_json`` and streamed to the Live Ops
    inspector); ``label`` is the human-facing UI caption.
    """

    KAFKA_INGEST = "kafka_ingest"
    CASSANDRA_WINDOW = "cassandra_window"
    CAUSAL_TRENDS = "causal_trends"
    RBI_RULES = "rbi_rules"
    LIGHTGBM = "lightgbm"
    SEQUENCE_WINDOW = "sequence_window"
    ATTENTION_GRU = "attn_gru"
    META_STACKER = "meta_stacker"
    CALIBRATION = "calibration"
    POLICY_GATE = "policy_gate"
    LANGGRAPH_HITL = "langgraph_hitl"

    @property
    def label(self) -> str:
        """Human-readable stage caption for the Live Ops inspector."""
        return _STAGE_LABELS[self]

    @property
    def position(self) -> int:
        """1-based position in the canonical pipeline ordering."""
        return _STAGE_ORDER.index(self) + 1


_STAGE_ORDER: tuple[ScoringStage, ...] = (
    ScoringStage.KAFKA_INGEST,
    ScoringStage.CASSANDRA_WINDOW,
    ScoringStage.CAUSAL_TRENDS,
    ScoringStage.RBI_RULES,
    ScoringStage.LIGHTGBM,
    ScoringStage.SEQUENCE_WINDOW,
    ScoringStage.ATTENTION_GRU,
    ScoringStage.META_STACKER,
    ScoringStage.CALIBRATION,
    ScoringStage.POLICY_GATE,
    ScoringStage.LANGGRAPH_HITL,
)

_STAGE_LABELS: dict[ScoringStage, str] = {
    ScoringStage.KAFKA_INGEST: "Kafka Ingest",
    ScoringStage.CASSANDRA_WINDOW: "Cassandra 12w Seek",
    ScoringStage.CAUSAL_TRENDS: "Causal Trends",
    ScoringStage.RBI_RULES: "RBI Rules",
    ScoringStage.LIGHTGBM: "LightGBM TreeSHAP",
    ScoringStage.SEQUENCE_WINDOW: "Seq Window",
    ScoringStage.ATTENTION_GRU: "AttnGRU",
    ScoringStage.META_STACKER: "Meta-Stacker",
    ScoringStage.CALIBRATION: "Platt Calibration",
    ScoringStage.POLICY_GATE: "Policy Gate",
    ScoringStage.LANGGRAPH_HITL: "LangGraph HITL",
}


class StageStatus(str, Enum):
    """Outcome of a single traced pipeline stage."""

    OK = "ok"
    SKIPPED = "skipped"
    DEGRADED = "degraded"
    ERROR = "error"


class VoiceSessionStatus(str, Enum):
    """Lifecycle of a ``voice_sessions`` row."""

    ACTIVE = "ACTIVE"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class VoiceOutcome(str, Enum):
    """Terminal outcome persisted after a call (LLD §7.3, dynamic naming)."""

    ACCEPTED_PAYMENT_HOLIDAY = "accepted_payment_holiday"
    ACCEPTED_RESTRUCTURING = "accepted_restructuring"
    COUNSELLOR_REQUESTED = "counsellor_requested"
    RESOLVED = "resolved"
    ESCALATED = "escalated"
    NO_ANSWER = "no_answer"


class VoiceStage(str, Enum):
    """Unified dialogue stages of the voice state machine (LLD §7.3)."""

    OPENING = "opening"
    OFFER_PRESENTED = "offer_presented"
    CLARIFICATION_OR_TIPS = "clarification_or_tips"
    CLOSING = "closing"


class VoiceRole(str, Enum):
    """Speaker role in the persisted conversation transcript."""

    AGENT = "agent"
    CUSTOMER = "customer"


#: Ordered RBAC hierarchy (higher number grants everything below it).
ROLE_LEVELS: dict[str, int] = {
    Role.ANALYST.value: 1,
    Role.APPROVER.value: 2,
    Role.ADMIN.value: 3,
}


def role_value(role: object) -> str:
    """Canonical uppercase role label for enum members or raw strings."""
    if role is None:
        return ""
    return str(getattr(role, "value", role)).strip().upper()


def role_level(role: object) -> int:
    """Numeric RBAC rank; unknown roles rank ``0``."""
    return ROLE_LEVELS.get(role_value(role), 0)


def status_value(status: object) -> str:
    """Canonical uppercase intervention status label."""
    if status is None:
        return ""
    return str(getattr(status, "value", status)).strip().upper()


def intervention_statuses() -> tuple[str, ...]:
    """Valid intervention status labels in canonical order."""
    return tuple(member.value for member in InterventionStatus)


#: Canonical product vocabulary, in dataset order.
PRODUCT_TYPES: tuple[str, ...] = tuple(product.value for product in ProductType)
CUSTOMER_SEGMENTS: tuple[str, ...] = tuple(segment.value for segment in CustomerSegment)
GEOGRAPHY_ZONES: tuple[str, ...] = tuple(zone.value for zone in GeographyZone)
SHOCK_TYPES: tuple[str, ...] = tuple(shock.value for shock in ShockType)

#: Compliance hard-stop flags in **precedence order** (LLD §6.1).
#: The first active flag wins, which keeps the persisted ``hard_stop_reason``
#: deterministic when several flags are set at once.
HARD_STOP_RULES: dict[str, str] = {
    "fraud_flag": "Confirmed fraud flag",
    "legal_npa_flag": "Account under legal/NPA proceedings",
    "existing_restructuring": "Active restructuring plan in place",
    "kyc_lapsed": "KYC expired — regulatory outreach hold",
}

#: Model input history window (Cassandra DESC seek + AttnGRU window).
DEFAULT_SEQUENCE_WEEKS: int = 12

#: Hard ceiling on voice dialogue turns (LLD §7.2 ``max_turns: 6``).
DEFAULT_MAX_VOICE_TURNS: int = 6

#: Single-word ASR answers that must pass ``quality_check`` (LLD §7.3).
VALID_SINGLE_WORD_INTENTS: frozenset[str] = frozenset(
    {
        "yes",
        "yeah",
        "yep",
        "no",
        "nope",
        "ok",
        "okay",
        "sure",
        "haan",
        "nahi",
        "stop",
        "help",
        "transfer",
    }
)

#: Customer intents that must always escalate to a human, never be argued with.
ESCALATION_INTENTS: frozenset[str] = frozenset(
    {"distressed", "dispute", "request_human", "legal_threat"}
)

#: Positive acceptance intents used to derive the call outcome.
ACCEPTANCE_INTENTS: frozenset[str] = frozenset(
    {"accept_offer", "accepted", "agree", "yes", "haan"}
)
