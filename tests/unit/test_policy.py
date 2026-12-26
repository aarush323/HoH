"""Wave 0 contract tests: deterministic policy + canonical telemetry schema.

Coverage (SWARM_PLAN.md Wave 0 gate):
  * all four compliance hard-stops, including multi-flag precedence;
  * the eligibility matrix and its deterministic ordering;
  * channel-routing boundaries for HIGH / MEDIUM / LOW / none;
  * ``TelemetryRecord46`` validation against the real CSV header;
  * Kafka envelope / topic contracts and typed config defaults.

These tests must stay pure (no Docker, no network, no LLM).
"""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.domain.enums import (
    HARD_STOP_RULES,
    Channel,
    InterventionMethod,
    InterventionStatus,
    ProductType,
    RiskTier,
    Role,
    ScoringStage,
    Severity,
    StressType,
    VoiceOutcome,
)
from src.domain.events import (
    ALL_TOPICS,
    SCHEMA_VERSION,
    TOPIC_DLQ,
    TOPIC_INTERVENTIONS,
    TOPIC_RISK_SCORED,
    TOPIC_SPEC_BY_NAME,
    TOPIC_TELEMETRY_RAW,
    DLQEnvelope,
    InterventionEvent,
    RiskScoredEvent,
    TelemetryEvent,
    decode_envelope,
    encode_envelope,
    kafka_headers,
    partition_key,
)
from src.domain.policy import POLICY_VERSION, PolicyDecision, PolicyEngine
from src.domain.schemas import (
    LABEL_COLUMN,
    TELEMETRY_COLUMNS,
    Attribution,
    ComplianceFlags,
    FiredRule,
    PolicyRequest,
    ScoreResult,
    StageTrace,
    TelemetryRecord46,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CSV_PATH = REPO_ROOT / "pipeline" / "pre_delinquency_dataset.csv"
WEEK = date(2023, 1, 2)


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------
def make_request(**overrides) -> PolicyRequest:
    """A representative HIGH-tier EMI case; override any field per test."""
    values = {
        "customer_id": "C00001",
        "observation_week": WEEK,
        "risk_tier": RiskTier.HIGH,
        "risk_score": 0.82,
        "product_type": ProductType.AUTO_LOAN,
        "account_vintage_months": 48,
        "missed_emi_count_rolling": 2,
        "compliance": ComplianceFlags(),
        "fired_rules": [],
    }
    values.update(overrides)
    return PolicyRequest(**values)


def fired_rule(rule_id: str = "EWS-011") -> FiredRule:
    return FiredRule(
        rule_id=rule_id,
        rule_name="Salary delay exceeds 7 days",
        description="Deterministic RBI/EWS early-warning rule.",
        severity=Severity.MEDIUM,
        feature="salary_delay_days",
        observed_value=12.0,
        threshold=7.0,
    )


def engine() -> PolicyEngine:
    return PolicyEngine()


# ---------------------------------------------------------------------------
# 1. Compliance hard-stops
# ---------------------------------------------------------------------------
HARD_STOP_CASES = [
    ("fraud_flag", "Confirmed fraud flag"),
    ("legal_npa_flag", "Account under legal/NPA proceedings"),
    ("existing_restructuring", "Active restructuring plan in place"),
    ("kyc_lapsed", "KYC expired — regulatory outreach hold"),
]


@pytest.mark.parametrize("flag,reason", HARD_STOP_CASES)
def test_each_hard_stop_blocks_all_outreach(flag: str, reason: str) -> None:
    decision = engine().evaluate(
        make_request(compliance=ComplianceFlags(**{flag: True}))
    )

    assert decision.hard_stop is True
    assert decision.hard_stop_reason == reason
    assert decision.channel is Channel.NONE
    assert decision.eligible_methods == []
    assert decision.recommended_method is None
    assert decision.severity is Severity.CRITICAL
    assert decision.is_actionable is False


def test_hard_stop_reasons_match_canonical_map() -> None:
    assert list(HARD_STOP_RULES.values()) == [reason for _, reason in HARD_STOP_CASES]


@pytest.mark.parametrize(
    "active_flags,expected",
    [
        ({"fraud_flag", "legal_npa_flag", "existing_restructuring", "kyc_lapsed"}, "fraud_flag"),
        ({"fraud_flag", "kyc_lapsed"}, "fraud_flag"),
        ({"legal_npa_flag", "kyc_lapsed"}, "legal_npa_flag"),
        ({"existing_restructuring", "kyc_lapsed"}, "existing_restructuring"),
        ({"legal_npa_flag", "existing_restructuring"}, "legal_npa_flag"),
    ],
)
def test_hard_stop_precedence_is_fraud_legal_restructuring_kyc(
    active_flags: set[str], expected: str
) -> None:
    compliance = ComplianceFlags(**{flag: True for flag in active_flags})
    decision = engine().evaluate(make_request(compliance=compliance))

    assert decision.hard_stop is True
    assert decision.hard_stop_reason == HARD_STOP_RULES[expected]
    # Only the winning flag is persisted in hard_stop_reason, deterministically.
    assert decision.hard_stop_reason == compliance.first_hard_stop_reason


def test_hard_stop_beats_high_tier_channel_policy() -> None:
    """A HIGH-tier case with a fraud flag must never route to voice."""
    decision = engine().evaluate(
        make_request(compliance=ComplianceFlags(fraud_flag=True))
    )
    assert decision.risk_tier is RiskTier.HIGH
    assert decision.channel is Channel.NONE


def test_compliance_checks_cover_all_four_flags() -> None:
    decision = engine().evaluate(
        make_request(compliance=ComplianceFlags(kyc_lapsed=True))
    )
    checks = {check.flag: check for check in decision.compliance_checks}

    assert set(checks) == set(HARD_STOP_RULES)
    assert checks["kyc_lapsed"].clear is False
    assert checks["kyc_lapsed"].passed is False
    assert checks["fraud_flag"].clear is True
    assert checks["fraud_flag"].label == "Fraud Clear"
    assert checks["kyc_lapsed"].label == "KYC Valid"


def test_clean_compliance_allows_outreach() -> None:
    decision = engine().evaluate(make_request())
    assert decision.hard_stop is False
    assert decision.hard_stop_reason is None
    assert all(check.clear for check in decision.compliance_checks)
    assert decision.is_actionable is True


# ---------------------------------------------------------------------------
# 2. Eligibility matrix + deterministic ordering
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "tier,product,vintage,missed,expected",
    [
        # HIGH: RM escalation leads; restructuring promoted once 2+ EMIs missed.
        (
            RiskTier.HIGH,
            ProductType.AUTO_LOAN,
            60,
            2,
            [
                InterventionMethod.RM_CALL,
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        (
            RiskTier.HIGH,
            ProductType.HOME_LOAN,
            60,
            0,
            [
                InterventionMethod.RM_CALL,
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        # HIGH with deep misses: no payment holiday (already >2 missed).
        (
            RiskTier.HIGH,
            ProductType.PERSONAL_LOAN,
            72,
            3,
            [
                InterventionMethod.RM_CALL,
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        # MEDIUM: restructuring + RM call for deep misses, then holiday.
        (
            RiskTier.MEDIUM,
            ProductType.HOME_LOAN,
            60,
            2,
            [
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.RM_CALL,
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        # MEDIUM: first missed EMI -> holiday first.
        (
            RiskTier.MEDIUM,
            ProductType.AUTO_LOAN,
            60,
            1,
            [
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.RM_CALL,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        # MEDIUM pre-delinquency (0 missed): counseling + RM only.
        (
            RiskTier.MEDIUM,
            ProductType.AUTO_LOAN,
            60,
            0,
            [InterventionMethod.FINANCIAL_COUNSELING, InterventionMethod.RM_CALL],
        ),
        # Non-EMI products can never receive holiday/restructuring.
        (
            RiskTier.HIGH,
            ProductType.BNPL,
            24,
            2,
            [InterventionMethod.RM_CALL, InterventionMethod.FINANCIAL_COUNSELING],
        ),
        (
            RiskTier.MEDIUM,
            ProductType.CREDIT_CARD,
            60,
            2,
            [InterventionMethod.RM_CALL, InterventionMethod.FINANCIAL_COUNSELING],
        ),
        # No tenure for restructuring (<12 months).
        (
            RiskTier.MEDIUM,
            ProductType.AUTO_LOAN,
            6,
            2,
            [
                InterventionMethod.RM_CALL,
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.FINANCIAL_COUNSELING,
            ],
        ),
        # Too new for a payment holiday as well (<6 months).
        (
            RiskTier.MEDIUM,
            ProductType.AUTO_LOAN,
            3,
            1,
            [InterventionMethod.RM_CALL, InterventionMethod.FINANCIAL_COUNSELING],
        ),
        # LOW: only counseling is administrable before any outreach decision.
        (
            RiskTier.LOW,
            ProductType.PERSONAL_LOAN,
            60,
            0,
            [InterventionMethod.FINANCIAL_COUNSELING],
        ),
    ],
)
def test_eligibility_matrix_and_order(
    tier: RiskTier,
    product: ProductType,
    vintage: int,
    missed: int,
    expected: list[InterventionMethod],
) -> None:
    eligible = PolicyEngine.eligible_methods(
        risk_tier=tier,
        product_type=product,
        account_vintage_months=vintage,
        missed_emi_count_rolling=missed,
    )
    assert eligible == expected


def test_eligibility_has_no_duplicates_and_recommended_is_first() -> None:
    decision = engine().evaluate(make_request())
    assert len(decision.eligible_methods) == len(set(decision.eligible_methods))
    assert decision.recommended_method == decision.eligible_methods[0]


def test_eligibility_rejects_negative_inputs() -> None:
    with pytest.raises(ValueError):
        PolicyEngine.eligible_methods(
            risk_tier=RiskTier.HIGH,
            product_type=ProductType.AUTO_LOAN,
            account_vintage_months=-1,
            missed_emi_count_rolling=0,
        )
    with pytest.raises(ValueError):
        PolicyEngine.eligible_methods(
            risk_tier=RiskTier.HIGH,
            product_type=ProductType.AUTO_LOAN,
            account_vintage_months=12,
            missed_emi_count_rolling=-1,
        )


# ---------------------------------------------------------------------------
# 3. Channel routing boundaries (LLD §6.1)
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "product,vintage,missed",
    [
        (ProductType.AUTO_LOAN, 60, 0),
        (ProductType.HOME_LOAN, 24, 1),
        (ProductType.PERSONAL_LOAN, 60, 2),
        (ProductType.BNPL, 6, 0),
        (ProductType.CREDIT_CARD, 30, 3),
    ],
)
def test_high_tier_always_routes_to_voice(
    product: ProductType, vintage: int, missed: int
) -> None:
    decision = engine().evaluate(
        make_request(
            risk_tier=RiskTier.HIGH,
            product_type=product,
            account_vintage_months=vintage,
            missed_emi_count_rolling=missed,
        )
    )
    assert decision.channel is Channel.VOICE
    assert decision.severity is Severity.HIGH


def test_medium_with_restructuring_recommended_routes_to_voice() -> None:
    decision = engine().evaluate(
        make_request(risk_tier=RiskTier.MEDIUM, missed_emi_count_rolling=2)
    )
    assert decision.recommended_method is InterventionMethod.RESTRUCTURING
    assert decision.channel is Channel.VOICE


def test_medium_with_rm_call_recommended_routes_to_voice() -> None:
    """BNPL + 1 missed EMI filters holiday/restructuring, leaving rm_call."""
    decision = engine().evaluate(
        make_request(
            risk_tier=RiskTier.MEDIUM,
            product_type=ProductType.BNPL,
            account_vintage_months=6,
            missed_emi_count_rolling=1,
        )
    )
    assert decision.recommended_method is InterventionMethod.RM_CALL
    assert decision.channel is Channel.VOICE


@pytest.mark.parametrize(
    "product,missed,expected_method",
    [
        (ProductType.AUTO_LOAN, 0, InterventionMethod.FINANCIAL_COUNSELING),
        (ProductType.AUTO_LOAN, 1, InterventionMethod.PAYMENT_HOLIDAY),
    ],
)
def test_medium_otherwise_routes_to_whatsapp(
    product: ProductType, missed: int, expected_method: InterventionMethod
) -> None:
    decision = engine().evaluate(
        make_request(
            risk_tier=RiskTier.MEDIUM,
            product_type=product,
            missed_emi_count_rolling=missed,
        )
    )
    assert decision.recommended_method is expected_method
    assert decision.channel is Channel.WHATSAPP
    assert decision.severity is Severity.MEDIUM


def test_low_with_fired_rules_routes_to_email() -> None:
    decision = engine().evaluate(
        make_request(
            risk_tier=RiskTier.LOW,
            missed_emi_count_rolling=0,
            fired_rules=[fired_rule()],
        )
    )
    assert decision.channel is Channel.EMAIL
    assert decision.recommended_method is InterventionMethod.FINANCIAL_COUNSELING
    assert decision.fired_rule_ids == ["EWS-011"]
    assert decision.is_actionable is True


def test_low_with_multiple_fired_rules_still_email() -> None:
    decision = engine().evaluate(
        make_request(
            risk_tier=RiskTier.LOW,
            missed_emi_count_rolling=0,
            fired_rules=[fired_rule("EWS-001"), fired_rule("EWS-002")],
        )
    )
    assert decision.channel is Channel.EMAIL
    assert decision.fired_rule_ids == ["EWS-001", "EWS-002"]


def test_low_without_fired_rules_is_monitor_only() -> None:
    decision = engine().evaluate(
        make_request(risk_tier=RiskTier.LOW, missed_emi_count_rolling=0)
    )
    assert decision.channel is Channel.NONE
    assert decision.eligible_methods == [InterventionMethod.MONITOR_ONLY]
    assert decision.recommended_method is InterventionMethod.MONITOR_ONLY
    assert decision.is_monitor_only is True
    assert decision.is_actionable is False


def test_route_channel_direct_boundaries() -> None:
    route = PolicyEngine.route_channel
    rule = fired_rule()

    assert route(risk_tier=RiskTier.HIGH, recommended_method=None) is Channel.VOICE
    assert (
        route(
            risk_tier=RiskTier.MEDIUM,
            recommended_method=InterventionMethod.RM_CALL,
        )
        is Channel.VOICE
    )
    assert (
        route(
            risk_tier=RiskTier.MEDIUM,
            recommended_method=InterventionMethod.PAYMENT_HOLIDAY,
        )
        is Channel.WHATSAPP
    )
    assert (
        route(
            risk_tier=RiskTier.LOW,
            recommended_method=InterventionMethod.FINANCIAL_COUNSELING,
            fired_rules=[rule],
        )
        is Channel.EMAIL
    )
    assert (
        route(
            risk_tier=RiskTier.LOW,
            recommended_method=InterventionMethod.FINANCIAL_COUNSELING,
            fired_rules=[],
        )
        is Channel.NONE
    )


# ---------------------------------------------------------------------------
# 4. Decision typing, determinism, and invariants
# ---------------------------------------------------------------------------
def test_decision_is_deterministic_and_policy_versioned() -> None:
    request = make_request(risk_tier=RiskTier.MEDIUM, missed_emi_count_rolling=1)
    first = engine().evaluate(request)
    second = PolicyEngine().evaluate(request)

    assert first == second
    assert first.policy_version == POLICY_VERSION
    assert first.model_dump(mode="json")["policy_version"] == POLICY_VERSION


def test_decision_serializes_to_json() -> None:
    decision = engine().evaluate(make_request())
    payload = decision.model_dump(mode="json")

    assert payload["channel"] == "voice"
    assert payload["risk_tier"] == "High"
    assert payload["recommended_method"] == "rm_call"
    assert payload["severity"] == "high"
    assert payload["eligible_methods"][0] == "rm_call"


def test_evaluate_flags_matches_policy_request() -> None:
    via_flags = PolicyEngine.evaluate_flags(
        risk_tier=RiskTier.MEDIUM,
        risk_score=0.62,
        product_type=ProductType.AUTO_LOAN,
        account_vintage_months=60,
        missed_emi_count_rolling=2,
        customer_id="C00042",
        observation_week=WEEK,
    )
    via_request = engine().evaluate(
        make_request(
            customer_id="C00042",
            risk_tier=RiskTier.MEDIUM,
            risk_score=0.62,
            missed_emi_count_rolling=2,
        )
    )
    assert via_flags == via_request


def test_decision_model_rejects_impossible_hard_stop() -> None:
    with pytest.raises(ValidationError):
        PolicyDecision(
            customer_id="C00001",
            risk_tier=RiskTier.HIGH,
            risk_score=0.9,
            hard_stop=True,
            hard_stop_reason="Confirmed fraud flag",
            eligible_methods=[InterventionMethod.RM_CALL],
            recommended_method=InterventionMethod.RM_CALL,
            channel=Channel.VOICE,
            severity=Severity.CRITICAL,
            rationale="invalid",
        )


def test_decision_model_rejects_reason_without_hard_stop() -> None:
    with pytest.raises(ValidationError):
        PolicyDecision(
            customer_id="C00001",
            risk_tier=RiskTier.MEDIUM,
            risk_score=0.5,
            hard_stop=False,
            hard_stop_reason="Confirmed fraud flag",
            channel=Channel.WHATSAPP,
            recommended_method=InterventionMethod.PAYMENT_HOLIDAY,
            eligible_methods=[InterventionMethod.PAYMENT_HOLIDAY],
            severity=Severity.MEDIUM,
            rationale="invalid",
        )


def test_critical_severity_reserved_for_hard_stops() -> None:
    with pytest.raises(ValidationError):
        PolicyDecision(
            customer_id="C00001",
            risk_tier=RiskTier.HIGH,
            risk_score=0.9,
            hard_stop=False,
            channel=Channel.VOICE,
            recommended_method=InterventionMethod.RM_CALL,
            eligible_methods=[InterventionMethod.RM_CALL],
            severity=Severity.CRITICAL,
            rationale="invalid",
        )


def test_active_channel_requires_real_method() -> None:
    with pytest.raises(ValidationError):
        PolicyDecision(
            customer_id="C00001",
            risk_tier=RiskTier.LOW,
            risk_score=0.1,
            hard_stop=False,
            channel=Channel.EMAIL,
            recommended_method=InterventionMethod.MONITOR_ONLY,
            eligible_methods=[InterventionMethod.MONITOR_ONLY],
            severity=Severity.LOW,
            rationale="invalid",
        )


def test_enum_values_match_lld_contract() -> None:
    assert [tier.value for tier in RiskTier] == ["High", "Medium", "Low"]
    assert [channel.value for channel in Channel] == ["voice", "whatsapp", "email", "none"]
    assert [status.value for status in InterventionStatus] == [
        "PENDING_APPROVAL",
        "APPROVED",
        "IN_PROGRESS",
        "EXECUTED",
        "FAILED",
        "REJECTED",
        "HARD_STOPPED",
    ]
    assert [stress.value for stress in StressType] == [
        "income_shock",
        "overspending",
        "structural",
        "debt_overload",
    ]
    assert [method.value for method in InterventionMethod] == [
        "payment_holiday",
        "restructuring",
        "financial_counseling",
        "rm_call",
        "monitor_only",
    ]
    assert [role.value for role in Role] == ["ANALYST", "APPROVER", "ADMIN"]
    assert [outcome.value for outcome in VoiceOutcome] == [
        "accepted_payment_holiday",
        "accepted_restructuring",
        "counsellor_requested",
        "resolved",
        "escalated",
        "no_answer",
    ]


# ---------------------------------------------------------------------------
# 5. TelemetryRecord46 validation against the real dataset header
# ---------------------------------------------------------------------------
def _csv_header() -> list[str]:
    if not CSV_PATH.exists():  # pragma: no cover - CSV is present in the repo
        pytest.skip(f"dataset not found at {CSV_PATH}")
    with CSV_PATH.open(newline="", encoding="utf-8") as handle:
        return next(csv.reader(handle))


def _csv_rows(limit: int = 250) -> list[dict[str, str]]:
    if not CSV_PATH.exists():  # pragma: no cover
        pytest.skip(f"dataset not found at {CSV_PATH}")
    with CSV_PATH.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        rows = []
        for index, row in enumerate(reader):
            if index >= limit:
                break
            rows.append(row)
        return rows


def test_csv_header_matches_canonical_columns_exactly() -> None:
    header = _csv_header()
    assert tuple(header) == TelemetryRecord46.model_columns()
    assert tuple(header) == TELEMETRY_COLUMNS + (LABEL_COLUMN,)
    assert len(header) == 46
    assert len(TELEMETRY_COLUMNS) == 45


def test_valid_csv_row_parses_and_round_trips() -> None:
    row = _csv_rows(limit=1)[0]
    record = TelemetryRecord46.model_validate(row)

    assert record.customer_id == "C00001"
    assert record.observation_week == WEEK
    assert record.product_type is ProductType.AUTO_LOAN
    assert record.will_default_next_2_4_weeks == 0
    assert len(record.model_dump()) == 46
    assert set(record.to_flat_dict()) == set(TelemetryRecord46.model_columns())
    assert record.to_flat_dict()["observation_week"] == "2023-01-02"


def test_first_250_csv_rows_are_valid() -> None:
    for row in _csv_rows(limit=250):
        TelemetryRecord46.model_validate(row)


def test_label_is_optional_for_live_ingest() -> None:
    row = _csv_rows(limit=1)[0]
    row.pop(LABEL_COLUMN)
    record = TelemetryRecord46.model_validate(row)
    assert record.will_default_next_2_4_weeks is None
    assert LABEL_COLUMN in TelemetryRecord46.model_columns()


def test_missing_required_field_is_rejected() -> None:
    payload = TelemetryRecord46.example_row()
    payload.pop("missed_emi_count_rolling")
    with pytest.raises(ValidationError):
        TelemetryRecord46.model_validate(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("product_type", "Crypto_Loan"),
        ("customer_segment", "Corporate"),
        ("geography_zone", "Mars"),
        ("shock_type", "alien_invasion"),
        ("observation_week", "not-a-date"),
        ("customer_id", ""),
        ("age", 12),
        ("age", 101),
        ("monthly_income_inr", -1),
        ("credit_card_utilization_pct", 150),
        ("paying_minimum_only_flag", 2),
        ("external_shock_flag", -1),
        ("savings_withdrawal_count", -3),
        ("will_default_next_2_4_weeks", 2),
        ("emi_to_income_ratio", -0.1),
        ("net_cashflow_ratio", 99),
    ],
)
def test_invalid_values_are_rejected(field: str, value: object) -> None:
    payload = TelemetryRecord46.example_row()
    payload[field] = value
    with pytest.raises(ValidationError):
        TelemetryRecord46.model_validate(payload)


def test_unknown_extra_field_is_rejected() -> None:
    payload = TelemetryRecord46.example_row()
    payload["unexpected_feature"] = 1.0
    with pytest.raises(ValidationError):
        TelemetryRecord46.model_validate(payload)


def test_paid_and_bounced_are_mutually_exclusive() -> None:
    payload = TelemetryRecord46.example_row()
    payload["emi_paid_flag"] = 1
    payload["emi_bounced_flag"] = 1
    with pytest.raises(ValidationError):
        TelemetryRecord46.model_validate(payload)


def test_enums_serialize_as_exact_dataset_strings() -> None:
    record = TelemetryRecord46.model_validate(TelemetryRecord46.example_row())
    dumped = record.to_flat_dict()
    assert dumped["product_type"] == "Auto_Loan"
    assert dumped["customer_segment"] == "Retail"
    assert dumped["geography_zone"] == "Semi_Urban"
    assert dumped["shock_type"] == "none"


# ---------------------------------------------------------------------------
# 6. Kafka envelopes and topic topology
# ---------------------------------------------------------------------------
def test_topic_specs_match_lld() -> None:
    assert set(ALL_TOPICS) == {
        TOPIC_TELEMETRY_RAW,
        TOPIC_RISK_SCORED,
        TOPIC_INTERVENTIONS,
        TOPIC_DLQ,
    }
    assert TOPIC_SPEC_BY_NAME[TOPIC_TELEMETRY_RAW].partitions == 6
    assert TOPIC_SPEC_BY_NAME[TOPIC_TELEMETRY_RAW].retention_days == 7
    assert TOPIC_SPEC_BY_NAME[TOPIC_RISK_SCORED].partitions == 6
    assert TOPIC_SPEC_BY_NAME[TOPIC_RISK_SCORED].retention_days == 7
    assert TOPIC_SPEC_BY_NAME[TOPIC_INTERVENTIONS].partitions == 6
    assert TOPIC_SPEC_BY_NAME[TOPIC_INTERVENTIONS].retention_days == 30
    assert TOPIC_SPEC_BY_NAME[TOPIC_DLQ].partitions == 3
    assert TOPIC_SPEC_BY_NAME[TOPIC_DLQ].retention_days == 30


def test_telemetry_event_round_trip_headers_and_partition_key() -> None:
    event = TelemetryEvent(record=TelemetryRecord46.example_row())
    payload = encode_envelope(event)
    decoded = decode_envelope(TelemetryEvent, payload)

    assert decoded == event
    assert decoded.event_type == TOPIC_TELEMETRY_RAW
    assert decoded.customer_id == "C00001"
    headers = dict(kafka_headers(decoded))
    assert headers["correlation_id"] == str(decoded.correlation_id).encode()
    assert headers["schema_version"] == SCHEMA_VERSION.encode()
    assert headers["event_type"] == TOPIC_TELEMETRY_RAW.encode()
    assert partition_key(decoded.customer_id) == b"C00001"


def test_risk_scored_event_validation() -> None:
    event = RiskScoredEvent(
        customer_id="C00001",
        observation_week=WEEK,
        week_idx=8,
        risk_score=0.81,
        risk_tier=RiskTier.HIGH,
        lgb_prob=0.79,
        gru_prob=0.84,
        model_version="ews-v2.0.0",
        top_factors=[
            Attribution(
                feature="salary_delay_days",
                feature_value=12.0,
                log_odds_contribution=0.42,
                rank=1,
            )
        ],
        fired_rules=[fired_rule()],
    )
    assert event.top_factors[0].direction == "increases_risk"
    assert event.model_dump(mode="json")["fired_rules"][0]["rule_id"] == "EWS-011"

    # Serialized computed/derived fields must remain re-validatable (Redis cache,
    # Kafka replay, DLQ re-drive all round-trip through JSON).
    assert decode_envelope(RiskScoredEvent, encode_envelope(event)) == event

    with pytest.raises(ValidationError):
        RiskScoredEvent(
            customer_id="C00001",
            observation_week=WEEK,
            week_idx=0,
            risk_score=1.5,
            risk_tier=RiskTier.HIGH,
            lgb_prob=0.5,
            gru_prob=0.5,
            model_version="v1",
        )


def test_intervention_event_and_dlq_envelope() -> None:
    intervention = InterventionEvent(
        intervention_id=101,
        customer_id="C00001",
        observation_week=WEEK,
        status=InterventionStatus.APPROVED,
        channel=Channel.WHATSAPP,
        method=InterventionMethod.PAYMENT_HOLIDAY,
        idempotency_key="C00001:2023-01-02:whatsapp:payment_holiday",
    )
    assert intervention.event_type == TOPIC_INTERVENTIONS
    assert intervention.model_dump(mode="json")["status"] == "APPROVED"

    dlq = DLQEnvelope(
        source_topic=TOPIC_TELEMETRY_RAW,
        partition=2,
        offset=1337,
        retry_count=3,
        error_type="ValidationError",
        error_message="missed_emi_count_rolling: Field required",
        raw_payload='{"customer_id": "C00001"}',
    )
    assert dlq.event_type == TOPIC_DLQ
    assert dlq.retry_count == 3


# ---------------------------------------------------------------------------
# 7. ScoreResult typing
# ---------------------------------------------------------------------------
def test_score_result_typing_and_total_ms() -> None:
    result = ScoreResult(
        customer_id="C00001",
        observation_week=WEEK,
        week_idx=5,
        model_version="ews-v2.0.0",
        risk_score=0.74,
        risk_tier=RiskTier.HIGH,
        lgb_prob=0.71,
        gru_prob=0.77,
        stages=[
            StageTrace(stage=ScoringStage.KAFKA_INGEST, duration_ms=1.2),
            StageTrace(stage=ScoringStage.LIGHTGBM, duration_ms=8.4),
        ],
        top_factors=[
            Attribution(
                feature="salary_delay_days",
                log_odds_contribution=-0.35,
                rank=1,
            )
        ],
    )
    assert result.total_ms == pytest.approx(9.6)
    assert result.model_dump(mode="json")["risk_tier"] == "High"
    assert result.top_factors[0].direction == "decreases_risk"

    # Round-trip through JSON (Redis cache / report endpoints) stays valid.
    assert ScoreResult.model_validate_json(result.model_dump_json()) == result


# ---------------------------------------------------------------------------
# 8. Typed configuration defaults stay aligned with the contracts
# ---------------------------------------------------------------------------
def test_config_topic_defaults_match_event_contract() -> None:
    from src.core.config import Settings

    fields = Settings.model_fields
    assert fields["kafka_topic_telemetry"].default == TOPIC_TELEMETRY_RAW
    assert fields["kafka_topic_risk_scored"].default == TOPIC_RISK_SCORED
    assert fields["kafka_topic_interventions"].default == TOPIC_INTERVENTIONS
    assert fields["kafka_topic_dlq"].default == TOPIC_DLQ


def test_config_parses_comma_separated_lists() -> None:
    from src.core.config import Settings

    settings = Settings(
        _env_file=None,
        cors_origins="http://localhost:3000, https://ops.example.com",
        cassandra_contact_points="cassandra-1,cassandra-2",
    )
    assert settings.cors_origins == ["http://localhost:3000", "https://ops.example.com"]
    assert settings.cassandra_contact_point_list == ["cassandra-1", "cassandra-2"]


def test_config_rejects_dev_jwt_secret_in_production() -> None:
    from src.core.config import Settings

    with pytest.raises(ValidationError):
        Settings(_env_file=None, environment="production")


# ---------------------------------------------------------------------------
# 9. Canonical configuration migration + legacy alias compatibility
# ---------------------------------------------------------------------------
def test_config_accepts_legacy_env_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.core.config import Settings

    monkeypatch.setenv("ENV", "stage")
    monkeypatch.setenv("DATABASE_URL", "postgres://user:p%40ss@db:5432/app")
    monkeypatch.setenv("CASSANDRA_HOSTS", "cassandra-1,cassandra-2")
    monkeypatch.setenv("MODEL_VERSION", "ews-legacy")
    monkeypatch.setenv("EWS_REPORT_DIR", "reports/custom")
    monkeypatch.setenv("EMAIL_FROM_ADDRESS", "ops@example.com")
    monkeypatch.setenv("MIGRATE_WAIT_TIMEOUT", "42")
    monkeypatch.setenv("REPLAY_DEDUP_TTL", "99")

    settings = Settings(_env_file=None)

    assert settings.environment == "staging"
    assert settings.postgres_dsn == "postgresql://user:p%40ss@db:5432/app"
    assert settings.postgres_dsn_psycopg == "postgresql+psycopg://user:p%40ss@db:5432/app"
    assert settings.postgres_dsn_asyncpg == "postgresql+asyncpg://user:p%40ss@db:5432/app"
    assert settings.cassandra_contact_point_list == ["cassandra-1", "cassandra-2"]
    assert settings.ews_model_version == "ews-legacy"
    assert settings.ews_report_path == "reports/custom/metrics.json"
    assert settings.smtp_from_email == "ops@example.com"
    assert settings.resend_from_email == "ops@example.com"
    assert settings.migrate_wait_timeout_seconds == 42
    assert settings.replay_dedup_ttl_seconds == 99


def test_config_empty_primary_alias_falls_back_to_legacy_alias(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.core.config import Settings

    monkeypatch.setenv("DATABASE_URL", "")
    monkeypatch.setenv("POSTGRES_URL", "postgres://legacy@db:5432/app")
    monkeypatch.setenv("EWS_MODEL_VERSION", "")
    monkeypatch.setenv("MODEL_VERSION", "ews-legacy")
    monkeypatch.setenv("ENVIRONMENT", "")
    monkeypatch.setenv("ENV", "stage")

    settings = Settings(_env_file=None)

    assert settings.postgres_dsn == "postgresql://legacy@db:5432/app"
    assert settings.ews_model_version == "ews-legacy"
    assert settings.environment == "staging"


def test_config_derives_kafka_security_kwargs_and_requires_sasl_credentials() -> None:
    from src.core.config import Settings

    assert Settings(_env_file=None).kafka_security_kwargs == {}

    sasl_ssl = Settings(
        _env_file=None,
        kafka_security_protocol="SASL_SSL",
        kafka_sasl_mechanism="SCRAM-SHA-256",
        kafka_sasl_username="svc",
        kafka_sasl_password="secret",
    )
    kwargs = sasl_ssl.kafka_security_kwargs
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-256"
    assert kwargs["sasl_plain_username"] == "svc"
    assert kwargs["sasl_plain_password"] == "secret"
    assert "ssl_context" in kwargs

    ssl_only = Settings(_env_file=None, kafka_security_protocol="SSL")
    ssl_kwargs = ssl_only.kafka_security_kwargs
    assert ssl_kwargs["security_protocol"] == "SSL"
    assert "ssl_context" in ssl_kwargs
    assert "sasl_mechanism" not in ssl_kwargs

    with pytest.raises(ValidationError):
        Settings(_env_file=None, kafka_security_protocol="SASL_PLAINTEXT")


def test_config_preserves_redis_connect_and_read_timeouts() -> None:
    from src.core.config import Settings

    settings = Settings(_env_file=None)
    assert settings.redis_socket_connect_timeout_seconds == 5
    assert settings.redis_socket_timeout_seconds == 10


def test_config_normalizes_postgres_dsn_and_derives_email_provider() -> None:
    from src.core.config import Settings

    settings = Settings(
        _env_file=None,
        postgres_user="user@bank",
        postgres_password="p:a/ss",
        smtp_host="",
        smtp_from_email="smtp@example.com",
    )
    assert settings.postgres_dsn == (
        "postgresql://user%40bank:p%3Aa%2Fss@postgres:5432/early_signal"
    )
    assert settings.email_provider == "simulated"

    with_resend = Settings(_env_file=None, resend_api_key="rk", smtp_host="smtp")
    assert with_resend.email_provider == "resend"

    with_smtp = Settings(_env_file=None, smtp_host="smtp")
    assert with_smtp.email_provider == "smtp"


def test_config_normalizes_report_path_and_maps_kafka_topics() -> None:
    from src.core.config import Settings

    settings = Settings(
        _env_file=None,
        EWS_REPORT_PATH="custom/report",
        KAFKA_TOPIC_TELEMETRY="telemetry.custom",
    )
    assert settings.ews_report_path == "custom/report/metrics.json"
    assert settings.kafka_topics["telemetry"] == "telemetry.custom"
    assert settings.kafka_topics["risk_scored"] == TOPIC_RISK_SCORED

    blank = Settings(_env_file=None, EWS_REPORT_PATH="")
    assert blank.ews_report_path == "reports/metrics.json"


def test_config_production_hardening_rejects_dev_seed_and_demo() -> None:
    from src.core.config import Settings

    hardened = Settings(
        _env_file=None,
        ENV="prod",
        JWT_SECRET="a" * 48,
        DEMO_MODE=False,
        SEED_DEMO_USERS=False,
    )
    assert hardened.environment == "production"

    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            environment="production",
            jwt_secret="a" * 48,
            seed_demo_users=True,
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            environment="production",
            jwt_secret="a" * 48,
            seed_demo_users=False,
            demo_mode=True,
        )
    with pytest.raises(ValidationError):
        Settings(_env_file=None, environment="production", seed_demo_users=False)


def test_config_llm_defaults_are_canonical() -> None:
    from src.core.config import Settings

    settings = Settings(_env_file=None)
    assert settings.llm_timeout_seconds == 12.0
    assert settings.llm_max_retries == 2
    assert settings.llm_backoff_base_seconds == 0.4
    assert settings.llm_temperature == 0.2
    assert settings.llm_max_tokens == 1024
