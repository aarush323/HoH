"""Deterministic policy engine — compliance hard-stops, eligibility, channel.

**Zero LLM calls, zero I/O, zero randomness.**  This module is intentionally a
pure function of its :class:`~src.domain.schemas.PolicyRequest` input so it can
be exhaustively unit-tested and replayed for audit (LLD §6.1).

Contract
--------
1. **Compliance hard-stops** read the real ``customers`` flags in a fixed
   precedence order (fraud → legal/NPA → restructuring → KYC).  The first active
   flag wins so ``hard_stop_reason`` is stable when several are set.
2. **Eligibility matrix** maps
   ``(risk_tier, product_type, account_vintage_months,
   missed_emi_count_rolling)`` to an ordered ``list[InterventionMethod]``.
3. **Channel policy** is exactly LLD §6.1:
   ``HIGH`` → voice; ``MEDIUM`` + (restructuring | rm_call) → voice;
   ``MEDIUM`` → WhatsApp; ``LOW`` with fired rules → email; otherwise none
   (monitor only).

Because every branch is explicit, ``PolicyEngine`` can be reasoned about by a
credit-risk committee without reading model code.
"""

from __future__ import annotations

from typing import Iterable, Sequence

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.domain.enums import (
    HARD_STOP_RULES,
    Channel,
    InterventionMethod,
    ProductType,
    RiskTier,
    Severity,
)
from src.domain.schemas import ComplianceFlags, FiredRule, PolicyRequest

__all__ = [
    "ComplianceCheck",
    "PolicyDecision",
    "PolicyEngine",
    "policy_engine",
    "POLICY_VERSION",
    "EMI_CAPABLE_PRODUCTS",
    "RESTRUCTURABLE_PRODUCTS",
    "MIN_VINTAGE_FOR_PAYMENT_HOLIDAY",
    "MAX_MISSED_EMI_FOR_PAYMENT_HOLIDAY",
    "MIN_VINTAGE_FOR_RESTRUCTURING",
    "MIN_MISSED_EMI_FOR_RESTRUCTURING",
]

#: Bump on any behavioural change; persisted with every decision for audit.
POLICY_VERSION = "2.0.0"

#: Products that carry a contractual EMI schedule (payment holiday eligible).
EMI_CAPABLE_PRODUCTS: frozenset[ProductType] = frozenset(
    {ProductType.HOME_LOAN, ProductType.AUTO_LOAN, ProductType.PERSONAL_LOAN}
)

#: Products that can be formally restructured.
RESTRUCTURABLE_PRODUCTS: frozenset[ProductType] = EMI_CAPABLE_PRODUCTS

#: Payment holiday: enough tenure to matter, not already deeply delinquent.
MIN_VINTAGE_FOR_PAYMENT_HOLIDAY: int = 6
MAX_MISSED_EMI_FOR_PAYMENT_HOLIDAY: int = 2

#: Restructuring: at least a year of history and at least one realised miss.
MIN_VINTAGE_FOR_RESTRUCTURING: int = 12
MIN_MISSED_EMI_FOR_RESTRUCTURING: int = 1

_CHECK_LABELS: dict[str, tuple[str, str]] = {
    "fraud_flag": ("Fraud Clear", "Confirmed fraud flag"),
    "legal_npa_flag": ("NPA Clear", "Account under legal/NPA proceedings"),
    "existing_restructuring": ("No Restructuring", "Active restructuring plan in place"),
    "kyc_lapsed": ("KYC Valid", "KYC expired — regulatory outreach hold"),
}


class ComplianceCheck(BaseModel):
    """One item of the deterministic compliance audit checklist (Customer 360)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    flag: str = Field(min_length=1, max_length=64)
    label: str = Field(min_length=1, max_length=64)
    clear: bool
    reason: str = Field(min_length=1, max_length=200)

    @property
    def passed(self) -> bool:
        """Alias used by UI checklists (``passed == clear``)."""
        return self.clear


class PolicyDecision(BaseModel):
    """Typed, serializable output of :meth:`PolicyEngine.evaluate`.

    Invariants are enforced by validators so an impossible decision (for
    example a hard-stop with a recommended outreach method) cannot be persisted.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    customer_id: str = Field(min_length=1, max_length=32)
    risk_tier: RiskTier
    risk_score: float = Field(ge=0.0, le=1.0)

    hard_stop: bool
    hard_stop_reason: str | None = Field(default=None, max_length=200)
    eligible_methods: list[InterventionMethod] = Field(default_factory=list)
    recommended_method: InterventionMethod | None = None
    channel: Channel
    severity: Severity

    fired_rule_ids: list[str] = Field(default_factory=list)
    compliance_checks: list[ComplianceCheck] = Field(default_factory=list)
    rationale: str = Field(min_length=1, max_length=500)
    policy_version: str = Field(default=POLICY_VERSION, max_length=16)

    @model_validator(mode="after")
    def _enforce_invariants(self) -> "PolicyDecision":
        if self.hard_stop:
            if not self.hard_stop_reason:
                raise ValueError("hard-stop decisions require hard_stop_reason")
            if self.eligible_methods:
                raise ValueError("hard-stop decisions must not offer interventions")
            if self.recommended_method is not None:
                raise ValueError("hard-stop decisions must not recommend a method")
            if self.channel is not Channel.NONE:
                raise ValueError("hard-stop decisions must use Channel.NONE")
            if self.severity is not Severity.CRITICAL:
                raise ValueError("hard-stop decisions must be Severity.CRITICAL")
        else:
            if self.hard_stop_reason is not None:
                raise ValueError("hard_stop_reason set without hard_stop=True")
            if self.severity is Severity.CRITICAL:
                raise ValueError("Severity.CRITICAL is reserved for compliance hard-stops")

        if self.eligible_methods and self.recommended_method != self.eligible_methods[0]:
            raise ValueError("recommended_method must be the first eligible method")
        if self.channel is Channel.NONE:
            if self.recommended_method not in (None, InterventionMethod.MONITOR_ONLY):
                raise ValueError("Channel.NONE may only recommend monitor_only")
        else:
            if self.recommended_method in (None, InterventionMethod.MONITOR_ONLY):
                raise ValueError("an active outreach channel requires a real method")
        return self

    @property
    def is_actionable(self) -> bool:
        """True when an operator should review an outreach case."""
        return (
            not self.hard_stop
            and self.channel is not Channel.NONE
            and self.recommended_method not in (None, InterventionMethod.MONITOR_ONLY)
        )

    @property
    def is_monitor_only(self) -> bool:
        """True when the case should be observed without outreach."""
        return not self.hard_stop and self.channel is Channel.NONE


class PolicyEngine:
    """Pure deterministic policy gate (safe to instantiate per call or reuse)."""

    def __init__(self) -> None:  # pragma: no cover - trivial
        self.policy_version = POLICY_VERSION

    # -- public API ---------------------------------------------------------
    def evaluate(self, request: PolicyRequest) -> PolicyDecision:
        """Evaluate compliance, eligibility, and channel for one case."""
        flags = request.compliance
        checks = self.compliance_checks(flags)
        hard_stop, hard_stop_reason = self.check_compliance(flags)

        if hard_stop:
            return PolicyDecision(
                customer_id=request.customer_id,
                risk_tier=request.risk_tier,
                risk_score=request.risk_score,
                hard_stop=True,
                hard_stop_reason=hard_stop_reason,
                eligible_methods=[],
                recommended_method=None,
                channel=Channel.NONE,
                severity=Severity.CRITICAL,
                fired_rule_ids=[rule.rule_id for rule in request.fired_rules],
                compliance_checks=checks,
                rationale=f"Compliance hard-stop: {hard_stop_reason}",
                policy_version=self.policy_version,
            )

        eligible = self.eligible_methods(
            risk_tier=request.risk_tier,
            product_type=request.product_type,
            account_vintage_months=request.account_vintage_months,
            missed_emi_count_rolling=request.missed_emi_count_rolling,
        )
        recommended: InterventionMethod | None = eligible[0] if eligible else None
        channel = self.route_channel(
            risk_tier=request.risk_tier,
            recommended_method=recommended,
            fired_rules=request.fired_rules,
        )

        if channel is Channel.NONE:
            eligible = [InterventionMethod.MONITOR_ONLY]
            recommended = InterventionMethod.MONITOR_ONLY

        if not eligible:
            eligible = [InterventionMethod.MONITOR_ONLY]
            recommended = InterventionMethod.MONITOR_ONLY

        return PolicyDecision(
            customer_id=request.customer_id,
            risk_tier=request.risk_tier,
            risk_score=request.risk_score,
            hard_stop=False,
            hard_stop_reason=None,
            eligible_methods=eligible,
            recommended_method=recommended,
            channel=channel,
            severity=request.risk_tier.severity,
            fired_rule_ids=[rule.rule_id for rule in request.fired_rules],
            compliance_checks=checks,
            rationale=self._rationale(
                risk_tier=request.risk_tier,
                channel=channel,
                recommended=recommended,
                fired_rule_count=len(request.fired_rules),
            ),
            policy_version=self.policy_version,
        )

    # -- compliance ---------------------------------------------------------
    @staticmethod
    def check_compliance(flags: ComplianceFlags) -> tuple[bool, str | None]:
        """Return ``(hard_stop, first_reason)`` in canonical precedence order."""
        for flag_name, reason in HARD_STOP_RULES.items():
            if getattr(flags, flag_name):
                return True, reason
        return False, None

    @staticmethod
    def compliance_checks(flags: ComplianceFlags) -> list[ComplianceCheck]:
        """Four-item audit checklist (clear/passed per real compliance flag)."""
        return [
            ComplianceCheck(
                flag=flag_name,
                label=_CHECK_LABELS[flag_name][0],
                clear=not getattr(flags, flag_name),
                reason=_CHECK_LABELS[flag_name][1],
            )
            for flag_name in HARD_STOP_RULES
        ]

    # -- eligibility --------------------------------------------------------
    @staticmethod
    def eligible_methods(
        *,
        risk_tier: RiskTier,
        product_type: ProductType,
        account_vintage_months: int,
        missed_emi_count_rolling: int,
    ) -> list[InterventionMethod]:
        """Ordered, de-duplicated eligible methods for the given risk shape."""
        if account_vintage_months < 0:
            raise ValueError("account_vintage_months must be >= 0")
        if missed_emi_count_rolling < 0:
            raise ValueError("missed_emi_count_rolling must be >= 0")

        priority = PolicyEngine._priority_order(
            risk_tier=risk_tier, missed_emi_count_rolling=missed_emi_count_rolling
        )
        eligible = [
            method
            for method in priority
            if PolicyEngine._method_eligible(
                method=method,
                product_type=product_type,
                account_vintage_months=account_vintage_months,
                missed_emi_count_rolling=missed_emi_count_rolling,
            )
        ]
        # Preserve declaration order without duplicates.
        return list(dict.fromkeys(eligible))

    @staticmethod
    def _priority_order(
        *, risk_tier: RiskTier, missed_emi_count_rolling: int
    ) -> tuple[InterventionMethod, ...]:
        if risk_tier is RiskTier.HIGH:
            if missed_emi_count_rolling >= 2:
                return (
                    InterventionMethod.RM_CALL,
                    InterventionMethod.RESTRUCTURING,
                    InterventionMethod.PAYMENT_HOLIDAY,
                    InterventionMethod.FINANCIAL_COUNSELING,
                )
            return (
                InterventionMethod.RM_CALL,
                InterventionMethod.PAYMENT_HOLIDAY,
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.FINANCIAL_COUNSELING,
            )
        if risk_tier is RiskTier.MEDIUM:
            if missed_emi_count_rolling >= 2:
                return (
                    InterventionMethod.RESTRUCTURING,
                    InterventionMethod.RM_CALL,
                    InterventionMethod.PAYMENT_HOLIDAY,
                    InterventionMethod.FINANCIAL_COUNSELING,
                )
            if missed_emi_count_rolling == 1:
                return (
                    InterventionMethod.PAYMENT_HOLIDAY,
                    InterventionMethod.RESTRUCTURING,
                    InterventionMethod.RM_CALL,
                    InterventionMethod.FINANCIAL_COUNSELING,
                )
            return (
                InterventionMethod.FINANCIAL_COUNSELING,
                InterventionMethod.RM_CALL,
            )
        return (InterventionMethod.FINANCIAL_COUNSELING,)

    @staticmethod
    def _method_eligible(
        *,
        method: InterventionMethod,
        product_type: ProductType,
        account_vintage_months: int,
        missed_emi_count_rolling: int,
    ) -> bool:
        if method is InterventionMethod.PAYMENT_HOLIDAY:
            return (
                product_type in EMI_CAPABLE_PRODUCTS
                and account_vintage_months >= MIN_VINTAGE_FOR_PAYMENT_HOLIDAY
                and missed_emi_count_rolling <= MAX_MISSED_EMI_FOR_PAYMENT_HOLIDAY
            )
        if method is InterventionMethod.RESTRUCTURING:
            return (
                product_type in RESTRUCTURABLE_PRODUCTS
                and account_vintage_months >= MIN_VINTAGE_FOR_RESTRUCTURING
                and missed_emi_count_rolling >= MIN_MISSED_EMI_FOR_RESTRUCTURING
            )
        # RM escalation, counseling, and monitoring are always administrable.
        return True

    # -- channel ------------------------------------------------------------
    @staticmethod
    def route_channel(
        *,
        risk_tier: RiskTier,
        recommended_method: InterventionMethod | None,
        fired_rules: Sequence[FiredRule] | Iterable[FiredRule] = (),
    ) -> Channel:
        """Exact LLD §6.1 channel policy (deterministic, ordered)."""
        fired_rules = tuple(fired_rules)
        if risk_tier is RiskTier.HIGH:
            return Channel.VOICE
        if risk_tier is RiskTier.MEDIUM:
            if recommended_method in (
                InterventionMethod.RESTRUCTURING,
                InterventionMethod.RM_CALL,
            ):
                return Channel.VOICE
            return Channel.WHATSAPP
        if risk_tier is RiskTier.LOW and fired_rules:
            return Channel.EMAIL
        return Channel.NONE

    # -- ergonomic wrappers -------------------------------------------------
    @classmethod
    def evaluate_flags(
        cls,
        *,
        risk_tier: RiskTier,
        risk_score: float,
        product_type: ProductType,
        account_vintage_months: int,
        missed_emi_count_rolling: int = 0,
        customer_id: str = "UNKNOWN",
        observation_week=None,
        fraud_flag: bool = False,
        legal_npa_flag: bool = False,
        existing_restructuring: bool = False,
        kyc_lapsed: bool = False,
        fired_rules: Sequence[FiredRule] = (),
    ) -> PolicyDecision:
        """Evaluate directly from real DB columns (used by the agent worker)."""
        request = PolicyRequest(
            customer_id=customer_id,
            observation_week=observation_week,
            risk_tier=risk_tier,
            risk_score=risk_score,
            product_type=product_type,
            account_vintage_months=account_vintage_months,
            missed_emi_count_rolling=missed_emi_count_rolling,
            compliance=ComplianceFlags(
                fraud_flag=fraud_flag,
                legal_npa_flag=legal_npa_flag,
                existing_restructuring=existing_restructuring,
                kyc_lapsed=kyc_lapsed,
            ),
            fired_rules=list(fired_rules),
        )
        return cls().evaluate(request)

    @staticmethod
    def _rationale(
        *,
        risk_tier: RiskTier,
        channel: Channel,
        recommended: InterventionMethod | None,
        fired_rule_count: int,
    ) -> str:
        method = recommended.value if recommended else "none"
        return (
            f"{risk_tier.value} tier -> {channel.value} channel; "
            f"recommended={method}; fired_rules={fired_rule_count}"
        )


#: Process-wide stateless singleton for worker/API convenience.
policy_engine = PolicyEngine()
