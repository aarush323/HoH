"""Unified voice call state machine (LLD §7.3).

Single set of stages for audio and text turns::

    opening -> offer_presented -> clarification_or_tips -> closing

Correctness properties implemented here (and unit tested):

* full ``(role, content)`` history for **both** agent and customer turns,
* ``escalate=True`` is hard-wired for ``distressed``, ``dispute``,
  ``request_human`` and ``legal_threat``,
* outcome names reflect the intervention that actually happened
  (``accepted_payment_holiday`` / ``accepted_restructuring`` /
  ``counsellor_requested`` / ``resolved`` / ``escalated`` / ``no_answer``),
* the turn counter increments on turn *entry* (never off-by-one),
* the opening is a pure template: zero LLM calls, so TTFA stays < 600ms,
* deterministic keyword/regex intent classification first (single-word yes/no and
  Hinglish haan/nahi included) with an optional injectable LLM fallback.
"""

from __future__ import annotations

import re
from enum import Enum
from typing import Any, Awaitable, Callable, Literal

from pydantic import BaseModel, ConfigDict

from . import guardrails

__all__ = [
    "Intent",
    "VoiceStage",
    "ESCALATING_INTENTS",
    "INTERVENTION_OUTCOMES",
    "DEFAULT_OFFER_DETAILS",
    "default_offer_detail",
    "CallContext",
    "HistoryTurn",
    "TurnDecision",
    "VoiceStateMachine",
]

MAX_TURNS_DEFAULT = 6

#: Customer-facing phrasing for every routable intervention method.  Voice
#: never speaks internal method slugs or raw channel templates.
DEFAULT_OFFER_DETAILS: dict[str, str] = {
    "payment_holiday": "a short payment holiday on your next EMI",
    "restructuring": "a restructured repayment plan",
    "financial_counseling": "a free session with a financial counsellor",
    "financial_counselling": "a free session with a financial counsellor",
    "rm_call": "a callback with our relationship manager",
}


def default_offer_detail(method: str | None) -> str:
    """Concise spoken description for an intervention method."""

    key = (method or "").strip().lower()
    return DEFAULT_OFFER_DETAILS.get(key, "a plan to help you manage your upcoming payment")


class VoiceStage(str, Enum):
    OPENING = "opening"
    OFFER_PRESENTED = "offer_presented"
    CLARIFICATION_OR_TIPS = "clarification_or_tips"
    CLOSING = "closing"


class Intent(str, Enum):
    DOING_FINE = "doing_fine"
    STRUGGLING = "struggling"
    ACCEPT_OFFER = "accept_offer"
    DECLINE_OFFER = "decline_offer"
    QUESTION_OFFER = "question_offer"
    WANTS_COUNSELLOR = "wants_counsellor"
    REQUEST_HUMAN = "request_human"
    DISTRESSED = "distressed"
    DISPUTE = "dispute"
    LEGAL_THREAT = "legal_threat"
    STOP_CONTACT = "stop_contact"
    UNCLEAR = "unclear"


#: These intents ALWAYS mean a human follow-up, whatever the stage.
ESCALATING_INTENTS: frozenset[Intent] = frozenset(
    {
        Intent.DISTRESSED,
        Intent.DISPUTE,
        Intent.REQUEST_HUMAN,
        Intent.LEGAL_THREAT,
    }
)

#: Outcome names dynamically reflect the intervention that was accepted.
INTERVENTION_OUTCOMES: dict[str, str] = {
    "payment_holiday": "accepted_payment_holiday",
    "restructuring": "accepted_restructuring",
    "financial_counseling": "counsellor_requested",
    "financial_counselling": "counsellor_requested",
    "rm_call": "resolved",
}

Outcome = Literal[
    "accepted_payment_holiday",
    "accepted_restructuring",
    "counsellor_requested",
    "resolved",
    "escalated",
    "no_answer",
]


class CallContext(BaseModel):
    """Everything the call needs to know before the first word is spoken."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    customer_name: str = "there"
    offer_method: str = "payment_holiday"
    offer_detail: str = "a short payment holiday"
    offer_facts: tuple[str, ...] = ()
    payment_date: str | None = None
    max_turns: int = MAX_TURNS_DEFAULT
    tone: str = "warm, unhurried, never pushy"
    language_hint: str | None = None
    intervention_id: str | None = None

    @property
    def accepted_outcome(self) -> str:
        return INTERVENTION_OUTCOMES.get(self.offer_method, "resolved")


class HistoryTurn(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    role: Literal["agent", "user"]
    content: str


class TurnDecision(BaseModel):
    """What the session should do in response to one classified intent."""

    model_config = ConfigDict(extra="forbid")

    intent: Intent
    stage: VoiceStage
    response: str | None = None
    prompt: str | None = None
    terminal: bool = False
    outcome: str | None = None
    escalate: bool = False
    escalate_reason: str | None = None
    needs_clarification: bool = False


# --------------------------------------------------------------------------- #
# Deterministic intent patterns
# --------------------------------------------------------------------------- #
_LEGAL_THREAT = re.compile(
    r"\b(lawyer|solicitor|advocate|legal action|legal notice|legal proceedings|"
    r"sue|suing|take you to court|court case|consumer court|ombudsman|tribunal|"
    r"consumer forum)\b",
    re.I,
)
_DISTRESSED = re.compile(
    r"\b(distress\w*|depress\w*|anxious|anxiety|panic\w*|overwhelm\w*|hopeless|"
    r"desperate|can'?t cope|cannot cope|breaking down|breakdown|cry\w*|suicid\w*|"
    r"kill myself|end my life|ashamed|humiliat\w*|frustrat\w*|upset|furious|"
    r"angry|sick of this|scared|terrified)\b",
    re.I,
)
_DISPUTE = re.compile(
    r"\b(dispute\w*|wrong amount|incorrect|not mine|never (?:took|asked|agreed|"
    r"signed)|unauthori[sz]ed|fraud\w*|cheat\w*|refund|complaint|complain\w*|"
    r"charged twice|double charge|duplicate charge|statement is wrong)\b",
    re.I,
)
_REQUEST_HUMAN = re.compile(
    r"\b(human|real person|representative|supervisor|manager|speak to someone|"
    r"talk to someone|speak with someone|talk to a person|connect me|transfer me|"
    r"put me through)\b|^\s*transfer\s*[.!?]?\s*$",
    re.I,
)
_COUNSELLOR = re.compile(
    r"\b(counsel\w*|advisor|adviser|guidance|budget help|mentor|financial help)\b"
    r"|^\s*help\s*[.!?]?\s*$",
    re.I,
)
_STOP_CONTACT = re.compile(
    r"\b(stop calling|stop contacting|don'?t call|do not call|unsubscribe|"
    r"opt out|remove my number|take me off)\b|^\s*stop\s*[.!?]?\s*$",
    re.I,
)
_ACCEPT = re.compile(
    r"^\s*(?:yes|yeah|yep|yup|ok|okay|sure|haan|han|ha|definitely|absolutely|"
    r"certainly|please do|go ahead|do it|let'?s do it|that works|sounds good|"
    r"alright|fine|why not|yes please|haan ji|sign me up)\b"
    r"|\b(go ahead|let'?s do it|sign me up|why not)\b",
    re.I,
)
_DECLINE = re.compile(
    r"^\s*(?:no|nope|nah|nahi|na|not now|not interested|no thanks|no thank you|"
    r"i'?m fine|i am fine|i'?ll manage|i will manage|i can manage|don'?t need|"
    r"do not need|not needed|never mind|leave it)\b"
    r"|\b(not interested|no thanks|i'?ll manage|i can manage|don'?t need it)\b",
    re.I,
)
_QUESTION = re.compile(
    r"^\s*(?:what|how|why|when|who|which|where|can i|could i|do i|does it|"
    r"will it|would it|is it|am i|should i|explain|tell me)\b|\?\s*$",
    re.I,
)
_CONFIDENT = re.compile(
    r"\b(i'?ll pay|i will pay|will pay|pay on time|paying on time|already paid|"
    r"paid it|paid already|no problem|no issues?|all good|i'?m fine|i am fine|"
    r"fine thanks|not a problem|no worries|sorted)\b",
    re.I,
)
_STRUGGLING = re.compile(
    r"\b(tight|difficult|difficulty|hard|struggl\w*|can'?t afford|cannot afford|"
    r"no money|short of (?:money|cash)|jobless|lost my job|job loss|salary delay|"
    r"salary late|delayed|medical|hospital|emergency|worried|worry|tension|"
    r"problem|issue|trouble|behind on|late payment|partial payment|not sure|"
    r"maybe|might|hopefully|i'?ll try|give it a try)\b",
    re.I,
)


def _clean(text: str) -> str:
    return " ".join((text or "").strip().split())


class VoiceStateMachine:
    """Per-call state machine.  Instantiate one per session, never share."""

    def __init__(
        self,
        context: CallContext,
        *,
        intent_llm: Callable[[str], Awaitable[str]] | None = None,
    ) -> None:
        self._context = context
        self._intent_llm = intent_llm
        self._stage = VoiceStage.OPENING
        self._turn = 0
        self._history: list[HistoryTurn] = []
        self._intents: list[Intent] = []
        self._outcome: str | None = None
        self._escalate = False
        self._escalate_reason: str | None = None
        self._opted_out = False
        self._accepted = False
        self._counsellor = False

    # ------------------------------------------------------------------ accessors
    @property
    def context(self) -> CallContext:
        return self._context

    @property
    def stage(self) -> VoiceStage:
        return self._stage

    @property
    def turn(self) -> int:
        return self._turn

    @property
    def history(self) -> tuple[HistoryTurn, ...]:
        return tuple(self._history)

    @property
    def intents(self) -> tuple[Intent, ...]:
        return tuple(self._intents)

    @property
    def outcome(self) -> str | None:
        return self._outcome

    @property
    def escalate(self) -> bool:
        return self._escalate

    @property
    def escalate_reason(self) -> str | None:
        return self._escalate_reason

    @property
    def opted_out(self) -> bool:
        return self._opted_out

    @property
    def max_turns(self) -> int:
        return self._context.max_turns

    # -------------------------------------------------------------------- history
    def approved_facts(self) -> tuple[str, ...]:
        """Single grounding allowlist shared by prompts and output guardrails."""

        facts: list[str] = []
        for fact in (
            *self._context.offer_facts,
            self._context.offer_detail,
            self._context.customer_name,
        ):
            cleaned = str(fact or "").strip()
            if cleaned and cleaned not in facts:
                facts.append(cleaned)
        if self._context.payment_date:
            facts.append(f"Upcoming payment date: {self._context.payment_date}")
        return tuple(facts)

    def begin_turn(self) -> int:
        """Enter a new turn.  Increment happens exactly here (no off-by-one)."""

        self._turn += 1
        return self._turn

    def add_user(self, text: str) -> None:
        cleaned = _clean(text)
        if cleaned:
            self._history.append(HistoryTurn(role="user", content=cleaned))

    def add_agent(self, text: str) -> None:
        cleaned = _clean(text)
        if cleaned:
            self._history.append(HistoryTurn(role="agent", content=cleaned))

    # ------------------------------------------------------------------- opening
    def opening(self) -> str:
        """Templated, deterministic opening.  Zero LLM calls by design."""

        name = self._context.customer_name
        if self._context.payment_date:
            return (
                f"Hi {name}, this is Maya from Early Signal. I'm calling about your "
                f"upcoming payment on {self._context.payment_date} — will you be able "
                "to make it comfortably?"
            )
        return (
            f"Hi {name}, this is Maya from Early Signal. I'm calling about your "
            "upcoming payment — will you be able to make it comfortably?"
        )

    # -------------------------------------------------------------- classification
    def classify(self, text: str) -> Intent:
        """Deterministic keyword/regex classification, stage aware."""

        message = _clean(text)
        if not message:
            return Intent.UNCLEAR

        if _LEGAL_THREAT.search(message):
            return Intent.LEGAL_THREAT
        if _DISTRESSED.search(message):
            return Intent.DISTRESSED
        if _DISPUTE.search(message):
            return Intent.DISPUTE
        if _REQUEST_HUMAN.search(message):
            return Intent.REQUEST_HUMAN
        if _STOP_CONTACT.search(message):
            return Intent.STOP_CONTACT
        if _COUNSELLOR.search(message):
            return Intent.WANTS_COUNSELLOR

        offering = self._stage in (VoiceStage.OFFER_PRESENTED, VoiceStage.CLARIFICATION_OR_TIPS)

        if offering:
            if _ACCEPT.search(message):
                return Intent.ACCEPT_OFFER
            if _DECLINE.search(message):
                return Intent.DECLINE_OFFER
            if _QUESTION.search(message):
                return Intent.QUESTION_OFFER
            if _STRUGGLING.search(message):
                return Intent.STRUGGLING
            return Intent.UNCLEAR

        # opening / closing
        if _CONFIDENT.search(message):
            return Intent.DOING_FINE
        if _STRUGGLING.search(message):
            return Intent.STRUGGLING
        if _QUESTION.search(message):
            return Intent.QUESTION_OFFER
        if _ACCEPT.search(message) or re.fullmatch(r"\s*(?:yes|yeah|yep|haan)\s*[.!]?\s*", message, re.I):
            # "yes" answers "will you be able to make it?" -> confident.
            return Intent.DOING_FINE
        if _DECLINE.search(message) or re.fullmatch(r"\s*(?:no|nope|nahi)\s*[.!]?\s*", message, re.I):
            # "no" answers the same question -> they need help.
            return Intent.STRUGGLING
        return Intent.UNCLEAR

    async def classify_async(self, text: str) -> Intent:
        """Deterministic first, optional LLM fallback only when truly unclear."""

        intent = self.classify(text)
        if intent is not Intent.UNCLEAR or self._intent_llm is None:
            return intent
        try:
            label = await self._intent_llm(_clean(text))
        except Exception:  # noqa: BLE001 - fallback must never break the call
            return intent
        return _parse_intent_label(label)

    # ------------------------------------------------------------------- decisions
    async def decide(self, intent: Intent) -> TurnDecision:
        self._intents.append(intent)
        self._escalate = False
        self._escalate_reason = None

        if self._stage is VoiceStage.CLOSING:
            return self._terminal_decision(intent, self._outcome or "resolved", escalate=self._escalate)

        if intent in ESCALATING_INTENTS:
            return self._escalation_decision(intent)

        if intent is Intent.STOP_CONTACT:
            self._opted_out = True
            text = (
                f"Understood, {self._context.customer_name}. I'll note that you'd prefer "
                "not to be contacted, and we'll respect that. Take care."
            )
            return self._terminal_decision(intent, "resolved", response=text)

        if intent is Intent.WANTS_COUNSELLOR:
            self._counsellor = True
            self._stage = VoiceStage.CLOSING
            text = (
                f"Of course, {self._context.customer_name} — I'll have one of our "
                "financial counsellors reach out to you today."
            )
            return self._terminal_decision(
                intent, "counsellor_requested", response=text, stage=VoiceStage.CLOSING
            )

        if self._stage is VoiceStage.OPENING:
            return self._decide_opening(intent)
        if self._stage is VoiceStage.OFFER_PRESENTED:
            return self._decide_offer(intent)
        return self._decide_clarification(intent)

    def _decide_opening(self, intent: Intent) -> TurnDecision:
        name = self._context.customer_name
        if intent is Intent.DOING_FINE:
            date_phrase = f" on {self._context.payment_date}" if self._context.payment_date else ""
            text = (
                f"That's wonderful to hear, {name}. You're all set for your payment"
                f"{date_phrase}. Have a lovely day!"
            )
            return self._terminal_decision(intent, "resolved", response=text)
        if intent is Intent.STRUGGLING:
            self._stage = VoiceStage.OFFER_PRESENTED
            return TurnDecision(
                intent=intent,
                stage=self._stage,
                response=self._offer_pitch(),
            )
        if intent is Intent.ACCEPT_OFFER:
            # Accepting at the opening is just "yes, I can pay".
            return self._decide_opening(Intent.DOING_FINE)
        if intent is Intent.DECLINE_OFFER:
            return self._decide_opening(Intent.STRUGGLING)
        if intent is Intent.QUESTION_OFFER:
            return TurnDecision(
                intent=intent,
                stage=self._stage,
                prompt=self._question_prompt(),
            )
        return self._clarify(intent)

    def _decide_offer(self, intent: Intent) -> TurnDecision:
        name = self._context.customer_name
        if intent is Intent.ACCEPT_OFFER:
            self._accepted = True
            outcome = self._context.accepted_outcome
            text = self._acceptance_text(outcome)
            return self._terminal_decision(intent, outcome, response=text)
        if intent is Intent.DECLINE_OFFER:
            self._stage = VoiceStage.CLARIFICATION_OR_TIPS
            text = (
                f"No problem at all, {name}. One quick tip: reviewing your subscriptions "
                "and direct debits often frees up a little each month. Would it help to "
                "speak with a financial advisor?"
            )
            return TurnDecision(intent=intent, stage=self._stage, response=text)
        if intent is Intent.QUESTION_OFFER:
            return TurnDecision(intent=intent, stage=self._stage, prompt=self._question_prompt())
        if intent is Intent.STRUGGLING:
            # Reassure, keep the offer on the table.
            return TurnDecision(intent=intent, stage=self._stage, response=self._offer_pitch())
        return self._clarify(intent)

    def _decide_clarification(self, intent: Intent) -> TurnDecision:
        name = self._context.customer_name
        if intent is Intent.ACCEPT_OFFER:
            self._accepted = True
            outcome = self._context.accepted_outcome
            return self._terminal_decision(intent, outcome, response=self._acceptance_text(outcome))
        if intent is Intent.DECLINE_OFFER:
            text = (
                f"Completely understood, {name}. If anything changes, we're here to help "
                "— take care."
            )
            return self._terminal_decision(intent, "resolved", response=text)
        if intent is Intent.QUESTION_OFFER:
            return TurnDecision(intent=intent, stage=self._stage, prompt=self._question_prompt())
        return self._clarify(intent)

    # -------------------------------------------------------------------- helpers
    def _clarify(self, intent: Intent) -> TurnDecision:
        return TurnDecision(
            intent=intent,
            stage=self._stage,
            response="Sorry, I didn't quite catch that — could you say that once more?",
            needs_clarification=True,
        )

    def _escalation_decision(self, intent: Intent) -> TurnDecision:
        """distressed / dispute / request_human / legal_threat -> escalate=True always."""

        name = self._context.customer_name
        self._escalate = True
        self._escalate_reason = intent.value
        self._stage = VoiceStage.CLOSING

        if intent is Intent.DISTRESSED:
            text = (
                f"I'm really sorry you're going through this, {name}. I'm going to have "
                "someone from our care team call you back today."
            )
        elif intent is Intent.DISPUTE:
            text = (
                f"I completely understand, {name}. I'll have the right person look into "
                "those details and call you back today."
            )
        elif intent is Intent.LEGAL_THREAT:
            text = (
                f"I understand, {name}. I'll make sure our specialist team reviews this "
                "and gets back to you today."
            )
        else:  # REQUEST_HUMAN
            text = f"Of course, {name} — let me connect you with a colleague right away."
        return self._terminal_decision(
            intent, "escalated", response=text, stage=VoiceStage.CLOSING, escalate=True
        )

    def _terminal_decision(
        self,
        intent: Intent,
        outcome: str,
        *,
        response: str | None = None,
        stage: VoiceStage = VoiceStage.CLOSING,
        escalate: bool = False,
    ) -> TurnDecision:
        self._stage = stage
        self._outcome = outcome
        if escalate:
            self._escalate = True
        return TurnDecision(
            intent=intent,
            stage=stage,
            response=response,
            terminal=True,
            outcome=outcome,
            escalate=escalate or self._escalate,
            escalate_reason=self._escalate_reason,
        )

    def _offer_pitch(self) -> str:
        name = self._context.customer_name
        detail = self._context.offer_detail.lower()
        extra_facts = [fact for fact in self._context.offer_facts if fact.lower() not in detail]
        facts = " ".join(
            fact if fact.endswith((".", "!", "?")) else f"{fact}."
            for fact in extra_facts[:2]
        )
        pitch = (
            f"I really appreciate you telling me that, {name}. We can offer "
            f"{self._context.offer_detail}."
        )
        if facts:
            pitch = f"{pitch} {facts}"
        return f"{pitch} Would you like me to arrange it?"

    def _acceptance_text(self, outcome: str) -> str:
        name = self._context.customer_name
        if outcome == "accepted_payment_holiday":
            return (
                f"That's great, {name} — I've noted the payment holiday and our payments "
                "team will confirm it with you shortly."
            )
        if outcome == "accepted_restructuring":
            return (
                f"Thank you, {name} — I've noted that and our restructuring specialist "
                "will call you to sort it out."
            )
        if outcome == "counsellor_requested":
            return (
                f"Lovely, {name} — I'll arrange a session with one of our financial "
                "counsellors for you."
            )
        return (
            f"Perfect, {name} — I've noted that and the right person will reach out to "
            "you today."
        )

    def _question_prompt(self) -> str:
        messages = guardrails.build_messages(
            customer_name=self._context.customer_name,
            stage=self._stage.value,
            approved_facts=self.approved_facts(),
            history=self._history,
        )
        return guardrails.render_prompt(messages)

    # ------------------------------------------------------- guardrail / transfer
    def force_transfer(self, reason: str = "guardrail_violation") -> str:
        """Terminate cleanly after a second guardrail failure."""

        self._stage = VoiceStage.CLOSING
        self._outcome = "escalated"
        self._escalate = True
        self._escalate_reason = reason
        self.add_agent(guardrails.TRANSFER_TEXT)
        return guardrails.TRANSFER_TEXT

    # --------------------------------------------------------------------- closing
    def closing_line(self) -> str:
        name = self._context.customer_name
        return f"Thanks for your time, {name}. If anything changes, we're here to help. Take care."

    def infer_outcome(self) -> str:
        """Outcome when the call ends without an explicit terminal decision."""

        if self._outcome:
            return self._outcome
        if self._accepted:
            return self._context.accepted_outcome
        if self._counsellor:
            return "counsellor_requested"
        if self._escalate:
            return "escalated"
        if any(i in (Intent.DECLINE_OFFER, Intent.DOING_FINE, Intent.STOP_CONTACT) for i in self._intents):
            return "resolved"
        return "no_answer"

    def summary(self) -> dict[str, Any]:
        return {
            "outcome": self.infer_outcome(),
            "escalate": self._escalate,
            "escalate_reason": self._escalate_reason,
            "turns_taken": self._turn,
            "stage": self._stage.value,
            "intents": [intent.value for intent in self._intents],
            "opted_out": self._opted_out,
            "accepted": self._accepted,
            "counsellor_requested": self._counsellor,
            "transcript": [
                {"role": turn.role, "content": turn.content} for turn in self._history
            ],
        }


_VALID_LABELS: dict[str, Intent] = {intent.value: intent for intent in Intent}
_LABEL_ALIASES: dict[str, Intent] = {
    "yes": Intent.ACCEPT_OFFER,
    "accept": Intent.ACCEPT_OFFER,
    "accepts_offer": Intent.ACCEPT_OFFER,
    "no": Intent.DECLINE_OFFER,
    "decline": Intent.DECLINE_OFFER,
    "declines_offer": Intent.DECLINE_OFFER,
    "question": Intent.QUESTION_OFFER,
    "human": Intent.REQUEST_HUMAN,
    "counsellor": Intent.WANTS_COUNSELLOR,
    "counselor": Intent.WANTS_COUNSELLOR,
    "emotional": Intent.DISTRESSED,
    "fine": Intent.DOING_FINE,
    "confident": Intent.DOING_FINE,
    "hardship": Intent.STRUGGLING,
    "opt_out": Intent.STOP_CONTACT,
}


def _parse_intent_label(label: Any) -> Intent:
    if isinstance(label, Intent):
        return label
    token = _clean(str(label or "")).lower().replace(" ", "_")
    for key in (token, token.split("_")[0]):
        if key in _VALID_LABELS:
            return _VALID_LABELS[key]
        if key in _LABEL_ALIASES:
            return _LABEL_ALIASES[key]
    return Intent.UNCLEAR
