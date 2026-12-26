"""Serving-time scorer: one customer-week in, calibrated risk + explanation out.

Port of the reference repo's serving adapter. The numeric pipeline lives in
``src.ml.service.ScorerService`` (single source of truth); this module keeps the
original panel-backed API — ``Scorer.score(customer_id, week_idx, overrides)``
returns the same rich record the reference UI consumed, built from the service's
11-stage trace.
"""
import json
import os

# OpenMP guards must precede the lightgbm/torch imports below (see src.ml.ews).
os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")

import pandas as pd  # noqa: E402

from . import config as C  # noqa: E402
from . import data  # noqa: E402
from src.ml.service import ScorerService  # noqa: E402

# Fields the UI lets you tweak for "what-if" analysis on the current week.
WHAT_IF_FIELDS = [
    "salary_delay_days", "avg_daily_balance_inr", "net_cashflow_ratio", "savings_drawdown_pct",
    "credit_card_utilization_pct", "upi_to_lending_apps_count", "num_bills_paid_late_last_4w",
    "financial_stress_queries", "emi_bounced_flag", "missed_emi_count_rolling",
]
INGEST_SHOW = [
    "salary_delay_days", "avg_daily_balance_inr", "credit_card_utilization_pct",
    "upi_to_lending_apps_count", "emi_due_this_week", "emi_bounced_flag", "missed_emi_count_rolling",
    "financial_stress_queries",
]
FEATURE_SHOW = [
    "weeks_to_emi_due", "salary_delay_days__d1", "avg_daily_balance_inr__rm3",
    "credit_card_utilization_pct__max_sofar", "emi_bounced__cum",
]
ACTIONS = {
    "High": {"action": "Relationship-manager call", "approval": True,
             "why": "High risk: queued for a relationship-manager call. A human must approve before anyone contacts the customer."},
    "Medium": {"action": "Digital nudge", "approval": True,
               "why": "Medium risk: a supportive check-in message is drafted and waits for human approval."},
    "Low": {"action": "Monitor", "approval": False,
            "why": "Low risk: no contact. The customer is re-scored automatically next week."},
}
TIMELINE_FIELDS = [
    "salary_delay_days", "avg_daily_balance_inr", "credit_card_utilization_pct",
    "upi_to_lending_apps_count", "savings_drawdown_pct", "net_cashflow_ratio",
    "emi_bounced_flag", "missed_emi_count_rolling", "financial_stress_queries",
]


def _num(v):
    try:
        f = float(v)
        return int(f) if f.is_integer() else round(f, 3)
    except (TypeError, ValueError):
        return str(v)


class Scorer:
    """Panel-backed facade over :class:`src.ml.service.ScorerService`."""

    def __init__(self):
        self.service = ScorerService()
        b = self.service.bundle
        self.b = b
        self.panel = data.load_panel()
        self.by_customer = {k: g.reset_index(drop=True) for k, g in self.panel.groupby(C.ID)}
        self.portfolio = pd.read_json(C.ARTIFACT_DIR / "portfolio.json")
        self.metrics = json.loads((C.REPORT_DIR / "metrics.json").read_text())
        self.thr = b["thresholds"]
        self.test_set = set(b["test_customers"])
        # Warm up torch / LightGBM so the first live request isn't slow.
        self.score(b["test_customers"][0])

    # ------------------------------------------------------------ helpers
    def tier(self, p):
        return self.service.tier_of(p)

    def history(self, customer_id, week_idx=None, overrides=None):
        if customer_id not in self.by_customer:
            raise KeyError(customer_id)
        h = self.by_customer[customer_id]
        if week_idx is not None:
            h = h[h[C.WEEK_IDX] <= int(week_idx)]
        # Overrides are applied causally to the last row inside the service.
        return h.tail(C.SEQ_LEN).copy()

    # --------------------------------------------------------------- core
    def score(self, customer_id, week_idx=None, overrides=None, explain_seq=True):
        """Run one customer-week through the full pipeline.

        Every stage is timed and records the real values it consumed and
        produced in `steps`, which the UI shows as the record's trail.
        """
        hist = self.history(customer_id, week_idx, None)
        result = self.service.score_raw(hist, overrides=overrides, explain_seq=explain_seq)
        # Raw (override-applied) last-row values for the ingest display.
        applied = self.service._prepare_history(
            self.by_customer[customer_id].tail(C.SEQ_LEN).copy(), customer_id)
        applied = self.service._apply_overrides(applied, overrides)
        cur = applied.iloc[-1]

        steps_ui = []
        for s in result["steps"]:
            steps_ui.append({"id": s["stage"].value, "title": STAGE_UI_TITLES.get(
                s["stage"].value, s["stage"].value), "what": s["what"], "status": s["status"],
                "ms": s["ms"], "data": _ui_data(s["stage"], s["data"], cur, result, explain_seq)})

        action = ACTIONS[result["tier"]]
        label = None if overrides else int(cur[C.TARGET]) if C.TARGET in cur else None
        return {
            "customer_id": customer_id,
            "week_idx": result["week_idx"],
            "week": result["week"],
            "risk": result["risk"],
            "tier": result["tier"],
            "p_lgb": result["p_lgb"],
            "p_gru": result["p_gru"],
            "stack_raw": result["stack_raw"],
            "weights": result["weights"],
            "thresholds": result["thresholds"],
            "factors": result["factors"],
            "week_importance": result["week_importance"],
            "prefilter": result["prefilter"],
            "action": action["action"],
            "actual_label": label,
            "is_test_customer": customer_id in self.test_set,
            "overrides": result["overrides"],
            "steps": steps_ui,
            "total_ms": result["total_ms"],
        }

    # ---------------------------------------------------------- read APIs
    def customer(self, customer_id):
        h = self.by_customer[customer_id]
        first = h.iloc[0]
        port = self.portfolio[self.portfolio[C.ID] == customer_id].sort_values(C.WEEK_IDX)
        timeline = []
        for _, r in h.iterrows():
            row = {"week_idx": int(r[C.WEEK_IDX]), "week": pd.Timestamp(r[C.WEEK]).strftime("%Y-%m-%d"),
                   "label": int(r[C.TARGET]), **{f: float(r[f]) for f in TIMELINE_FIELDS}}
            pr = port[port[C.WEEK_IDX] == r[C.WEEK_IDX]]
            if len(pr):
                row.update({"risk": float(pr["risk"].iloc[0]), "p_lgb": float(pr["p_lgb"].iloc[0]),
                            "p_gru": float(pr["p_gru"].iloc[0])})
            timeline.append(row)
        return {
            "customer_id": customer_id,
            "profile": {k: (first[k] if isinstance(first[k], str) else float(first[k]))
                        for k in C.STATIC_NUM_COLS + ["customer_segment", "geography_zone", "product_type"]},
            "timeline": timeline,
            "what_if_fields": {f: float(h[f].iloc[-1]) for f in WHAT_IF_FIELDS},
            "is_test_customer": customer_id in self.test_set,
        }


STAGE_UI_TITLES = {
    "kafka_ingest": "Weekly record received",
    "cassandra_window": "Behaviour history retrieved",
    "causal_trends": "Feature engineering",
    "rbi_rules": "Early-warning rules",
    "lightgbm": "LightGBM (current standing)",
    "sequence_window": "Behaviour sequence assembled",
    "attn_gru": "Attention-GRU (behaviour over time)",
    "meta_stacker": "Meta-learner fuses both models",
    "calibration": "Probability calibration",
    "policy_gate": "Risk tier",
    "langgraph_hitl": "Explanation",
}


def _ui_data(stage, data, cur, result, explain_seq):
    """Reference-UI payloads for the canonical stages (cur = raw last row)."""
    from src.domain.enums import ScoringStage

    if stage == ScoringStage.KAFKA_INGEST:
        return {"customer_id": result["customer_id"], "week": result["week"],
                "week_number": int(cur[C.WEEK_IDX]) + 1,
                "weeks_of_history": data["weeks_of_history"],
                "raw_fields": int(len(C.BEHAVIOURAL) + len(C.STATIC_NUM_COLS) + len(C.CAT_COLS)),
                "sample": {f: _num(cur[f]) for f in INGEST_SHOW if f in cur},
                "what_if_overrides": result["overrides"]}
    if stage == ScoringStage.CAUSAL_TRENDS:
        return {"tabular_features": data["tabular_features"],
                "sequence_features": data["sequence_features"],
                "examples": {}}
    return data
