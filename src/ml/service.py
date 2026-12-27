"""EWS ScorerService — serving-time scorer for one customer-week (LLD §5.1).

Ported from the reference repo's ``inference.py`` scoring pipeline and adapted
to the Early Signal domain contracts (``src/domain/schemas.py``):

    history (<=12 weeks, ASC) -> causal trend features -> category codec
      -> RBI rule prefilter audit -> LightGBM + TreeSHAP -> causal 12w window
      -> AttnGRU (strict eval) -> history-aware meta-learner -> calibrator
      -> cost-based tier -> additive explanation + timed 11-stage trace.

Environment guards are set before any ``lightgbm``/``torch`` import (OpenMP
deadlock protection, see ``src/ml/ews/__init__.py``).
"""
from __future__ import annotations

import os

os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")

import json
import threading
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable

import joblib
import numpy as np
import pandas as pd
import torch

from src.core.config import get_settings
from src.core.metrics import (
    inference_in_flight_dec,
    inference_in_flight_inc,
    observe_inference_stage,
    record_inference_call,
    set_model_info,
)
from src.domain.enums import (InterventionMethod, RiskTier, ScoringStage,
                              Severity, StageStatus)
from src.domain.schemas import Attribution, FiredRule, ScoreResult, StageTrace

from .artifacts import verify_artifacts

from .ews import _compat
from .ews import config as C
from .ews import data as ews_data
from .ews import explain, features, prefilter, sequence, stacking

MODEL_VERSION = get_settings().ews_model_version

# Counterfactual edit fields: any numeric canonical column may be overridden;
# these week-on-week velocity columns are recomputed to stay consistent.
_DERIVED_VELOCITY = {
    "avg_daily_balance_inr": "balance_velocity",
    "salary_delay_days": "salary_delay_delta",
    "upi_to_lending_apps_count": "upi_lending_delta",
    "savings_drawdown_pct": "savings_drawdown_velocity",
}

# Exact relief-to-feature mappings (LLD §5.1 simulate_relief).
RESTRUCTURING_EMI_CUT = 0.70

STAGE_TITLES = {
    ScoringStage.KAFKA_INGEST: "Weekly record received",
    ScoringStage.CASSANDRA_WINDOW: "Causal history window assembled",
    ScoringStage.CAUSAL_TRENDS: "Feature engineering",
    ScoringStage.RBI_RULES: "Early-warning rules",
    ScoringStage.LIGHTGBM: "LightGBM (current standing)",
    ScoringStage.SEQUENCE_WINDOW: "Behaviour sequence assembled",
    ScoringStage.ATTENTION_GRU: "Attention-GRU (behaviour over time)",
    ScoringStage.META_STACKER: "Meta-learner fuses both models",
    ScoringStage.CALIBRATION: "Probability calibration",
    ScoringStage.POLICY_GATE: "Risk tier",
    ScoringStage.LANGGRAPH_HITL: "Explanation & policy handoff",
}

# Internal step statuses -> canonical StageStatus values.
_STAGE_STATUS = {
    "ok": StageStatus.OK,
    "flag": StageStatus.DEGRADED,
    "skipped": StageStatus.SKIPPED,
    "error": StageStatus.ERROR,
}


def _batch_steps(p: dict, combined: list[dict], lgb_f: list[dict], bias: float,
                 contrib: np.ndarray, p_lgb: float, p_gru: float, s: float, risk: float,
                 tier: str, attn: np.ndarray, week_numbers: list[int], n_real: int,
                 stage_ms: dict, batch_size: int, explained: bool,
                 thresholds: dict) -> list[dict]:
    """The 11-stage trace for a batch-scored item (batch-level timings)."""
    prep = round(stage_ms.get("prep", 0.0), 3)
    lgb_ms = round(stage_ms.get("lightgbm", 0.0), 3)
    gru_ms = round(stage_ms.get("gru", 0.0), 3)
    meta_ms = round(stage_ms.get("meta", 0.0), 3)

    def step(stage, what, data, ms, status="ok"):
        return {"stage": stage, "what": what, "status": status, "ms": ms, "data": data}

    return [
        step(ScoringStage.KAFKA_INGEST, STAGE_TITLES[ScoringStage.KAFKA_INGEST],
             {"customer_id": p["cid"], "week": str(p["week"]),
              "week_number": p["w"] + 1, "weeks_of_history": int(p["hist_len"]),
              "overrides": {k: float(v) for k, v in p["overrides"].items()},
              "batch_size": batch_size}, prep),
        step(ScoringStage.CASSANDRA_WINDOW, STAGE_TITLES[ScoringStage.CASSANDRA_WINDOW],
             {"weeks_fetched": int(p["hist_len"]), "window_weeks": int(min(p["hist_len"], C.SEQ_LEN)),
              "ending_week": str(p["week"]), "chronological": True}, prep),
        step(ScoringStage.CAUSAL_TRENDS, STAGE_TITLES[ScoringStage.CAUSAL_TRENDS],
             {"tabular_features": len(p["raw_row"]), "causal_only": True}, prep),
        step(ScoringStage.RBI_RULES, STAGE_TITLES[ScoringStage.RBI_RULES],
             {"rules": p["rules"], "fired": len(p["fired_names"]),
              "fired_names": p["fired_names"], "gate": "route" if p["fired_names"] else "would skip"},
             prep, status="flag" if p["fired_names"] else "ok"),
        step(ScoringStage.LIGHTGBM, STAGE_TITLES[ScoringStage.LIGHTGBM],
             {"probability": round(p_lgb, 4), "log_odds": round(float(contrib.sum()), 4),
              "baseline_log_odds": round(bias, 4),
              "shap_sum_check": round(float(contrib[:-1].sum() + bias), 4),
              "top_drivers": [{"feature": f["feature"], "label": f["label"],
                               "value": f["value"], "shap": round(f["contribution"], 3)}
                              for f in lgb_f[:5]]}, lgb_ms),
        step(ScoringStage.SEQUENCE_WINDOW, STAGE_TITLES[ScoringStage.SEQUENCE_WINDOW],
             {"shape": [int(p["x"].shape[0]), int(p["x"].shape[1])],
              "real_weeks": week_numbers, "padded_weeks": int(C.SEQ_LEN - n_real)}, prep),
        step(ScoringStage.ATTENTION_GRU, STAGE_TITLES[ScoringStage.ATTENTION_GRU],
             {"probability": round(p_gru, 4), "attention": [{"week": wk, "weight": round(float(a), 4)}
                                                            for wk, a in zip(week_numbers, attn[-n_real:])],
              "eval_mode": True}, gru_ms),
        step(ScoringStage.META_STACKER, STAGE_TITLES[ScoringStage.META_STACKER],
             {"p_stacked": round(s, 4), "early_history": p["w"] < stacking.EARLY_WEEKS}, meta_ms),
        step(ScoringStage.CALIBRATION, STAGE_TITLES[ScoringStage.CALIBRATION],
             {"method": "batched", "before": round(s, 4), "after": round(risk, 4)}, meta_ms),
        step(ScoringStage.POLICY_GATE, STAGE_TITLES[ScoringStage.POLICY_GATE],
             {"risk": round(risk, 4), "tier": tier,
              "medium_threshold": round(thresholds["medium"], 4),
              "high_threshold": round(thresholds["high"], 4),
              "cost_fn": thresholds.get("cost_fn"), "cost_fp": thresholds.get("cost_fp")},
             0.0, status="flag" if tier != "Low" else "ok"),
        step(ScoringStage.LANGGRAPH_HITL, STAGE_TITLES[ScoringStage.LANGGRAPH_HITL],
             {"explain_seq": explained,
              "top_reasons": [{"feature": c["feature"], "label": c["label"],
                               "effect": round(c["contribution"], 3), "sources": c["sources"]}
                              for c in combined[:5]],
              "handoff": "policy engine" if tier != "Low" else "monitor only"}, 0.0),
    ]


class InferenceOverloadedError(RuntimeError):
    """Raised when bounded EWS inference concurrency cannot be acquired."""


class ScorerService:
    """Loads the EWS artifact bundle once and scores customer-weeks.

    Parameters
    ----------
    artifact_dir:
        Directory holding ``bundle.joblib``, ``lgb_model.txt`` and
        ``seq_model.pt``. Defaults to ``ews.config.ARTIFACT_DIR``.
    history_loader:
        Optional callable ``(customer_id, observation_week) -> DataFrame`` or a
        storage object exposing ``fetch_latest_window(customer_id,
        observation_week)`` (e.g. ``CassandraStore``), used by
        :meth:`score_customer_week`.
    demo_mode:
        When true, missing artifacts do not raise at construction (the score
        call itself will). Defaults to ``Settings.demo_mode``.
    """

    def __init__(self, artifact_dir: str | Path | None = None,
                 history_loader: Callable | Any | None = None,
                 demo_mode: bool | None = None,
                 max_concurrency: int | None = None,
                 acquire_timeout_seconds: float | None = None):
        settings = get_settings()
        self.artifact_dir = Path(artifact_dir) if artifact_dir else Path(C.ARTIFACT_DIR)
        self.history_loader = history_loader
        self.demo_mode = (demo_mode if demo_mode is not None
                          else settings.demo_mode)
        self._metrics_cache: dict | None = None
        self._inference_max_concurrency = int(
            max_concurrency
            if max_concurrency is not None
            else settings.ews_inference_max_concurrency
        )
        if self._inference_max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self._inference_acquire_timeout_seconds = float(
            acquire_timeout_seconds
            if acquire_timeout_seconds is not None
            else settings.ews_inference_acquire_timeout_seconds
        )
        if self._inference_acquire_timeout_seconds <= 0:
            raise ValueError("acquire_timeout_seconds must be > 0")
        self._inference_slots = threading.BoundedSemaphore(
            self._inference_max_concurrency
        )

        required = [C.BUNDLE_FILE, C.LGB_FILE, C.SEQ_FILE]
        missing = [f for f in required if not (self.artifact_dir / f).exists()]
        if missing:
            msg = (f"EWS artifacts missing in {self.artifact_dir}: {missing}. "
                   f"Train with `python3 scripts/train_ews.py` or point "
                   f"artifact_dir at a valid bundle.")
            if self.demo_mode:
                self._load_error: str | None = msg
                self.artifact_manifest: dict | None = None
                self.artifact_digest = ""
                return
            raise RuntimeError(msg)
        # Supply-chain check: verify the signed-off manifest before loading.
        self.artifact_manifest = verify_artifacts(
            self.artifact_dir,
            required=required,
            require_manifest=bool(
                getattr(settings, "ews_require_artifact_manifest", False)
            ),
        )
        self.artifact_digest = (
            str(self.artifact_manifest.get("digest") or "")
            if self.artifact_manifest
            else ""
        )
        self._load_error = None
        self._load_artifacts()
        set_model_info(
            model_version=self.model_version,
            artifact_digest=self.artifact_digest,
        )
        if not self.demo_mode:
            self._warm_up()

    @property
    def model_version(self) -> str:
        return MODEL_VERSION

    # ------------------------------------------------------------- loading
    def _load_artifacts(self) -> None:
        torch.set_num_threads(1)
        _compat.register_legacy_aliases()  # reference bundles pickle as ews.*
        b = joblib.load(self.artifact_dir / C.BUNDLE_FILE)
        self.bundle = b

        import lightgbm as lgb  # env guards already set by src.ml.ews

        self.booster = lgb.Booster(model_file=str(self.artifact_dir / C.LGB_FILE))
        # Startup integrity assertions (LLD §5.1 #2).
        scaler_cols = list(b["scaler"].cols)
        if scaler_cols != list(C.SEQ_COLS):
            raise RuntimeError(
                f"Bundle/scaler column mismatch: scaler.cols != ews.config.SEQ_COLS "
                f"({len(scaler_cols)} vs {len(C.SEQ_COLS)} cols)")
        booster_cols = list(self.booster.feature_name())
        if set(b["tab_cols"]) != set(booster_cols):
            raise RuntimeError(
                f"Bundle/tab_cols do not match booster feature names "
                f"(only {len(set(b['tab_cols']) & set(booster_cols))}/"
                f"{len(booster_cols)} shared)")
        # Predict on the booster's own column order regardless of bundle order.
        self._booster_cols = booster_cols

        self.seq = sequence.ARCHS[b["arch"]](
            len(b["seq_cols"]), hidden=b["seq_hidden"], dropout=b["seq_dropout"])
        self.seq.load_state_dict(torch.load(
            self.artifact_dir / C.SEQ_FILE, map_location="cpu", weights_only=True))
        self.seq.eval()  # strictly .eval() forever — never .train() during scoring

        self.scaler = b["scaler"]
        self.codec = b["codec"]
        self.meta = b["meta"]
        self.calibrator = b["calibrator"]
        self.thresholds = dict(b["thresholds"])
        self.medium_thr = float(self.thresholds["medium"])
        self.high_thr = float(self.thresholds["high"])

    def _warm_up(self) -> None:
        """Touch torch + LightGBM once so the first live request isn't slow.

        Uses synthetic tensors/matrices instead of loading the full training
        panel CSV, keeping API/worker startup fast and memory-light.
        """
        try:
            seq_len = int(self.bundle.get("seq_len") or 12)
            seq_features = len(list(self.bundle.get("seq_cols") or C.SEQ_COLS))
            if seq_len > 0 and seq_features > 0:
                x = torch.zeros((1, seq_len, seq_features), dtype=torch.float32)
                mask = torch.ones((1, seq_len), dtype=torch.bool)
                with torch.inference_mode():
                    self.seq(x, mask)
            booster_cols = list(getattr(self, "_booster_cols", []) or [])
            if booster_cols:
                self.booster.predict(
                    np.zeros((1, len(booster_cols)), dtype=np.float64),
                    pred_contrib=True,
                    num_threads=1,
                )
        except Exception:  # pragma: no cover - warm-up must never break init
            pass

    # ------------------------------------------------------------ helpers
    def tier_of(self, p: float) -> str:
        return "High" if p >= self.high_thr else "Medium" if p >= self.medium_thr else "Low"

    def model_metrics(self) -> dict:
        """Contents of ``reports/metrics.json`` (training/eval report)."""
        if self._metrics_cache is None:
            path = Path(C.REPORT_PATH)
            self._metrics_cache = json.loads(path.read_text())
        return self._metrics_cache

    # -------------------------------------------------- history preparation
    def _prepare_history(self, hist_df: pd.DataFrame,
                         customer_id: str | None = None) -> pd.DataFrame:
        if hist_df is None or len(hist_df) == 0:
            raise ValueError("hist_df must contain at least one week of history")
        df = hist_df.copy(deep=True)  # never mutate the caller's frame
        if C.ID not in df.columns:
            if customer_id is None:
                raise ValueError("hist_df has no customer_id column and none was supplied")
            df[C.ID] = customer_id
        if C.WEEK_IDX not in df.columns:
            # Derive the 0-based causal position from the week timeline.
            if C.WEEK in df.columns:
                if not pd.api.types.is_datetime64_any_dtype(df[C.WEEK]):
                    df[C.WEEK] = pd.to_datetime(df[C.WEEK])
                df = df.sort_values([C.ID, C.WEEK], kind="stable")
            if df[C.ID].nunique() == 1:
                df[C.WEEK_IDX] = np.arange(len(df), dtype=int)
            else:
                df[C.WEEK_IDX] = df.groupby(C.ID, sort=False).cumcount()
        if not pd.api.types.is_integer_dtype(df[C.WEEK_IDX].dtype):
            df[C.WEEK_IDX] = df[C.WEEK_IDX].astype(int)
        if len(df) > 1:
            ids = df[C.ID].tolist()
            weeks = df[C.WEEK_IDX].tolist()
            if any(
                ids[i] > ids[i + 1]
                or (ids[i] == ids[i + 1] and weeks[i] > weeks[i + 1])
                for i in range(len(ids) - 1)
            ):
                df = df.sort_values([C.ID, C.WEEK_IDX], kind="stable")
        for c in C.CAT_COLS:
            if c in df.columns:
                col = df[c]
                if (
                    col.dtype == object
                    or not pd.api.types.is_string_dtype(col)
                    or col.isna().any()
                ):
                    df[c] = col.fillna("none").astype(str)
        if "weeks_to_emi_due" not in df.columns or "emi_offset" not in df.columns:
            ews_data.add_emi_schedule(df)
        missing = sorted(
            set(C.STATIC_NUM_COLS + C.CAT_COLS + C.BEHAVIOURAL + ["weeks_to_emi_due"])
            - set(df.columns))
        if missing:
            raise ValueError(f"hist_df is missing required canonical columns: {missing}")
        # The causal window never needs more than the last SEQ_LEN weeks.
        if len(df) > C.SEQ_LEN:
            df = df.iloc[-C.SEQ_LEN:]
        return df.reset_index(drop=True)

    def _apply_overrides(self, hist: pd.DataFrame,
                         overrides: dict[str, float] | None) -> pd.DataFrame:
        """Counterfactual overrides on the LAST row only, causally.

        ``hist`` is already a private copy; the caller's frame is never mutated.
        """
        if not overrides:
            return hist
        before = hist.iloc[-1].to_dict()
        col_pos = {c: i for i, c in enumerate(hist.columns)}

        def set_last(col: str, value: float) -> None:
            # Widen integer columns that receive fractional edits so the write
            # can't raise on pandas 3's dtype-strict assignment.
            if pd.api.types.is_integer_dtype(hist[col].dtype):
                hist[col] = hist[col].astype("float64")
            hist.iat[-1, col_pos[col]] = float(value)

        ignored = []
        for k, v in overrides.items():
            if k in col_pos:
                set_last(k, float(v))
            else:
                ignored.append(k)
        # Keep week-on-week velocity features consistent with the edited value.
        for src, dst in _DERIVED_VELOCITY.items():
            if src in overrides and dst in col_pos:
                prev = hist[src].iloc[-2] if len(hist) > 1 else hist[src].iloc[-1]
                set_last(dst, float(hist[src].iloc[-1]) - float(prev))
        if "avg_daily_balance_inr" in overrides and "available_funds_inr" in col_pos:
            set_last("available_funds_inr", max(
                0.0, float(before.get("available_funds_inr", 0.0))
                + float(overrides["avg_daily_balance_inr"]) - float(before["avg_daily_balance_inr"])))
        if ignored:
            # Surface (but do not fail on) unknown override keys.
            hist.attrs["ignored_overrides"] = ignored
        return hist

    # ---------------------------------------------------------------- core
    def score_raw(self, hist_df: pd.DataFrame, overrides: dict[str, float] | None = None,
                  explain_seq: bool = True, customer_id: str | None = None,
                  observation_week: date | None = None) -> dict:
        """Bounded, instrumented wrapper around the deterministic EWS pipeline.

        Bounded concurrency prevents parallel API/worker threads from
        oversubscribing CPU inference; metrics capture total latency, outcome,
        in-flight gauge and all 11 per-stage durations.
        """
        if self._load_error:
            raise RuntimeError(self._load_error)
        started = time.perf_counter()
        acquired = self._inference_slots.acquire(
            timeout=self._inference_acquire_timeout_seconds
        )
        if not acquired:
            record_inference_call(
                operation="score",
                outcome="overloaded",
                seconds=time.perf_counter() - started,
            )
            raise InferenceOverloadedError(
                "EWS inference overloaded: no scoring slot within "
                f"{self._inference_acquire_timeout_seconds:.1f}s "
                f"(max_concurrency={self._inference_max_concurrency})"
            )
        inference_in_flight_inc()
        try:
            payload = self._score_raw_impl(
                hist_df,
                overrides=overrides,
                explain_seq=explain_seq,
                customer_id=customer_id,
                observation_week=observation_week,
            )
        except Exception:
            record_inference_call(
                operation="score",
                outcome="error",
                seconds=time.perf_counter() - started,
            )
            raise
        finally:
            inference_in_flight_dec()
            self._inference_slots.release()
        record_inference_call(
            operation="score",
            outcome="ok",
            seconds=time.perf_counter() - started,
        )
        return payload

    def _score_raw_impl(self, hist_df: pd.DataFrame, overrides: dict[str, float] | None = None,
                        explain_seq: bool = True, customer_id: str | None = None,
                        observation_week: date | None = None) -> dict:
        """Full pipeline over a causal history window; returns the rich result
        dict (everything the API/UI needs) plus the validated ``ScoreResult``
        under ``"result"``."""
        if self._load_error:
            raise RuntimeError(self._load_error)
        b = self.bundle
        hist = self._prepare_history(hist_df, customer_id)
        hist = self._apply_overrides(hist, overrides)

        steps: list[dict] = []
        t0 = time.perf_counter()
        clock = t0

        def step(stage: ScoringStage, what: str, data: dict, status: str = "ok"):
            nonlocal clock
            now = time.perf_counter()
            elapsed = now - clock
            observe_inference_stage(
                stage=str(stage.value), seconds=elapsed
            )
            steps.append({"stage": stage, "what": what, "status": status,
                          "ms": round(elapsed * 1000, 3), "data": data})
            clock = now

        # 1-2. Ingest / history window ------------------------------------
        cur = hist.iloc[-1]
        w = int(cur[C.WEEK_IDX])
        week = (pd.Timestamp(cur[C.WEEK]).date() if C.WEEK in hist.columns
                else (observation_week or date.today()))
        cid = str(cur[C.ID])
        step(ScoringStage.KAFKA_INGEST, STAGE_TITLES[ScoringStage.KAFKA_INGEST],
             {"customer_id": cid, "week": str(week), "week_number": w + 1,
              "weeks_of_history": int(len(hist)),
              "overrides": {k: float(v) for k, v in (overrides or {}).items()}})
        n_real_all = int(min(len(hist), C.SEQ_LEN))
        step(ScoringStage.CASSANDRA_WINDOW, STAGE_TITLES[ScoringStage.CASSANDRA_WINDOW],
             {"weeks_fetched": int(len(hist)), "window_weeks": n_real_all,
              "ending_week": str(week), "chronological": True})

        # 3. Feature engineering (causal trends) --------------------------
        last_features = features.last_trend_row(hist)
        raw_row = cur.to_dict()
        raw_row.update(last_features)
        row_values = b["codec"].encode_row(raw_row, self._booster_cols)
        step(ScoringStage.CAUSAL_TRENDS, STAGE_TITLES[ScoringStage.CAUSAL_TRENDS],
             {"tabular_features": len(b["tab_cols"]), "sequence_features": len(b["seq_cols"]),
              "trend_cols": len(C.TREND_COLS), "causal_only": True})

        # 4. Rule pre-filter (audit only — everyone is still scored) ------
        rules = []
        for name, (col, op, thr) in prefilter.RULES.items():
            v = float(cur[col])
            fired = v >= thr if op == ">=" else v <= thr
            rules.append({"rule": name, "field": explain.label(col), "feature": col,
                          "value": round(v, 3), "op": op, "threshold": thr, "fired": bool(fired)})
        fired_names = [r["rule"] for r in rules if r["fired"]]
        step(ScoringStage.RBI_RULES, STAGE_TITLES[ScoringStage.RBI_RULES],
             {"rules": rules, "fired": len(fired_names), "fired_names": fired_names,
              "gate": "route" if fired_names else "would skip"},
             status="flag" if fired_names else "ok")

        # 5. LightGBM + exact TreeSHAP ------------------------------------
        # One pred_contrib pass yields the raw margin (sum of SHAP + bias);
        # sigmoid of it IS the LightGBM probability (verified against predict()).
        contrib = self.booster.predict(row_values, pred_contrib=True, num_threads=1)[0]
        margin = float(contrib.sum())
        p_lgb = float(1.0 / (1.0 + np.exp(-margin)))
        lgb_f, bias = explain.lgb_factors(contrib, b["tab_cols"], raw_row)
        step(ScoringStage.LIGHTGBM, STAGE_TITLES[ScoringStage.LIGHTGBM],
             {"probability": round(p_lgb, 4), "log_odds": round(float(contrib.sum()), 4),
              "baseline_log_odds": round(bias, 4),
              "shap_sum_check": round(float(contrib[:-1].sum() + bias), 4),
              "top_drivers": [{"feature": f["feature"], "label": f["label"],
                               "value": f["value"], "shap": round(f["contribution"], 3)}
                              for f in lgb_f[:5]]})

        # 6. Causal sequence window ---------------------------------------
        x, m = features.build_last_window(hist, b["scaler"], b["seq_len"])
        n_real = int(m.sum())
        week_numbers = list(range(w - n_real + 2, w + 2))
        step(ScoringStage.SEQUENCE_WINDOW, STAGE_TITLES[ScoringStage.SEQUENCE_WINDOW],
             {"shape": [int(x.shape[0]), int(x.shape[1])],
              "real_weeks": week_numbers, "padded_weeks": int(b["seq_len"] - n_real)})

        # 7. AttnGRU (strict eval + inference mode) ------------------------
        with torch.inference_mode():
            logit_g, attn = self.seq(torch.from_numpy(x[None]), torch.from_numpy(m[None]),
                                     return_attn=True)
        p_gru = float(torch.sigmoid(logit_g)[0])
        attn = attn[0].float().numpy() if attn is not None else np.zeros(len(m), dtype=float)
        step(ScoringStage.ATTENTION_GRU, STAGE_TITLES[ScoringStage.ATTENTION_GRU],
             {"probability": round(p_gru, 4), "log_odds": round(float(logit_g[0]), 4),
              "attention": [{"week": wk, "weight": round(float(a), 4)}
                            for wk, a in zip(week_numbers, attn[-n_real:])],
              "eval_mode": not self.seq.training})

        # 8. History-aware meta-learner -----------------------------------
        Z = stacking.meta_features([p_lgb], [p_gru], [w])
        s = float(b["meta"].predict_proba(Z)[0, 1])
        coef = dict(zip(stacking.META_FEATURES, b["meta"].coef_[0]))
        bias_m = float(b["meta"].intercept_[0])
        early = w < stacking.EARLY_WEEKS
        w_lgb = coef["lgb_logit"] + (coef["lgb_logit x early"] if early else 0.0)
        w_gru = coef["gru_logit"] + (coef["gru_logit x early"] if early else 0.0)
        step(ScoringStage.META_STACKER, STAGE_TITLES[ScoringStage.META_STACKER],
             {"terms": [{"name": n, "x": round(float(v), 4), "coef": round(float(coef[n]), 4)}
                        for n, v in zip(stacking.META_FEATURES, Z[0])],
              "bias": round(bias_m, 4), "p_stacked": round(s, 4),
              "effective_weight_lgb": round(float(w_lgb), 3),
              "effective_weight_gru": round(float(w_gru), 3), "early_history": early})

        # 9. Calibration ----------------------------------------------------
        risk = float(b["calibrator"].predict([s])[0])
        step(ScoringStage.CALIBRATION, STAGE_TITLES[ScoringStage.CALIBRATION],
             {"method": b["calibrator"].kind, "before": round(s, 4), "after": round(risk, 4)})

        # 10. Cost-based tier -----------------------------------------------
        tier = self.tier_of(risk)
        step(ScoringStage.POLICY_GATE, STAGE_TITLES[ScoringStage.POLICY_GATE],
             {"risk": round(risk, 4), "tier": tier,
              "medium_threshold": round(self.medium_thr, 4),
              "high_threshold": round(self.high_thr, 4),
              "cost_fn": self.thresholds.get("cost_fn"), "cost_fp": self.thresholds.get("cost_fp")},
             status="flag" if tier != "Low" else "ok")

        # 11. Explanation + policy handoff ----------------------------------
        seq_f: list[dict] = []
        week_imp: list[dict] = []
        if explain_seq:
            attr = explain.integrated_gradients(self.seq, x, m)
            seq_f = explain.seq_factors(attr, b["seq_cols"], cur)
            per_week = np.abs(attr).sum(1)[-n_real:]
            tot = per_week.sum() or 1.0
            week_imp = [{"week": wk, "ig_share": float(v / tot), "attention": float(a)}
                        for wk, v, a in zip(week_numbers, per_week, attn[-n_real:])]
            week_imp.sort(key=lambda d: -d["ig_share"])
        combined: dict[str, dict] = {}
        for f, wt, src, key in ([(f, w_lgb, "LightGBM", "shap") for f in lgb_f]
                                + [(f, w_gru, "GRU", "ig") for f in seq_f]):
            c = combined.setdefault(f["feature"], {**f, "contribution": 0.0,
                                                   "shap": None, "ig": None, "sources": []})
            c["contribution"] += float(wt * f["contribution"])
            c[key] = float(f["contribution"])
            c["sources"].append(src)
        combined = sorted(combined.values(), key=lambda d: -abs(d["contribution"]))
        for c in combined:
            c["direction"] = "increases_risk" if c["contribution"] > 0 else "decreases_risk"
        step(ScoringStage.LANGGRAPH_HITL, STAGE_TITLES[ScoringStage.LANGGRAPH_HITL],
             {"explain_seq": explain_seq,
              "top_reasons": [{"feature": c["feature"], "label": c["label"],
                               "effect": round(c["contribution"], 3), "sources": c["sources"]}
                              for c in combined[:5]],
              "handoff": "policy engine" if tier != "Low" else "monitor only"})

        result = self._to_score_result(
            cid=cid, week=week, w=w, risk=risk, tier=tier, p_lgb=p_lgb, p_gru=p_gru,
            stack_raw=s, combined=combined, rules=rules, fired_names=fired_names,
            attn=attn, n_real=n_real, steps=steps)
        return {
            "customer_id": cid, "week_idx": w, "week": str(week),
            "risk": round(risk, 4), "tier": tier,
            "p_lgb": round(p_lgb, 4), "p_gru": round(p_gru, 4), "stack_raw": round(s, 4),
            "weights": {"lgb": float(w_lgb), "gru": float(w_gru), "early_history": early},
            "thresholds": {"medium": self.medium_thr, "high": self.high_thr},
            "factors": {"combined": combined[:8], "lgb": lgb_f, "gru": seq_f},
            "week_importance": week_imp,
            "prefilter": {"passed": bool(fired_names), "rules_fired": fired_names,
                          "cascade_runs_gru": p_lgb >= b.get("cascade_threshold", 0.0)},
            "overrides": {k: float(v) for k, v in (overrides or {}).items()},
            "steps": steps,
            "total_ms": round((time.perf_counter() - t0) * 1000, 2),
            "result": result,
        }

    # -------------------------------------------------------------- output
    def _to_score_result(self, *, cid, week, w, risk, tier, p_lgb, p_gru, stack_raw,
                         combined, rules, fired_names, attn, n_real, steps) -> ScoreResult:
        attributions = []
        for i, c in enumerate(combined[:8]):
            attributions.append(Attribution(
                feature=str(c["feature"])[:64],
                display_name=str(c.get("label"))[:128],
                feature_value=(None if isinstance(c.get("value"), str) else float(c.get("value"))),
                shap_value=(round(c["shap"], 6) if c.get("shap") is not None else None),
                ig_value=(round(c["ig"], 6) if c.get("ig") is not None else None),
                log_odds_contribution=round(float(c["contribution"]), 6),
                rank=i + 1,
            ))
        fired = []
        for r in rules:
            if not r["fired"]:
                continue
            fired.append(FiredRule(
                rule_id=str(r["rule"])[:64],
                rule_name=str(r["field"])[:200],
                description=f"{r['field']} {r['op']} {r['threshold']}"[:500],
                severity=Severity.MEDIUM,
                feature=str(r["feature"])[:64],
                observed_value=float(r["value"]),
                threshold=float(r["threshold"]),
            ))
        traces = [StageTrace(stage=s["stage"], duration_ms=float(s["ms"]),
                             status=_STAGE_STATUS[s["status"]],
                             detail=str(s["what"])[:500]) for s in steps]
        return ScoreResult(
            customer_id=cid,
            observation_week=week if isinstance(week, date) else pd.Timestamp(week).date(),
            week_idx=w,
            model_version=MODEL_VERSION,
            risk_score=round(float(risk), 6),
            risk_tier=RiskTier(tier),
            lgb_prob=round(float(p_lgb), 6),
            gru_prob=round(float(p_gru), 6),
            meta_raw_prob=round(float(stack_raw), 6),
            top_factors=attributions,
            fired_rules=fired,
            attention_weights=[round(float(a), 6) for a in attn[-n_real:]],
            stages=traces,
        )

    # ------------------------------------------------------------ public API
    def score_from_history(self, hist_df: pd.DataFrame,
                           overrides: dict[str, float] | None = None,
                           explain_seq: bool = True,
                           customer_id: str | None = None,
                           observation_week: date | None = None) -> ScoreResult:
        """Score one customer-week from a chronological (ASC) history window.

        ``hist_df`` holds the canonical 46-col CSV / Cassandra columns for the
        <=12 weeks ending at the target week. Counterfactual ``overrides`` are
        applied to the last row only and never mutate the input frame.
        """
        return self.score_raw(hist_df, overrides=overrides, explain_seq=explain_seq,
                              customer_id=customer_id,
                              observation_week=observation_week)["result"]

    def score_customer_week(self, customer_id: str, observation_week: Any,
                            overrides: dict[str, float] | None = None,
                            explain_seq: bool = True,
                            history_loader: Callable | Any | None = None) -> ScoreResult:
        """Fetch the causal window via the injected history loader and score it.

        ``history_loader`` may be a callable ``(customer_id, observation_week)
        -> DataFrame`` or a storage object with ``fetch_latest_window`` (e.g.
        ``CassandraStore``), so ``src/streaming/scoring_worker.py`` can call
        ``service.score_customer_week(cid, week)`` (loader injected at init) or
        ``service.score_from_history(store.fetch_latest_window(cid, week))``.
        """
        loader = history_loader or self.history_loader
        if loader is None:
            raise RuntimeError(
                "No history loader configured. Pass history_loader= to "
                "ScorerService(...) or score_customer_week(...).")
        if hasattr(loader, "fetch_latest_window"):
            hist = loader.fetch_latest_window(customer_id, observation_week)
        elif callable(loader):
            hist = loader(customer_id, observation_week)
        else:
            raise TypeError(f"Unsupported history loader: {type(loader)!r}")
        week = (observation_week if isinstance(observation_week, date)
                else pd.Timestamp(observation_week).date()
                if observation_week is not None else None)
        return self.score_from_history(hist, overrides=overrides, explain_seq=explain_seq,
                                       customer_id=str(customer_id), observation_week=week)

    # ---------------------------------------------------------- micro-batching
    def score_raw_batch(self, items: list[dict]) -> list[Any]:
        """Micro-batched scoring: N customer-weeks through one pipeline pass.

        Each item is ``{"hist_df", "overrides", "customer_id",
        "observation_week", "explain_seq"}``.  Per-item causal prep runs in
        parallel on a separate small pool, then the model stages execute once
        for the whole batch (one TreeSHAP call, one GRU forward, one
        meta + calibration pass).  Results are numerically identical to
        sequential :meth:`score_raw` calls.

        Returns one entry per item, in order: the same payload dict
        :meth:`score_raw` returns, or an ``Exception`` when that item's own
        prep/explanation failed (batch-level model failures raise instead).
        """
        if self._load_error:
            raise RuntimeError(self._load_error)
        if not items:
            return []
        if len(items) == 1:
            # One item: the tuned per-item pipeline beats the batch machinery
            # (groupby/scaler fixed overhead on a 12-row frame).
            try:
                it = items[0]
                return [self.score_raw(
                    it.get("hist_df"),
                    overrides=dict(it.get("overrides") or {}),
                    explain_seq=bool(it.get("explain_seq")),
                    customer_id=it.get("customer_id"),
                    observation_week=it.get("observation_week"),
                )]
            except Exception as exc:  # noqa: BLE001 - isolated to this item
                return [exc]
        started = time.perf_counter()
        acquired = self._inference_slots.acquire(
            timeout=self._inference_acquire_timeout_seconds
        )
        if not acquired:
            record_inference_call(
                operation="score_batch",
                outcome="overloaded",
                seconds=time.perf_counter() - started,
            )
            raise InferenceOverloadedError(
                "EWS inference overloaded: no batch slot within "
                f"{self._inference_acquire_timeout_seconds:.1f}s "
                f"(max_concurrency={self._inference_max_concurrency})"
            )
        inference_in_flight_inc()
        try:
            payloads = self._score_raw_batch_impl(items)
        except Exception:
            record_inference_call(
                operation="score_batch",
                outcome="error",
                seconds=time.perf_counter() - started,
            )
            raise
        finally:
            inference_in_flight_dec()
            self._inference_slots.release()
        record_inference_call(
            operation="score_batch",
            outcome="ok",
            seconds=time.perf_counter() - started,
        )
        return payloads

    def _prep_batch(self, items: list[dict]) -> list[Any]:
        """Vectorised causal prep for a whole batch (training-time paths).

        Produces the same per-item output ``_prep_one`` did: capped/sorted
        window, item-keyed trend features, one scaler pass, one codec encode
        and one vectorised rules pass for the whole batch. Items that fail
        pre-concat validation (empty/missing columns) get an Exception entry;
        everything else proceeds.
        """
        b = self.bundle
        prepped: list[Any] = [None] * len(items)

        # 1. Per-item validation + cap (keeps malformed items isolated).
        frames: list[pd.DataFrame] = []
        valid: list[int] = []
        for i, item in enumerate(items):
            try:
                df = item.get("hist_df")
                if df is None or len(df) == 0:
                    raise ValueError("hist_df must contain at least one week of history")
                df = df.copy(deep=True)  # never mutate the caller's frame
                if C.ID not in df.columns:
                    if item.get("customer_id") is None:
                        raise ValueError(
                            "hist_df has no customer_id column and none was supplied")
                    df[C.ID] = item["customer_id"]
                if len(df) > C.SEQ_LEN:
                    df = df.iloc[-C.SEQ_LEN:]
                missing = sorted(
                    set(C.STATIC_NUM_COLS + C.CAT_COLS + C.BEHAVIOURAL)
                    - set(df.columns))
                if missing:
                    raise ValueError(
                        f"hist_df is missing required canonical columns: {missing}")
                if ("weeks_to_emi_due" not in df.columns
                        and "emi_due_this_week" not in df.columns):
                    raise ValueError(
                        "hist_df is missing required canonical columns: "
                        "['weeks_to_emi_due']")
                df["__item"] = i
                frames.append(df)
                valid.append(i)
            except Exception as exc:  # noqa: BLE001 - isolated to this item
                prepped[i] = exc
        if not frames:
            return prepped

        big = pd.concat(frames, ignore_index=True)

        # 2. WEEK_IDX + chronological order (same derivation as _prepare_history).
        if C.WEEK_IDX not in big.columns:
            if C.WEEK in big.columns:
                if not pd.api.types.is_datetime64_any_dtype(big[C.WEEK]):
                    big[C.WEEK] = pd.to_datetime(big[C.WEEK])
                big = big.sort_values(["__item", C.WEEK], kind="stable")
            big[C.WEEK_IDX] = big.groupby("__item", sort=False).cumcount()
        if not pd.api.types.is_integer_dtype(big[C.WEEK_IDX].dtype):
            big[C.WEEK_IDX] = big[C.WEEK_IDX].astype(int)
        big = big.sort_values(["__item", C.WEEK_IDX], kind="stable").reset_index(drop=True)

        # 3. Category columns (same condition as _prepare_history).
        for c in C.CAT_COLS:
            col = big[c]
            if (col.dtype == object or not pd.api.types.is_string_dtype(col)
                    or col.isna().any()):
                big[c] = col.fillna("none").astype(str)

        # 4. EMI schedule BEFORE overrides -- the per-item pipeline derives the
        # schedule inside _prepare_history, i.e. on the unedited frame.
        if "weeks_to_emi_due" not in big.columns or "emi_offset" not in big.columns:
            first_due = (big[C.WEEK_IDX].where(big["emi_due_this_week"] == 1)
                         .groupby(big["__item"]).transform("min").fillna(0).astype(int))
            big["emi_offset"] = first_due % 4
            big["weeks_to_emi_due"] = (big["emi_offset"] - big[C.WEEK_IDX]) % 4

        # 5. Overrides on the last row per item, vectorised across items
        # (mirrors _apply_overrides incl. velocity + available-funds edits).
        item_pos = big.groupby("__item", sort=False).indices  # item -> row positions
        order = sorted(item_pos)
        last_pos = np.array([item_pos[it][-1] for it in order], dtype=int)
        counts = {it: len(item_pos[it]) for it in order}
        col_pos = {c: j for j, c in enumerate(big.columns)}
        override_items = [(pos, it, dict(items[it].get("overrides") or {}))
                          for pos, it in enumerate(order)
                          if items[it].get("overrides")]
        if override_items:
            before_funds = {
                pos: (float(big["avg_daily_balance_inr"].iat[last_pos[pos]]),
                      float(big["available_funds_inr"].iat[last_pos[pos]]))
                for pos, _, ov in override_items
                if "avg_daily_balance_inr" in ov and "available_funds_inr" in col_pos
            }
            for col in {k for _, _, ov in override_items for k in ov}:
                if col in col_pos and pd.api.types.is_integer_dtype(big[col].dtype):
                    big[col] = big[col].astype("float64")
                    col_pos = {c: j for j, c in enumerate(big.columns)}
            for pos, it, ov in override_items:
                lp = int(last_pos[pos])
                for k, v in ov.items():
                    if k in col_pos:
                        big.iat[lp, col_pos[k]] = float(v)
                cnt = counts[it]
                for src, dst in _DERIVED_VELOCITY.items():
                    if src in ov and dst in col_pos:
                        prev = big[src].iat[lp - 1] if cnt > 1 else big[src].iat[lp]
                        big.iat[lp, col_pos[dst]] = float(big[src].iat[lp]) - float(prev)
                if ("avg_daily_balance_inr" in ov and "available_funds_inr" in col_pos
                        and pos in before_funds):
                    bal_before, funds_before = before_funds[pos]
                    big.iat[lp, col_pos["available_funds_inr"]] = max(
                        0.0, funds_before + float(ov["avg_daily_balance_inr"]) - bal_before)

        # 6. Trend features for each item's final row straight off numpy
        # slices (trend_features_from == last_trend_row's math; serving only
        # needs the newest week's aggregates, no per-row frame materialisation).
        tv = big[C.TREND_COLS].to_numpy(dtype=float)
        eb = big["emi_bounced_flag"].to_numpy(dtype=float)
        sh = big["external_shock_flag"].to_numpy(dtype=float)
        starts = np.array([item_pos[it][0] for it in order], dtype=int)
        emi_sums = np.add.reduceat(eb, starts)
        sh_sums = np.add.reduceat(sh, starts)
        trend_dicts = [
            features.trend_features_from(tv[item_pos[it][0]:item_pos[it][-1] + 1],
                                         emi_sums[pos], sh_sums[pos])
            for pos, it in enumerate(order)
        ]

        # 7. Last row per item + vectorised rules pass.
        last_rows = big.iloc[last_pos]
        rule_names = list(prefilter.RULES)
        rule_values = {}
        fired = np.zeros((len(order), len(rule_names)), dtype=bool)
        for j, (name, (col, op, thr)) in enumerate(prefilter.RULES.items()):
            v = last_rows[col].to_numpy(dtype=float)
            rule_values[name] = v
            fired[:, j] = (v >= thr) if op == ">=" else (v <= thr)

        # 8. Scaled sequence windows: one whole-frame transform, then the
        # left-padded final window per item (build_last_window semantics).
        Z_all = b["scaler"].transform(big)
        width = Z_all.shape[1]
        seq_len = int(b["seq_len"])
        n_live = len(order)
        X = np.zeros((n_live, seq_len, width), dtype=np.float32)
        M = np.zeros((n_live, seq_len), dtype=np.float32)
        for pos, it in enumerate(order):
            rows = Z_all[item_pos[it]]
            length = min(len(rows), seq_len)
            X[pos, seq_len - length:] = rows[-length:]
            M[pos, seq_len - length:] = 1.0

        # 10. Per-item prep dicts (same contract as _prep_one produced).
        has_week = C.WEEK in big.columns
        for pos, it in enumerate(order):
            row = last_rows.iloc[pos]
            w = int(row[C.WEEK_IDX])
            week = (pd.Timestamp(row[C.WEEK]).date() if has_week
                    else (items[it].get("observation_week") or date.today()))
            raw_row = row.to_dict()
            raw_row.update(trend_dicts[pos])
            rules = []
            for j, name in enumerate(rule_names):
                col, op, thr = prefilter.RULES[name]
                rules.append({
                    "rule": name, "field": explain.label(col), "feature": col,
                    "value": round(float(rule_values[name][pos]), 3),
                    "op": op, "threshold": thr, "fired": bool(fired[pos, j]),
                })
            prepped[it] = {
                "hist_len": int(counts[it]), "cur": row, "w": w, "week": week,
                "cid": str(row[C.ID]), "raw_row": raw_row,
                "row_values": b["codec"].encode_row(raw_row, self._booster_cols),
                "x": X[pos], "m": M[pos],
                "n_real": int(M[pos].sum()),
                "rules": rules,
                "fired_names": [name for j, name in enumerate(rule_names)
                                if fired[pos, j]],
                "overrides": dict(items[it].get("overrides") or {}),
                "explain_seq": bool(items[it].get("explain_seq")),
            }
        return prepped

    def _score_raw_batch_impl(self, items: list[dict]) -> list[Any]:
        b = self.bundle
        batch_started = time.perf_counter()

        # Phase 1: vectorised causal prep (training-time paths, one whole-frame
        # pass each). Malformed items fail alone via pre-concat validation.
        prepped = self._prep_batch(items)
        prep_ms = (time.perf_counter() - batch_started) * 1000
        live = [(k, p) for k, p in enumerate(prepped) if isinstance(p, dict)]
        if not live:
            return prepped

        # Phase 2: batched model stages (one call each for the whole batch).
        t0 = time.perf_counter()
        rows = np.vstack([p["row_values"] for _, p in live])
        contribs = self.booster.predict(
            rows, pred_contrib=True,
            num_threads=min(4, max(1, len(live))),
        )
        margins = contribs.sum(axis=1)
        p_lgb_all = 1.0 / (1.0 + np.exp(-margins))
        shap_ms = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        X = np.stack([p["x"] for _, p in live])
        M = np.stack([p["m"] for _, p in live])
        with torch.inference_mode():
            logits, attn = self.seq(torch.from_numpy(X), torch.from_numpy(M),
                                    return_attn=True)
        p_gru_all = torch.sigmoid(logits).numpy()
        attn_all = (attn.float().numpy() if attn is not None
                    else np.zeros((len(live), M.shape[1]), dtype=float))
        gru_ms = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        Z = stacking.meta_features(
            p_lgb_all, p_gru_all,
            np.asarray([p["w"] for _, p in live], dtype=float),
        )
        s_all = b["meta"].predict_proba(Z)[:, 1]
        risks = b["calibrator"].predict(s_all)
        meta_ms = (time.perf_counter() - t0) * 1000

        total_ms = round((time.perf_counter() - batch_started) * 1000, 2)
        batch_stage_ms = {"prep": prep_ms, "lightgbm": shap_ms,
                          "gru": gru_ms, "meta": meta_ms}

        # Phase 3: per-item explanations + payload assembly.
        for k, (idx, p) in enumerate(live):
            try:
                prepped[idx] = self._assemble_batch_payload(
                    p, k, contribs[k], float(p_lgb_all[k]), float(p_gru_all[k]),
                    attn_all[k], float(s_all[k]), float(risks[k]),
                    batch_stage_ms, total_ms, len(items),
                )
            except Exception as exc:  # noqa: BLE001 - isolated to this item
                prepped[idx] = exc
        return prepped

    def _assemble_batch_payload(self, p: dict, k: int, contrib: np.ndarray,
                                p_lgb: float, p_gru: float, attn: np.ndarray,
                                s: float, risk: float,
                                stage_ms: dict, total_ms: float, batch_size: int) -> dict:
        b = self.bundle
        hist_len = p["hist_len"]
        cur = p["cur"]
        w, n_real = p["w"], p["n_real"]
        week, cid = p["week"], p["cid"]
        rules, fired_names = p["rules"], p["fired_names"]
        overrides = p["overrides"]
        week_numbers = list(range(w - n_real + 2, w + 2))

        lgb_f, bias = explain.lgb_factors(contrib, b["tab_cols"], p["raw_row"])
        tier = self.tier_of(risk)
        early = w < stacking.EARLY_WEEKS
        coef = dict(zip(stacking.META_FEATURES, b["meta"].coef_[0]))
        w_lgb = coef["lgb_logit"] + (coef["lgb_logit x early"] if early else 0.0)
        w_gru = coef["gru_logit"] + (coef["gru_logit x early"] if early else 0.0)

        seq_f: list[dict] = []
        week_imp: list[dict] = []
        if p["explain_seq"]:
            attr = explain.integrated_gradients(self.seq, p["x"], p["m"])
            seq_f = explain.seq_factors(attr, b["seq_cols"], cur)
            per_week = np.abs(attr).sum(1)[-n_real:]
            tot = per_week.sum() or 1.0
            week_imp = [{"week": wk, "ig_share": float(v / tot), "attention": float(a)}
                        for wk, v, a in zip(week_numbers, per_week, attn[-n_real:])]
            week_imp.sort(key=lambda d: -d["ig_share"])

        combined: dict[str, dict] = {}
        for f, wt, src, key in ([(f, w_lgb, "LightGBM", "shap") for f in lgb_f]
                                + [(f, w_gru, "GRU", "ig") for f in seq_f]):
            c = combined.setdefault(f["feature"], {**f, "contribution": 0.0,
                                                   "shap": None, "ig": None, "sources": []})
            c["contribution"] += float(wt * f["contribution"])
            c[key] = float(f["contribution"])
            c["sources"].append(src)
        combined = sorted(combined.values(), key=lambda d: -abs(d["contribution"]))
        for c in combined:
            c["direction"] = "increases_risk" if c["contribution"] > 0 else "decreases_risk"

        steps = _batch_steps(p, combined, lgb_f, bias, contrib,
                             p_lgb, p_gru, s, risk, tier,
                             attn, week_numbers, n_real, stage_ms, batch_size,
                             bool(week_imp),
                             {"medium": self.medium_thr, "high": self.high_thr,
                              "cost_fn": self.thresholds.get("cost_fn"),
                              "cost_fp": self.thresholds.get("cost_fp")})
        result = self._to_score_result(
            cid=cid, week=week, w=w, risk=risk, tier=tier, p_lgb=p_lgb, p_gru=p_gru,
            stack_raw=s, combined=combined, rules=rules, fired_names=fired_names,
            attn=attn, n_real=n_real, steps=steps)
        return {
            "customer_id": cid, "week_idx": w, "week": str(week),
            "risk": round(risk, 4), "tier": tier,
            "p_lgb": round(p_lgb, 4), "p_gru": round(p_gru, 4), "stack_raw": round(s, 4),
            "weights": {"lgb": float(w_lgb), "gru": float(w_gru), "early_history": early},
            "thresholds": {"medium": self.medium_thr, "high": self.high_thr},
            "factors": {"combined": combined[:8], "lgb": lgb_f, "gru": seq_f},
            "week_importance": week_imp,
            "prefilter": {"passed": bool(fired_names), "rules_fired": fired_names,
                          "cascade_runs_gru": p_lgb >= b.get("cascade_threshold", 0.0)},
            "overrides": {kk: float(v) for kk, v in overrides.items()},
            "steps": steps,
            "total_ms": total_ms,
            "result": result,
        }

    # ------------------------------------------------- counterfactual relief
    #: Interventions with a deterministic feature mapping (LLD §5.1).
    RELIEF_METHODS = frozenset({
        InterventionMethod.PAYMENT_HOLIDAY.value,
        InterventionMethod.RESTRUCTURING.value,
        InterventionMethod.FINANCIAL_COUNSELING.value,
    })

    def simulate_relief(self, hist_df: pd.DataFrame,
                        method: InterventionMethod | str) -> dict:
        """Instrumented counterfactual relief wrapper."""
        started = time.perf_counter()
        try:
            result = self._simulate_relief_impl(hist_df, method)
        except Exception:
            record_inference_call(
                operation="simulate_relief",
                outcome="error",
                seconds=time.perf_counter() - started,
            )
            raise
        record_inference_call(
            operation="simulate_relief",
            outcome="ok",
            seconds=time.perf_counter() - started,
        )
        return result

    def simulate_relief_batch(self, hist_df: pd.DataFrame,
                              methods: Any) -> list[dict]:
        """All counterfactuals for one history in a single scoring session.

        The "before" risk is identical for every method, so it is computed once
        (N+1 pipeline passes instead of 2N), the causal window and scaled
        sequence are built once, and only the edited last row is re-normalised
        per method. Methods without a relief mapping are skipped (the caller's
        per-method loop treats them as failures, which is what a single
        :meth:`simulate_relief` call would raise).
        """
        started = time.perf_counter()
        try:
            results = self._simulate_relief_batch_impl(hist_df, methods)
        except Exception:
            record_inference_call(
                operation="simulate_relief_batch",
                outcome="error",
                seconds=time.perf_counter() - started,
            )
            raise
        record_inference_call(
            operation="simulate_relief_batch",
            outcome="ok",
            seconds=time.perf_counter() - started,
        )
        return results

    def _relief_overrides(self, base: Any, method: str) -> dict[str, float]:
        """Exact LLD §5.1 relief-to-feature mappings for the last week."""
        if method == InterventionMethod.PAYMENT_HOLIDAY.value:
            return {
                "emi_due_this_week": 0.0,
                "emi_amount_inr": 0.0,
                "net_cashflow_ratio": float(base["net_cashflow_ratio"])
                + float(base["emi_to_income_ratio"]),
                "available_funds_inr": float(base["available_funds_inr"])
                + float(base["emi_amount_inr"]),
            }
        if method == InterventionMethod.RESTRUCTURING.value:
            return {
                "emi_amount_inr": float(base["emi_amount_inr"]) * RESTRUCTURING_EMI_CUT,
                "emi_to_income_ratio": float(base["emi_to_income_ratio"]) * RESTRUCTURING_EMI_CUT,
                "net_cashflow_ratio": float(base["net_cashflow_ratio"])
                + 0.30 * float(base["emi_to_income_ratio"]),
            }
        if method == InterventionMethod.FINANCIAL_COUNSELING.value:
            return {
                "discretionary_spend_inr": float(base["discretionary_spend_inr"]) * 0.75,
                "upi_to_lending_apps_count": 0.0,
                "gambling_lottery_spend_inr": 0.0,
            }
        raise ValueError(f"No relief mapping for intervention method {method!r}")

    def _risk_from_prepared(self, hist: pd.DataFrame, x: np.ndarray,
                            m: np.ndarray, overrides: dict[str, float] | None) -> tuple[float, str]:
        """Risk-only pass over an already-prepared window (no SHAP, no traces).

        Numerically identical to the risk half of :meth:`_score_raw_impl`; used
        for counterfactuals where attributions and stage traces are discarded.
        Only the final sequence row changes under overrides, so the scaled
        window is reused and that one row is re-normalised.
        """
        b = self.bundle
        if overrides:
            hist = self._apply_overrides(hist.copy(deep=True), overrides)
        cur = hist.iloc[-1]
        raw_row = cur.to_dict()
        raw_row.update(features.last_trend_row(hist))
        row_values = b["codec"].encode_row(raw_row, self._booster_cols)

        margin = float(self.booster.predict(row_values, raw_score=True, num_threads=1)[0])
        p_lgb = float(1.0 / (1.0 + np.exp(-margin)))

        w = int(cur[C.WEEK_IDX])
        if overrides:
            x = x.copy()
            x[-1] = b["scaler"].transform_array(
                hist[b["scaler"].cols].to_numpy()[-1:])[0]
        with torch.inference_mode():
            logit_g = self.seq(torch.from_numpy(x[None]), torch.from_numpy(m[None]))
        p_gru = float(torch.sigmoid(logit_g)[0])

        Z = stacking.meta_features([p_lgb], [p_gru], [w])
        s = float(b["meta"].predict_proba(Z)[0, 1])
        risk = float(b["calibrator"].predict([s])[0])
        return risk, self.tier_of(risk)

    @staticmethod
    def _relief_payload(method: str, risk_before: float, risk_after: float,
                        new_tier: str) -> dict:
        # 4dp matches the published score payload this counterfactual mirrors.
        risk_before = round(float(risk_before), 4)
        risk_after = round(float(risk_after), 4)
        return {
            "method": method,
            "risk_before": risk_before,
            "risk_after": risk_after,
            "risk_delta_pct": (round((risk_after - risk_before) / risk_before * 100, 2)
                               if risk_before > 0 else 0.0),
            "risk_delta_pp": round((risk_after - risk_before) * 100, 2),
            "new_tier": new_tier,
        }

    def _simulate_relief_impl(self, hist_df: pd.DataFrame,
                              method: InterventionMethod | str) -> dict:
        """Deterministic what-if: apply one relief intervention to the last week
        and re-score (explain_seq=False for speed). Exact LLD §5.1 mappings."""
        m = method.value if isinstance(method, InterventionMethod) else str(method)
        b = self.bundle
        prepared = self._prepare_history(hist_df, None)
        x, mask = features.build_last_window(prepared, b["scaler"], b["seq_len"])
        overrides = self._relief_overrides(prepared.iloc[-1], m)
        before, _ = self._risk_from_prepared(prepared, x, mask, None)
        after, after_tier = self._risk_from_prepared(prepared, x, mask, overrides)
        return self._relief_payload(m, before, after, after_tier)

    def _simulate_relief_batch_impl(self, hist_df: pd.DataFrame,
                                    methods: Any) -> list[dict]:
        b = self.bundle
        prepared = self._prepare_history(hist_df, None)
        x, mask = features.build_last_window(prepared, b["scaler"], b["seq_len"])
        base = prepared.iloc[-1]
        before, _ = self._risk_from_prepared(prepared, x, mask, None)

        results: list[dict] = []
        for method in methods:
            m = method.value if isinstance(method, InterventionMethod) else str(method)
            if m not in self.RELIEF_METHODS:
                continue
            try:
                overrides = self._relief_overrides(base, m)
                after, after_tier = self._risk_from_prepared(prepared, x, mask, overrides)
            except Exception:
                continue
            results.append(self._relief_payload(m, before, after, after_tier))
        return results
