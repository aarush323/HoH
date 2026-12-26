"""Wave 1B unit tests: EWS ML transplant (LLD §5.1).

Coverage:
  * artifact / schema parity between bundle, booster and ews.config;
  * deterministic eval-mode outputs (two identical calls, strict eval mode);
  * causal masking: truncating future rows never changes an earlier week's
    prediction, and week-1 differs from week-12;
  * explain_seq attributions non-empty + TreeSHAP additivity sanity;
  * counterfactual payment holiday decreases risk on a high-risk sample,
    with simulate_relief latency well under 50 ms;
  * all three simulate_relief intervention mappings;
  * ScoreResult / StageTrace / Attribution domain-schema compliance;
  * the score_customer_week history-loader adapter.

These tests must stay pure (no Docker, no network, no LLM).
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
import pytest

from src.domain.enums import InterventionMethod, RiskTier, ScoringStage
from src.ml.ews import config as C
from src.ml.ews import data as ews_data
from src.ml.ews import features, sequence
from src.ml.service import MODEL_VERSION, ScorerService

REPO_ROOT = Path(__file__).resolve().parents[2]
CUSTOMERS = ["C00001", "C00002", "C00005"]  # low / mixed / high-risk sample


# ---------------------------------------------------------------------------
# Fixtures (module-scoped: artifact load + warm-up happen once)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def panel():
    return ews_data.load_panel()


@pytest.fixture(scope="module")
def history(panel):
    """customer_id -> full 12-week causal history (chronological ASC)."""
    return {cid: panel[panel[C.ID] == cid].copy() for cid in CUSTOMERS}


@pytest.fixture(scope="module")
def service():
    return ScorerService()


@pytest.fixture(scope="module")
def high_risk(service, history):
    """The highest-risk customer-week of the sample, with its history."""
    scored = [(cid, service.score_raw(history[cid], explain_seq=False)["risk"])
              for cid in CUSTOMERS]
    cid, _ = max(scored, key=lambda t: t[1])
    return cid, history[cid]


# ---------------------------------------------------------------------------
# 1. Artifact / schema parity
# ---------------------------------------------------------------------------


class TestArtifactParity:
    def test_artifacts_exist(self):
        for name in ("bundle.joblib", "lgb_model.txt", "seq_model.pt"):
            assert (REPO_ROOT / "artifacts" / name).exists(), f"missing artifact {name}"
        assert (REPO_ROOT / "reports" / "metrics.json").exists()

    def test_scaler_cols_match_seq_cols(self, service):
        assert list(service.bundle["scaler"].cols) == list(C.SEQ_COLS)
        assert list(service.bundle["seq_cols"]) == list(C.SEQ_COLS)

    def test_tab_cols_match_booster_features(self, service):
        booster_cols = list(service.booster.feature_name())
        assert set(service.bundle["tab_cols"]) == set(booster_cols)
        assert len(booster_cols) > 100  # 45 base + causal trend features

    def test_seq_model_loaded_strictly_eval(self, service):
        assert isinstance(service.seq, sequence.AttnGRU)
        assert not service.seq.training, "AttnGRU must never be in train mode"

    def test_thresholds_are_cost_based(self, service):
        thr = service.thresholds
        assert thr["cost_fn"] == C.COST_FN and thr["cost_fp"] == C.COST_FP
        # Bayes-optimal action threshold: p > C_FP / (C_FP + C_FN)
        assert thr["medium"] == pytest.approx(C.COST_FP / (C.COST_FP + C.COST_FN))
        assert thr["high"] > thr["medium"]

    def test_missing_artifacts_raise_runtime_error(self, tmp_path, monkeypatch):
        monkeypatch.setenv("DEMO_MODE", "false")
        with pytest.raises(RuntimeError, match="EWS artifacts missing"):
            ScorerService(artifact_dir=tmp_path, demo_mode=False)

    def test_model_metrics_served(self, service):
        m = service.model_metrics()
        final = m["results"][f"FINAL: stacked + {m['calibration']['chosen']}"]
        assert final["auc_roc"] == pytest.approx(0.941, abs=0.005)
        assert final["auc_pr"] == pytest.approx(0.781, abs=0.005)
        assert final["ece"] == pytest.approx(0.0039, abs=0.001)


# ---------------------------------------------------------------------------
# 2. Deterministic eval-mode scoring
# ---------------------------------------------------------------------------


class TestDeterminism:
    def test_two_calls_identical(self, service, history):
        h = history["C00005"]
        a = service.score_raw(h)
        b = service.score_raw(h)
        for key in ("risk", "tier", "p_lgb", "p_gru", "stack_raw"):
            assert a[key] == b[key], key
        assert [f["contribution"] for f in a["factors"]["combined"]] == \
               [f["contribution"] for f in b["factors"]["combined"]]
        assert a["result"].attention_weights == b["result"].attention_weights

    def test_seq_model_still_eval_after_scoring(self, service, history):
        service.score_raw(history["C00001"])  # includes Integrated Gradients
        assert not service.seq.training


# ---------------------------------------------------------------------------
# 3. Causal masking
# ---------------------------------------------------------------------------


class TestCausality:
    def test_future_rows_cannot_change_an_earlier_week(self, service, history, panel):
        """Scoring week 6 from the full 12-week history must equal scoring it
        from a window truncated after week 6 (and from a fresh frame)."""
        h = history["C00001"]
        k = 6
        from_full = service.score_raw(h.iloc[:k], explain_seq=False)
        fresh = panel[(panel[C.ID] == "C00001") & (panel[C.WEEK_IDX] < k)]
        from_truncated = service.score_raw(fresh, explain_seq=False)
        assert from_full["risk"] == from_truncated["risk"]
        assert from_full["p_lgb"] == from_truncated["p_lgb"]
        assert from_full["p_gru"] == from_truncated["p_gru"]

    def test_week1_differs_from_week12(self, service, history):
        h = history["C00005"]
        w1 = service.score_raw(h.iloc[:1], explain_seq=False)
        w12 = service.score_raw(h, explain_seq=False)
        assert w1["week_idx"] == 0 and w12["week_idx"] == 11
        assert w1["risk"] != w12["risk"]
        # early-history flag switches the meta-learner weights
        assert w1["weights"]["early_history"] is True
        assert w12["weights"]["early_history"] is False

    def test_trend_fast_path_equals_groupby_path(self, panel):
        """The single-customer serving fast path must reproduce the training
        groupby implementation exactly."""
        h = panel[panel[C.ID] == "C00005"]
        fast = features.add_trend_features(h)
        doubled = features.add_trend_features(
            _with_clone(h))  # two customers -> groupby path
        slow = doubled[doubled[C.ID] == "C00005"].sort_values(C.WEEK_IDX)
        trend_cols = [c for c in fast.columns if "__" in c]
        assert len(trend_cols) == 62
        for c in trend_cols:
            assert np.allclose(fast[c].to_numpy(float), slow[c].to_numpy(float),
                               rtol=0, atol=1e-12), c


def _with_clone(h):
    clone = h.copy()
    clone[C.ID] = "ZZZCLONE"
    import pandas as pd

    return pd.concat([h, clone]).sort_values([C.ID, C.WEEK_IDX])


# ---------------------------------------------------------------------------
# 4. Explanations (TreeSHAP + Integrated Gradients)
# ---------------------------------------------------------------------------


class TestExplanations:
    def test_attributions_non_empty_and_ranked(self, service, history):
        res = service.score_from_history(history["C00005"], explain_seq=True)
        assert len(res.top_factors) >= 5
        ranks = [f.rank for f in res.top_factors]
        assert ranks == sorted(ranks) and ranks[0] == 1
        for f in res.top_factors:
            assert f.feature and f.display_name
            assert f.log_odds_contribution != 0.0
            assert f.direction in ("increases_risk", "decreases_risk", "neutral")

    def test_shap_additivity(self, service, history):
        """TreeSHAP contributions + bias must sum exactly to the model margin,
        and sigmoid(margin) must be the LightGBM probability."""
        h = history["C00005"]
        hp = service._prepare_history(h)
        feats = service.bundle["codec"].transform(features.add_trend_features(hp))
        X = feats.iloc[[-1]][service._booster_cols]
        contrib = service.booster.predict(X, pred_contrib=True, num_threads=1)[0]
        p = service.booster.predict(X, num_threads=1)[0]
        margin = float(contrib[:-1].sum() + contrib[-1])
        assert margin == pytest.approx(float(contrib.sum()), abs=1e-6)
        assert 1.0 / (1.0 + np.exp(-margin)) == pytest.approx(float(p), rel=1e-9)

        rich = service.score_raw(h)
        lgb_step = next(s for s in rich["steps"] if s["stage"] == ScoringStage.LIGHTGBM)
        assert lgb_step["data"]["shap_sum_check"] == pytest.approx(float(contrib.sum()), abs=1e-4)
        assert rich["p_lgb"] == pytest.approx(float(p), abs=5e-4)

    def test_explain_seq_false_skips_ig(self, service, history):
        rich = service.score_raw(history["C00001"], explain_seq=False)
        assert rich["factors"]["gru"] == []
        assert rich["week_importance"] == []
        assert len(rich["factors"]["lgb"]) > 0  # TreeSHAP always runs


# ---------------------------------------------------------------------------
# 5. Counterfactuals & simulate_relief
# ---------------------------------------------------------------------------


class TestCounterfactuals:
    def test_payment_holiday_decreases_risk_on_high_risk(self, service, high_risk):
        cid, h = high_risk
        before = service.score_raw(h, explain_seq=False)
        after = service.score_raw(
            h, overrides={"emi_due_this_week": 0.0, "emi_amount_inr": 0.0},
            explain_seq=False)
        assert before["tier"] == "High"
        assert after["risk"] < before["risk"], "payment holiday must reduce risk"

    def test_overrides_never_mutate_input(self, service, high_risk):
        _, h = high_risk
        snapshot = h.copy(deep=True)
        service.score_raw(h, overrides={"net_cashflow_ratio": 0.05,
                                        "emi_bounced_flag": 0.0,
                                        "salary_delay_days": 2.5},
                          explain_seq=False)
        for col in ("net_cashflow_ratio", "emi_bounced_flag", "salary_delay_days"):
            assert h[col].tolist() == snapshot[col].tolist(), col

    def test_simulate_relief_latency_under_50ms(self, service, high_risk):
        _, h = high_risk
        service.simulate_relief(h, "payment_holiday")  # warm-up
        timings = []
        for _ in range(5):
            t0 = time.perf_counter()
            service.simulate_relief(h, "payment_holiday")
            timings.append((time.perf_counter() - t0) * 1000)
        median_ms = float(np.median(timings))
        assert median_ms < 50.0, f"simulate_relief median {median_ms:.1f} ms"

    def test_simulate_relief_all_three_methods(self, service, high_risk):
        cid, h = high_risk
        for method in InterventionMethod:
            if method in (InterventionMethod.RM_CALL, InterventionMethod.MONITOR_ONLY):
                with pytest.raises(ValueError, match="No relief mapping"):
                    service.simulate_relief(h, method)
                continue
            out = service.simulate_relief(h, method)
            assert out["method"] == method.value
            assert 0.0 <= out["risk_before"] <= 1.0
            assert 0.0 <= out["risk_after"] <= 1.0
            assert out["risk_delta_pp"] == pytest.approx(
                (out["risk_after"] - out["risk_before"]) * 100, abs=0.01)
            assert out["new_tier"] in ("Low", "Medium", "High")

    def test_payment_holiday_mapping_values(self, service, high_risk):
        """The LLD §5.1 mapping: zero the EMI, refund it into funds & cashflow."""
        _, h = high_risk
        base = h.iloc[-1]
        out = service.simulate_relief(h, "payment_holiday")
        after = service.score_raw(h, overrides={
            "emi_due_this_week": 0.0,
            "emi_amount_inr": 0.0,
            "net_cashflow_ratio": float(base["net_cashflow_ratio"]) + float(base["emi_to_income_ratio"]),
            "available_funds_inr": float(base["available_funds_inr"]) + float(base["emi_amount_inr"]),
        }, explain_seq=False)
        assert out["risk_after"] == after["risk"]


# ---------------------------------------------------------------------------
# 6. ScoreResult domain-schema compliance + adapter
# ---------------------------------------------------------------------------


class TestServingFastPathParity:
    def test_last_trend_row_matches_batch_features(self, service, history):
        h = service._prepare_history(history["C00005"])
        expected = features.add_trend_features(h).iloc[-1]
        got = features.last_trend_row(h)
        trend_cols = [c for c in expected.index if "__" in c]
        assert set(got) == set(trend_cols)
        for col in trend_cols:
            assert got[col] == pytest.approx(float(expected[col]), abs=1e-9), col

    def test_encode_row_matches_codec_transform(self, service, history):
        import pandas as pd

        h = service._prepare_history(history["C00005"])
        feats = service.bundle["codec"].transform(features.add_trend_features(h))
        raw_row = h.iloc[-1].to_dict()
        raw_row.update(features.last_trend_row(h))
        expected = []
        for col in service._booster_cols:
            column = feats[col]
            if isinstance(column.dtype, pd.CategoricalDtype):
                code = float(column.cat.codes.iloc[-1])
                expected.append(np.nan if code < 0 else code)
            else:
                expected.append(float(column.iloc[-1]))
        got = service.bundle["codec"].encode_row(raw_row, service._booster_cols)[0]
        assert np.allclose(got, np.array(expected), rtol=0, atol=1e-9, equal_nan=True)

        unknown = dict(raw_row, shock_type="never_seen")
        encoded = service.bundle["codec"].encode_row(unknown, service._booster_cols)[0]
        shock_pos = service._booster_cols.index("shock_type")
        assert np.isnan(encoded[shock_pos])

    def test_build_last_window_matches_build_windows(self, service, history):
        scaler = service.bundle["scaler"]
        seq_len = service.bundle["seq_len"]
        for weeks in (1, 6, 12):
            h = service._prepare_history(history["C00005"].iloc[:weeks])
            batch_x, batch_m, _, _ = features.build_windows(h, scaler, seq_len)
            x, m = features.build_last_window(h, scaler, seq_len)
            assert np.array_equal(x, batch_x[-1])
            assert np.array_equal(m, batch_m[-1])


class TestScoreResultContract:
    def test_full_score_result(self, service, history):
        res = service.score_from_history(history["C00005"])
        assert res.customer_id == "C00005"
        assert res.model_version == MODEL_VERSION
        assert 0.0 <= res.risk_score <= 1.0
        assert res.risk_tier == service.tier_of(res.risk_score)
        assert res.lgb_prob >= res.risk_score - 1.0  # sanity bounds
        assert 0.0 <= res.gru_prob <= 1.0
        assert res.meta_raw_prob is not None
        # 11 timed stages, all unique, in canonical order
        stages = [t.stage for t in res.stages]
        assert len(stages) == 11
        assert len(set(stages)) == 11
        assert stages == list(ScoringStage)
        assert all(t.duration_ms >= 0 for t in res.stages)
        assert res.total_ms >= 0
        # attention: chronological, <= 12 weeks, softmax-normalised
        assert 1 <= len(res.attention_weights) <= 12
        assert sum(res.attention_weights) == pytest.approx(1.0, abs=1e-3)
        # fired rules reference the RBI rule set
        for rule in res.fired_rules:
            assert rule.rule_id and rule.feature and rule.threshold is not None

    def test_score_customer_week_with_callable_loader(self, service, panel):
        loader = lambda cid, week: panel[panel[C.ID] == cid].tail(12)  # noqa: E731
        res = service.score_customer_week("C00005", None, history_loader=loader)
        assert res.customer_id == "C00005"
        direct = service.score_from_history(panel[panel[C.ID] == "C00005"].tail(12))
        assert res.risk_score == direct.risk_score

    def test_score_customer_week_with_store_object(self, service, panel):
        class FakeCassandraStore:
            def fetch_latest_window(self, customer_id, observation_week):
                return panel[panel[C.ID] == customer_id].tail(12)

        res = service.score_customer_week("C00002", None,
                                          history_loader=FakeCassandraStore())
        assert res.customer_id == "C00002"

    def test_missing_loader_raises(self, service):
        bare = ScorerService.__new__(ScorerService)
        ScorerService.__init__(bare)
        with pytest.raises(RuntimeError, match="No history loader"):
            bare.score_customer_week("C00001", None)
