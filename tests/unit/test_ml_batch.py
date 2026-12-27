"""Micro-batched scoring: contract tests (LLD §5.1 serving path).

* ``score_raw_batch`` is numerically identical to sequential ``score_raw``
  (risk / tier / p_lgb / p_gru / stacked / top-factor effects);
* counterfactual overrides behave identically inside a batch;
* one malformed item fails alone -- the rest of the batch completes;
* the API-layer micro-batcher coalesces concurrent requests and each caller
  receives its own score.

These tests must stay pure (no Docker, no network, no LLM).
"""

from __future__ import annotations

import asyncio

import pytest

from src.api.scoring import score_with_overrides
from src.ml.ews import config as C
from src.ml.ews import data as ews_data
from src.ml.service import ScorerService

CUSTOMERS = ["C00001", "C00002", "C00005"]  # low / mixed / high-risk sample


@pytest.fixture(scope="module")
def panel():
    return ews_data.load_panel()


@pytest.fixture(scope="module")
def history(panel):
    return {cid: panel[panel[C.ID] == cid].copy() for cid in CUSTOMERS}


@pytest.fixture(scope="module")
def service():
    return ScorerService()


def _items(history, *, overrides=None, explain_seq=False):
    return [
        {
            "hist_df": history[cid],
            "overrides": dict(overrides or {}),
            "customer_id": cid,
            "observation_week": None,
            "explain_seq": explain_seq,
        }
        for cid in CUSTOMERS
    ]


class TestScoreRawBatchIdentity:
    def test_risk_only_matches_sequential(self, service, history):
        batched = service.score_raw_batch(_items(history))
        assert len(batched) == len(CUSTOMERS)
        for payload, cid in zip(batched, CUSTOMERS):
            seq = service.score_raw(history[cid], explain_seq=False)
            assert payload["risk"] == seq["risk"]
            assert payload["tier"] == seq["tier"]
            assert payload["p_lgb"] == seq["p_lgb"]
            assert payload["p_gru"] == seq["p_gru"]
            assert payload["stack_raw"] == seq["stack_raw"]
            assert payload["weights"] == seq["weights"]
            assert payload["prefilter"]["rules_fired"] == seq["prefilter"]["rules_fired"]

    def test_counterfactual_matches_sequential(self, service, history):
        cid = "C00005"
        overrides = {"emi_due_this_week": 0.0, "emi_amount_inr": 0.0}
        (payload,) = service.score_raw_batch([
            {
                "hist_df": history[cid],
                "overrides": dict(overrides),
                "customer_id": cid,
                "observation_week": None,
                "explain_seq": False,
            }
        ])
        seq = service.score_raw(history[cid], explain_seq=False,
                                overrides=overrides)
        assert payload["risk"] == seq["risk"]
        assert payload["tier"] == seq["tier"]
        assert payload["risk"] < service.score_raw(
            history[cid], explain_seq=False)["risk"]

    def test_explain_mode_matches_sequential(self, service, history):
        batched = service.score_raw_batch(_items(history, explain_seq=True))
        for payload, cid in zip(batched, CUSTOMERS):
            seq = service.score_raw(history[cid], explain_seq=True)
            assert payload["risk"] == seq["risk"]
            batch_effects = [round(f["contribution"], 3)
                             for f in payload["factors"]["combined"]][:3]
            seq_effects = [round(float(c["contribution"]), 3)
                           for c in seq["factors"]["combined"]][:3]
            assert batch_effects == seq_effects
            assert len(payload["week_importance"]) == len(seq["week_importance"])

    def test_payload_shape_matches_score_raw(self, service, history):
        (payload,) = service.score_raw_batch([_items(history)[0]])
        seq = service.score_raw(history[CUSTOMERS[0]], explain_seq=False)
        assert set(payload) == set(seq)
        assert len(payload["steps"]) == len(seq["steps"]) == 11
        stages = [s["stage"] for s in payload["steps"]]
        assert stages == [s["stage"] for s in seq["steps"]]

    def test_multi_item_steps_mark_batch_size(self, service, history):
        payloads = service.score_raw_batch(_items(history))
        for payload in payloads:
            assert payload["steps"][0]["data"]["batch_size"] == len(CUSTOMERS)


class TestBatchIsolation:
    def test_malformed_item_fails_alone(self, service, history):
        items = _items(history)
        items.insert(1, {"hist_df": None, "overrides": {},
                         "customer_id": "C00001", "observation_week": None,
                         "explain_seq": False})
        results = service.score_raw_batch(items)
        assert isinstance(results[1], Exception)
        assert not isinstance(results[0], Exception)
        assert not isinstance(results[2], Exception)

    def test_empty_batch(self, service):
        assert service.score_raw_batch([]) == []


class TestMicroBatcher:
    def test_concurrent_requests_coalesce_and_return_own_scores(
            self, service, history):
        async def one(cid):
            return await score_with_overrides(
                service, customer_id=cid, history=history[cid],
                overrides={}, explain_seq=False)

        async def run():
            return await asyncio.gather(*[one(cid) for cid in CUSTOMERS])

        results = asyncio.run(run())
        for res, cid in zip(results, CUSTOMERS):
            seq = service.score_raw(history[cid], explain_seq=False)["result"]
            assert res["risk_score"] == seq.risk_score
            assert res["risk_tier"] == seq.risk_tier.value
            assert res["customer_id"] == cid
