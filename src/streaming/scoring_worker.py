"""Scoring worker: ``telemetry.weekly.raw`` -> features -> EWS -> ``risk.scored``.

Per-customer-week pipeline (docs/HLD.md section 3.1, LLD section 5.1):

1. validate ``TelemetryEvent`` / ``TelemetryRecord46``;
2. read the causal 12-week window once (``observation_week <= target``);
3. upsert the Cassandra weekly feature snapshot;
4. re-derive the in-memory window by appending the just-written row to the
   causal read (no second Cassandra round-trip);
5. run the EWS ensemble (``ScorerService.score_from_history``); ``explain_seq``
   defaults to ``False`` on this bulk path because integrated gradients'
   ``week_importance`` is a UI-only artefact - it is neither persisted by
   ``PostgresScorePersistence`` nor published on ``risk.scored`` (attention
   weights and TreeSHAP factors are computed regardless);
6. atomically upsert PostgreSQL ``customers`` (denormalised latest risk) and
   ``model_predictions`` (+ TreeSHAP / attention);
7. insert the Cassandra score trace;
8. produce ``RiskScoredEvent`` to ``risk.scored``;
9. publish a lightweight ``sse:live`` delta;
10. return - the base class then commits the Kafka offset.

Pandas window preparation runs in a worker thread so the shared event loop
keeps polling while other partitions are scored.

Any failure re-raises into the base runtime: 3 exponential-backoff attempts,
then a ``DLQEnvelope`` on ``predelinquency.dlq`` and a committed offset so a
poison pill can never stall the partition.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import date
from typing import Any, Mapping

from src.core.config import Settings, get_settings
from src.core.logging import configure_logging, get_logger, normalize_correlation_id
from src.core.metrics import (
    observe_scoring_duration,
    record_scoring_job,
    record_sse_publish_failure,
)
from src.core.utils import (
    call_maybe_async,
    coerce_int,
    jsonable,
    new_id,
    parse_date,
    pick,
    to_mapping,
    utcnow,
)
from src.domain.events import (
    EVENT_TYPE_RISK_SCORED,
    RiskScoredEvent,
    TelemetryEvent,
)
from .kafka_base import KafkaWorker, MessageContext, NonRetryableError
from .ports import (
    EventPublisher,
    FeatureStore,
    ScorePersistence,
    Scorer,
    ScoreView,
    normalize_score,
)


class EmptyHistoryError(Exception):
    """The causal history window came back empty (retryable)."""


def _require_customer_id(record: Mapping[str, Any], event: Mapping[str, Any]) -> str:
    value = record.get("customer_id") or event.get("customer_id")
    if not value:
        raise NonRetryableError("telemetry event is missing customer_id")
    return str(value)


def _extract_prediction_id(persisted: Any) -> int | str | None:
    if isinstance(persisted, (int, str)) and not isinstance(persisted, bool):
        return persisted
    mapping = to_mapping(persisted)
    value = pick(mapping, "prediction_id", "id", "prediction")
    return value


def _coerce_prediction_id(value: Any) -> int | str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value)
    return int(text) if text.isdigit() else text


def _derive_week_idx(history: Any, week: date) -> int:
    """Sequence index of ``week`` within the customer's causal history."""
    try:
        import pandas as pd

        frame = (
            history
            if hasattr(history, "empty") and hasattr(history, "columns")
            else pd.DataFrame(list(history or []))
        )
        if frame.empty:
            return 0
        if "week_idx" in frame.columns:
            known = [int(v) for v in frame["week_idx"].dropna().tolist()]
            if "observation_week" in frame.columns:
                for _, row in frame.iterrows():
                    if parse_date(row["observation_week"]) == week:
                        value = row.get("week_idx")
                        if value is not None and pd.notna(value):
                            return int(value)
                        break
            if known:
                return max(known) + 1
        if "observation_week" in frame.columns:
            weeks = [w for w in (parse_date(v) for v in frame["observation_week"]) if w]
            return len(weeks)
        return 0
    except Exception:
        return 0


def _prepare_history(history: Any) -> Any:
    """Return a non-empty, chronologically ascending pandas DataFrame."""
    try:
        import pandas as pd  # noqa: F401  (declared dependency)
    except Exception as exc:  # pragma: no cover
        raise RetryableDependencyError(
            f"pandas is required to score from history: {exc}"
        ) from exc

    if history is None:
        raise EmptyHistoryError("feature store returned no history")
    if isinstance(history, Mapping):
        frame = pd.DataFrame([dict(history)])
    elif hasattr(history, "empty") and hasattr(history, "columns"):
        frame = history
    else:
        rows = list(history)
        if not rows:
            raise EmptyHistoryError("feature store returned an empty window")
        frame = pd.DataFrame(rows)
    if getattr(frame, "empty", True):
        raise EmptyHistoryError("feature store returned an empty window")
    if "observation_week" in getattr(frame, "columns", []):
        with contextlib.suppress(Exception):
            frame = frame.sort_values(
                "observation_week", kind="stable"
            ).reset_index(drop=True)
    return frame


def _merge_history(
    prior: Any, record: Mapping[str, Any], week: date | None, limit: int = 12
) -> list[dict[str, Any]]:
    """Append the just-upserted row to the pre-upsert causal window.

    Mirrors ``fetch_latest_window(up_to_week=week, limit=limit)`` after the
    upsert: the current week is replaced (idempotent replay), rows stay
    chronological and at most ``limit`` of the most recent weeks are kept.
    ``customer_id`` is dropped because the Cassandra window projects it
    implicitly and the worker assigns it back uniformly.
    """
    if hasattr(prior, "to_dict") and hasattr(prior, "columns"):
        rows = list(prior.to_dict("records"))
    elif isinstance(prior, Mapping):
        rows = [dict(prior)]
    else:
        rows = [dict(row) for row in (prior or [])]
    merged = [
        {key: value for key, value in row.items() if key != "customer_id"}
        for row in rows
        if week is None or parse_date(row.get("observation_week")) != week
    ]
    merged.append(
        {key: value for key, value in dict(record).items() if key != "customer_id"}
    )
    merged.sort(key=lambda row: parse_date(row.get("observation_week")) or date.min)
    return merged[-limit:]


class RetryableDependencyError(Exception):
    """Dependency not ready / transient infra failure (retryable)."""


class ScoringWorker(KafkaWorker):
    """Consumes raw weekly telemetry and emits calibrated risk scores."""

    name = "scoring-worker"

    def __init__(
        self,
        *,
        feature_store: FeatureStore,
        scorer: Scorer,
        predictions: ScorePersistence,
        publisher: EventPublisher | None = None,
        explain_seq: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.topics = (self.settings.kafka_topic_telemetry,)
        self.group_id = self.settings.kafka_scoring_group_id
        self._store = feature_store
        self._scorer = scorer
        self._predictions = predictions
        self._publisher = publisher
        self._explain_seq = explain_seq

    # -- handler -----------------------------------------------------------
    async def handle(self, ctx: MessageContext, value: Any) -> None:
        started = time.perf_counter()
        event = TelemetryEvent.model_validate(value)
        # Only the nested record is expanded; the envelope attributes are read
        # directly to avoid a second full model_dump on the ingest hot path.
        record = to_mapping(event.record)
        customer_id = _require_customer_id(record, {})
        week = parse_date(event.record.observation_week)
        if week is None:
            raise NonRetryableError("telemetry record is missing observation_week")
        correlation_id = (
            normalize_correlation_id(ctx.correlation_id or event.correlation_id)
            or new_id()
        )

        # Cassandra's snapshot carries the per-customer sequence index; the
        # canonical telemetry record intentionally does not, so derive it from
        # the causal window (idempotent on duplicate delivery).
        prior = await call_maybe_async(
            self._store.fetch_latest_window,
            customer_id,
            up_to_week=week,
            limit=12,
        )
        week_idx = coerce_int(record.get("week_idx"), default=-1)
        if week_idx < 0:
            week_idx = await asyncio.to_thread(_derive_week_idx, prior, week)
        store_record = dict(record)
        store_record["week_idx"] = week_idx
        store_record.setdefault("ingested_at", event.ingested_at)
        await call_maybe_async(
            self._store.upsert_weekly_snapshot, customer_id, store_record
        )
        # Reuse the causal read instead of a second Cassandra round-trip: the
        # just-written row is merged in (replacing an existing same-week row).
        window = await asyncio.to_thread(
            _prepare_history, _merge_history(prior, store_record, week)
        )
        if "customer_id" not in window.columns:
            # Cassandra's causal window is keyed by partition, so the column is
            # implicit there; the EWS history contract requires it explicitly.
            window = window.assign(customer_id=customer_id)

        score = await call_maybe_async(
            self._scorer.score_from_history,
            window,
            explain_seq=self._explain_seq,
        )
        score_view = normalize_score(score)

        persisted = await call_maybe_async(
            self._predictions.persist_score,
            customer_id=customer_id,
            observation_week=week,
            week_idx=week_idx,
            record=record,
            score=score_view,
            correlation_id=correlation_id,
        )
        prediction_id = _coerce_prediction_id(_extract_prediction_id(persisted))

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        await self._write_score_trace(
            customer_id=customer_id,
            observation_week=week,
            score=score_view,
            elapsed_ms=elapsed_ms,
        )
        await self.send_event(
            self.settings.kafka_topic_risk_scored,
            self._build_risk_event(
                customer_id=customer_id,
                week=week,
                week_idx=week_idx,
                score=score_view,
                prediction_id=prediction_id,
                correlation_id=correlation_id,
            ),
            key=customer_id,
            correlation_id=correlation_id,
            event_type=EVENT_TYPE_RISK_SCORED,
        )
        await self._publish_sse(
            {
                "type": "risk_scored",
                "event": "risk.scored",
                "correlation_id": correlation_id,
                "customer_id": customer_id,
                "observation_week": week.isoformat(),
                "week_idx": week_idx,
                "prediction_id": prediction_id,
                "risk_score": score_view.risk_score,
                "risk_tier": score_view.risk_tier,
                "model_version": score_view.model_version,
                "top_factors": score_view.top_factors[:3],
                "fired_rules": score_view.fired_rules,
            }
        )
        observe_scoring_duration(
            time.perf_counter() - started, stage="total"
        )
        record_scoring_job(status="scored", risk_tier=score_view.risk_tier)
        self.log.info(
            "weekly_week_scored",
            customer_id=customer_id,
            observation_week=week.isoformat(),
            risk_score=round(score_view.risk_score, 6),
            risk_tier=score_view.risk_tier,
            prediction_id=prediction_id,
            duration_ms=round(elapsed_ms, 2),
        )

    # -- helpers -----------------------------------------------------------
    def _build_risk_event(
        self,
        *,
        customer_id: str,
        week: date,
        week_idx: int,
        score: ScoreView,
        prediction_id: int | str | None,
        correlation_id: str,
    ) -> Any:
        return RiskScoredEvent(
            event_id=new_id(),
            correlation_id=correlation_id,
            scored_at=utcnow(),
            prediction_id=prediction_id,
            customer_id=customer_id,
            observation_week=week,
            week_idx=week_idx,
            risk_score=float(score.risk_score),
            risk_tier=score.risk_tier,
            lgb_prob=score.lgb_prob,
            gru_prob=score.gru_prob,
            model_version=score.model_version,
            top_factors=jsonable(score.top_factors),
            fired_rules=jsonable(score.fired_rules),
        )

    async def _write_score_trace(
        self,
        *,
        customer_id: str,
        observation_week: date,
        score: ScoreView,
        elapsed_ms: float,
    ) -> None:
        stages = list(score.trace.get("stages") or [])
        trace = {
            "scored_at": utcnow(),
            "model_version": score.model_version,
            "total_ms": score.total_ms if score.total_ms is not None else elapsed_ms,
            "stages": stages,
            "attention_weights": list(score.attention_weights),
        }
        await call_maybe_async(
            self._store.insert_score_trace, customer_id, observation_week, trace
        )

    async def _publish_sse(self, payload: Mapping[str, Any]) -> None:
        if self._publisher is None:
            return
        try:
            await call_maybe_async(
                self._publisher.publish, self.settings.redis_sse_channel, payload
            )
        except Exception as exc:  # noqa: BLE001 - SSE is best-effort
            self.log.warning("sse_publish_failed", error=str(exc))
            record_sse_publish_failure(worker=self.name)


def build_scoring_worker(
    settings: Settings | None = None, **overrides: Any
) -> ScoringWorker:
    """Compose the production worker from canonical adapters."""
    from .wiring import (
        CassandraFeatureStoreAdapter,
        PostgresScorePersistence,
        resolve_cassandra_store,
        resolve_publisher,
        resolve_scorer,
    )

    settings = settings or get_settings()
    feature_store = overrides.pop("feature_store", None) or CassandraFeatureStoreAdapter(
        resolve_cassandra_store()
    )
    scorer = overrides.pop("scorer", None) or resolve_scorer()
    predictions = overrides.pop("predictions", None) or PostgresScorePersistence()
    publisher = overrides.pop("publisher", None)
    if publisher is None:
        publisher = resolve_publisher()
    return ScoringWorker(
        settings=settings,
        feature_store=feature_store,
        scorer=scorer,
        predictions=predictions,
        publisher=publisher,
        health_port=overrides.pop("health_port", settings.scoring_worker_health_port),
        **overrides,
    )


def main(argv: Any = None) -> int:
    settings = get_settings()
    configure_logging(
        level=settings.log_level,
        json_logs=settings.log_json,
        service_name=settings.service_name,
    )
    logger = get_logger("early_signal.streaming.scoring_worker")
    logger.info(
        "starting_worker",
        worker="scoring-worker",
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic_telemetry,
    )
    worker = build_scoring_worker(settings=settings)
    try:
        asyncio.run(worker.run())
    except KeyboardInterrupt:  # pragma: no cover - interactive stop
        pass
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
