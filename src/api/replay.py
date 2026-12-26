"""Controlled Kafka replay control-plane for ``POST /api/stream/replay``.

The API never owns telemetry generation in production — Wave 2A's
``scripts/replay_producer.py`` does.  This controller is the *control plane*:
it starts/stops exactly one replay task per API process, reports progress, and
falls back to a small in-process CSV replay when the script is unavailable so a
demo stack can still exercise the pipeline.

Exactly-once safety lives in the producer/replay layer (atomic Redis ``SADD``
dedup); the controller only guarantees "at most one active replay task".
"""

from __future__ import annotations

import asyncio
import csv
import datetime as dt
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from ._compat import get_logger, is_awaitable, setting
from .errors import ServiceUnavailable
from .events import TELEMETRY_TOPIC, build_headers, telemetry_event

__all__ = ["ReplayController"]

_log = get_logger("src.api.replay")


class ReplayController:
    """Start/stop a single replay task and expose its live state."""

    def __init__(self, settings: Any | None = None) -> None:
        self.settings = settings
        self._task: asyncio.Task | None = None
        self._running = False
        self._rate: float = 5.0
        self._limit: int = 25
        self._processed = 0
        self._started_at: str | None = None
        self._detail: str | None = None
        self._error: str | None = None

    # -- introspection -----------------------------------------------------
    @property
    def running(self) -> bool:
        return self._running and self._task is not None and not self._task.done()

    def state(self) -> dict[str, Any]:
        return {
            "running": self.running,
            "status": "running" if self.running else "idle",
            "rate": self._rate,
            "limit": self._limit,
            "processed": self._processed,
            "started_at": self._started_at,
            "detail": self._detail or self._error,
        }

    # -- control plane -----------------------------------------------------
    async def start(
        self,
        *,
        producer: Any,
        rate: float = 5.0,
        limit: int = 25,
        customer_ids: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        if producer is None:
            raise ServiceUnavailable("Kafka producer is required to start a replay")
        if self.running:
            return {**self.state(), "detail": "replay already running"}
        if not asyncio.get_event_loop().is_running():  # pragma: no cover
            raise ServiceUnavailable("Replay requires a running event loop")

        self._rate = float(rate)
        self._limit = int(limit)
        self._processed = 0
        self._error = None
        self._started_at = dt.datetime.now(dt.timezone.utc).isoformat()
        self._running = True
        self._detail = "started"
        self._task = asyncio.create_task(
            self._run(producer=producer, rate=self._rate, limit=self._limit, customer_ids=customer_ids),
            name="api-replay-task",
        )
        return self.state()

    async def stop(self) -> dict[str, Any]:
        task, self._task = self._task, None
        self._running = False
        if task is not None:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        self._detail = "stopped"
        return self.state()

    async def shutdown(self) -> None:
        await self.stop()

    # -- worker ------------------------------------------------------------
    async def _run(
        self,
        *,
        producer: Any,
        rate: float,
        limit: int,
        customer_ids: Sequence[str] | None,
    ) -> None:
        try:
            if not await self._run_external(rate=rate, limit=limit, customer_ids=customer_ids):
                await self._csv_replay(producer, rate=rate, limit=limit, customer_ids=customer_ids)
            self._detail = "completed"
        except asyncio.CancelledError:
            self._detail = "stopped"
            raise
        except Exception as exc:  # noqa: BLE001 - surfaced through state()
            self._error = f"{exc.__class__.__name__}: {exc}"
            self._detail = "failed"
            _log.warning("replay_failed", error=self._error)
        finally:
            self._running = False

    async def _run_external(
        self,
        *,
        rate: float,
        limit: int,
        customer_ids: Sequence[str] | None,
    ) -> bool:
        """Delegate to ``scripts/replay_producer.py`` when it is available.

        Wave 2A's producer is argparse-driven (``build_parser()`` + ``replay(args)``)
        and owns its own Kafka producer/Redis dedup; the API only controls it.
        Returns ``False`` when the script is absent so the CSV fallback runs.
        """

        from ._compat import import_optional

        module = import_optional("scripts.replay_producer")
        if module is None:
            return False

        build_parser = getattr(module, "build_parser", None)
        replay_fn = getattr(module, "replay", None)
        if callable(build_parser) and callable(replay_fn):
            args = build_parser().parse_args([])
            args.rate = float(rate)
            args.limit = int(limit)
            if customer_ids:
                args.customers = ",".join(str(cid) for cid in customer_ids)
            result = replay_fn(args)
            if is_awaitable(result):
                result = await result
            self._processed = int(limit)
            self._detail = f"external replay exit={result}"
            return True

        for name in ("run_replay", "run", "produce_replay"):
            candidate = getattr(module, name, None)
            if not callable(candidate):
                continue
            try:
                result = candidate(rate=rate, limit=limit, customer_ids=list(customer_ids or []))
            except TypeError:
                try:
                    result = candidate()
                except TypeError:
                    continue
            if is_awaitable(result):
                result = await result
            self._processed = int(limit)
            self._detail = f"external replay exit={result}"
            return True
        return False

    def _dataset_path(self) -> Path:
        configured = setting(
            self.settings, "replay_dataset_path", "replay_csv_path", default=None
        )
        path = Path(configured or os.environ.get("REPLAY_DATASET_PATH") or "pipeline/pre_delinquency_dataset.csv")
        if not path.is_absolute():
            path = Path.cwd() / path
        return path

    async def _csv_replay(
        self,
        producer: Any,
        *,
        rate: float,
        limit: int,
        customer_ids: Sequence[str] | None,
    ) -> None:
        path = self._dataset_path()
        if not path.exists():
            raise ServiceUnavailable(
                "Replay dataset not available and scripts/replay_producer.py is missing",
                detail={"dataset": str(path)},
            )
        wanted = {str(cid) for cid in customer_ids or ()}
        interval = 1.0 / max(rate, 0.001)
        sent = 0
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                if sent >= limit:
                    break
                record = self._coerce_row(row)
                customer_id = str(record.get("customer_id") or "")
                if not customer_id:
                    continue
                if wanted and customer_id not in wanted:
                    continue
                event = telemetry_event(record, correlation_id=f"replay-{customer_id}")
                await self._publish(producer, event, customer_id)
                sent += 1
                self._processed = sent
                await asyncio.sleep(interval)

    @staticmethod
    def _coerce_row(row: Mapping[str, str]) -> dict[str, Any]:
        record: dict[str, Any] = {}
        for key, raw in row.items():
            if key is None:
                continue
            value = (raw or "").strip()
            if value == "":
                continue
            try:
                number = float(value)
            except ValueError:
                record[key] = value
            else:
                record[key] = int(number) if number.is_integer() and "." not in value else number
        return record

    @staticmethod
    async def _publish(producer: Any, event: Mapping[str, Any], customer_id: str) -> None:
        from .events import publish_json

        await publish_json(
            producer,
            TELEMETRY_TOPIC,
            event,
            key=customer_id,
            headers=build_headers("telemetry", str(event.get("correlation_id") or "replay")),
        )
