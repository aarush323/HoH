"""Early Signal streaming worker tier.

Production Kafka (KRaft) consumers and producers that own persistence,
scoring and downstream event emission. Workers never call back into the
FastAPI web tier over HTTP.

Modules
-------
``kafka_base``
    Idempotent producer, manual-commit consumer runtime, retry/DLQ plumbing.
``scoring_worker``
    ``telemetry.weekly.raw`` -> Cassandra + EWS + PostgreSQL -> ``risk.scored``.
``agent_worker``
    ``risk.scored`` -> PolicyEngine + LangGraph HITL -> ``interventions.events``.
``dispatch_worker``
    ``interventions.events`` (APPROVED) -> channel executor -> PG + SSE.
``wiring``
    Production dependency wiring for the sibling domain/storage/ML packages.
``ports``
    Narrow dependency protocols and contract normalisation helpers.
"""

__all__ = [
    "agent_worker",
    "dispatch_worker",
    "kafka_base",
    "ports",
    "scoring_worker",
    "wiring",
]

__version__ = "2.0.0"

# Deliberately no eager submodule imports: ``import src.streaming`` must stay
# cheap and must not require ``aiokafka`` (which is only needed to actually run
# a worker) or any sibling package that is still being built by another worker.
