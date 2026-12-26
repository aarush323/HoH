"""Hardening contracts for API rate limiting, auth, SSE, Kafka, and ML startup."""

from __future__ import annotations

import asyncio
import json
import threading
from types import SimpleNamespace
from typing import Any

import jwt
import pytest
from pydantic import ValidationError

from src.api.adapters import TxnIntelligenceAdapter
from src.api.auth import create_access_token, decode_token, verify_password
from src.api.errors import Unauthorized
from src.api.rate_limit import RateLimiter
from src.api.sse import SSEHub
from src.core.config import Settings
from src.ml.service import ScorerService
from src.storage.redis.client import RedisClient
import src.ml.txn_intelligence as txn_intelligence
import src.streaming.kafka_base as kafka_base
from tests.support import make_rate_limit_settings


class _Request:
    def __init__(
        self,
        path: str,
        *,
        method: str = "GET",
        host: str = "10.0.0.7",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.method = method
        self.url = SimpleNamespace(path=path)
        self.client = SimpleNamespace(host=host)
        self.headers = headers or {}


def test_rate_limiter_local_scopes_identity_and_windows() -> None:
    clock_now = [125.0]
    settings = make_rate_limit_settings()
    limiter = RateLimiter(settings, clock=lambda: clock_now[0])
    request = _Request("/api/customers")

    first = asyncio.run(limiter.check(request))
    assert first is not None
    assert (first.allowed, first.limit, first.remaining, first.scope, first.backend) == (
        True,
        2,
        1,
        "default",
        "local",
    )
    second = asyncio.run(limiter.check(request))
    assert second is not None and second.allowed and second.remaining == 0
    blocked = asyncio.run(limiter.check(request))
    assert blocked is not None
    assert not blocked.allowed
    assert blocked.retry_after_seconds == 55
    headers = blocked.headers(now=clock_now[0])
    assert headers["X-RateLimit-Limit"] == "2"
    assert headers["X-RateLimit-Remaining"] == "0"
    assert headers["X-RateLimit-Reset"] == str(int(clock_now[0]) + 55)
    assert headers["Retry-After"] == "55"

    # A forged Authorization header cannot mint a fresh budget.
    spoofed = _Request("/api/customers", headers={"authorization": "Bearer junk"})
    assert not asyncio.run(limiter.check(spoofed)).allowed
    # A verified second user behind the same NAT gets their own budget.
    token_b = create_access_token("user-b", "b@bank.test", "ANALYST", settings=settings)
    other_user = _Request(
        "/api/customers", headers={"authorization": f"Bearer {token_b}"}
    )
    assert asyncio.run(limiter.check(other_user)).allowed
    # Login budget stays peer-scoped even when a valid bearer token is attached.
    auth_with_bearer = _Request(
        "/api/auth/login",
        method="POST",
        host="10.0.0.8",
        headers={"authorization": f"Bearer {token_b}"},
    )
    first_auth = asyncio.run(limiter.check(auth_with_bearer))
    assert first_auth is not None and first_auth.allowed and first_auth.limit == 1
    assert not asyncio.run(limiter.check(auth_with_bearer)).allowed
    # Auth and What-If routes use their dedicated scopes/budgets.
    auth_request = _Request("/api/auth/login", method="POST")
    assert asyncio.run(limiter.check(auth_request)).limit == 1
    assert not asyncio.run(limiter.check(auth_request)).allowed
    whatif = _Request("/api/customers/C1/score/what-if", method="POST")
    decision = asyncio.run(limiter.check(whatif))
    assert decision is not None and decision.scope == "whatif" and decision.limit == 5

    for path in ("/api/health", "/api/ready", "/metrics", "/api/docs", "/"):
        assert asyncio.run(limiter.check(_Request(path))) is None
    assert asyncio.run(limiter.check(_Request("/api/customers", method="OPTIONS"))) is None

    disabled = RateLimiter(make_rate_limit_settings(rate_limit_enabled=False))
    assert asyncio.run(disabled.check(request)) is None


def test_rate_limiter_local_fallback_is_strictly_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import src.api.rate_limit as rate_limit_module

    monkeypatch.setattr(rate_limit_module, "_MAX_LOCAL_KEYS", 3)
    limiter = RateLimiter(make_rate_limit_settings(), clock=lambda: 125.0)
    for index in range(10):
        asyncio.run(
            limiter.check(
                _Request("/api/customers", host=f"10.0.0.{index}")
            )
        )
    assert len(limiter._local_counts) <= 3


def test_rate_limiter_prefers_redis_and_falls_back_locally() -> None:
    async def scenario() -> RateLimiter:
        class Redis:
            def __init__(self) -> None:
                self.keys: list[str] = []
                self.fail = False

            async def increment_window(self, key: str, window_seconds: int) -> tuple[int, int]:
                self.keys.append(key)
                if self.fail:
                    raise RuntimeError("redis unavailable")
                return 3, 17

        redis = Redis()
        limiter = RateLimiter(make_rate_limit_settings(), clock=lambda: 1000.0)
        decision = await limiter.check(_Request("/api/customers"), redis)
        assert decision is not None
        assert decision.backend == "redis"
        assert not decision.allowed
        assert decision.retry_after_seconds == 17
        assert redis.keys[-1].startswith("rate_limit:default:16:")

        redis.fail = True
        fallback = await limiter.check(_Request("/api/customers"), redis)
        assert fallback is not None
        assert fallback.backend == "local"
        assert fallback.allowed
        return limiter

    asyncio.run(scenario())


def test_redis_increment_window_uses_atomic_script_and_clamps_window() -> None:
    calls: list[tuple[Any, ...]] = []

    class Core:
        async def eval(self, *args: Any) -> list[int]:
            calls.append(args)
            return [4, 9]

    client = object.__new__(RedisClient)
    client._client = Core()
    count, ttl = asyncio.run(client.increment_window("rate_limit:k", 0))
    assert (count, ttl) == (4, 9)
    script, numkeys, key, window = calls[0]
    assert "INCR" in script and "EXPIRE" in script and "TTL" in script
    assert (numkeys, key, window) == (1, "rate_limit:k", 1)


def test_auth_honors_configured_algorithm_and_rs256_key_validation() -> None:
    cryptography = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    serialization = pytest.importorskip("cryptography.hazmat.primitives.serialization")
    key = cryptography.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("utf-8")
    public_pem = key.public_key().public_bytes(
        serialization.Encoding.PEM,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("utf-8")

    rs256 = Settings(
        _env_file=None, jwt_secret=private_pem, jwt_algorithm="RS256"
    )
    token = create_access_token("user-1", "a@b.test", "ANALYST", settings=rs256)
    assert jwt.get_unverified_header(token)["alg"] == "RS256"
    claims = decode_token(token, settings=rs256, expected_type="access")
    assert claims["sub"] == "user-1" and claims["role"] == "ANALYST"

    other_key = cryptography.generate_private_key(public_exponent=65537, key_size=2048)
    other_pem = other_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("utf-8")
    wrong = Settings(_env_file=None, jwt_secret=other_pem, jwt_algorithm="RS256")
    with pytest.raises(Unauthorized):
        decode_token(token, settings=wrong)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, jwt_secret=public_pem, jwt_algorithm="RS256")
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            jwt_secret="not-a-private-key-but-long-enough",
            jwt_algorithm="RS256",
        )
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            jwt_secret="-----BEGIN PRIVATE KEY-----\nnot-base64\n-----END PRIVATE KEY-----",
            jwt_algorithm="RS256",
        )

    hs512 = Settings(
        _env_file=None,
        jwt_secret="hs512-secret-value-long-enough",
        jwt_algorithm="HS512",
    )
    hs_token = create_access_token("user-2", "c@d.test", "ADMIN", settings=hs512)
    assert jwt.get_unverified_header(hs_token)["alg"] == "HS512"
    assert decode_token(hs_token, settings=hs512)["sub"] == "user-2"
    hs256 = Settings(
        _env_file=None,
        jwt_secret="hs512-secret-value-long-enough",
        jwt_algorithm="HS256",
    )
    with pytest.raises(Unauthorized):
        decode_token(hs_token, settings=hs256)


def test_verify_password_supports_direct_bcrypt() -> None:
    bcrypt = pytest.importorskip("bcrypt")
    hashed = bcrypt.hashpw(b"correct horse", bcrypt.gensalt()).decode("utf-8")
    assert verify_password("correct horse", hashed) is True
    assert verify_password("wrong", hashed) is False


def test_canonical_password_module_and_auth_reexports() -> None:
    from src.api import auth as auth_module
    from src.core import passwords

    hashed = passwords.hash_password("correct horse battery staple")
    assert hashed.startswith("pbkdf2_sha256$260000$")
    assert passwords.verify_password("correct horse battery staple", hashed) is True
    assert passwords.verify_password("wrong", hashed) is False
    assert passwords.verify_password("", hashed) is False
    assert passwords.verify_password("password", None) is False
    assert passwords.verify_password("password", "malformed") is False
    assert auth_module.hash_password is passwords.hash_password
    assert auth_module.verify_password is passwords.verify_password


def test_password_and_file_reads_offload_blocking_io(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    import src.api.events as api_events
    import src.api.replay as replay_module
    import src.storage.postgres.repos.users as users_repo
    from src.api.replay import ReplayController
    from src.api.routes import dashboard as dashboard_routes

    main_thread = threading.get_ident()
    hash_threads: list[int] = []
    verify_threads: list[int] = []
    report_threads: list[int] = []
    replay_threads: list[int] = []

    class _Result:
        def __init__(self, row: dict[str, Any]) -> None:
            self._row = row

        def mappings(self) -> Any:
            return SimpleNamespace(
                one=lambda: self._row,
                first=lambda: self._row,
                all=lambda: [self._row],
            )

    class _Session:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = list(rows)

        async def execute(self, *_args: Any, **_kwargs: Any) -> _Result:
            return _Result(self._rows.pop(0))

        async def commit(self) -> None:
            return None

    user_row = {
        "id": "user-1",
        "email": "a@b.test",
        "password_hash": "stored-hash",
        "is_active": True,
        "role": "ANALYST",
        "full_name": None,
    }
    monkeypatch.setattr(
        users_repo,
        "hash_password",
        lambda password: (hash_threads.append(threading.get_ident()), f"hash:{password}")[1],
    )
    monkeypatch.setattr(
        users_repo,
        "verify_password",
        lambda password, stored: (
            verify_threads.append(threading.get_ident()),
            password == "pw" and stored == "stored-hash",
        )[1],
    )

    async def rbac_scenario() -> None:
        created = await users_repo.create_user(
            _Session([{**user_row, "password_hash": "hash:pw"}]),
            "a@b.test",
            "pw",
            "ANALYST",
        )
        assert created["password_hash"] == "hash:pw"
        authenticated = await users_repo.authenticate(
            _Session([user_row]), "a@b.test", "pw"
        )
        assert authenticated is not None and authenticated["id"] == "user-1"
        updated = await users_repo.update_user(
            _Session([{**user_row, "full_name": "New Name"}]),
            "user-1",
            {"full_name": "New Name", "password": "newpw"},
        )
        assert updated["full_name"] == "New Name"

    asyncio.run(rbac_scenario())
    assert len(hash_threads) == 2 and all(t != main_thread for t in hash_threads)
    assert verify_threads and verify_threads[0] != main_thread

    def fake_report(path: Any) -> dict[str, Any]:
        report_threads.append(threading.get_ident())
        return {"ok": True, "path": str(path)}

    monkeypatch.setattr(dashboard_routes, "_load_model_report", fake_report)
    settings = Settings(_env_file=None, ews_report_path=str(tmp_path / "metrics.json"))
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(settings=settings))
    )
    report = asyncio.run(
        dashboard_routes.model_report(request, principal=SimpleNamespace(role="ANALYST"))
    )
    assert report["ok"] is True
    assert report_threads and report_threads[0] != main_thread

    controller = ReplayController(settings=Settings(_env_file=None))

    def fake_load_rows(path: Any, *, limit: int, wanted: set[str]) -> list[tuple[str, dict[str, Any]]]:
        replay_threads.append(threading.get_ident())
        assert limit == 1
        return [("C1", {"customer_id": "C1"})]

    monkeypatch.setattr(controller, "_load_rows", fake_load_rows)
    monkeypatch.setattr(
        replay_module,
        "telemetry_event",
        lambda record, *, correlation_id: SimpleNamespace(
            record=record,
            correlation_id=correlation_id,
            event_type="telemetry",
        ),
    )
    published: list[tuple[str, str | None]] = []

    async def fake_publish(producer: Any, topic: str, event: Any, *, key=None, headers=None) -> bool:
        published.append((topic, key))
        return True

    monkeypatch.setattr(api_events, "publish_json", fake_publish)
    asyncio.run(
        controller._csv_replay(object(), rate=1000.0, limit=1, customer_ids=None)
    )
    assert replay_threads and replay_threads[0] != main_thread
    assert published == [(replay_module.TOPIC_TELEMETRY_RAW, "C1")]


def test_sse_publish_dedupes_local_echo_and_emits_preformatted_frames() -> None:
    async def scenario() -> None:
        started = asyncio.Event()
        inbound: asyncio.Queue = asyncio.Queue()
        published: list[str] = []

        class PubSub:
            async def listen(self):
                while True:
                    yield await inbound.get()

        class Subscription:
            async def __aenter__(self):
                started.set()
                return PubSub()

            async def __aexit__(self, *_exc):
                return False

        class Redis:
            def subscribe(self, _channel: str) -> Subscription:
                return Subscription()

            async def publish(self, _channel: str, payload: str) -> int:
                published.append(payload)
                # Simulate this subscriber receiving its own Redis echo.
                await inbound.put({"type": "message", "data": payload})
                return 1

        hub = SSEHub(redis_client=Redis(), heartbeat_seconds=0.5)
        first = hub.register()
        second = hub.register()
        assert await hub.start() is True
        await asyncio.wait_for(started.wait(), timeout=1)

        assert await hub.publish({"type": "risk_scored", "customer_id": "C-1"}) is True
        await asyncio.sleep(0.05)
        assert first.queue.qsize() == 1
        assert second.queue.qsize() == 1
        frame_a = await first.queue.get()
        frame_b = await second.queue.get()
        assert frame_a == frame_b
        assert frame_a.startswith("data:")
        assert json.loads(frame_a.removeprefix("data:").strip()) == {
            "type": "risk_scored",
            "customer_id": "C-1",
        }
        assert json.loads(published[0]) == {
            "type": "risk_scored",
            "customer_id": "C-1",
        }

        # A message from another publisher is delivered exactly once.
        await inbound.put(
            {
                "type": "message",
                "data": json.dumps({"type": "agent_update", "case_id": "case-3"}),
            }
        )
        for _ in range(100):
            if first.queue.qsize() == 1:
                break
            await asyncio.sleep(0.005)
        foreign = await asyncio.wait_for(first.queue.get(), timeout=1)
        assert json.loads(foreign.removeprefix("data:").strip()) == {
            "type": "agent_update",
            "case_id": "case-3",
        }
        await hub.stop()

    asyncio.run(scenario())


def test_kafka_settings_tune_producer_compression_and_consumer_fetching(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    defaults = Settings(_env_file=None)
    assert defaults.kafka_producer_compression == "gzip"
    assert defaults.kafka_producer_compression_type == "gzip"
    assert defaults.kafka_fetch_max_bytes == 52_428_800
    assert defaults.kafka_max_partition_fetch_bytes == 1_048_576
    assert defaults.kafka_fetch_max_wait_ms == 500
    assert defaults.kafka_max_poll_interval_ms == 300_000
    assert (
        Settings(_env_file=None, kafka_producer_compression="none").kafka_producer_compression_type
        is None
    )
    with pytest.raises(ValidationError):
        Settings(_env_file=None, kafka_producer_compression="brotli")

    producer_jobs: list[Any] = []

    class FakeProducer:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.started = False
            producer_jobs.append(self)

        async def start(self) -> None:
            self.started = True

        async def stop(self) -> None:
            self.started = False

        async def flush(self) -> None:
            return None

    consumer_jobs: list[Any] = []

    class FakeConsumer:
        def __init__(self, *topics: str, **kwargs: Any) -> None:
            self.topics = topics
            self.kwargs = kwargs
            consumer_jobs.append(self)

    monkeypatch.setattr(kafka_base, "AIOKAFKA_AVAILABLE", True)
    monkeypatch.setattr(kafka_base, "AIOKafkaProducer", FakeProducer)
    monkeypatch.setattr(kafka_base, "AIOKafkaConsumer", FakeConsumer)

    settings = Settings(
        _env_file=None,
        kafka_producer_compression="zstd",
        kafka_session_timeout_ms=12_345,
        kafka_max_poll_interval_ms=123_456,
        kafka_fetch_max_bytes=2_000_000,
        kafka_max_partition_fetch_bytes=500_000,
        kafka_fetch_max_wait_ms=250,
    )

    async def scenario() -> None:
        producer = kafka_base.IdempotentProducer(settings=settings)
        await producer.start()
        assert producer_jobs[0].kwargs["compression_type"] == "zstd"
        await producer.stop()

        class ProbeWorker(kafka_base.KafkaWorker):
            name = "probe-worker"
            topics = ("telemetry.weekly.raw",)
            group_id = "probe-group"

            async def handle(self, ctx: Any, value: Any) -> None:
                return None

        worker = ProbeWorker(settings=settings)
        worker._build_consumer()

    asyncio.run(scenario())
    consumer = consumer_jobs[0]
    assert consumer.topics == ("telemetry.weekly.raw",)
    assert consumer.kwargs["session_timeout_ms"] == 12_345
    assert consumer.kwargs["max_poll_interval_ms"] == 123_456
    assert consumer.kwargs["fetch_max_bytes"] == 2_000_000
    assert consumer.kwargs["max_partition_fetch_bytes"] == 500_000
    assert consumer.kwargs["fetch_max_wait_ms"] == 250

    # Disabling compression omits the aiokafka kwarg entirely.
    async def no_compression() -> None:
        producer = kafka_base.IdempotentProducer(
            settings=Settings(_env_file=None, kafka_producer_compression="none")
        )
        await producer.start()
        await producer.stop()

    asyncio.run(no_compression())
    assert "compression_type" not in producer_jobs[-1].kwargs


def test_ews_warmup_uses_synthetic_batches_not_training_panel() -> None:
    seq_calls: list[tuple[tuple[int, ...], tuple[int, ...]]] = []
    booster_calls: list[tuple[tuple[int, ...], dict[str, Any]]] = []

    class Seq:
        def __call__(self, x: Any, mask: Any) -> None:
            seq_calls.append((tuple(x.shape), tuple(mask.shape)))

    class Booster:
        def predict(self, x: Any, **kwargs: Any) -> None:
            booster_calls.append((tuple(x.shape), kwargs))

    service = object.__new__(ScorerService)
    service.bundle = {"seq_len": 12, "seq_cols": ["a", "b", "c"]}
    service.seq = Seq()
    service.booster = Booster()
    service._booster_cols = ["f1", "f2"]

    service._warm_up()
    assert seq_calls == [((1, 12, 3), (1, 12))]
    assert booster_calls == [((1, 2), {"pred_contrib": True, "num_threads": 1})]


def test_txn_intelligence_offloads_synchronous_pipeline(monkeypatch: pytest.MonkeyPatch) -> None:
    worker_threads: list[int] = []

    def fake_analyze(transactions: list[dict[str, Any]]) -> dict[str, Any]:
        worker_threads.append(threading.get_ident())
        return {"count": len(transactions)}

    monkeypatch.setattr(txn_intelligence, "analyze_transactions", fake_analyze)
    result = asyncio.run(
        TxnIntelligenceAdapter().analyze_transactions([{"amount": 10}, {"amount": 20}])
    )
    assert result == {"count": 2}
    assert worker_threads and worker_threads[0] != threading.get_ident()


def test_kafka_producer_start_failure_is_atomic_and_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    instances: list[Any] = []

    class FlakyProducer:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.start_calls = 0
            self.stop_calls = 0
            self.fail_start = not instances
            instances.append(self)

        async def start(self) -> "FlakyProducer":
            self.start_calls += 1
            if self.fail_start:
                raise ConnectionError("broker unavailable")
            return self

        async def stop(self) -> None:
            self.stop_calls += 1

        async def flush(self) -> None:
            return None

    monkeypatch.setattr(kafka_base, "AIOKAFKA_AVAILABLE", True)
    monkeypatch.setattr(kafka_base, "AIOKafkaProducer", FlakyProducer)

    async def scenario() -> kafka_base.IdempotentProducer:
        producer = kafka_base.IdempotentProducer(
            settings=Settings(_env_file=None)
        )
        with pytest.raises(ConnectionError):
            await producer.start()
        assert producer.started is False
        assert producer.raw is None
        assert instances[0].stop_calls == 1

        await producer.start()
        assert producer.started is True
        assert producer.raw is instances[1]
        assert instances[0].start_calls == 1
        assert instances[1].start_calls == 1
        await producer.stop()
        assert instances[1].stop_calls == 1
        return producer

    asyncio.run(scenario())


def test_cassandra_connect_and_prepare_failures_do_not_leak_clusters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    import types

    from src.storage.cassandra.store import CassandraStore

    state = {"mode": "connect", "clusters": []}

    class FakeSession:
        def __init__(self, fail_prepare: bool = False) -> None:
            self.fail_prepare = fail_prepare
            self.default_timeout = None
            self.prepared: list[str] = []

        def prepare(self, statement: str) -> Any:
            if self.fail_prepare:
                raise RuntimeError("prepare failed")
            self.prepared.append(statement)
            return object()

    class FakeCluster:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.shutdown_called = False
            state["clusters"].append(self)

        def connect(self, keyspace: str) -> FakeSession:
            if state["mode"] == "connect":
                raise ConnectionError("cassandra unreachable")
            return FakeSession(fail_prepare=state["mode"] == "prepare")

        def shutdown(self) -> None:
            self.shutdown_called = True

    auth = types.ModuleType("cassandra.auth")
    auth.PlainTextAuthProvider = lambda **kwargs: object()
    cluster_module = types.ModuleType("cassandra.cluster")
    cluster_module.Cluster = FakeCluster
    policies = types.ModuleType("cassandra.policies")
    policies.DCAwareRoundRobinPolicy = lambda **kwargs: object()
    policies.TokenAwarePolicy = lambda policy: policy
    package = types.ModuleType("cassandra")
    package.__path__ = []
    monkeypatch.setitem(sys.modules, "cassandra", package)
    monkeypatch.setitem(sys.modules, "cassandra.auth", auth)
    monkeypatch.setitem(sys.modules, "cassandra.cluster", cluster_module)
    monkeypatch.setitem(sys.modules, "cassandra.policies", policies)

    store = object.__new__(CassandraStore)
    store.contact_points = ["c1"]
    store.port = 9042
    store.keyspace = "ks"
    store._username = None
    store._password = None
    store._connect_timeout = 1
    store._request_timeout = 2
    store._cluster = None
    store._session = None
    store._prepared = {}
    store._connect_lock = threading.Lock()

    with pytest.raises(ConnectionError):
        store._ensure_session()
    assert store._cluster is None and store._session is None
    assert state["clusters"][0].shutdown_called is True

    state["mode"] = "prepare"
    with pytest.raises(RuntimeError):
        store._ensure_session()
    assert store._cluster is None and store._session is None
    assert state["clusters"][1].shutdown_called is True

    state["mode"] = "ok"
    session = store._ensure_session()
    assert store._session is session
    assert store._cluster is state["clusters"][2]
    assert len(store._prepared) == 6
    assert store._ensure_session() is session
    assert len(state["clusters"]) == 3
