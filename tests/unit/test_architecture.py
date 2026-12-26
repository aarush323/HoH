"""AST architecture guardrails for the Early Signal source tree."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from src.core.config import Settings

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"


def _canonical_env_names() -> set[str]:
    names: set[str] = set()
    for field_name, field in Settings.model_fields.items():
        alias = field.validation_alias
        if alias is None:
            names.add(field_name.upper())
        elif hasattr(alias, "choices"):
            names.add(str(next(iter(alias.choices))))
        else:
            names.add(str(alias))
    return names


def _configured_env_keys(path: Path) -> list[str]:
    keys: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        assert "=" in stripped, f"malformed env line: {line!r}"
        keys.append(stripped.split("=", 1)[0].strip())
    return keys

FRAMEWORK_ROOTS = {
    "fastapi",
    "starlette",
    "sqlalchemy",
    "asyncpg",
    "psycopg",
    "psycopg2",
    "redis",
    "aiokafka",
    "cassandra",
    "langgraph",
    "httpx",
    "prometheus_client",
    "structlog",
}


def _module_name(path: Path) -> str:
    rel = path.relative_to(SRC).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts.pop()
    return "src." + ".".join(parts)


def _resolve_relative(path: Path, module: str, node: ast.ImportFrom) -> set[str]:
    anchor = module if path.name == "__init__.py" else module.rsplit(".", 1)[0]
    parts = anchor.split(".")
    base = parts[: len(parts) - (node.level - 1)]
    prefix = ".".join(base)
    if node.module:
        return {f"{prefix}.{node.module}"}
    return {f"{prefix}.{name.name}" for name in node.names}


def _scan() -> dict[str, dict[str, set[str]]]:
    modules: dict[str, dict[str, set[str]]] = {}
    for path in sorted(SRC.rglob("*.py")):
        module = _module_name(path)
        tree = ast.parse(path.read_text(encoding="utf-8"))
        src_deps: set[str] = set()
        top_level: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top_level.add(alias.name.split(".")[0])
                    if alias.name.startswith("src."):
                        src_deps.add(alias.name)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    src_deps.update(_resolve_relative(path, module, node))
                elif node.module:
                    top_level.add(node.module.split(".")[0])
                    if node.module.startswith("src."):
                        src_deps.add(node.module)
        modules[module] = {
            "src_deps": src_deps,
            "top_level": top_level,
            "path": {str(path)},
        }
    return modules


def _internal_graph(modules: dict[str, dict[str, set[str]]]) -> dict[str, set[str]]:
    known = set(modules)
    graph: dict[str, set[str]] = {}
    for module, info in modules.items():
        edges = set()
        for dep in info["src_deps"]:
            if dep == module:
                continue
            if dep in known:
                edges.add(dep)
            else:
                # Importing a symbol from a package resolves to the package too.
                parent = dep.rsplit(".", 1)[0]
                if parent in known:
                    edges.add(parent)
        graph[module] = edges
    return graph


def test_source_modules_have_no_circular_imports() -> None:
    graph = _internal_graph(_scan())
    cycles: list[list[str]] = []
    visited: set[str] = set()
    stack: list[str] = []
    on_stack: set[str] = set()

    def visit(node: str) -> None:
        visited.add(node)
        stack.append(node)
        on_stack.add(node)
        for dep in sorted(graph.get(node, ())):
            if dep in on_stack:
                cycles.append(stack[stack.index(dep) :] + [dep])
            elif dep not in visited:
                visit(dep)
        stack.pop()
        on_stack.remove(node)

    for module in sorted(graph):
        if module not in visited:
            visit(module)

    assert not cycles, "circular imports: " + "; ".join(" -> ".join(c) for c in cycles)


def test_domain_is_pure_and_framework_free() -> None:
    modules = _scan()
    violations: list[str] = []
    for module, info in modules.items():
        if not module.startswith("src.domain"):
            continue
        for dep in info["src_deps"]:
            if dep != module and not dep.startswith("src.domain"):
                violations.append(f"{module} -> {dep}")
        for root in sorted(info["top_level"] & FRAMEWORK_ROOTS):
            violations.append(f"{module} imports framework {root}")
    assert not violations, "\n".join(sorted(violations))


def test_core_depends_only_on_domain_and_itself() -> None:
    violations = []
    for module, info in _scan().items():
        if not module.startswith("src.core"):
            continue
        for dep in info["src_deps"]:
            if dep == module:
                continue
            if not (dep.startswith("src.core") or dep.startswith("src.domain")):
                violations.append(f"{module} -> {dep}")
    assert not violations, "\n".join(sorted(violations))


def test_non_api_packages_do_not_depend_on_api() -> None:
    violations = []
    for module, info in _scan().items():
        if module.startswith("src.api"):
            continue
        for dep in info["src_deps"]:
            if dep.startswith("src.api"):
                violations.append(f"{module} -> {dep}")
    assert not violations, "\n".join(sorted(violations))


def test_streaming_wiring_does_not_import_worker_modules() -> None:
    modules = _scan()
    wiring = modules["src.streaming.wiring"]["src_deps"]
    forbidden = {
        "src.streaming.scoring_worker",
        "src.streaming.agent_worker",
        "src.streaming.dispatch_worker",
    }
    assert not (wiring & forbidden), sorted(wiring & forbidden)


def test_legacy_parallel_trees_do_not_exist() -> None:
    legacy = [
        "app",
        "db",
        "graph",
        "api_gateway",
        "voice_agent",
        "ml_engine",
        "txn_intelligence",
        "temp_user_audio.wav",
        "pipeline/postgre_schema.sql",
        "pipeline/cassandra_schema.cql",
        "pipeline/consumer.py",
        "pipeline/producer.py",
        "frontend/src/components/PipelineBox.tsx",
        *(f"frontend/src/pages/{name}.tsx" for name in (
            "Landing", "Dashboard", "LiveFeed", "PortfolioInsights",
            "CustomerDetailDashboard", "Journey", "BehaviouralFeatures",
            "ShockEvents", "Outreach", "IngestionStream", "ApprovalQueue",
            "VoiceCall",
        )),
    ]
    assert not [name for name in legacy if (ROOT / name).exists()]


def test_legacy_streaming_dependency_shim_does_not_exist() -> None:
    assert not (SRC / "streaming" / "_deps.py").exists()


def test_api_compat_shim_and_legacy_symbols_do_not_exist() -> None:
    assert not (SRC / "api" / "_compat.py").exists()
    forbidden = (
        "src.api._compat",
        "ApiSettings",
        "jsonify",
        "first_attr",
        "import_optional",
        "is_awaitable",
        "maybe_await",
        "TELEMETRY_TOPIC",
        "INTERVENTIONS_TOPIC",
        "build_headers",
        "reports_dir",
        "sse_heartbeat_seconds",
        "ws_token_ttl_seconds",
        "api_version",
    )
    violations: list[str] = []
    for path in sorted((SRC / "api").rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


def test_runtime_code_has_no_duplicate_event_or_metric_shims() -> None:
    forbidden = (
        "StreamingSettings",
        "get_events_module",
        "validate_event",
        "build_event",
        "_CoreMetricsAdapter",
        "hoh_dispatch_total",
    )
    violations: list[str] = []
    for path in sorted(SRC.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


def test_runtime_code_does_not_read_environment_directly() -> None:
    allowed_files = {Path("src/core/config.py")}
    allowed_setdefault_keys = {"OMP_NUM_THREADS", "KMP_DUPLICATE_LIB_OK"}
    paths = sorted(list(SRC.rglob("*.py")) + list((ROOT / "scripts").glob("*.py")))
    violations: list[str] = []

    for path in paths:
        rel = path.relative_to(ROOT)
        if rel in allowed_files:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        os_aliases: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "os":
                        os_aliases.add(alias.asname or "os")
            elif isinstance(node, ast.ImportFrom) and node.module == "os":
                for alias in node.names:
                    if alias.name in {"getenv", "environ"}:
                        violations.append(f"{rel}:{node.lineno} imports os.{alias.name}")

        parents = {
            child: parent
            for parent in ast.walk(tree)
            for child in ast.iter_child_nodes(parent)
        }

        def is_os_attribute(node: ast.AST, attr: str) -> bool:
            return (
                isinstance(node, ast.Attribute)
                and node.attr == attr
                and isinstance(node.value, ast.Name)
                and node.value.id in os_aliases
            )

        def allowed_setdefault(node: ast.Attribute) -> bool:
            parent = parents.get(node)
            if not (isinstance(parent, ast.Attribute) and parent.attr == "setdefault"):
                return False
            call = parents.get(parent)
            if not (isinstance(call, ast.Call) and call.func is parent and call.args):
                return False
            key = call.args[0]
            return isinstance(key, ast.Constant) and key.value in allowed_setdefault_keys

        for node in ast.walk(tree):
            if is_os_attribute(node, "getenv"):
                violations.append(f"{rel}:{node.lineno} accesses os.getenv")
            elif is_os_attribute(node, "environ") and not allowed_setdefault(node):
                violations.append(f"{rel}:{node.lineno} accesses os.environ")

    assert not violations, "direct environment access outside Settings:\n" + "\n".join(
        sorted(set(violations))
    )

def test_env_template_covers_every_settings_field_exactly_once() -> None:
    keys = _configured_env_keys(ROOT / ".env.example")
    duplicates = sorted({key for key in keys if keys.count(key) > 1})
    assert not duplicates, f"duplicate keys in .env.example: {duplicates}"
    expected = _canonical_env_names()
    assert set(keys) == expected, (
        f"missing={sorted(expected - set(keys))} extra={sorted(set(keys) - expected)}"
    )


def test_compose_backend_env_uses_only_canonical_settings_keys() -> None:
    lines = (ROOT / "docker-compose.yml").read_text(encoding="utf-8").splitlines()
    start = lines.index("x-backend-env: &backend-env") + 1
    keys: list[str] = []
    for line in lines[start:]:
        if line and not line.startswith(" "):
            break
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, sep, _value = stripped.partition(":")
        assert sep, f"malformed compose env line: {line!r}"
        keys.append(key.strip())
    duplicates = sorted({key for key in keys if keys.count(key) > 1})
    assert not duplicates, f"duplicate compose env keys: {duplicates}"
    unexpected = sorted(set(keys) - _canonical_env_names())
    assert not unexpected, f"non-canonical compose env keys: {unexpected}"

def test_api_data_access_has_no_sync_detection_or_route_alias_dispatch() -> None:
    adapter_text = (SRC / "api" / "adapters.py").read_text(encoding="utf-8")
    forbidden_adapter = (
        "_NeedsAsyncSession",
        "_ASYNC_HINTS",
        "_is_async_mismatch",
        "_sync_factory",
        "_run_async",
        "_run_sync",
        "get_sync_session_factory",
        "asyncio.to_thread",
        "def get_customer",
        "def list_by_customer",
        "def get_session",
        "def outcomes",
    )
    violations = [
        f"src/api/adapters.py contains {token}"
        for token in forbidden_adapter
        if token in adapter_text
    ]
    forbidden_route = (
        "call_method",
        "expected_one_of",
        "_CUSTOMER_GET_METHODS",
        "_WATCHLIST_METHODS",
        "_PREDICTION_METHODS",
        "_INTERVENTION_GET",
        "_INTERVENTION_LIST",
        "_COUNT_METHODS",
        "_TRANSITION_METHODS",
        "_AUDIT_LIST",
        "_AUDIT_OUTCOMES",
        "_lookup_user",
    )
    for path in sorted((SRC / "api" / "routes").glob("*.py")):
        route_text = path.read_text(encoding="utf-8")
        for token in forbidden_route:
            if token in route_text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


def test_api_collaborators_use_canonical_contracts_without_runtime_probing() -> None:
    forbidden_by_file = {
        "src/api/scoring.py": (
            "call_supported",
            "call_method",
            "_HISTORY_METHODS",
            "_TRACE_METHODS",
            "_SCORE_METHODS",
            "_TXN_METHODS",
            "inspect",
            "await_maybe",
            "pick",
        ),
        "src/api/deps.py": (
            "MODULE_PROVIDERS",
            "_FACTORY_ATTRS",
            "_build_from_module",
            "importlib",
        ),
        "src/api/adapters.py": (
            "importlib",
            "def _import(",
            "module_path",
            "graph_has_no_invoke",
            "ainvoke",
            "call_supported",
            "await_maybe",
        ),
        "src/api/events.py": ("send_and_wait", "await_maybe"),
        "src/api/replay.py": ("run_replay", "importlib", "await_maybe"),
        "src/api/sse.py": ("get_message", "await_maybe"),
        "src/api/main.py": ("_postgres_engine", "await_maybe", "importlib", "inspect"),
        "src/api/routes/approvals.py": (
            "expected_one_of",
            "ainvoke",
            "aresume",
            "Graph has no",
            "from langgraph.types import Command",
            "await_maybe",
        ),
        "src/api/routes/voice.py": (
            "_TEXT_HANDLERS",
            "_AUDIO_HANDLERS",
            "_BARGE_HANDLERS",
            "_HANGUP_HANDLERS",
            "importlib",
            "call_supported",
            "await_maybe",
        ),
        "src/api/routes/customers.py": ('"log_odds"', "shap_value", "pick(", "await_maybe"),
        "src/api/routes/dashboard.py": ("getattr(repo", "await_maybe"),
    }
    violations: list[str] = []
    for relative, tokens in forbidden_by_file.items():
        text = (ROOT / relative).read_text(encoding="utf-8")
        for token in tokens:
            if token in text:
                violations.append(f"{relative} contains {token}")
    assert not violations, "\n".join(violations)


def test_runtime_uses_canonical_awaitability_and_import_mechanisms() -> None:
    forbidden = ("__await__", "__import__", "dir(module)")
    violations: list[str] = []
    for path in sorted(SRC.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


def test_health_route_reuses_core_metrics_exposition() -> None:
    text = (SRC / "api" / "routes" / "health.py").read_text(encoding="utf-8")
    assert "prometheus_client" not in text
    assert "metrics_payload()" in text
    assert "metrics_content_type()" in text


def test_streaming_wiring_uses_canonical_contracts_without_runtime_probing() -> None:
    forbidden = (
        "importlib",
        "inspect",
        "_import_optional",
        "def _import(",
        "_first_attr",
        "_find_callable",
        "_signature",
        "_accepts_var_kwargs",
        "_adapted_kwargs",
        "def _invoke(",
        "def _method(",
        "await_maybe",
        "call_with_supported_kwargs",
        "_EXECUTOR_CANDIDATES",
        "_CUSTOMER_MODULE",
        "_INTERVENTION_MODULE",
        "_PREDICTION_MODULE",
        "ScorerAdapter",
        "RedisEventPublisher",
    )
    paths = [
        SRC / "streaming" / "wiring.py",
        SRC / "streaming" / "scoring_worker.py",
        SRC / "streaming" / "agent_worker.py",
        SRC / "streaming" / "dispatch_worker.py",
    ]
    violations = []
    for path in paths:
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


def _function_args(path: Path) -> dict[str, set[str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    result: dict[str, set[str]] = {}
    for node in tree.body:
        if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
            args = {
                arg.arg
                for arg in (*node.args.args, *node.args.kwonlyargs)
            }
            result[node.name] = args
    return result


def test_repository_reads_have_no_dead_commit_parameters() -> None:
    expectations = {
        SRC / "storage" / "postgres" / "repos" / "interventions.py": {
            "get_by_id",
            "get_by_customer_week",
            "get_by_graph_thread_id",
            "get_by_idempotency_key",
            "list_interventions",
            "status_counts",
            "audit_list",
            "audit_count",
        },
        SRC / "storage" / "postgres" / "repos" / "voice.py": {
            "get",
            "get_active_by_intervention",
        },
    }
    violations: list[str] = []
    for path, names in expectations.items():
        args_by_function = _function_args(path)
        for name in names:
            assert name in args_by_function, f"{path} missing {name}"
            if "commit" in args_by_function[name]:
                violations.append(f"{path.relative_to(ROOT)}:{name} has dead commit arg")
    assert not violations, "\n".join(violations)


def test_postgres_adapters_use_one_canonical_async_session_scope() -> None:
    adapters = (SRC / "api" / "adapters.py").read_text(encoding="utf-8")
    assert "async_session_scope" in adapters
    assert "get_session" not in adapters
    assert "get_sync_session_factory" not in adapters
    wiring = (SRC / "streaming" / "wiring.py").read_text(encoding="utf-8")
    assert "async_session_scope" in wiring
    assert "suppress" not in wiring
    assert "get_session" not in wiring


def test_voice_lifecycle_is_single_transaction_without_compensation() -> None:
    route = (SRC / "api" / "routes" / "voice.py").read_text(encoding="utf-8")
    for token in ("_transition", "_release_claim", "get_interventions_repo"):
        assert token not in route
    adapter = (SRC / "api" / "adapters.py").read_text(encoding="utf-8")
    assert "def start_session(" in adapter
    assert "def finish_session(" in adapter


def test_one_canonical_streaming_intervention_writer() -> None:
    wiring_path = SRC / "streaming" / "wiring.py"
    tree = ast.parse(wiring_path.read_text(encoding="utf-8"))
    classes = [node for node in tree.body if isinstance(node, ast.ClassDef)]
    writers = []
    for cls in classes:
        methods = {
            node.name
            for node in cls.body
            if isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef))
        }
        if {"record_hard_stop", "record_pending", "begin_dispatch"} & methods:
            writers.append(cls.name)
    assert writers == ["PostgresInterventionWriter"]
    assert "_AgenticInterventionsRepo" not in wiring_path.read_text(encoding="utf-8")
    workflow = (SRC / "agentic" / "graph.py").read_text(encoding="utf-8")
    assert "correlation_id" in workflow


# ---------------------------------------------------------------------------
# Batch 012 / OBS-001: one observability source, opaque correlation tokens
# ---------------------------------------------------------------------------
def _runtime_paths() -> list[Path]:
    return sorted(list(SRC.rglob("*.py")) + list((ROOT / "scripts").glob("*.py")))


def test_observability_has_single_metrics_and_logging_sources() -> None:
    assert not (SRC / "api" / "metrics.py").exists()

    prometheus_importers: set[Path] = set()
    stdlib_logging_importers: set[Path] = set()
    print_calls: list[str] = []
    core_logging = SRC / "core" / "logging.py"
    migrations = SRC / "storage" / "postgres" / "migrations"

    for path in _runtime_paths():
        rel = path.relative_to(ROOT)
        tree = ast.parse(path.read_text(encoding="utf-8"))
        is_migration = migrations in path.parents
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    if root == "prometheus_client":
                        prometheus_importers.add(path)
                    if root == "logging" and path != core_logging and not is_migration:
                        stdlib_logging_importers.add(path)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                root = module.split(".")[0]
                if root == "prometheus_client":
                    prometheus_importers.add(path)
                if root == "logging" and path != core_logging and not is_migration:
                    stdlib_logging_importers.add(path)
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "print"
            ):
                print_calls.append(f"{rel}:{node.lineno}")

    assert prometheus_importers == {SRC / "core" / "metrics.py"}
    assert not stdlib_logging_importers, "\n".join(
        str(p.relative_to(ROOT)) for p in sorted(stdlib_logging_importers)
    )
    assert not print_calls, "\n".join(print_calls)


def test_entrypoints_bootstrap_structured_logging_and_preserve_correlation() -> None:
    entrypoints = (
        SRC / "api" / "main.py",
        SRC / "streaming" / "scoring_worker.py",
        SRC / "streaming" / "agent_worker.py",
        SRC / "streaming" / "dispatch_worker.py",
        ROOT / "scripts" / "migrate.py",
        ROOT / "scripts" / "replay_producer.py",
        ROOT / "scripts" / "train_ews.py",
    )
    for path in entrypoints:
        assert "configure_logging(" in path.read_text(encoding="utf-8"), path

    adapters = (SRC / "api" / "adapters.py").read_text(encoding="utf-8")
    assert "as_uuid(correlation_id)" not in adapters
    assert "uuid_or_none(correlation_id)" in adapters

    main = (SRC / "api" / "main.py").read_text(encoding="utf-8")
    assert "unhandled_error_response(request, exc)" in main
    assert "reset_correlation_id(correlation_token)" in main
    assert 'or "unmatched"' in main
    assert "record_api_request(" in main

    errors = (SRC / "api" / "errors.py").read_text(encoding="utf-8")
    assert "_request_correlation_id(request)" in errors
    assert "unhandled_error_response" in errors

    kafka_base = (SRC / "streaming" / "kafka_base.py").read_text(encoding="utf-8")
    assert "normalize_correlation_id" in kafka_base

    correlation_files = (
        SRC / "api" / "adapters.py",
        SRC / "api" / "main.py",
        SRC / "api" / "errors.py",
        SRC / "streaming" / "kafka_base.py",
        SRC / "streaming" / "scoring_worker.py",
        SRC / "streaming" / "agent_worker.py",
        SRC / "streaming" / "dispatch_worker.py",
    )
    violations = []
    for path in correlation_files:
        text = path.read_text(encoding="utf-8")
        for token in ("canonicalize=", "ensure_uuid("):
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)


# ---------------------------------------------------------------------------
# Batch 013: production hardening, rate limiting, auth, SSE and ML startup
# ---------------------------------------------------------------------------
def test_hardening_keeps_canonical_sources_and_startup_paths() -> None:
    # ML warmup must not depend on loading the training panel on startup.
    ml_service = (SRC / "ml" / "service.py").read_text(encoding="utf-8")
    assert "load_panel(" not in ml_service

    # Auth must honor configured JWT algorithm and never hardcode HS256 decode.
    auth = (SRC / "api" / "auth.py").read_text(encoding="utf-8")
    assert 'algorithms=["HS256"]' not in auth
    assert "settings.jwt_algorithm" in auth

    # Rate limiting has one middleware boundary backed by one atomic Redis script.
    main = (SRC / "api" / "main.py").read_text(encoding="utf-8")
    assert "build_rate_limit_middleware(" in main
    redis_client = (SRC / "storage" / "redis" / "client.py").read_text(encoding="utf-8")
    assert "def increment_window(" in redis_client
    assert "rate_limit_enabled" not in main


# ---------------------------------------------------------------------------
# Batch 014: frontend canonical modules, labels, tokens and chart isolation
# ---------------------------------------------------------------------------
def test_frontend_canonical_modules_own_shared_domain_logic() -> None:
    frontend = ROOT / "frontend" / "src"
    canonical = {
        frontend / "api" / "normalize.ts",
        frontend / "api" / "domain.ts",
        frontend / "realtime" / "voiceToken.ts",
    }
    for path in canonical:
        assert path.exists(), path

    forbidden = (
        "function isRecord(",
        "function asNumber(",
        "function asString(",
        "function asBoolean(",
        "function asArray(",
        "const METHOD_LABELS",
        "function methodLabel(",
        "function tierColor(",
        "const TIER_COLORS",
        "es.voice.ws_token",
    )
    violations: list[str] = []
    for path in sorted(frontend.rglob("*.ts*")):
        if path in canonical or path.name.endswith(".test.ts") or path.name.endswith(".test.tsx"):
            continue
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                violations.append(f"{path.relative_to(ROOT)} contains {token}")
    assert not violations, "\n".join(violations)

    # Recharts-backed helpers stay out of the shared component barrel so
    # non-chart pages do not pull the chart bundle into their route chunk.
    barrel = (frontend / "components" / "index.ts").read_text(encoding="utf-8")
    assert "Sparkline" not in barrel
    tokens = (frontend / "styles" / "tokens.css").read_text(encoding="utf-8")
    assert "@import url('https://fonts.googleapis.com" not in tokens


# ---------------------------------------------------------------------------
# Batch 015: edge proxy, loopback service exposure, and runtime image hardening
# ---------------------------------------------------------------------------
def test_deployment_exposes_only_frontend_and_trusts_edge_proxy() -> None:
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for binding in (
        "127.0.0.1:${KAFKA_HOST_PORT:-9093}:9093",
        "127.0.0.1:${CASSANDRA_HOST_PORT:-9042}:9042",
        "127.0.0.1:${POSTGRES_HOST_PORT:-5433}:5432",
        "127.0.0.1:${REDIS_HOST_PORT:-6379}:6379",
        "127.0.0.1:${API_HOST_PORT:-8000}:8000",
        "127.0.0.1:${SCORING_WORKER_HOST_PORT:-9101}:9101",
        "127.0.0.1:${AGENT_WORKER_HOST_PORT:-9102}:9102",
        "127.0.0.1:${DISPATCH_WORKER_HOST_PORT:-9103}:9103",
    ):
        assert binding in compose, binding
    assert '"${FRONTEND_HOST_PORT:-3000}:8080"' in compose
    assert '"--proxy-headers", "--forwarded-allow-ips", "*", "--no-server-header"' in compose
    assert compose.count("no-new-privileges:true") == 6
    assert compose.count("cap_drop:\n      - ALL") == 6
    assert "condition: service_healthy" in _compose_service_block(compose, "frontend")

    nginx = (ROOT / "nginx" / "default.conf").read_text(encoding="utf-8")
    assert "server_tokens off;" in nginx
    assert "client_max_body_size 4m;" in nginx
    assert 'proxy_set_header Connection "";' in nginx
    assert "proxy_set_header X-Forwarded-For $remote_addr;" in nginx
    assert "$proxy_add_x_forwarded_for" not in nginx
    assert "include /etc/nginx/security-headers.inc;" in nginx
    for block in re.findall(r"location[^{]*\{([^}]*)\}", nginx):
        if "add_header" in block:
            assert "include /etc/nginx/security-headers.inc;" in block
    metrics_block = nginx.split("location = /metrics", 1)[1]
    assert "proxy_pass" not in metrics_block
    assert "return 404;" in metrics_block

    headers = (ROOT / "nginx" / "security-headers.inc").read_text(encoding="utf-8")
    for header in (
        "X-Content-Type-Options",
        "X-Frame-Options",
        "Referrer-Policy",
        "Permissions-Policy",
        "Content-Security-Policy",
    ):
        assert header in headers
    assert "frame-ancestors 'none'" in headers
    assert "object-src 'none'" in headers
    assert "script-src 'self' blob:" in headers
    assert "microphone=(self)" in headers
    assert "fonts.googleapis.com" in headers and "fonts.gstatic.com" in headers
    assert "connect-src 'self' ws: wss:" in headers

    dockerfile = (ROOT / "Dockerfile.backend").read_text(encoding="utf-8")
    assert "FROM python:3.12-slim AS deps" in dockerfile
    assert "FROM python:3.12-slim AS runtime" in dockerfile
    assert "COPY --from=deps /install /usr/local" in dockerfile
    runtime_stage = dockerfile.split("AS runtime", 1)[1]
    assert "gcc" not in runtime_stage and "libpq-dev" not in runtime_stage
    assert "libgomp1" in runtime_stage
    frontend_dockerfile = (ROOT / "Dockerfile.frontend").read_text(encoding="utf-8")
    assert "nginx/security-headers.inc /etc/nginx/security-headers.inc" in frontend_dockerfile
    assert "nginxinc/nginx-unprivileged:1.27-alpine" in frontend_dockerfile
    assert "USER 101:101" in frontend_dockerfile
    assert "EXPOSE 8080" in frontend_dockerfile
    assert "listen 8080;" in nginx
    assert "listen 80;" not in nginx


# ---------------------------------------------------------------------------
# Batch 017: canonical test settings/app/worker fixtures
# ---------------------------------------------------------------------------
def test_tests_use_canonical_settings_and_app_fixtures() -> None:
    tests_root = ROOT / "tests"
    support_path = tests_root / "support.py"
    trees = {
        path: ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for path in sorted(tests_root.rglob("*.py"))
    }

    def support_imports(tree: ast.Module) -> set[tuple[str, str]]:
        return {
            (alias.name, alias.asname or alias.name)
            for node in tree.body
            if isinstance(node, ast.ImportFrom) and node.module == "tests.support"
            for alias in node.names
        }

    def top_level_defs(tree: ast.Module) -> set[str]:
        return {
            node.name
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

    expected_support = {
        "make_test_settings",
        "make_rate_limit_settings",
        "make_worker_settings",
        "make_test_app",
    }
    assert expected_support <= top_level_defs(trees[support_path])

    contracts_tree = trees[tests_root / "integration" / "test_api_contracts.py"]
    assert {
        ("make_test_app", "make_test_app"),
        ("make_test_settings", "make_settings"),
    } <= support_imports(contracts_tree)

    hardening_tree = trees[tests_root / "unit" / "test_hardening.py"]
    assert ("make_rate_limit_settings", "make_rate_limit_settings") in support_imports(
        hardening_tree
    )

    workers_tree = trees[tests_root / "integration" / "test_kafka_workers.py"]
    assert ("make_worker_settings", "make_worker_settings") in support_imports(
        workers_tree
    )
    worker_nodes = list(ast.walk(workers_tree))
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "make_worker_settings"
        for node in worker_nodes
    )
    assert not any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "Settings"
        for node in worker_nodes
    ), "worker tests must use make_worker_settings() instead of direct Settings()"

    violations: list[str] = []
    for path, tree in trees.items():
        if path == support_path:
            continue
        rel = path.relative_to(ROOT)
        for name in top_level_defs(tree) & {"make_settings", "_settings"}:
            violations.append(f"{rel} defines local settings factory {name}")
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            is_create_app = (
                isinstance(func, ast.Name) and func.id == "create_app"
            ) or (isinstance(func, ast.Attribute) and func.attr == "create_app")
            if not is_create_app:
                continue
            initializes = next(
                (kw for kw in node.keywords if kw.arg == "initialize_services"),
                None,
            )
            if not (
                initializes is not None
                and isinstance(initializes.value, ast.Constant)
                and initializes.value.value is True
            ):
                violations.append(
                    f"{rel} bypasses make_test_app; only explicit "
                    "create_app(..., initialize_services=True) is allowed outside support"
                )
    assert not violations, "\n".join(violations)


# ---------------------------------------------------------------------------
# Batch 019: canonical passwords, stateless toolkit, one What-If contract,
# async offload for blocking reads
# ---------------------------------------------------------------------------
def test_batch_019_keeps_single_owners_and_offloads_blocking_work() -> None:
    canonical_passwords = SRC / "core" / "passwords.py"
    assert canonical_passwords.exists()
    for path in _runtime_paths():
        if path == canonical_passwords:
            continue
        text = path.read_text(encoding="utf-8")
        for token in ("pbkdf2_hmac", "CryptContext"):
            assert token not in text, f"{path.relative_to(ROOT)} duplicates {token}"
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            else:
                continue
            for module in modules:
                assert module.split(".")[0] not in {"bcrypt", "passlib"}, (
                    f"{path.relative_to(ROOT)} duplicates password backend {module}"
                )

    auth = (SRC / "api" / "auth.py").read_text(encoding="utf-8")
    assert "def hash_password(" not in auth
    assert "def verify_password(" not in auth
    assert "from ..core.passwords import hash_password, verify_password" in auth

    users = (SRC / "storage" / "postgres" / "repos" / "users.py").read_text(encoding="utf-8")
    assert users.count("await asyncio.to_thread") == 3

    toolkit = (SRC / "agentic" / "tools.py").read_text(encoding="utf-8")
    assert "_history_cache" not in toolkit

    domain_schemas = (SRC / "domain" / "schemas.py").read_text(encoding="utf-8")
    domain_init = (SRC / "domain" / "__init__.py").read_text(encoding="utf-8")
    api_schemas = (SRC / "api" / "schemas.py").read_text(encoding="utf-8")
    for token in ("WhatIfRequest", "WhatIfResponse", "WHATIF_FEATURE_NAMES"):
        assert token not in domain_schemas
        assert token not in domain_init
    assert "class WhatIfRequest" in api_schemas
    assert "class WhatIfResponse" in api_schemas

    dashboard = (SRC / "api" / "routes" / "dashboard.py").read_text(encoding="utf-8")
    assert "asyncio.to_thread(_load_model_report" in dashboard
    replay = (SRC / "api" / "replay.py").read_text(encoding="utf-8")
    assert "asyncio.to_thread(self._load_rows" in replay


# ---------------------------------------------------------------------------
# Batch 020: frontend voice token handoff, playback race, canonical labels
# ---------------------------------------------------------------------------
def test_batch_020_keeps_frontend_tokens_audio_and_labels_canonical() -> None:
    frontend = ROOT / "frontend" / "src"
    domain = (frontend / "api" / "domain.ts").read_text(encoding="utf-8")
    for token in ("function humanizeToken(", "const STAGE_LABELS", "function stageLabel("):
        assert token in domain

    violations: list[str] = []
    for path in sorted(frontend.rglob("*.ts*")):
        if path.name.endswith(".test.ts") or path.name.endswith(".test.tsx"):
            continue
        text = path.read_text(encoding="utf-8")
        rel = path.relative_to(ROOT)
        if path != frontend / "api" / "domain.ts":
            for token in (
                "function humanizeToken(",
                "function stageLabel(",
                "const STAGE_LABELS",
                "replaceAll('_', ' ')",
            ):
                if token in text:
                    violations.append(f"{rel} duplicates {token}")
        if path != frontend / "realtime" / "useVoiceSocket.ts":
            if "?token=" in text:
                violations.append(f"{rel} puts a token in a URL query")
            if ".get('token')" in text or '.get("token")' in text:
                violations.append(f"{rel} reads a token from URL query parameters")
    assert not violations, "\n".join(violations)

    voice_token = (frontend / "realtime" / "voiceToken.ts").read_text(encoding="utf-8")
    assert "memoryTokens" in voice_token
    assert "URLSearchParams" not in voice_token

    voice_socket = (frontend / "realtime" / "useVoiceSocket.ts").read_text(encoding="utf-8")
    assert "?token=${encodeURIComponent(token)}" in voice_socket
    assert "playbackEpochRef" in voice_socket
    assert "audioChainRef.current.then" in voice_socket

    customer360 = (frontend / "pages" / "Customer360.tsx").read_text(encoding="utf-8")
    assert "baselineSent.current = false" in customer360

    endpoints = (frontend / "api" / "endpoints.ts").read_text(encoding="utf-8")
    types = (frontend / "api" / "types.ts").read_text(encoding="utf-8")
    for token in ("getHealth", "ingestTelemetry"):
        assert token not in endpoints
    for token in ("TelemetryRecord", "HealthResponse", "IngestAcceptedResponse"):
        assert token not in types

    assets = frontend / "assets"
    for name in ("hero.png", "react.svg", "vite.svg"):
        assert not (assets / name).exists()
    assert (frontend / "realtime" / "useVoiceSocket.test.ts").exists()


# ---------------------------------------------------------------------------
# Batch 021: deployment restart/grace/health, env evaluation, Loadline docs
# ---------------------------------------------------------------------------
def _compose_service_block(compose: str, name: str) -> str:
    marker = f"\n  {name}:\n"
    assert marker in compose, f"missing compose service {name}"
    block = compose.split(marker, 1)[1]
    boundary = re.search(r"\n(?:[a-z]|  [a-z][a-z0-9-]*:\n)", block)
    return block[: boundary.start()] if boundary else block


def test_batch_021_deployment_restart_grace_health_and_loadline_docs(monkeypatch) -> None:
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    active_lines = [
        line.strip()
        for line in compose.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert not any(line.startswith("container_name:") for line in active_lines)
    assert "name: ${COMPOSE_PROJECT_NAME:-early-signal}" in compose

    long_running = (
        "kafka",
        "cassandra",
        "postgres",
        "redis",
        "api",
        "scoring-worker",
        "agent-worker",
        "dispatch-worker",
        "frontend",
    )
    for service in long_running:
        block = _compose_service_block(compose, service)
        assert "restart: unless-stopped" in block, service
        assert "stop_grace_period:" in block, service
        assert "healthcheck:" in block, service

    migrator = _compose_service_block(compose, "migrator")
    assert 'restart: "no"' in migrator

    fields = Settings.model_fields
    worker_ports = {
        "scoring-worker": (
            fields["scoring_worker_health_port"].default,
            "SCORING_WORKER_HOST_PORT",
        ),
        "agent-worker": (
            fields["agent_worker_health_port"].default,
            "AGENT_WORKER_HOST_PORT",
        ),
        "dispatch-worker": (
            fields["dispatch_worker_health_port"].default,
            "DISPATCH_WORKER_HOST_PORT",
        ),
    }
    for service, (port, host_var) in worker_ports.items():
        block = _compose_service_block(compose, service)
        assert f"127.0.0.1:${{{host_var}:-{port}}}:{port}" in block
        assert f"localhost:{port}/health" in block

    api = _compose_service_block(compose, "api")
    assert "localhost:8000/api/health" in api
    assert "--timeout-graceful-shutdown" in api
    dockerfile = (ROOT / "Dockerfile.backend").read_text(encoding="utf-8")
    assert "--timeout-graceful-shutdown" in dockerfile
    frontend = _compose_service_block(compose, "frontend")
    assert "depends_on:" in frontend and "api:" in frontend and "service_healthy" in frontend
    assert "volumes:" not in frontend

    # Ignore ambient shell env so CI overrides cannot mask template parse failures.
    for field_name, field in Settings.model_fields.items():
        alias = field.validation_alias
        if alias is None:
            monkeypatch.delenv(field_name.upper(), raising=False)
        elif hasattr(alias, "choices"):
            for choice in alias.choices:
                monkeypatch.delenv(str(choice), raising=False)
        else:
            monkeypatch.delenv(str(alias), raising=False)
    template = Settings(_env_file=ROOT / ".env.example")
    assert template.cassandra_contact_points

    loadline = (ROOT / "docs" / "LOADLINE.md").read_text(encoding="utf-8")
    assert "src.api.main:app" in loadline
    assert "/api/health" in loadline
    assert "Dockerfile.backend" in loadline
    assert "docker compose build api" in loadline
    assert "COMPOSE_PROJECT_NAME" in loadline
    assert "POSTGRES_HOST=localhost" in loadline
    for stale in (
        "uvicorn app.api:app",
        "Cassandra, Zookeeper",
        "GET `/health`",
    ):
        assert stale not in loadline


# ---------------------------------------------------------------------------
# Batch 022: poll-loop fault tolerance, atomic init, Compose resource/log hardening
# ---------------------------------------------------------------------------
def test_batch_022_fault_tolerant_workers_and_hardened_runtime() -> None:
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    active = "\n".join(
        line for line in compose.splitlines() if not line.strip().startswith("#")
    )
    assert "x-logging: &default-logging" in active
    assert 'max-size: "10m"' in active
    assert 'max-file: "3"' in active
    services = (
        "kafka",
        "cassandra",
        "postgres",
        "redis",
        "migrator",
        "api",
        "scoring-worker",
        "agent-worker",
        "dispatch-worker",
        "frontend",
    )
    for service in services:
        block = _compose_service_block(compose, service)
        assert "logging: *default-logging" in block, service
        limits = block.split("deploy:", 1)[1].split("networks:", 1)[0]
        assert "resources:" in limits and "limits:" in limits, service
        assert "cpus:" in limits and "memory:" in limits, service

    redis = _compose_service_block(compose, "redis")
    assert "--appendonly" in redis and "--appendfsync" in redis and "everysec" in redis
    assert "--maxmemory-policy" in redis and "noeviction" in redis
    assert "allkeys-lru" not in redis

    frontend = _compose_service_block(compose, "frontend")
    assert "no-new-privileges:true" in frontend
    assert "cap_drop:\n      - ALL" in frontend
    assert "${FRONTEND_HOST_PORT:-3000}:8080" in frontend
    assert "127.0.0.1:8080/" in frontend

    nginx = (ROOT / "nginx" / "default.conf").read_text(encoding="utf-8")
    assert "listen 8080;" in nginx
    dockerfile = (ROOT / "Dockerfile.frontend").read_text(encoding="utf-8")
    assert "FROM nginxinc/nginx-unprivileged:1.27-alpine AS runtime" in dockerfile
    assert "USER 101:101" in dockerfile
    assert "EXPOSE 8080" in dockerfile
    assert "http://127.0.0.1:8080/" in dockerfile
    assert "FROM nginx:" not in dockerfile

    kafka_base = (SRC / "streaming" / "kafka_base.py").read_text(encoding="utf-8")
    for token in (
        "candidate = AIOKafkaProducer(**kwargs)",
        "record_kafka_poll_failure",
        "record_kafka_consumer_reconnect",
        "worker_poll_recovered",
        "_reconnect_consumer",
        'snapshot.get("status") != "ok"',
    ):
        assert token in kafka_base, token
    assert '_handle_poll_failure' in kafka_base
    assert 'if path in ("/ready", "/readyz"):' in kafka_base
    assert '"503 Service Unavailable"' in kafka_base
    assert "self._producer = AIOKafkaProducer(**kwargs)" not in kafka_base

    store = (SRC / "storage" / "cassandra" / "store.py").read_text(encoding="utf-8")
    assert "cluster = Cluster(" in store
    assert "cluster.shutdown()" in store
    assert "self._prepared = prepared" in store

    main = (SRC / "api" / "main.py").read_text(encoding="utf-8")
    assert 'checks["kafka"] = _kafka' in main
    assert "from ..streaming.kafka_base import get_producer" in main

    settings = Settings(_env_file=None)
    assert settings.kafka_poll_error_backoff_ms == 500
    assert settings.kafka_poll_error_max_backoff_ms == 10_000
    assert settings.kafka_consumer_reconnect_failures == 5


# ---------------------------------------------------------------------------
# Batch 023: circuit breaking, connector bounds, workflow/inference limits,
#             and explicit service-mesh boundary
# ---------------------------------------------------------------------------
def test_batch_023_resilience_mlops_aiops_and_mesh_boundary() -> None:
    settings = Settings(_env_file=None)
    assert settings.circuit_breaker_failure_threshold == 5
    assert settings.circuit_breaker_recovery_timeout_seconds == 30.0
    assert settings.circuit_breaker_half_open_max_calls == 1
    assert settings.connector_timeout_seconds == 15.0
    assert settings.connector_max_retries == 2
    assert settings.connector_backoff_base_seconds == 0.25
    assert settings.connector_backoff_max_seconds == 2.0
    assert settings.agent_workflow_timeout_seconds == 45.0
    assert settings.ews_inference_max_concurrency == 8
    assert settings.ews_inference_acquire_timeout_seconds == 5.0

    env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for env_key in (
        "CIRCUIT_BREAKER_FAILURE_THRESHOLD",
        "CIRCUIT_BREAKER_RECOVERY_TIMEOUT_SECONDS",
        "CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS",
        "CONNECTOR_TIMEOUT_SECONDS",
        "CONNECTOR_MAX_RETRIES",
        "CONNECTOR_BACKOFF_BASE_SECONDS",
        "CONNECTOR_BACKOFF_MAX_SECONDS",
        "AGENT_WORKFLOW_TIMEOUT_SECONDS",
        "EWS_INFERENCE_MAX_CONCURRENCY",
        "EWS_INFERENCE_ACQUIRE_TIMEOUT_SECONDS",
    ):
        assert env_key in env_example, env_key
        assert env_key in compose, env_key

    resilience = (SRC / "core" / "resilience.py").read_text(encoding="utf-8")
    for token in (
        "class CircuitBreaker",
        "class CircuitOpenError",
        "def before_call",
        "def record_success",
        "def record_failure",
        "def compute_backoff",
        "def is_retryable_http_status",
        "def get_circuit_breaker",
        "def reset_circuit_breakers",
        "CLOSED",
        "OPEN",
        "HALF_OPEN",
    ):
        assert token in resilience, token

    metrics = (SRC / "core" / "metrics.py").read_text(encoding="utf-8")
    for token in (
        "CIRCUIT_BREAKER_STATE",
        "CIRCUIT_BREAKER_TRANSITIONS_TOTAL",
        "CIRCUIT_BREAKER_REJECTIONS_TOTAL",
        "AGENT_WORKFLOW_RUNS_TOTAL",
        "AGENT_WORKFLOW_NODE_DURATION_SECONDS",
        "AGENT_WORKFLOW_NODE_FAILURES_TOTAL",
        "INFERENCE_REQUESTS_TOTAL",
        "INFERENCE_DURATION_SECONDS",
        "INFERENCE_STAGE_DURATION_SECONDS",
        "INFERENCE_IN_FLIGHT",
    ):
        assert token in metrics, token

    llm = (SRC / "agentic" / "llm_gateway.py").read_text(encoding="utf-8")
    for token in (
        "CircuitBreaker",
        "CircuitOpenError",
        "def _breaker_for",
        'reason = "circuit_open"',
        "breaker.before_call()",
        "breaker.record_failure()",
        "breaker.record_success()",
    ):
        assert token in llm, token

    whatsapp = (SRC / "agentic" / "executors" / "whatsapp.py").read_text(encoding="utf-8")
    for token in (
        "CircuitOpenError",
        "compute_backoff",
        "is_retryable_http_status",
        "asyncio.wait_for",
        "self.circuit_breaker.before_call()",
        "Twilio circuit breaker open",
        "self.circuit_breaker.record_failure()",
        "self.circuit_breaker.record_success()",
    ):
        assert token in whatsapp, token

    email = (SRC / "agentic" / "executors" / "email.py").read_text(encoding="utf-8")
    for token in (
        "CircuitOpenError",
        "compute_backoff",
        "is_retryable_http_status",
        "asyncio.wait_for",
        "Idempotency-Key",
        "self.circuit_breaker.before_call()",
        "Resend circuit breaker open",
        "SMTP circuit breaker open",
        "self.circuit_breaker.record_failure()",
        "self.circuit_breaker.record_success()",
    ):
        assert token in email, token

    asr = (SRC / "voice" / "asr.py").read_text(encoding="utf-8")
    for token in (
        "get_circuit_breaker",
        "CircuitOpenError",
        "def _breaker",
        '"circuit_open"',
        "breaker.record_failure()",
        "breaker.record_success()",
    ):
        assert token in asr, token

    graph = (SRC / "agentic" / "graph.py").read_text(encoding="utf-8")
    for token in (
        "class WorkflowTimeoutError",
        "def _instrument_node",
        "def _invoke_bounded",
        "asyncio.wait_for",
        "observe_agent_workflow_node",
        "record_agent_workflow_node_failure",
        "record_agent_workflow_run",
        "agent_workflow_timeout_seconds",
        '"GraphInterrupt", "GraphBubbleUp"',
    ):
        assert token in graph, token

    service = (SRC / "ml" / "service.py").read_text(encoding="utf-8")
    for token in (
        "class InferenceOverloadedError",
        "threading.BoundedSemaphore",
        "self._inference_slots.acquire",
        "record_inference_call",
        "observe_inference_stage",
        "inference_in_flight_inc",
        "inference_in_flight_dec",
        "ews_inference_max_concurrency",
        "ews_inference_acquire_timeout_seconds",
    ):
        assert token in service, token

    hld = (ROOT / "docs" / "HLD.md").read_text(encoding="utf-8")
    for token in (
        "External dependency circuit breaking",
        "Service-mesh boundary",
        "Istio/Envoy",
        "AGENT_WORKFLOW_TIMEOUT_SECONDS",
        "EWS_INFERENCE_MAX_CONCURRENCY",
        "CONNECTOR_TIMEOUT_SECONDS",
    ):
        assert token in hld, token

    lld = (ROOT / "docs" / "LLD.md").read_text(encoding="utf-8")
    for token in (
        "Bounded, observable serving",
        "Per-provider circuit breaker",
        "Deadline & AIOps instrumentation",
        "External circuit breaking",
        "Service-mesh boundary",
        "Istio/Envoy",
    ):
        assert token in lld, token

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for token in (
        "Circuit breakers at external boundaries",
        "Bounded connector delivery",
        "AIOps workflow bounds",
        "Bounded MLOps inference",
        "Service-mesh boundary",
        "Istio/Envoy",
    ):
        assert token in readme, token

    loadline = (ROOT / "docs" / "LOADLINE.md").read_text(encoding="utf-8")
    assert "Resilience boundary" in loadline
    assert "Istio/Envoy" in loadline

    adr = (
        ROOT
        / "docs"
        / "governance"
        / "adr"
        / "0024-resilience-mlops-aiops-and-mesh-boundary.md"
    )
    assert adr.exists()
    adr_text = adr.read_text(encoding="utf-8")
    for token in (
        "CircuitBreaker",
        "WorkflowTimeoutError",
        "InferenceOverloadedError",
        "service-mesh",
        "sidecar mesh",
    ):
        assert token in adr_text, token
