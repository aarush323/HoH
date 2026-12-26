"""AST architecture guardrails for the Early Signal source tree."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"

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
