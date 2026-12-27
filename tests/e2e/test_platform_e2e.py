"""End-to-end platform tests against the LIVE Docker Compose stack.

Run (from the repo root, with the compose project up):

    docker run --rm -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 \
        -e E2E_BASE_URL=http://api:8000 \
        --network early-signal_predelinquency_net \
        -v "$PWD:/app:ro" earlysignal-backend:latest \
        python -m pytest tests/e2e -q -p no:cacheprovider

Rules of this suite:

* Contract-level assertions only.  Response shapes are pinned to
  ``src/api/schemas.py`` and the route handlers — never to timing, never to a
  specific random UUID, never to error-message text.
* Every 4xx body must carry the correlation/error envelope loosely
  (an ``error`` or ``detail`` key), not an exact message.
* No mocks, no sleeps (the only bounded wait is the SSE first-frame read).
* Kafka/scoring workers are async: ingestion tests assert *acceptance* and
  the absence of 5xx, never end-state data.
"""

from __future__ import annotations

import os

import httpx
import pytest

# ---------------------------------------------------------------------------
# Live-stack gate
# ---------------------------------------------------------------------------

BASE_URL = os.environ.get("E2E_BASE_URL", "").rstrip("/")

ANALYST_CREDENTIALS = {
    "email": "analyst@earlysignal.local",
    "password": "EarlySignal!123",
}
APPROVER_CREDENTIALS = {
    "email": "approver@earlysignal.local",
    "password": "EarlySignal!123",
}


def _stack_reachable(base_url: str) -> bool:
    if not base_url:
        return False
    try:
        probe = httpx.get(f"{base_url}/api/health", timeout=2.0)
    except httpx.HTTPError:
        return False
    return probe.status_code == 200


if not _stack_reachable(BASE_URL):
    pytest.skip("live stack not reachable", allow_module_level=True)


# ---------------------------------------------------------------------------
# Contract payloads
# ---------------------------------------------------------------------------

#: One canonical ``TelemetryRecord46`` row (mirrors
#: ``src/domain/schemas.py::TelemetryRecord46.example_row``).  The ingest
#: endpoint validates with ``extra="forbid"``, so this must stay exact.
VALID_TELEMETRY_EVENT: dict = {
    "customer_id": "C00001",
    "observation_week": "2023-01-02",
    "age": 53,
    "customer_segment": "Retail",
    "geography_zone": "Semi_Urban",
    "product_type": "Auto_Loan",
    "account_vintage_months": 66,
    "emi_to_income_ratio": 0.1321,
    "monthly_income_inr": 93273.56,
    "emi_amount_inr": 12321.44,
    "salary_delay_days": 1,
    "salary_drop_pct": 4.44,
    "avg_daily_balance_inr": 197523.85,
    "balance_trend_pct": 0.0,
    "net_cashflow_ratio": 0.4374,
    "savings_drawdown_pct": 0.34,
    "savings_withdrawal_count": 1,
    "utility_payment_delay_days": 0,
    "num_bills_paid_late_last_4w": 0,
    "discretionary_spend_inr": 5945.93,
    "discretionary_vs_4w_avg_pct": 0.0,
    "gambling_lottery_spend_inr": 0.0,
    "gambling_4w_change_pct": 0.0,
    "upi_to_lending_apps_count": 0,
    "upi_to_lending_apps_amount_inr": 0.0,
    "atm_vs_4w_avg_pct": 34.46,
    "auto_debit_failures": 0,
    "credit_card_utilization_pct": 29.6,
    "credit_inquiries_last_30d": 0,
    "paying_minimum_only_flag": 0,
    "mobile_app_logins": 8,
    "financial_stress_queries": 0,
    "customer_service_calls": 0,
    "emi_due_this_week": 0,
    "available_funds_inr": 290797.41,
    "emi_paid_flag": 0,
    "emi_bounced_flag": 0,
    "missed_emi_count_rolling": 0,
    "balance_velocity": 0.0,
    "salary_delay_delta": 1,
    "discretionary_velocity": 0.0,
    "upi_lending_delta": 0,
    "savings_drawdown_velocity": 0.0,
    "external_shock_flag": 0,
    "shock_type": "none",
    "will_default_next_2_4_weeks": 0,
}

#: Required fields of ``WhatIfResponse`` (src/api/schemas.py).
WHAT_IF_REQUIRED_KEYS = (
    "customer_id",
    "risk_before",
    "risk_after",
    "risk_delta_pct",
    "new_tier",
    "latency_ms",
    "overrides_applied",
    "driver_changes",
)

#: Top-level keys the dashboard adapter promises (src/api/adapters.py
#: ``DashboardAdapter`` / repos/dashboard.full_snapshot).
DASHBOARD_STATS_KEYS = (
    "stats",
    "tier_counts",
    "channel_mix",
    "shock_breakdown",
    "risk_trend",
    "voice_outcomes",
    "intervention_outcomes",
)

WATCHLIST_FIRST_ITEM_KEYS = {"customer_id"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _assert_error_envelope(status: int, body: object) -> None:
    """4xx responses must carry the stable error envelope (loosely)."""
    assert 400 <= status < 500, f"expected a 4xx, got {status}"
    assert isinstance(body, dict), f"error body must be JSON, got {type(body)!r}"
    assert (
        "error" in body or "detail" in body
    ), f"4xx body missing the error envelope, keys={sorted(body) if isinstance(body, dict) else body}"


def _login(client: httpx.Client, credentials: dict[str, str]) -> dict:
    response = client.post("/api/auth/login", json=credentials)
    assert response.status_code == 200, (
        f"login as {credentials['email']} failed: "
        f"{response.status_code} {response.text[:300]}"
    )
    body = response.json()
    # TokenResponse contract (src/api/schemas.py).
    assert isinstance(body.get("access_token"), str) and body["access_token"]
    assert isinstance(body.get("refresh_token"), str) and body["refresh_token"]
    assert body.get("token_type") == "bearer"
    assert isinstance(body.get("expires_in"), int) and body["expires_in"] > 0
    user = body.get("user") or {}
    assert user.get("email") == credentials["email"].lower()
    assert isinstance(user.get("role"), str) and user["role"]
    return body


def _probability(value: object) -> float:
    number = float(value)  # type: ignore[arg-type]
    assert 0.0 <= number <= 1.0, f"calibrated risk outside [0, 1]: {number}"
    return number


# ---------------------------------------------------------------------------
# Session-scoped fixtures (one HTTP client, one login per role, reused tokens)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def client() -> httpx.Client:
    with httpx.Client(
        base_url=BASE_URL,
        timeout=httpx.Timeout(120.0, connect=10.0),
    ) as http:
        yield http


@pytest.fixture(scope="session")
def auth(client: httpx.Client) -> dict:
    """Login exactly once per role for the whole run (auth budget: 10/min)."""
    analyst = _login(client, ANALYST_CREDENTIALS)
    approver = _login(client, APPROVER_CREDENTIALS)

    # Record one deliberately bad login for the envelope contract test so the
    # auth rate-limit budget is never spent per-test.
    bad = client.post(
        "/api/auth/login",
        json={"email": ANALYST_CREDENTIALS["email"], "password": "definitely-not-the-password"},
    )
    try:
        bad_body = bad.json()
    except ValueError:
        bad_body = {}
    return {
        "analyst": analyst,
        "approver": approver,
        "bad_login_status": bad.status_code,
        "bad_login_body": bad_body,
    }


@pytest.fixture(scope="session")
def analyst_headers(auth: dict) -> dict[str, str]:
    return {"Authorization": f"Bearer {auth['analyst']['access_token']}"}


@pytest.fixture(scope="session")
def approver_headers(auth: dict) -> dict[str, str]:
    return {"Authorization": f"Bearer {auth['approver']['access_token']}"}


@pytest.fixture(scope="session")
def watchlist_page(client: httpx.Client, analyst_headers: dict) -> dict:
    response = client.get("/api/customers", params={"limit": 5}, headers=analyst_headers)
    assert response.status_code == 200, f"watchlist failed: {response.text[:300]}"
    return response.json()


@pytest.fixture(scope="session")
def customer_id(watchlist_page: dict) -> str:
    items = watchlist_page["items"]
    assert isinstance(items, list) and items, "watchlist returned no customers"
    first = items[0]
    assert isinstance(first, dict)
    assert WATCHLIST_FIRST_ITEM_KEYS <= set(first), f"watchlist row missing customer_id: {sorted(first)}"
    return str(first["customer_id"])


# ---------------------------------------------------------------------------
# (0) Liveness smoke — the endpoint the module gate uses
# ---------------------------------------------------------------------------


def test_health_smoke(client: httpx.Client) -> None:
    response = client.get("/api/health")
    assert response.status_code == 200
    body = response.json()
    # HealthResponse contract.
    assert body["status"] == "ok"
    assert isinstance(body["service"], str) and body["service"]
    assert isinstance(body["version"], str) and body["version"]
    assert isinstance(body["demo_mode"], bool)


# ---------------------------------------------------------------------------
# (a) Auth flows + error envelopes
# ---------------------------------------------------------------------------


def test_login_rejects_bad_password(auth: dict) -> None:
    status = auth["bad_login_status"]
    assert status in (401, 422), f"bad password must be 401/422, got {status}"
    _assert_error_envelope(status, auth["bad_login_body"])


def test_analyst_token_grants_analyst_identity(client: httpx.Client, analyst_headers: dict) -> None:
    response = client.get("/api/auth/me", headers=analyst_headers)
    assert response.status_code == 200
    body = response.json()
    # MeResponse contract.
    user = body["user"]
    assert user["email"] == ANALYST_CREDENTIALS["email"]
    assert user["role"] == "ANALYST"
    assert isinstance(body["permissions"], list)
    assert "whatif:run" in body["permissions"]


def test_approver_login_and_whatif_role_gate(
    client: httpx.Client, approver_headers: dict, customer_id: str
) -> None:
    """Approver token clears the what-if role gate (or is 403-envelope'd).

    The implemented RBAC hierarchy is ANALYST(1) < APPROVER(2) < ADMIN(3)
    (``src/domain/enums.py::ROLE_LEVELS`` + ``src/api/auth.py::require_role``),
    so an APPROVER principal passes the ANALYST-level gate on what-if and
    receives the ``WhatIfResponse`` contract.  A 403 would still have to carry
    the error envelope, which the assertion below covers either way.
    """
    response = client.post(
        f"/api/customers/{customer_id}/score/what-if",
        headers=approver_headers,
        json={"overrides": {"emi_amount_inr": 10000.0}, "explain_seq": False},
    )
    body = response.json()
    if response.status_code == 403:
        _assert_error_envelope(403, body)
        pytest.fail("APPROVER is below the what-if gate: hierarchy changed, update this test")
    assert response.status_code == 200
    for key in WHAT_IF_REQUIRED_KEYS:
        assert key in body, f"WhatIfResponse missing required key {key!r}"


# ---------------------------------------------------------------------------
# (b) Catalog
# ---------------------------------------------------------------------------


def test_watchlist_page_contract(watchlist_page: dict) -> None:
    # CustomerListResponse contract.
    assert isinstance(watchlist_page["items"], list)
    assert isinstance(watchlist_page["total"], int)
    assert watchlist_page["limit"] == 5
    assert isinstance(watchlist_page["offset"], int)
    assert watchlist_page["total"] >= len(watchlist_page["items"]) > 0
    for row in watchlist_page["items"]:
        assert isinstance(row, dict)
        assert row.get("customer_id"), f"watchlist row without customer_id: {sorted(row)}"


# ---------------------------------------------------------------------------
# (c) Customer 360 + read-only journey
# ---------------------------------------------------------------------------


def test_customer_detail_contract(client: httpx.Client, analyst_headers: dict, customer_id: str) -> None:
    response = client.get(f"/api/customers/{customer_id}", headers=analyst_headers)
    assert response.status_code == 200, f"customer detail failed: {response.text[:300]}"
    body = response.json()
    # CustomerDetailResponse contract.
    assert isinstance(body["customer"], dict) and body["customer"]
    assert body["customer"].get("customer_id") == customer_id
    risk_fields = {
        key
        for key in body["customer"]
        if key in {"latest_risk_score", "risk_score", "latest_risk_tier", "risk_tier"}
    }
    assert risk_fields, f"customer profile carries no risk fields: {sorted(body['customer'])}"
    compliance = body["compliance"]
    assert isinstance(compliance, dict)
    assert isinstance(compliance.get("hard_stop"), bool)
    assert isinstance(compliance.get("hard_stop_reasons"), list)
    assert isinstance(body["history"], list)
    # score/shap/attention are optional context; when present they are typed.
    if body.get("score") is not None:
        assert isinstance(body["score"], dict)


def test_customer_journey_contract(client: httpx.Client, analyst_headers: dict, customer_id: str) -> None:
    response = client.get(f"/api/customers/{customer_id}/journey", headers=analyst_headers)
    assert response.status_code == 200, f"journey failed: {response.text[:300]}"
    body = response.json()
    # JourneyResponse contract.
    assert body["customer_id"] == customer_id
    assert body["read_only"] is True
    assert isinstance(body["timeline"], list)
    assert isinstance(body["traces"], list)
    assert isinstance(body["interventions"], list)
    for entry in body["timeline"]:
        assert isinstance(entry, dict)
        assert entry.get("observation_week"), "timeline entry without observation_week"


# ---------------------------------------------------------------------------
# (d) What-if — exact WhatIfResponse contract (analyst principal)
# ---------------------------------------------------------------------------


def test_what_if_contract(client: httpx.Client, analyst_headers: dict, customer_id: str) -> None:
    response = client.post(
        f"/api/customers/{customer_id}/score/what-if",
        headers=analyst_headers,
        json={"overrides": {"emi_amount_inr": 10000.0}, "explain_seq": False},
    )
    assert response.status_code == 200, f"what-if failed: {response.text[:300]}"
    body = response.json()
    for key in WHAT_IF_REQUIRED_KEYS:
        assert key in body, f"WhatIfResponse missing required key {key!r}"
    assert body["customer_id"] == customer_id
    _probability(body["risk_before"])
    _probability(body["risk_after"])
    assert isinstance(body["risk_delta_pct"], (int, float))
    assert isinstance(body["new_tier"], str) and body["new_tier"]
    assert isinstance(body["overrides_applied"], dict)
    assert body["overrides_applied"] == {"emi_amount_inr": 10000.0}
    assert isinstance(body["driver_changes"], list)
    # Optional fields stay typed when present.
    assert body.get("previous_tier") is None or isinstance(body["previous_tier"], str)
    assert body.get("model_version") is None or isinstance(body["model_version"], str)


def test_what_if_rejects_non_finite_override(
    client: httpx.Client, analyst_headers: dict, customer_id: str
) -> None:
    """The request contract forbids non-numeric/NaN overrides (422 envelope)."""
    response = client.post(
        f"/api/customers/{customer_id}/score/what-if",
        headers=analyst_headers,
        json={"overrides": {"emi_amount_inr": "not-a-number"}},
    )
    assert response.status_code == 422, f"expected 422, got {response.status_code}: {response.text[:200]}"
    _assert_error_envelope(response.status_code, response.json())


# ---------------------------------------------------------------------------
# (e) Ingest: acceptance + pipeline alive (async workers, no end-state asserts)
# ---------------------------------------------------------------------------


def test_ingest_accepts_valid_event_and_pipeline_stays_healthy(
    client: httpx.Client, analyst_headers: dict
) -> None:
    response = client.post("/api/ingest", headers=analyst_headers, json=VALID_TELEMETRY_EVENT)
    assert response.status_code == 202, f"ingest rejected: {response.status_code} {response.text[:300]}"
    body = response.json()
    # IngestAcceptedResponse contract.
    assert body["status"] == "accepted"
    assert isinstance(body["event_id"], str) and body["event_id"]
    assert isinstance(body["correlation_id"], str) and body["correlation_id"]
    assert body["customer_id"] == "C00001"
    assert body["topic"] == "telemetry.weekly.raw"

    # The pipeline accepted traffic: dashboard still serves real SQL (no 5xx).
    follow_up = client.get("/api/dashboard/stats", headers=analyst_headers)
    assert follow_up.status_code == 200
    assert "stats" in follow_up.json()


def test_ingest_rejects_invalid_event(client: httpx.Client, analyst_headers: dict) -> None:
    response = client.post(
        "/api/ingest", headers=analyst_headers, json={"customer_id": "C00001"}
    )
    assert response.status_code == 422, f"expected 422, got {response.status_code}"
    _assert_error_envelope(response.status_code, response.json())


# ---------------------------------------------------------------------------
# (f) Dashboard trio
# ---------------------------------------------------------------------------


def test_dashboard_stats_contract(client: httpx.Client, analyst_headers: dict) -> None:
    response = client.get("/api/dashboard/stats", headers=analyst_headers)
    assert response.status_code == 200, f"dashboard stats failed: {response.text[:300]}"
    body = response.json()  # .json() doubles as the JSON-serializable check
    for key in DASHBOARD_STATS_KEYS:
        assert key in body, f"dashboard stats missing {key!r}"
    assert isinstance(body["stats"], dict) and body["stats"]
    assert isinstance(body["tier_counts"], list)
    assert isinstance(body["risk_trend"], list)


def test_dashboard_shocks_contract(client: httpx.Client, analyst_headers: dict) -> None:
    response = client.get("/api/dashboard/shocks", headers=analyst_headers)
    assert response.status_code == 200, f"dashboard shocks failed: {response.text[:300]}"
    body = response.json()
    assert isinstance(body["shocks"], list)
    assert isinstance(body["by_geography"], list)
    assert "total_shocked_customers" in body


def test_dashboard_trends_contract(client: httpx.Client, analyst_headers: dict) -> None:
    response = client.get("/api/dashboard/trends", headers=analyst_headers)
    assert response.status_code == 200, f"dashboard trends failed: {response.text[:300]}"
    body = response.json()
    assert isinstance(body["trend"], list)
    assert isinstance(body["weeks"], int)


# ---------------------------------------------------------------------------
# (g) RBAC on the HITL gate
# ---------------------------------------------------------------------------


def test_analyst_cannot_approve(client: httpx.Client, analyst_headers: dict) -> None:
    """APPROVER-only action rejects an ANALYST token with the 403 envelope."""
    response = client.post("/api/approvals/1/approve", headers=analyst_headers, json={})
    assert response.status_code == 403, f"expected 403, got {response.status_code}: {response.text[:200]}"
    _assert_error_envelope(response.status_code, response.json())


def test_approver_lists_approvals(client: httpx.Client, approver_headers: dict) -> None:
    response = client.get("/api/approvals", headers=approver_headers)
    assert response.status_code == 200, f"approvals list failed: {response.text[:300]}"
    body = response.json()
    # ApprovalListResponse contract.
    assert isinstance(body["items"], list)
    assert isinstance(body["total"], int)
    assert isinstance(body["limit"], int)
    assert isinstance(body["offset"], int)
    assert isinstance(body["summary"], dict)
    assert body["summary"], "summary must carry per-status counts (or an ALL fallback)"


# ---------------------------------------------------------------------------
# (h) SSE feed
# ---------------------------------------------------------------------------


def test_sse_first_event_then_close(client: httpx.Client, analyst_headers: dict) -> None:
    """The route accepts a bearer header (or ?token=) and streams SSE frames."""
    with client.stream(
        "GET", "/api/stream", headers=analyst_headers, timeout=3.0
    ) as response:
        assert response.status_code == 200, "SSE endpoint must open, not 5xx"
        content_type = response.headers.get("content-type", "")
        assert content_type.startswith("text/event-stream"), content_type
        first_frame = next(response.iter_text(), "")
    assert isinstance(first_frame, str)
    assert first_frame.strip(), "no SSE frame arrived within the bounded read"


def test_sse_requires_token(client: httpx.Client) -> None:
    """Unauthenticated stream subscribers get the 401 envelope, never a 5xx."""
    response = client.get("/api/stream", timeout=3.0)
    _assert_error_envelope(response.status_code, response.json())
    assert response.status_code == 401
