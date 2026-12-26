# ADR-0016: Edge proxy trust, loopback service exposure, and runtime image hardening

## Context

Only the frontend is meant to be a public entry point, but Compose published
Kafka, Cassandra, PostgreSQL, Redis, the API, and worker metrics ports on all
interfaces. The API did not trust the Nginx forwarded headers (so rate limiting
and client logs saw Nginx's container IP), the edge exposed `/metrics` and
leaked nginx/uvicorn version headers, and the backend image shipped compiler
toolchains and build headers into the runtime stage.

## Decision

- Only the frontend publishes a non-loopback port (`3000:80`). Kafka, Cassandra,
  PostgreSQL, Redis, the API, and worker Prometheus ports bind to `127.0.0.1`
  for local operator access and scraping.
- API and worker containers drop all Linux capabilities and enable
  `no-new-privileges`. The frontend waits for the API healthcheck before
  starting.
- Uvicorn runs with `--proxy-headers --forwarded-allow-ips * --no-server-header`;
  this is safe because the API is loopback-published and reachable only
  internally or through the edge. Nginx *overwrites* `X-Forwarded-For` (and
  sets `X-Real-IP`/`X-Forwarded-Proto`) with the socket peer `$remote_addr`
  rather than appending client input, so public callers cannot spoof the first
  forwarded address uvicorn trusts for rate-limit identity and logs.
- `nginx/security-headers.inc` is the single source for `nosniff`,
  `X-Frame-Options`, `Referrer-Policy`, `Permissions-Policy`, and CSP. Every
  location that defines `add_header` re-includes it so nginx header inheritance
  cannot drop security headers. CSP allows self-hosted assets, Google Fonts
  styles/fonts, same-origin WebSocket connections, and blob URLs needed by the
  browser AudioWorklet/worker voice path.
- Nginx disables server tokens, caps request bodies at 4 MB, keeps upstream API
  connections alive (`Connection ""` with `upstream keepalive 32`), marks
  `/assets/` immutable and `/index.html` no-cache, and never proxies `/metrics`
  (exact-location 404).
- `Dockerfile.backend` uses a `deps` stage with gcc/g++/libpq-dev and
  `pip --prefix=/install`, then a slim runtime stage with only `libgomp1` and
  `libpq5`, application source, non-root `appuser`, and no CSV data or compiler
  toolchain. `Dockerfile.frontend` copies the shared header include.

## Consequences

- Host-level exposure matches the intended topology: only the edge is public;
  databases, broker, API, and metrics are loopback-only.
- Rate limiting, logs, and audit attribution see the real client address from
  the edge proxy instead of the proxy container address.
- Security headers and CSP apply consistently across static, API/SSE, and error
  responses without duplicating values per location.
- The backend runtime image no longer contains build toolchains or headers,
  reducing attack surface and image size while keeping LightGBM/torch OpenMP and
  PostgreSQL driver runtime libraries.
- Architecture guards assert loopback bindings, proxy trust flags, capability
  dropping, nginx hardening/headers, the `/metrics` 404, and the multi-stage
  Dockerfile boundary. Compose config validation and `nginx -t` pass; backend
  suite is `345 passed`.
