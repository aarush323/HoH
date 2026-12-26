# ADR-0014: Production hardening, latency, and throughput boundaries

## Context

The platform needed production-grade abuse protection and latency hardening
without introducing parallel configuration or hidden fallbacks:

- API routes had no active rate limiting despite existing Settings budgets.
- JWT creation/decoding ignored `JWT_ALGORITHM`; production auth could fall
  back to demo seeds or silently accept deleted accounts when the user
  directory was unavailable.
- SSE broadcast serialized per subscriber and delivered local Redis echoes back
  to the publishing process, while the hub only attached Redis after the first
  broadcast.
- Customer detail/journey issued independent reads sequentially; synchronous
  transaction intelligence ran on the event loop; ML startup loaded the
  training panel CSV solely to warm inference.
- Kafka producer compression and worker fetch/poll tuning were hardcoded or
  unavailable through canonical Settings.

## Decision

- `src/api/rate_limit.py` is the single HTTP rate-limit module. It resolves
  auth/default/what-if scopes, exempts probes/docs/metrics/preflight, uses
  verified JWT subjects for authenticated identity (peer host for auth routes
  and unverified requests), stores shared fixed windows in Redis via one atomic
  Lua script (`RedisClient.increment_window`), and falls back to a strictly
  bounded in-process `OrderedDict` window. Middleware order is correlation ->
  CORS -> rate limit -> routes so 429 envelopes keep correlation and CORS
  headers.
- `src/api/auth.py` honors `Settings.jwt_algorithm`; RS256 requires a valid PEM
  private key at Settings validation and verifies with a cached derived public
  key. Password verification caches dev hashes/passlib contexts and uses direct
  bcrypt when installed. Production auth fails closed with 503 for unavailable
  user directory and 401 for missing accounts; demo mode retains seed behavior.
- SSE queues a single preformatted frame per broadcast, suppresses local echo
  delivery with a bounded fingerprint deque, and starts the hub lazily from
  `/api/stream`.
- API hot paths gather independent reads concurrently and offload synchronous
  analysis via `call_maybe_async`. EWS warmup runs synthetic sequence/booster
  inference with `num_threads=1` instead of loading the training panel.
- Kafka compression and consumer fetch/session/max-poll settings live in
  `Settings`, `.env.example`, `IdempotentProducer`/`KafkaWorker`, and replay CLI.

## Consequences

- One canonical limiter/middleware and one atomic Redis counting path; 429s are
  standard API error envelopes with standard rate headers and CORS exposure.
- Auth algorithm selection is real and fail-closed production behavior is
  explicit; demo workflows remain unchanged.
- Lower SSE fan-out allocations and duplicate deliveries, lower API/ML startup
  blocking, and Settings-tunable Kafka throughput/backpressure.
- Architecture guards forbid training-panel loading in ML service startup,
  hardcoded HS256 decode, duplicate rate-limit wiring, and non-atomic Redis
  increment logic.
- Tests cover limiter scopes/identity/windows/Redis fallback, bounded local
  state, RS256/HS512 validation, bcrypt, SSE echo dedupe/preformatted frames,
  Kafka tuning forwarding, synthetic warmup, sync offload, and production auth
  fail-closed contracts.
