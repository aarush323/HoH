# Early Signal (HoH v2) — production HA on Kubernetes

This tree replaces the single-host Compose topology with replicated, self-healing
stateful services and a horizontally scalable stateless tier. It is deliberately
plain YAML + kustomize so it applies to any conformant cluster (EKS/GKE/AKS/kind).

```
                    ┌──────────────── ingress-nginx (TLS) ────────────────┐
                    │                    early-signal.example.com          │
                    └───────────────┬─────────────────────────────────────┘
                                    │
                          frontend (2 pods, PDB)
                                    │  /api, /ws
                          api (3–12 pods, HPA, PDB)
                                    │
      ┌──────────────┬──────────────┼───────────────┬──────────────────┐
      │              │              │               │                  │
 PostgreSQL 16    Cassandra 4.1   Kafka (KRaft)   Redis 7          workers
 CNPG 3 instances cass-op 3 nodes 3 brokers      Sentinel 3+3     2× scoring
 RF via WAL       RF=3, 3 racks   RF=3, ISR=2    master+sentinels 2× agent
                                                                  2× dispatch
```

## What is actually HA

| Component | Replicas | Failure tolerance | Notes |
|---|---|---|---|
| API | 3 (HPA → 12) | 2 pods | stateless; readiness gated on deep deps |
| Frontend | 2 | 1 pod | static SPA + proxy |
| Workers | 2 each | 1 pod | consumer group rebalance |
| PostgreSQL | 3 (CNPG) | 1 instance; automatic primary failover | synchronous_commit=on |
| Cassandra | 3 (1/rack) | 1 node at RF=3 | NetworkTopologyStrategy |
| Kafka | 3 brokers | 1 broker at RF=3/ISR=2 | KRaft, no ZooKeeper |
| Redis | 3 redis + 3 sentinel | 1 master failover | `rfr-` service tracks master |

LangGraph checkpoint rows live in PostgreSQL and are written per superstep, so an
API/worker pod killed mid-case resumes from the last checkpoint (`ainvoke(None)`);
duplicate `risk.scored` deliveries replay the persisted interrupt instead of
re-running the LLM.

## Prerequisites

Install the operators **before** applying this tree (versions current at the time
of writing; check upstream release notes):

```bash
# Strimzi (KRaft + KafkaNodePool) — needs >= 0.44
kubectl create namespace kafka --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f https://github.com/strimzi/strimzi-kafka-operator/releases/download/0.45.0/strimzi-cluster-operator-0.45.0.yaml -n kafka

# CloudNativePG
kubectl apply --server-side -f https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.25/releases/cnpg-1.25.0.yaml

# cass-operator
kubectl apply -k "github.com/k8ssandra/cass-operator/config/deployments/overlays/oss?ref=v1.22.1"

# Spotahome RedisFailover (archived but CRDs remain usable)
kubectl apply -f https://raw.githubusercontent.com/spotahome/redis-operator/master/example/operator/all-redis-operator-resources.yaml
```

Ingress + cert-manager (or replace `app/ingress.yaml` with your own controller).

## Secrets (create before first rollout)

```bash
kubectl apply -f secrets/backend-secrets.example.yaml   # then replace values
kubectl -n early-signal create secret generic backend-secrets \
  --from-literal=jwt_secret="$(openssl rand -hex 32)" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n early-signal create secret generic redis-auth \
  --from-literal=password="$(openssl rand -hex 24)" --dry-run=client -o yaml | kubectl apply -f -
# optional providers (absent => explicit SIMULATED executor results)
kubectl -n early-signal create secret generic backend-provider-secrets \
  --from-literal=GROQ_API_KEY=... --from-literal=CEREBRAS_API_KEY=...
```

Operator-generated secrets (do not create): `early-signal-pg-app`,
`early-signal-cassandra-superuser`, `early-signal-app` (KafkaUser password),
`early-signal-kafka-cluster-ca-cert` (CA bundle mounted at `/etc/kafka/tls`).

## Deploy

```bash
kustomize edit set image earlysignal-backend=ghcr.io/org/earlysignal-backend:v2.0.0
kustomize edit set image earlysignal-frontend=ghcr.io/org/earlysignal-frontend:v2.0.0
kubectl apply -k deploy/kubernetes
```

Wait for the stateful layers, then re-run the migration Job if it started too
early (it retries with backoff for up to 30 minutes, then fails visibly):

```bash
kubectl -n early-signal wait --for=condition=Ready cluster/early-signal-pg --timeout=15m
kubectl -n early-signal get cassandradatacenter dc1 -o jsonpath='{.status.cassandraOperatorProgress}'
kubectl -n early-signal get kafka early-signal-kafka -o jsonpath='{.status.conditions}'
kubectl -n early-signal logs job/early-signal-migrate
kubectl -n early-signal rollout status deploy/api deploy/frontend
```

Verify the checks the platform relies on:

```bash
kubectl -n early-signal exec deploy/api -- python - <<'PY'
import urllib.request, json
print(json.dumps(json.load(urllib.request.urlopen("http://localhost:8000/api/ready")), indent=2))
PY
# Model identity is exposed on /metrics
kubectl -n early-signal exec deploy/api -- \
  python -c "import urllib.request;print([l for l in urllib.request.urlopen('http://localhost:8000/metrics').read().decode().splitlines() if 'model_info' in l])"
```

## Scaling model (read before raising replicas)

- **Workers are partition-bound.** 6 partitions per hot topic → at most 6 useful
  consumers per group. Raise partitions (KafkaTopic) before raising worker
  replicas; rebalancing is online but changes key→partition mapping for new keys.
- **API pods are memory-bound by the model.** Each pod loads LightGBM + the
  Attention-GRU (~1–1.5 GiB RSS after first score). HPA targets 70% CPU with a
  3-pod floor; the request/limit (500m/2Gi) assumes `EWS_INFERENCE_MAX_CONCURRENCY=8`.
  Raise concurrency and limits together, never one without the other.
- **Postgres connections = pods × pools.** API pool 10+20 overflow, LangGraph pool
  10, workers 10+20 each. With 12 API pods that is ~360 potential connections;
  `max_connections=300` is sized for the default 3–6 API pods. If you scale the
  API past 6, either lower `POSTGRES_POOL_SIZE` per pod or add PgBouncer in
  *session* mode for the OLTP paths — never transaction mode for the checkpointer.
- **Cassandra RF=3 on 3 racks tolerates one rack/AZ loss.** Adding nodes means
  adding racks, not just pods; RF stays 3 until you have ≥4 racks and choose RF=4.
- **Kafka broker loss** is absorbed by ISR=2 (acks=all). With 2 of 3 brokers down
  the affected partitions go read-only for producers by design (no data loss).

## Failure drills

| Kill | Expected |
|---|---|
| 1 API pod | zero failed requests (PDB 2, maxUnavailable 0) |
| PG primary | CNPG promotes a standby; API readiness flaps, workers retry |
| Kafka broker | producer retries; consumer group rebalances; no offset loss |
| Cassandra node | RF=3 quorum for CL=QUORUM; repair job still required after long outage |
| Redis master | sentinel promotes; `rfr-` service endpoint follows |
| agent-worker during HITL | case resumes on redelivery from checkpoint; no double interrupt |

## Model lifecycle

The artifact bundle is immutable per release. Promotion is explicit:

```bash
kubectl -n early-signal run promote --rm -it --restart=Never \
  --image=ghcr.io/org/earlysignal-backend:v2.0.0 -- \
  python scripts/promote_model.py --actor "$USER" --notes "weekly retrain"
```

Startup verifies `artifacts/manifest.json` (SHA256 per file) because
`EWS_REQUIRE_ARTIFACT_MANIFEST=true`; a corrupted or partially-mounted volume
fails readiness instead of silently serving wrong weights.

## Known limitations

- Single cluster / single region. Cross-region requires async PG replication or a
  managed global database; Cassandra multi-DC needs a second `CassandraDatacenter`.
- No service mesh. mTLS and retries are per-client (circuit breakers in-process);
  add Linkerd/Istio if you need uniform mTLS and L7 telemetry.
- The `standard` StorageClass is a placeholder; use zone-redundant SSD classes.
- Backups: enable CNPG Barman to object storage (blocked-out block in
  `data/postgres/postgres-cluster.yaml`); Cassandra backups need Medusa or
  `nodetool snapshot` CronJobs; Kafka is replayable from `telemetry.weekly.raw`.
