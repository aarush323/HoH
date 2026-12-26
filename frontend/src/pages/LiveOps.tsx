/**
 * Live Operations (`/`) — LLD §9.2 #1.
 *
 * Header status bar: worker/Kafka readiness (real `/api/ready` checks), the
 * single SSE connection status from `LiveStreamContext`, and the replay
 * Start/Pause control with a rate selector (`POST /api/stream/replay`).
 * The scored stream table is fed exclusively by SSE `risk_scored` events —
 * there is no seeded, random or hardcoded fallback data anywhere.
 * Clicking a row opens the 11-stage Pipeline Trace Inspector, which reads the
 * persisted score traces from `GET /api/customers/{id}/journey`.
 * The right rail surfaces real-time shock / high-risk / hard-stop alerts and
 * links each one to Customer 360.
 */

import { useEffect, useMemo, useRef, useState } from 'react';
import { Link } from 'react-router-dom';
import { useQuery } from '@tanstack/react-query';
import {
  Activity,
  CheckCircle2,
  ChevronRight,
  ClipboardCheck,
  Pause,
  Play,
  Radio,
  Siren,
  ShieldAlert,
  X,
  Zap,
} from 'lucide-react';
import { ApiError } from '../api/http';
import * as api from '../api/endpoints';
import { qk, useReplayControl } from '../api/hooks';
import { useLiveStream, type StreamStatus } from '../realtime/LiveStreamContext';
import type { LiveEvent, StageTrace } from '../api/types';
import { RiskBadge, RiskBar, StageTrailInspector, EmptyState, ErrorBanner, Skeleton } from '../components';

/* ------------------------------------------------------------------ utils */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function asNumber(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function asString(value: unknown): string | null {
  return typeof value === 'string' && value.length > 0 ? value : null;
}

/** Read a property off an untyped JSON payload without `any`. */
function readKey(source: unknown, key: string): unknown {
  if (!isRecord(source) || !(key in source)) return undefined;
  return (source as Record<string, unknown>)[key];
}

function formatClock(iso: string | null | undefined): string {
  if (!iso) return '—';
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '—';
  return date.toLocaleTimeString(undefined, { hour12: false });
}

function formatScore(score: number | null | undefined): string {
  if (score == null) return '—';
  return `${(score * 100).toFixed(1)}%`;
}

/* --------------------------------------------------- readiness (api/ready) */

interface ReadinessView {
  status: 'ready' | 'degraded' | 'loading' | 'unreachable';
  checks: Array<{ name: string; ok: boolean; detail: string }>;
}

function normalizeReadiness(data: unknown): ReadinessView {
  const rawChecks = readKey(data, 'checks');
  const checks: ReadinessView['checks'] = [];
  if (isRecord(rawChecks)) {
    for (const [name, value] of Object.entries(rawChecks)) {
      checks.push({
        name,
        ok: Boolean(readKey(value, 'ok')),
        detail: asString(readKey(value, 'detail')) ?? (readKey(value, 'ok') ? 'ok' : 'unavailable'),
      });
    }
  }
  const status = asString(readKey(data, 'status'));
  return { status: status === 'ready' ? 'ready' : 'degraded', checks };
}

const CHECK_LABELS: Record<string, string> = {
  postgres: 'Postgres',
  cassandra: 'Cassandra',
  redis: 'Redis',
  kafka: 'Kafka',
  ews_bundle: 'EWS Bundle',
  langgraph: 'LangGraph',
};

/* ----------------------------------------------------------- replay control */

const REPLAY_RATES = [1, 2, 5, 10] as const;

/* ------------------------------------------------------- stage trace model */

/** The 11 canonical pipeline stages (LLD §9.2 #1). */
const TRACE_LABELS: Record<string, string> = {
  kafka_ingest: 'Kafka Ingest',
  cassandra_window: 'Cassandra 12w Seek',
  causal_trends: 'Causal Trends',
  rbi_rules: 'RBI Early-Warning Rules',
  lightgbm: 'LightGBM TreeSHAP',
  sequence_window: 'Sequence Window',
  attn_gru: 'AttnGRU',
  meta_stacker: 'Meta-Stacker',
  calibration: 'Platt Calibration',
  policy_gate: 'Policy Gate',
  langgraph_hitl: 'LangGraph HITL',
};

interface NormalizedTrace {
  observationWeek: string | null;
  scoredAt: string | null;
  modelVersion: string | null;
  totalMs: number | null;
  stages: StageTrace[];
  attention: number[];
}

function normalizeStages(raw: unknown): StageTrace[] {
  let list: unknown = raw;
  // Traces may arrive as a JSON string (Cassandra stages_json column).
  if (typeof raw === 'string') {
    try {
      list = JSON.parse(raw);
    } catch {
      return [];
    }
  }
  if (!Array.isArray(list)) return [];
  const stages: StageTrace[] = [];
  for (const entry of list) {
    if (!isRecord(entry)) continue;
    const key = asString(entry.stage) ?? 'stage';
    const ms = asNumber(entry.ms) ?? asNumber(entry.duration_ms) ?? 0;
    const caption = asString(entry.what) ?? asString(entry.label);
    const label = caption ?? TRACE_LABELS[key] ?? key;
    let detail: Record<string, unknown> | undefined;
    if (isRecord(entry.data)) detail = entry.data;
    else if (isRecord(entry.detail)) detail = entry.detail;
    else if (typeof entry.detail === 'string') detail = { summary: entry.detail };
    else if (typeof entry.what === 'string') detail = { summary: entry.what };
    stages.push({ stage: key, label, ms, detail });
  }
  return stages;
}

function normalizeTraces(data: unknown): NormalizedTrace[] {
  let list: unknown = data;
  if (isRecord(data)) list = readKey(data, 'traces');
  if (typeof list === 'string') {
    try {
      list = JSON.parse(list);
    } catch {
      list = [];
    }
  }
  if (!Array.isArray(list)) return [];
  const traces: NormalizedTrace[] = [];
  for (const entry of list) {
    if (!isRecord(entry)) continue;
    traces.push({
      observationWeek: asString(entry.observation_week),
      scoredAt: asString(entry.scored_at),
      modelVersion: asString(entry.model_version),
      totalMs: asNumber(entry.total_ms),
      stages: normalizeStages(entry.stages ?? entry.stages_json ?? []),
      attention: (Array.isArray(entry.attention_weights)
        ? entry.attention_weights
        : Array.isArray(entry.attention_weights_json)
          ? entry.attention_weights_json
          : []
      ).filter((w): w is number => typeof w === 'number'),
    });
  }
  return traces;
}

/* ------------------------------------------------------------------- alerts */

interface AlertItem {
  key: string;
  kind: 'high' | 'shock' | 'stop' | 'failed' | 'approval' | 'executed';
  icon: typeof Siren;
  title: string;
  detail: string;
  event: LiveEvent;
}

function buildAlerts(events: LiveEvent[]): AlertItem[] {
  const alerts: AlertItem[] = [];
  for (const event of events) {
    if (event.type === 'risk_scored') {
      const isHigh = event.risk_tier === 'High';
      const shock = asString(event.shock_type);
      if (isHigh) {
        alerts.push({
          key: `high-${event.event_id}`,
          kind: 'high',
          icon: Zap,
          title: 'High-risk score',
          detail: `${formatScore(event.risk_score ?? null)} · ${event.customer_id ?? 'unknown customer'}`,
          event,
        });
      }
      if (shock) {
        const geo = asString(event.geography_zone);
        alerts.push({
          key: `shock-${event.event_id}`,
          kind: 'shock',
          icon: Siren,
          title: `External shock · ${shock.replaceAll('_', ' ')}`,
          detail: geo ? `${event.customer_id ?? 'unknown customer'} · ${geo}` : event.customer_id ?? 'unknown customer',
          event,
        });
      }
    } else if (event.type === 'hard_stopped') {
      alerts.push({
        key: `stop-${event.event_id}`,
        kind: 'stop',
        icon: ShieldAlert,
        title: 'Policy hard stop',
        detail: `${event.customer_id ?? 'unknown customer'}${event.message ? ` · ${event.message}` : ''}`,
        event,
      });
    } else if (event.type === 'intervention_failed') {
      alerts.push({
        key: `failed-${event.event_id}`,
        kind: 'failed',
        icon: ShieldAlert,
        title: 'Outreach dispatch failed',
        detail: `${event.customer_id ?? 'unknown customer'}${event.message ? ` · ${event.message}` : ''}`,
        event,
      });
    } else if (event.type === 'approval_created') {
      alerts.push({
        key: `approval-${event.event_id}`,
        kind: 'approval',
        icon: ClipboardCheck,
        title: 'Approval required',
        detail: `${event.customer_id ?? 'unknown customer'}${event.method ? ` · ${event.method.replaceAll('_', ' ')}` : ''}${event.risk_tier ? ` · ${event.risk_tier}` : ''}`,
        event,
      });
    } else if (event.type === 'intervention_executed') {
      alerts.push({
        key: `executed-${event.event_id}`,
        kind: 'executed',
        icon: CheckCircle2,
        title: 'Outreach executed',
        detail: `${event.customer_id ?? 'unknown customer'}${event.channel ? ` · ${event.channel}` : ''}`,
        event,
      });
    }
  }
  return alerts.slice(0, 30);
}

const STREAM_META: Record<StreamStatus, { label: string; dot: string }> = {
  open: { label: 'Live', dot: 'ok' },
  connecting: { label: 'Connecting…', dot: 'warn' },
  reconnecting: { label: 'Reconnecting', dot: 'warn' },
  closed: { label: 'Offline', dot: 'err' },
};

/* ======================================================================== */

export default function LiveOps(): React.JSX.Element {
  const { status: streamStatus, events, attempts } = useLiveStream();

  /* Deep readiness — 503 (degraded) is a valid observed state, not a crash. */
  const readiness = useQuery({
    queryKey: qk.health,
    queryFn: async ({ signal }) => {
      try {
        return await api.getReady(signal);
      } catch (err) {
        if (err instanceof ApiError && err.status === 503) {
          return { status: 'degraded', checks: {} };
        }
        throw err;
      }
    },
    refetchInterval: 30_000,
    retry: false,
  });

  const readinessView: ReadinessView = useMemo(() => {
    if (readiness.data !== undefined) return normalizeReadiness(readiness.data);
    if (readiness.isError) return { status: 'unreachable', checks: [] };
    return { status: 'loading', checks: [] };
  }, [readiness.data, readiness.isError]);

  /* Replay control */
  const [rate, setRate] = useState<number>(5);
  const [replayRunning, setReplayRunning] = useState<boolean>(false);
  const [lastAction, setLastAction] = useState<'start' | 'stop' | null>(null);
  const replay = useReplayControl();

  const applyReplay = (action: 'start' | 'stop', nextRate?: number): void => {
    setLastAction(action);
    replay.mutate(
      { action, rate: nextRate ?? rate },
      {
        onSuccess: (data) => {
          const running = readKey(data, 'running');
          setReplayRunning(typeof running === 'boolean' ? running : action === 'start');
        },
        onError: () => setLastAction(null),
      },
    );
  };

  const replayStatusText = asString(readKey(replay.data, 'status'));

  /* Scored stream */
  const scored = useMemo(() => events.filter((e) => e.type === 'risk_scored').slice(0, 100), [events]);
  const alerts = useMemo(() => buildAlerts(events), [events]);

  const [selected, setSelected] = useState<LiveEvent | null>(null);

  return (
    <div>
      <div className="page-head">
        <div>
          <div className="eyebrow">Workspace</div>
          <h1>Live Operations</h1>
          <p className="lede">
            Real-time Kafka → EWS → Agent scoring stream with the 11-stage pipeline inspector and
            shock alert rail. Every row is a live scored event from the replay workers.
          </p>
        </div>
      </div>

      {/* ---------- status + replay bar ---------- */}
      <div className="card tight" style={{ marginBottom: 'var(--space-4)' }}>
        <div className="toolbar" style={{ justifyContent: 'space-between' }}>
          <div className="toolbar" aria-label="System status">
            <span className="status-pill">
              <span className={`status-dot ${STREAM_META[streamStatus].dot}`} aria-hidden />
              <span className="mono">
                SSE {STREAM_META[streamStatus].label}
                {streamStatus === 'reconnecting' && attempts > 0 ? ` (${attempts})` : ''}
              </span>
            </span>
            <span
              className="status-pill"
              title={
                readinessView.checks.length > 0
                  ? readinessView.checks.map((c) => `${c.name}: ${c.detail}`).join(' · ')
                  : undefined
              }
            >
              <span
                className={`status-dot ${readinessView.status === 'ready' ? 'ok' : readinessView.status === 'loading' ? '' : 'err'}`}
                aria-hidden
              />
              Workers&nbsp;
              <span className="mono">
                {readinessView.status === 'loading'
                  ? 'checking…'
                  : readinessView.status === 'ready'
                    ? 'ready'
                    : readinessView.status === 'degraded'
                      ? 'degraded'
                      : 'unreachable'}
              </span>
            </span>
            {readinessView.checks.map((check) => (
              <span key={check.name} className="status-pill" style={{ padding: '4px 9px' }}>
                <span className={`status-dot ${check.ok ? 'ok' : 'err'}`} aria-hidden />
                {CHECK_LABELS[check.name] ?? check.name}
              </span>
            ))}
          </div>

          <div className="toolbar" role="group" aria-label="Replay control">
            <div className="seg" aria-label="Replay rate (events per second)">
              {REPLAY_RATES.map((r) => (
                <button
                  key={r}
                  type="button"
                  className={rate === r ? 'on' : ''}
                  aria-pressed={rate === r}
                  disabled={replay.isPending}
                  onClick={() => {
                    setRate(r);
                    if (replayRunning) applyReplay('start', r);
                  }}
                >
                  {r}/s
                </button>
              ))}
            </div>
            {replayRunning ? (
              <button
                type="button"
                className="btn danger"
                disabled={replay.isPending}
                onClick={() => applyReplay('stop')}
              >
                <Pause size={15} aria-hidden />
                Pause Replay
              </button>
            ) : (
              <button
                type="button"
                className="btn primary"
                disabled={replay.isPending}
                onClick={() => applyReplay('start')}
              >
                <Play size={15} aria-hidden />
                Start Replay
              </button>
            )}
          </div>
        </div>
        <div className="tiny faint" style={{ marginTop: 8 }} aria-live="polite">
          {replay.isPending
            ? `${lastAction === 'stop' ? 'Stopping' : 'Starting'} replay…`
            : replay.isError
              ? `Replay control error: ${replay.error instanceof Error ? replay.error.message : 'request failed'}`
              : replayStatusText
                ? `Replay: ${replayStatusText}`
                : 'Replay idle — start the controlled telemetry replay to stream live scored events.'}
        </div>
      </div>

      {readiness.isError && !(readiness.error instanceof ApiError && readiness.error.status === 503) && (
        <ErrorBanner error={readiness.error} onRetry={() => void readiness.refetch()} title="Readiness check failed" />
      )}

      {/* ---------- stream + alert rail ---------- */}
      <div className="grid" style={{ gridTemplateColumns: 'minmax(0, 2.4fr) minmax(280px, 1fr)', alignItems: 'start' }}>
        <section className="card" aria-label="Live scored stream">
          <div className="card-head">
            <h3>
              <Activity size={15} aria-hidden style={{ display: 'inline', verticalAlign: '-2px', marginRight: 6 }} />
              Scored Stream
            </h3>
            <span className="chip">
              {streamStatus === 'open' ? <span className="live-dot" aria-hidden /> : null}
              <span className="mono">{scored.length}</span>&nbsp;events buffered
            </span>
          </div>

          {streamStatus === 'connecting' || streamStatus === 'reconnecting' ? (
            <div aria-busy="true">
              {[0, 1, 2, 3].map((row) => (
                <Skeleton key={row} h={38} w="100%" style={{ marginBottom: 8, opacity: 1 - row * 0.18 }} />
              ))}
            </div>
          ) : scored.length === 0 ? (
            <EmptyState
              icon={Radio}
              title={streamStatus === 'open' ? 'Connected — waiting for scored events' : 'Stream offline'}
              hint={
                streamStatus === 'open'
                  ? 'The SSE feed is live but no risk_scored events have arrived yet. Start the telemetry replay to push Kafka traffic through the EWS pipeline.'
                  : 'The live SSE feed is not connected. Once the session reconnects, scored events will appear here in real time.'
              }
            />
          ) : (
            <div className="table-wrap">
              <table className="table">
                <caption className="tiny faint" style={{ textAlign: 'left', padding: '8px 14px' }}>
                  Newest first · click a row to inspect the 11-stage pipeline trace
                </caption>
                <thead>
                  <tr>
                    <th scope="col">Time</th>
                    <th scope="col">Customer</th>
                    <th scope="col">Week</th>
                    <th scope="col">Risk</th>
                    <th scope="col">Tier</th>
                    <th scope="col">Shock</th>
                    <th scope="col" aria-label="Open trace" />
                  </tr>
                </thead>
                <tbody>
                  {scored.map((event) => (
                    <tr
                      key={event.event_id}
                      className="click"
                      tabIndex={0}
                      aria-label={`Inspect pipeline trace for ${event.customer_id ?? 'customer'}`}
                      onClick={() => setSelected(event)}
                      onKeyDown={(e) => {
                        if (e.key === 'Enter' || e.key === ' ') {
                          e.preventDefault();
                          setSelected(event);
                        }
                      }}
                    >
                      <td className="mono-cell">{formatClock(event.occurred_at)}</td>
                      <td className="mono-cell">{event.customer_id ?? '—'}</td>
                      <td className="mono-cell">{event.observation_week ?? '—'}</td>
                      <td style={{ minWidth: 120 }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                          <span className="mono" style={{ fontSize: 12.5, minWidth: 48 }}>
                            {formatScore(event.risk_score ?? null)}
                          </span>
                          {typeof event.risk_score === 'number' && (
                            <span style={{ flex: 1, minWidth: 56 }}>
                              <RiskBar value={event.risk_score} tier={event.risk_tier} />
                            </span>
                          )}
                        </div>
                      </td>
                      <td>
                        <RiskBadge tier={event.risk_tier ?? null} />
                      </td>
                      <td>
                        {event.shock_type ? (
                          <span className="chip warn" style={{ fontSize: 11 }}>
                            {event.shock_type.replaceAll('_', ' ')}
                          </span>
                        ) : (
                          <span className="faint tiny">—</span>
                        )}
                      </td>
                      <td className="num">
                        <ChevronRight size={15} aria-hidden style={{ color: 'var(--text-3)' }} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        <section className="card" aria-label="Shock and high-risk alerts">
          <div className="card-head">
            <h3>
              <Siren size={15} aria-hidden style={{ display: 'inline', verticalAlign: '-2px', marginRight: 6 }} />
              Shock &amp; High-Risk Feed
            </h3>
            <span className="chip mono">{alerts.length}</span>
          </div>
          {alerts.length === 0 ? (
            <EmptyState
              icon={Siren}
              title="No alerts yet"
              hint="High-tier scores, external shocks, hard stops and dispatch failures appear here the moment the workers emit them."
            />
          ) : (
            <ul style={{ listStyle: 'none', margin: 0, padding: 0 }}>
              {alerts.map((alert) => (
                <li key={alert.key} style={{ borderBottom: '1px solid var(--border)' }}>
                  <Link
                    to={`/customers/${encodeURIComponent(alert.event.customer_id ?? '')}`}
                    className="menu-item"
                    style={{ alignItems: 'flex-start', padding: '11px 8px' }}
                    aria-label={`${alert.title} — open Customer 360 for ${alert.event.customer_id ?? 'customer'}`}
                  >
                    <span
                      style={{
                        width: 28,
                        height: 28,
                        borderRadius: 8,
                        flex: 'none',
                        display: 'grid',
                        placeItems: 'center',
                        marginTop: 1,
                        background:
                          alert.kind === 'shock'
                            ? 'var(--medium-soft)'
                            : alert.kind === 'high'
                              ? 'var(--high-soft)'
                              : 'var(--surface-2)',
                        color: alert.kind === 'shock' ? 'var(--medium)' : alert.kind === 'high' ? 'var(--high)' : 'var(--text-2)',
                      }}
                    >
                      <alert.icon size={14} aria-hidden />
                    </span>
                    <span style={{ minWidth: 0, flex: 1 }}>
                      <b style={{ display: 'block', fontSize: 13, fontWeight: 550 }}>{alert.title}</b>
                      <span className="tiny" style={{ color: 'var(--text-2)', display: 'block', overflowWrap: 'anywhere' }}>
                        {alert.detail}
                      </span>
                      <span className="tiny faint mono">{formatClock(alert.event.occurred_at)}</span>
                    </span>
                    <ChevronRight size={14} aria-hidden style={{ color: 'var(--text-3)', marginTop: 6 }} />
                  </Link>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>

      {selected && <TraceInspectorDialog event={selected} onClose={() => setSelected(null)} />}
    </div>
  );
}

/* --------------------------------------------------- 11-stage trace dialog */

function TraceInspectorDialog({ event, onClose }: { event: LiveEvent; onClose: () => void }): React.JSX.Element {
  const closeRef = useRef<HTMLButtonElement | null>(null);

  useEffect(() => {
    closeRef.current?.focus();
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === 'Escape') onClose();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);

  const customerId = event.customer_id ?? '';
  const journey = useQuery({
    queryKey: ['journey', customerId],
    queryFn: ({ signal }) => api.getCustomerJourney(customerId, signal),
    enabled: customerId.length > 0,
  });

  const traces = useMemo(() => normalizeTraces(journey.data), [journey.data]);
  const trace = useMemo(() => {
    if (traces.length === 0) return null;
    const week = event.observation_week;
    if (week) {
      const match = traces.find((t) => t.observationWeek === week);
      if (match) return match;
    }
    return traces[0];
  }, [traces, event.observation_week]);

  return (
    <div
      className="modal-backdrop"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div
        className="modal"
        role="dialog"
        aria-modal="true"
        aria-label={`Pipeline trace inspector for ${customerId || 'customer'}`}
        style={{ maxWidth: 720 }}
      >
        <div className="modal-head">
          <div>
            <div className="eyebrow">Pipeline Trace Inspector</div>
            <h3 style={{ marginTop: 4, display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
              <span className="mono" style={{ fontSize: 15 }}>{customerId || 'Unknown customer'}</span>
              <RiskBadge tier={event.risk_tier ?? null} score={event.risk_score ?? null} />
            </h3>
            <p className="tiny faint" style={{ marginTop: 4 }}>
              Week {event.observation_week ?? '—'} · streamed {formatClock(event.occurred_at)}
              {event.correlation_id ? <> · corr <span className="mono">{event.correlation_id}</span></> : null}
            </p>
          </div>
          <button ref={closeRef} type="button" className="icon-btn" aria-label="Close inspector" onClick={onClose}>
            <X size={16} aria-hidden />
          </button>
        </div>

        <div className="modal-body">
          {journey.isError ? (
            <ErrorBanner
              error={journey.error}
              onRetry={() => void journey.refetch()}
              title="Could not load the persisted score trace"
            />
          ) : journey.isLoading ? (
            <div aria-busy="true">
              <Skeleton h={16} w="40%" />
              {[0, 1, 2, 3, 4].map((row) => (
                <Skeleton key={row} h={30} w="100%" style={{ marginTop: 10 }} />
              ))}
            </div>
          ) : trace === null ? (
            <EmptyState
              icon={Activity}
              title="No persisted trace yet"
              hint="The scoring worker has not persisted a stage trace for this customer yet. Traces are written to Cassandra (score_traces_by_customer) with a 90-day TTL when the score completes."
            />
          ) : (
            <>
              <div className="kv" style={{ marginBottom: 16 }}>
                {trace.observationWeek && (
                  <div>
                    <dt>Observation week</dt>
                    <dd>{trace.observationWeek}</dd>
                  </div>
                )}
                {trace.modelVersion && (
                  <div>
                    <dt>Model version</dt>
                    <dd>{trace.modelVersion}</dd>
                  </div>
                )}
                {trace.scoredAt && (
                  <div>
                    <dt>Scored at</dt>
                    <dd>{new Date(trace.scoredAt).toLocaleString()}</dd>
                  </div>
                )}
                {trace.totalMs != null && (
                  <div>
                    <dt>Total pipeline latency</dt>
                    <dd>{trace.totalMs.toFixed(1)} ms</dd>
                  </div>
                )}
              </div>
              <StageTrailInspector stages={trace.stages} totalMs={trace.totalMs ?? undefined} />
            </>
          )}
        </div>

        <div className="modal-foot">
          <Link className="btn" to={`/customers/${encodeURIComponent(customerId)}`} onClick={onClose}>
            Open Customer 360
            <ChevronRight size={14} aria-hidden />
          </Link>
        </div>
      </div>
    </div>
  );
}
