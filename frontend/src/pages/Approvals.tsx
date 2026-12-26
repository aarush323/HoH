/**
 * Approvals & Audit (`/approvals`) — LLD §9.2 #4.
 *
 * Human-in-the-loop queue with real per-status counts, split reviewer modal
 * (ML drivers, counterfactual relief, editable outreach copy, explicit
 * confirmation), reject with mandatory reason, retry for FAILED cases,
 * Launch Voice Studio for approved voice cases, and the immutable audit log.
 *
 * Every number comes from the API; failures always surface inline.
 */

import { useCallback, useEffect, useMemo, useState } from 'react';
import { createPortal } from 'react-dom';
import { Link, useNavigate } from 'react-router-dom';
import {
  ArrowLeft,
  ArrowRight,
  CheckCircle2,
  ChevronRight,
  ClipboardCheck,
  Clock,
  FileText,
  Mic,
  Phone,
  RotateCcw,
  ShieldAlert,
  ShieldCheck,
  X,
  XCircle,
} from 'lucide-react';
import type {
  ApprovalStatusFilter,
  AuditEvent,
  Intervention,
  InterventionMethod,
  InterventionStatus,
} from '../api/types';
import {
  useApprovals,
  useApprove,
  useAudit,
  useCustomer,
  useReject,
  useRetry,
  useVoiceSessionCreate,
} from '../api/hooks';
import { useAuth } from '../auth/AuthContext';
import {
  ConfirmDialog,
  EmptyState,
  ErrorBanner,
  RiskBadge,
  ShapWaterfall,
  Skeleton,
  StatusBadge,
  Tabs,
  formatPct,
  statusLabel,
  type TabItem,
} from '../components';

/* ------------------------------------------------------------------ labels */

const STATUS_TABS: ApprovalStatusFilter[] = [
  'PENDING_APPROVAL',
  'APPROVED',
  'IN_PROGRESS',
  'EXECUTED',
  'FAILED',
  'REJECTED',
  'HARD_STOPPED',
  'ALL',
];

const STATUS_TAB_LABEL: Record<ApprovalStatusFilter, string> = {
  PENDING_APPROVAL: 'Pending Approval',
  APPROVED: 'Approved',
  IN_PROGRESS: 'In Progress',
  EXECUTED: 'Executed',
  FAILED: 'Failed',
  REJECTED: 'Rejected',
  HARD_STOPPED: 'Hard-Stopped',
  ALL: 'All',
};

const METHOD_LABELS: Record<InterventionMethod, string> = {
  payment_holiday: 'Payment Holiday',
  restructuring: 'Restructuring',
  financial_counseling: 'Financial Counseling',
  rm_call: 'RM Call',
  monitor_only: 'Monitor Only',
};

const METHODS: InterventionMethod[] = [
  'payment_holiday',
  'restructuring',
  'financial_counseling',
  'rm_call',
  'monitor_only',
];

function methodLabel(method: string | null | undefined): string {
  if (!method) return '—';
  return METHOD_LABELS[method as InterventionMethod] ?? method.replaceAll('_', ' ');
}

function channelLabel(channel: string | null | undefined): string {
  if (!channel) return '—';
  const labels: Record<string, string> = {
    voice: 'Voice call',
    whatsapp: 'WhatsApp',
    email: 'Email',
    none: 'No outreach',
  };
  return labels[channel] ?? channel;
}

function formatWeek(week: string | null | undefined): string {
  if (!week) return '—';
  return week.slice(0, 10);
}

function formatDateTime(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return date.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
  });
}

function riskPct(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return '—';
  return formatPct(value);
}

function riskDelta(before: number | null | undefined, after: number | null | undefined): number | null {
  if (before == null || after == null || !Number.isFinite(before) || !Number.isFinite(after)) return null;
  return (after - before) * 100;
}

function DeltaValue({ before, after }: { before: number | null | undefined; after: number | null | undefined }): React.JSX.Element {
  const delta = riskDelta(before, after);
  if (delta == null) return <span className="faint">—</span>;
  const points = Math.abs(delta);
  const down = delta < 0;
  return (
    <span
      className="mono"
      style={{ fontWeight: 600, color: down ? 'var(--low)' : delta > 0 ? 'var(--high)' : 'var(--text-2)' }}
    >
      {down ? '▼ −' : delta > 0 ? '▲ +' : '· '}
      {points.toFixed(1)}pp
    </span>
  );
}

/* ------------------------------------------------------------ queue table */

function SkeletonRows({ cols }: { cols: number }): React.JSX.Element {
  return (
    <>
      {Array.from({ length: 5 }, (_, row) => (
        <tr key={row} aria-hidden>
          {Array.from({ length: cols }, (_, col) => (
            <td key={col}>
              <Skeleton className="text" w={col === 0 ? '70%' : '55%'} style={{ margin: 0 }} />
            </td>
          ))}
        </tr>
      ))}
    </>
  );
}

function CompactPager({
  offset,
  limit,
  total,
  onChange,
}: {
  offset: number;
  limit: number;
  total: number;
  onChange: (nextOffset: number) => void;
}): React.JSX.Element | null {
  if (total <= 0) return null;
  const from = Math.min(total, offset + 1);
  const to = Math.min(total, offset + limit);
  return (
    <div className="toolbar" style={{ justifyContent: 'space-between', marginTop: 14 }}>
      <span className="small muted">
        Showing <b className="tabular">{from}</b>–<b className="tabular">{to}</b> of{' '}
        <b className="tabular">{total}</b>
      </span>
      <div className="toolbar">
        <button type="button" className="btn sm" disabled={offset === 0} onClick={() => onChange(Math.max(0, offset - limit))}>
          <ArrowLeft size={13} aria-hidden />
          Previous
        </button>
        <button type="button" className="btn sm" disabled={to >= total} onClick={() => onChange(offset + limit)}>
          Next
          <ArrowRight size={13} aria-hidden />
        </button>
      </div>
    </div>
  );
}

/* ---------------------------------------------------------------- queue view */

function QueueView({
  status,
  onStatusChange,
  onReview,
}: {
  status: ApprovalStatusFilter;
  onStatusChange: (status: ApprovalStatusFilter) => void;
  onReview: (item: Intervention) => void;
}): React.JSX.Element {
  const LIMIT = 20;
  const [offset, setOffset] = useState(0);

  const query = useApprovals({ status, limit: LIMIT, offset });
  const data = query.data;
  const items = data?.items ?? [];
  const summary = data?.summary;

  const tabs = useMemo<TabItem[]>(
    () =>
      STATUS_TABS.map((key) => {
        const count = summary?.[key];
        return { id: key, label: STATUS_TAB_LABEL[key], count: typeof count === 'number' ? count : undefined };
      }),
    [summary],
  );

  return (
    <div>
      <Tabs
        items={tabs}
        active={status}
        onChange={(id) => {
          setOffset(0);
          onStatusChange(id as ApprovalStatusFilter);
        }}
        ariaLabel="Intervention status filters"
      />

      <div style={{ marginTop: 18 }}>
        {query.isError && (
          <ErrorBanner error={query.error} onRetry={() => void query.refetch()} title="Approvals request failed" />
        )}

        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th>Customer</th>
                <th>Week</th>
                <th>Status</th>
                <th>Recommended</th>
                <th>Channel</th>
                <th>Relief impact</th>
                <th>Stress</th>
                <th style={{ textAlign: 'right' }}>Action</th>
              </tr>
            </thead>
            <tbody>
              {query.isLoading ? (
                <SkeletonRows cols={8} />
              ) : items.length === 0 ? (
                <tr>
                  <td colSpan={8}>
                    <EmptyState
                      icon={ClipboardCheck}
                      title={status === 'ALL' ? 'No intervention cases yet' : `No ${STATUS_TAB_LABEL[status].toLowerCase()} cases`}
                      hint="Cases are created by the EWS scoring pipeline and appear here as soon as the agentic workflow reaches a decision."
                    />
                  </td>
                </tr>
              ) : (
                items.map((item) => (
                  <tr key={item.id} className="click" onClick={() => onReview(item)}>
                    <td>
                      <Link
                        to={`/customers/${encodeURIComponent(item.customer_id)}`}
                        className="mono"
                        style={{ fontWeight: 600, color: 'var(--accent)' }}
                        onClick={(e) => e.stopPropagation()}
                      >
                        {item.customer_id}
                      </Link>
                      <span className="row-sub">Case #{item.id}</span>
                    </td>
                    <td className="mono-cell">{formatWeek(item.observation_week)}</td>
                    <td>
                      <StatusBadge status={item.status} />
                      {item.hard_stop_reason && (
                        <span className="row-sub" title={item.hard_stop_reason}>
                          {item.hard_stop_reason}
                        </span>
                      )}
                    </td>
                    <td>
                      <span style={{ fontWeight: 550 }}>{methodLabel(item.recommended_method)}</span>
                    </td>
                    <td>
                      <span className="small muted" style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                        {item.channel === 'voice' ? <Phone size={13} aria-hidden /> : <FileText size={13} aria-hidden />}
                        {channelLabel(item.channel)}
                      </span>
                    </td>
                    <td>
                      {item.counterfactual_risk_before != null && item.counterfactual_risk_after != null ? (
                        <div>
                          <span className="mono tiny">
                            {riskPct(item.counterfactual_risk_before)} → {riskPct(item.counterfactual_risk_after)}
                          </span>
                          <span className="row-sub">
                            <DeltaValue before={item.counterfactual_risk_before} after={item.counterfactual_risk_after} />
                          </span>
                        </div>
                      ) : (
                        <span className="faint small">—</span>
                      )}
                    </td>
                    <td>
                      <span className="small">{item.stress_type ? item.stress_type.replaceAll('_', ' ') : '—'}</span>
                      {item.severity && <span className="row-sub">{item.severity}</span>}
                    </td>
                    <td style={{ textAlign: 'right' }}>
                      <button
                        type="button"
                        className="btn sm"
                        onClick={(e) => {
                          e.stopPropagation();
                          onReview(item);
                        }}
                      >
                        {item.status === 'PENDING_APPROVAL' ? 'Review' : 'Open'}
                        <ChevronRight size={13} aria-hidden />
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        <CompactPager
          offset={offset}
          limit={LIMIT}
          total={data?.total ?? items.length}
          onChange={setOffset}
        />
      </div>
    </div>
  );
}

/* ----------------------------------------------------------------- audit view */

function AuditView(): React.JSX.Element {
  const LIMIT = 50;
  const [offset, setOffset] = useState(0);
  const query = useAudit({ limit: LIMIT, offset });
  const data = query.data;
  const items = data?.items ?? [];
  const statusCounts = data?.outcomes?.status_counts;

  return (
    <div>
      {query.isError && (
        <ErrorBanner error={query.error} onRetry={() => void query.refetch()} title="Audit log request failed" />
      )}

      {statusCounts && Object.keys(statusCounts).length > 0 && (
        <div className="card flat tight" style={{ marginBottom: 16 }}>
          <div className="stat-label" style={{ marginBottom: 10 }}>
            <ShieldCheck size={14} aria-hidden />
            Outcome summary
          </div>
          <div className="toolbar">
            {Object.entries(statusCounts).map(([key, count]) => (
              <span key={key} className="chip" title={`${key}: ${count}`}>
                {(() => {
                  try {
                    return statusLabel(key as InterventionStatus);
                  } catch {
                    return key.replaceAll('_', ' ');
                  }
                })()}
                <b className="mono">{count}</b>
              </span>
            ))}
          </div>
        </div>
      )}

      <div className="table-wrap">
        <table className="table">
          <thead>
            <tr>
              <th>When</th>
              <th>Entity</th>
              <th>Action</th>
              <th>Actor</th>
              <th>Correlation</th>
              <th>Payload</th>
            </tr>
          </thead>
          <tbody>
            {query.isLoading ? (
              <SkeletonRows cols={6} />
            ) : items.length === 0 ? (
              <tr>
                <td colSpan={6}>
                  <EmptyState
                    icon={FileText}
                    title="No audit events yet"
                    hint="Every state transition and approval decision writes an immutable row here."
                  />
                </td>
              </tr>
            ) : (
              items.map((event: AuditEvent) => (
                <tr key={event.id}>
                  <td className="mono-cell" style={{ whiteSpace: 'nowrap' }}>
                    {formatDateTime(event.created_at)}
                  </td>
                  <td>
                    <span className="badge neutral">{event.entity_type}</span>
                    <span className="row-sub mono">#{event.entity_id}</span>
                  </td>
                  <td>
                    <span className="badge accent">{event.action}</span>
                  </td>
                  <td>
                    <span className="small mono">{event.actor_id ?? 'system'}</span>
                    {event.actor_role && <span className="row-sub">{event.actor_role}</span>}
                  </td>
                  <td className="mono-cell" title={event.correlation_id ?? undefined}>
                    {event.correlation_id ? `${event.correlation_id.slice(0, 8)}…` : '—'}
                  </td>
                  <td>
                    <span className="mono tiny faint" style={{ display: 'block', maxWidth: 320, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={event.payload ? JSON.stringify(event.payload) : undefined}>
                      {event.payload ? JSON.stringify(event.payload) : '—'}
                    </span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      <CompactPager offset={offset} limit={LIMIT} total={data?.total ?? items.length} onChange={setOffset} />
    </div>
  );
}

/* -------------------------------------------------------------- reviewer modal */

type ConfirmKind = 'approve' | 'reject' | 'retry';

interface Notice {
  tone: 'ok' | 'warn';
  text: string;
}

function ReviewerModal({
  intervention,
  onClose,
  onNotice,
}: {
  intervention: Intervention;
  onClose: () => void;
  onNotice: (notice: Notice) => void;
}): React.JSX.Element {
  const { hasRole } = useAuth();
  const navigate = useNavigate();
  const canApprove = hasRole('APPROVER');

  const detail = useCustomer(intervention.customer_id);
  const approve = useApprove();
  const reject = useReject();
  const retry = useRetry();
  const voiceCreate = useVoiceSessionCreate();

  const initialMethod = (intervention.recommended_method ?? 'payment_holiday') as InterventionMethod;
  const [method, setMethod] = useState<InterventionMethod>(initialMethod);
  const [message, setMessage] = useState(intervention.outreach_message ?? '');
  const [note, setNote] = useState('');
  const [rejectReason, setRejectReason] = useState('');
  const [formError, setFormError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<unknown>(null);
  const [confirm, setConfirm] = useState<ConfirmKind | null>(null);

  const busy =
    approve.isPending || reject.isPending || retry.isPending || voiceCreate.isPending;

  const methods = useMemo<InterventionMethod[]>(() => {
    const eligible = (intervention.eligible_methods ?? []).filter((m): m is InterventionMethod =>
      METHODS.includes(m as InterventionMethod),
    );
    return [...new Set<InterventionMethod>([initialMethod, ...eligible, ...METHODS])];
  }, [intervention.eligible_methods, initialMethod]);

  const drivers = detail.data?.shap ?? [];
  const score = detail.data?.score;
  const compliance = detail.data?.compliance;
  const hasHardStop =
    compliance?.fraud_flag || compliance?.legal_npa_flag || compliance?.existing_restructuring || compliance?.kyc_lapsed;

  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === 'Escape' && !confirm) onClose();
    };
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, [confirm, onClose]);

  const resetActions = useCallback(() => {
    setConfirm(null);
    setFormError(null);
    setActionError(null);
  }, []);

  const requestApprove = (): void => {
    setFormError(null);
    setActionError(null);
    setConfirm('approve');
  };

  const requestReject = (): void => {
    setFormError(null);
    setActionError(null);
    if (!rejectReason.trim()) {
      setFormError('A rejection reason is required so the decision is auditable.');
      return;
    }
    setConfirm('reject');
  };

  const requestRetry = (): void => {
    setFormError(null);
    setActionError(null);
    setConfirm('retry');
  };

  const confirmAction = async (): Promise<void> => {
    if (!confirm) return;
    setActionError(null);
    try {
      let result;
      if (confirm === 'approve') {
        const body: { edited_message?: string; edited_method?: InterventionMethod; note?: string } = {};
        const trimmedMessage = message.trim();
        if (trimmedMessage && trimmedMessage !== (intervention.outreach_message ?? '').trim()) {
          body.edited_message = trimmedMessage;
        }
        if (method !== initialMethod) body.edited_method = method;
        if (note.trim()) body.note = note.trim();
        result = await approve.mutateAsync({ id: intervention.id, body });
      } else if (confirm === 'reject') {
        result = await reject.mutateAsync({ id: intervention.id, reason: rejectReason.trim() });
      } else {
        result = await retry.mutateAsync({ id: intervention.id });
      }

      const label = confirm === 'approve' ? 'Approved' : confirm === 'reject' ? 'Rejected' : 'Retried';
      if (result.resume_error) {
        onNotice({
          tone: 'warn',
          text: `${label} case #${intervention.id}, but workflow resume reported: ${result.resume_error}`,
        });
      } else if (confirm === 'approve' && intervention.channel !== 'voice' && !result.dispatched) {
        onNotice({
          tone: 'warn',
          text: `${label} case #${intervention.id}, but the dispatch event was not published. Check Kafka connectivity and retry.`,
        });
      } else {
        onNotice({ tone: 'ok', text: `${label} case #${intervention.id} (${intervention.customer_id}).` });
      }
      resetActions();
      onClose();
    } catch (err) {
      setActionError(err);
      setConfirm(null);
    }
  };

  const launchVoice = async (): Promise<void> => {
    setActionError(null);
    try {
      const created = await voiceCreate.mutateAsync({ interventionId: intervention.id });
      sessionStorage.setItem(`es.voice.ws_token.${created.session_id}`, created.ws_token);
      navigate(`/voice/${encodeURIComponent(created.session_id)}?token=${encodeURIComponent(created.ws_token)}`);
    } catch (err) {
      setActionError(err);
    }
  };

  const isPending = intervention.status === 'PENDING_APPROVAL';
  const isFailed = intervention.status === 'FAILED';
  const isApproved = intervention.status === 'APPROVED';

  return createPortal(
    <div
      className="modal-backdrop"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget && !busy && !confirm) onClose();
      }}
    >
      <div
        className="modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby="reviewer-title"
        style={{ maxWidth: 760 }}
      >
        <div className="modal-head">
          <div>
            <div className="eyebrow">Case #{intervention.id}</div>
            <h3 id="reviewer-title" style={{ marginTop: 4, display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
              {intervention.customer_id}
              <StatusBadge status={intervention.status} />
            </h3>
            <div className="toolbar" style={{ marginTop: 8 }}>
              <span className="chip">
                <Clock size={12} aria-hidden />
                Week {formatWeek(intervention.observation_week)}
              </span>
              <span className="chip">
                {intervention.channel === 'voice' ? <Phone size={12} aria-hidden /> : <FileText size={12} aria-hidden />}
                {channelLabel(intervention.channel)}
              </span>
              {intervention.stress_type && (
                <span className="chip">{intervention.stress_type.replaceAll('_', ' ')}</span>
              )}
            </div>
          </div>
          <button type="button" className="icon-btn" aria-label="Close reviewer" onClick={onClose} disabled={busy}>
            <X size={16} aria-hidden />
          </button>
        </div>

        <div className="modal-body">
          {actionError != null && (
            <ErrorBanner error={actionError} title="Decision failed" onRetry={undefined} />
          )}
          {detail.isError && (
            <ErrorBanner error={detail.error} title="Customer context unavailable" onRetry={() => void detail.refetch()} />
          )}

          {intervention.hard_stop_reason && (
            <div className="error-banner" role="alert">
              <ShieldAlert size={16} aria-hidden />
              <div className="msg">
                <b>Policy hard stop.</b> {intervention.hard_stop_reason}
              </div>
            </div>
          )}

          <div className="grid g2" style={{ gap: 14 }}>
            <div className="card flat tight">
              <div className="stat-label">
                <ShieldCheck size={14} aria-hidden />
                Counterfactual relief
              </div>
              <div style={{ display: 'flex', alignItems: 'baseline', gap: 10, marginTop: 8, flexWrap: 'wrap' }}>
                <span className="mono" style={{ fontSize: 22, fontWeight: 650 }}>
                  {riskPct(intervention.counterfactual_risk_before)}
                </span>
                <span className="faint" aria-hidden>→</span>
                <span
                  className="mono"
                  style={{
                    fontSize: 22,
                    fontWeight: 650,
                    color:
                      intervention.counterfactual_risk_after != null &&
                      intervention.counterfactual_risk_before != null &&
                      intervention.counterfactual_risk_after < intervention.counterfactual_risk_before
                        ? 'var(--low)'
                        : 'var(--text)',
                  }}
                >
                  {riskPct(intervention.counterfactual_risk_after)}
                </span>
                <DeltaValue before={intervention.counterfactual_risk_before} after={intervention.counterfactual_risk_after} />
              </div>
              <div className="tiny faint" style={{ marginTop: 6 }}>
                Projected calibrated default probability before and after the recommended relief offer.
              </div>
              {intervention.counterfactual_summary && (
                <p className="small muted" style={{ marginTop: 10 }}>
                  {intervention.counterfactual_summary}
                </p>
              )}
            </div>

            <div className="card flat tight">
              <div className="stat-label">
                <ClipboardCheck size={14} aria-hidden />
                Live EWS score
              </div>
              {detail.isLoading ? (
                <Skeleton h={44} w="60%" style={{ marginTop: 10 }} />
              ) : score ? (
                <>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginTop: 8 }}>
                    <span className="mono" style={{ fontSize: 24, fontWeight: 650 }}>
                      {riskPct(score.risk_score)}
                    </span>
                    <RiskBadge tier={score.risk_tier} />
                  </div>
                  <div className="kv" style={{ marginTop: 10, gridTemplateColumns: '1fr' }}>
                    <div>
                      <dt>Model</dt>
                      <dd>{score.model_version ?? '—'}</dd>
                    </div>
                    <div>
                      <dt>lg prob</dt>
                      <dd>{riskPct(score.lgb_prob)}</dd>
                    </div>
                    <div>
                      <dt>gru prob</dt>
                      <dd>{riskPct(score.gru_prob)}</dd>
                    </div>
                  </div>
                </>
              ) : (
                <p className="small faint" style={{ marginTop: 10 }}>
                  No persisted score is available for this customer.
                </p>
              )}
              {hasHardStop && (
                <div style={{ marginTop: 10 }}>
                  <span className="badge high">
                    <ShieldAlert size={11} aria-hidden />
                    Compliance hard stop active
                  </span>
                </div>
              )}
            </div>
          </div>

          {intervention.stress_narrative && (
            <div className="card flat tight" style={{ marginTop: 14 }}>
              <div className="stat-label" style={{ marginBottom: 8 }}>Stress diagnosis</div>
              <p className="small muted">{intervention.stress_narrative}</p>
            </div>
          )}

          <div style={{ marginTop: 16 }}>
            <div className="section-head" style={{ marginBottom: 10 }}>
              <div>
                <h3>ML risk drivers</h3>
                <p>Top additive log-odds contributors from the customer&apos;s latest score.</p>
              </div>
            </div>
            {detail.isLoading ? (
              <Skeleton className="block" />
            ) : drivers.length > 0 ? (
              <ShapWaterfall factors={drivers} max={6} />
            ) : (
              <p className="small faint">No attribution data available for this customer.</p>
            )}
          </div>

          <hr className="divider" />

          <div className="grid g2" style={{ gap: 14 }}>
            <div className="field">
              <label htmlFor="reviewer-method">Outreach method</label>
              {canApprove && isPending ? (
                <select
                  id="reviewer-method"
                  className="select"
                  value={method}
                  onChange={(e) => setMethod(e.target.value as InterventionMethod)}
                  disabled={busy}
                >
                  {methods.map((m) => (
                    <option key={m} value={m}>
                      {methodLabel(m)}
                    </option>
                  ))}
                </select>
              ) : (
                <div className="input" aria-readonly="true">
                  {methodLabel(intervention.recommended_method)}
                </div>
              )}
              {intervention.eligible_methods && intervention.eligible_methods.length > 0 && (
                <span className="hint">
                  Eligible: {intervention.eligible_methods.map((m) => methodLabel(m)).join(' · ')}
                </span>
              )}
            </div>
            <div className="field">
              <label htmlFor="reviewer-note">Approval note (optional)</label>
              <input
                id="reviewer-note"
                className="input"
                value={note}
                onChange={(e) => setNote(e.target.value)}
                placeholder="Context for the audit log…"
                disabled={!canApprove || !isPending || busy}
              />
            </div>
          </div>

          <div className="field" style={{ marginTop: 14 }}>
            <label htmlFor="reviewer-message">Outreach script</label>
            <textarea
              id="reviewer-message"
              className="textarea"
              rows={5}
              value={message}
              onChange={(e) => setMessage(e.target.value)}
              placeholder="The outreach message queued for the customer…"
              disabled={!canApprove || !isPending || busy}
            />
            <span className="hint">
              Edits are persisted with the approval and sent to the dispatch worker. {message.length} characters.
            </span>
          </div>

          {isPending && canApprove && (
            <div className="field" style={{ marginTop: 14 }}>
              <label htmlFor="reviewer-reason">Rejection reason (required to reject)</label>
              <input
                id="reviewer-reason"
                className="input"
                value={rejectReason}
                onChange={(e) => {
                  setRejectReason(e.target.value);
                  if (formError) setFormError(null);
                }}
                placeholder="Why is this intervention being rejected?"
                disabled={busy}
              />
            </div>
          )}

          {formError && (
            <div className="error-banner" role="alert" style={{ marginTop: 12, marginBottom: 0 }}>
              <XCircle size={16} aria-hidden />
              <div className="msg">{formError}</div>
            </div>
          )}

          {!canApprove && isPending && (
            <p className="small faint" style={{ marginTop: 14 }}>
              Approver role required to approve, reject, retry, or launch voice outreach.
            </p>
          )}
        </div>

        <div className="modal-foot" style={{ justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
          <div className="toolbar">
            <Link to={`/customers/${encodeURIComponent(intervention.customer_id)}`} className="btn sm">
              Customer 360
            </Link>
            {isFailed && canApprove && (
              <button type="button" className="btn sm" onClick={requestRetry} disabled={busy}>
                <RotateCcw size={13} aria-hidden />
                Retry dispatch
              </button>
            )}
            {isApproved && canApprove && intervention.channel === 'voice' && (
              <button type="button" className="btn sm primary" onClick={() => void launchVoice()} disabled={busy}>
                <Mic size={13} aria-hidden />
                {voiceCreate.isPending ? 'Starting…' : 'Launch Voice Studio'}
              </button>
            )}
          </div>
          <div className="toolbar">
            <button type="button" className="btn" onClick={onClose} disabled={busy}>
              Close
            </button>
            {isPending && canApprove && (
              <>
                <button type="button" className="btn danger" onClick={requestReject} disabled={busy}>
                  <XCircle size={14} aria-hidden />
                  Reject
                </button>
                <button type="button" className="btn primary" onClick={requestApprove} disabled={busy}>
                  <CheckCircle2 size={14} aria-hidden />
                  Approve &amp; Dispatch
                </button>
              </>
            )}
          </div>
        </div>
      </div>

      <ConfirmDialog
        open={confirm !== null}
        title={
          confirm === 'approve'
            ? 'Approve intervention?'
            : confirm === 'reject'
              ? 'Reject intervention?'
              : 'Retry dispatch?'
        }
        tone={confirm === 'reject' ? 'danger' : 'primary'}
        confirmLabel={
          confirm === 'approve'
            ? 'Approve & Dispatch'
            : confirm === 'reject'
              ? 'Reject Case'
              : 'Retry Dispatch'
        }
        busy={busy}
        message={
          confirm === 'approve' ? (
            <>
              Approve case <b>#{intervention.id}</b> for <b>{intervention.customer_id}</b> using{' '}
              <b>{methodLabel(method)}</b>
              {intervention.channel && intervention.channel !== 'none' ? (
                <> via <b>{channelLabel(intervention.channel)}</b></>
              ) : null}
              ? {message.trim() && message.trim() !== (intervention.outreach_message ?? '').trim() ? 'The edited outreach script will be saved. ' : ''}
              This action is audited.
            </>
          ) : confirm === 'reject' ? (
            <>
              Reject case <b>#{intervention.id}</b> for <b>{intervention.customer_id}</b>. Reason:{' '}
              <b>{rejectReason.trim()}</b>
            </>
          ) : (
            <>
              Re-queue case <b>#{intervention.id}</b> after its previous dispatch failed
              {intervention.last_error ? <> ({intervention.last_error})</> : null}.
            </>
          )
        }
        onConfirm={() => void confirmAction()}
        onCancel={resetActions}
      />
    </div>,
    document.body,
  );
}

/* ------------------------------------------------------------------ page */

export default function Approvals(): React.JSX.Element {
  const [workspace, setWorkspace] = useState<'queue' | 'audit'>('queue');
  const [status, setStatus] = useState<ApprovalStatusFilter>('PENDING_APPROVAL');
  const [selected, setSelected] = useState<Intervention | null>(null);
  const [notice, setNotice] = useState<Notice | null>(null);

  const workspaceTabs: TabItem[] = [
    { id: 'queue', label: 'Approval Queue' },
    { id: 'audit', label: 'Audit Log' },
  ];

  return (
    <div>
      <div className="page-head">
        <div>
          <div className="eyebrow">Workspace</div>
          <h1>Approvals &amp; Audit</h1>
          <p className="lede">
            Human-in-the-loop queue with editable outreach copy, explicit confirmation, and the immutable audit log.
          </p>
        </div>
        <button
          type="button"
          className="btn"
          onClick={() => {
            setNotice(null);
          }}
          style={{ visibility: notice ? 'visible' : 'hidden' }}
        >
          <X size={14} aria-hidden />
          Clear notice
        </button>
      </div>

      {notice && (
        <div
          role="status"
          className="card flat tight"
          style={{
            marginBottom: 16,
            border: `1px solid ${notice.tone === 'warn' ? 'var(--medium-border)' : 'var(--low-border)'}`,
            background: notice.tone === 'warn' ? 'var(--medium-soft)' : 'var(--low-soft)',
            color: notice.tone === 'warn' ? 'var(--medium)' : 'var(--low)',
            display: 'flex',
            alignItems: 'center',
            gap: 10,
          }}
        >
          {notice.tone === 'warn' ? <ShieldAlert size={16} aria-hidden /> : <CheckCircle2 size={16} aria-hidden />}
          <span className="msg" style={{ flex: 1 }}>{notice.text}</span>
        </div>
      )}

      <div className="card">
        <Tabs
          items={workspaceTabs}
          active={workspace}
          onChange={(id) => setWorkspace(id as 'queue' | 'audit')}
          ariaLabel="Approvals workspaces"
        />
        <div style={{ marginTop: 18 }}>
          {workspace === 'queue' ? (
            <QueueView status={status} onStatusChange={setStatus} onReview={setSelected} />
          ) : (
            <AuditView />
          )}
        </div>
      </div>

      {selected && (
        <ReviewerModal
          intervention={selected}
          onClose={() => setSelected(null)}
          onNotice={setNotice}
        />
      )}
    </div>
  );
}
