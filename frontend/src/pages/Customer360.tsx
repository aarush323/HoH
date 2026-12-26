/**
 * Customer 360 (`/customers/:id`) — LLD §9.2 #3.
 *
 * Persistent header: real profile + compliance flag strip (red banner on any
 * hard stop), calibrated risk gauge, and quick actions (`View Approval`,
 * `Start Voice Call` — which mints a real session and hands the ws_token to
 * `/voice/:sessionId`).
 *
 * Four tabs:
 *  1. Risk & Explainability — multi-week calibrated trajectory from the real
 *     `/journey` + 12w Cassandra window, LightGBM vs AttnGRU comparison,
 *     TreeSHAP + Integrated-Gradients waterfall, per-week attention heatmap.
 *  2. What-If Simulator — six live feature levers calling
 *     `POST /score/what-if` (debounced, server + wall-clock latency shown)
 *     plus the three deterministic relief presets from LLD §5.1.
 *  3. Agentic Case & Journey — compliance checklist, LangGraph stress
 *     diagnosis, counterfactual relief comparison (one real re-score per
 *     eligible offer), outreach draft and a read-only weekly replay.
 *  4. Transaction Intelligence — paste transactions → live classification,
 *     canonical EWS overrides, 12-week behavioural velocity and a real
 *     "apply to EWS" score preview.
 *
 * Every number traces to an API response. No random data, no `any`, no
 * `window.alert` — failures always surface in an inline `ErrorBanner`.
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import {
  AlertTriangle,
  ArrowRight,
  BadgeCheck,
  Ban,
  Check,
  ClipboardList,
  Copy,
  CreditCard,
  FlaskConical,
  History,
  Layers,
  MapPin,
  Mic,
  Phone,
  RefreshCw,
  Scale,
  ShieldAlert,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Wallet,
  Zap,
} from 'lucide-react';
import { ApiError } from '../api/http';
import type { Attribution, InterventionMethod, RiskTier } from '../api/types';
import * as endpoints from '../api/endpoints';
import {
  useApprovals,
  useCustomer,
  useJourney,
  useTransactionsAnalyze,
  useVoiceSessionCreate,
  useWhatIf,
} from '../api/hooks';
import {
  AttentionHeatmap,
  EmptyState,
  ErrorBanner,
  RiskBadge,
  SERIES,
  ShapWaterfall,
  Skeleton,
  Sparkline,
  Tabs,
  chartTooltip,
  formatInr,
  formatPct,
} from '../components';

/* ========================================================================== */
/* primitives                                                                 */
/* ========================================================================== */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readKey(source: unknown, key: string): unknown {
  if (!isRecord(source) || !(key in source)) return undefined;
  return source[key];
}

function asNumber(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return null;
}

function asString(value: unknown): string | null {
  if (typeof value === 'string' && value.trim() !== '') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  return null;
}

function asBoolean(value: unknown): boolean {
  return value === true || value === 1 || value === 'true';
}

function asArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function firstNumber(...values: unknown[]): number | null {
  for (const value of values) {
    const parsed = asNumber(value);
    if (parsed !== null) return parsed;
  }
  return null;
}

function firstString(...values: unknown[]): string | null {
  for (const value of values) {
    const parsed = asString(value);
    if (parsed !== null) return parsed;
  }
  return null;
}

function parseJsonish(value: unknown): unknown {
  if (typeof value !== 'string') return value;
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

function asTier(value: unknown): RiskTier | null {
  const raw = asString(value)?.trim().toLowerCase();
  if (raw === 'high') return 'High';
  if (raw === 'medium') return 'Medium';
  if (raw === 'low') return 'Low';
  return null;
}

function tierColor(tier: RiskTier | null): string {
  if (tier === 'High') return 'var(--high)';
  if (tier === 'Medium') return 'var(--medium)';
  if (tier === 'Low') return 'var(--low)';
  return 'var(--accent)';
}

function shortWeek(value: string | null | undefined): string {
  if (!value) return '—';
  const date = new Date(`${value.slice(0, 10)}T00:00:00Z`);
  if (Number.isNaN(date.getTime())) return value;
  return date.toLocaleDateString(undefined, { day: '2-digit', month: 'short', timeZone: 'UTC' });
}

function ppDelta(before: number, after: number): string {
  const delta = (after - before) * 100;
  const sign = delta > 0 ? '+' : '−';
  return `${sign}${Math.abs(delta).toFixed(1)}pp`;
}

/* ========================================================================== */
/* normalised view models                                                     */
/* ========================================================================== */

interface ComplianceFlag {
  key: 'kyc' | 'fraud' | 'npa' | 'restructuring';
  pass: string;
  fail: string;
  ok: boolean;
  detail: string;
}

interface WeekRow {
  week: string;
  weekIdx: number | null;
  risk: number | null;
  tier: RiskTier | null;
  lgb: number | null;
  gru: number | null;
  values: Record<string, number>;
}

interface ScoreView {
  risk: number | null;
  tier: RiskTier | null;
  lgb: number | null;
  gru: number | null;
  modelVersion: string | null;
  observationWeek: string | null;
  scoredAt: string | null;
  totalMs: number | null;
  factors: Attribution[];
  attention: number[];
  firedRules: string[];
}

interface CustomerView {
  id: string;
  name: string;
  phone: string | null;
  email: string | null;
  segment: string | null;
  geography: string | null;
  product: string | null;
  vintageMonths: number | null;
  incomeInr: number | null;
  emiInr: number | null;
  loanInr: number | null;
  emiRatio: number | null;
  latestWeek: string | null;
  updatedAt: string | null;
  flags: ComplianceFlag[];
  hardStopReasons: string[];
  history: WeekRow[];
  latest: Record<string, number>;
  score: ScoreView;
  degraded: string[];
}

interface InterventionView {
  id: number | null;
  status: string;
  channel: string | null;
  method: InterventionMethod | null;
  stressType: string | null;
  severity: string | null;
  narrative: string | null;
  eligibleMethods: InterventionMethod[];
  outreach: string | null;
  tone: string | null;
  week: string | null;
  riskBefore: number | null;
  riskAfter: number | null;
  counterfactualSummary: string | null;
  hardStopReason: string | null;
  lastError: string | null;
  createdAt: string | null;
}

function numericFields(record: unknown): Record<string, number> {
  if (!isRecord(record)) return {};
  const out: Record<string, number> = {};
  for (const [key, value] of Object.entries(record)) {
    const parsed = asNumber(value);
    if (parsed !== null) out[key] = parsed;
  }
  return out;
}

function normalizeFactors(raw: unknown): Attribution[] {
  const list = asArray(parseJsonish(raw));
  const factors: Attribution[] = [];
  for (const entry of list) {
    if (!isRecord(entry)) continue;
    const feature = firstString(readKey(entry, 'feature'), readKey(entry, 'name'));
    const contribution = firstNumber(
      readKey(entry, 'contribution'),
      readKey(entry, 'log_odds_contribution'),
      readKey(entry, 'shap_value'),
      readKey(entry, 'value'),
    );
    if (feature === null || contribution === null) continue;
    const label = firstString(readKey(entry, 'label'), readKey(entry, 'display_name'));
    const value = firstNumber(readKey(entry, 'value'), readKey(entry, 'feature_value'));
    const sources = asArray(readKey(entry, 'sources'))
      .map((item) => asString(item))
      .filter((item): item is string => item !== null);
    factors.push({
      feature,
      contribution,
      label: label ?? undefined,
      value,
      sources: sources.length > 0 ? sources : undefined,
    });
  }
  return factors.sort((a, b) => Math.abs(b.contribution) - Math.abs(a.contribution));
}

function normalizeAttention(raw: unknown): number[] {
  const list = asArray(parseJsonish(raw));
  const weights: number[] = [];
  for (const entry of list) {
    const parsed = asNumber(entry) ?? firstNumber(readKey(entry, 'weight'), readKey(entry, 'attention'));
    if (parsed !== null) weights.push(parsed);
  }
  return weights;
}

/** Pull the calibrated probability out of a persisted 11-stage trace. */
function riskFromStages(raw: unknown): number | null {
  const stages = asArray(parseJsonish(raw));
  for (const stage of stages) {
    const name = (firstString(readKey(stage, 'stage'), readKey(stage, 'label')) ?? '').toLowerCase();
    if (!name.includes('calibrat')) continue;
    const data = parseJsonish(readKey(stage, 'data') ?? readKey(stage, 'detail'));
    const after = firstNumber(
      readKey(data, 'after'),
      readKey(data, 'risk'),
      readKey(data, 'probability'),
      readKey(data, 'calibrated'),
    );
    if (after !== null) return after;
  }
  return null;
}

function attentionFromStages(raw: unknown): number[] {
  const stages = asArray(parseJsonish(raw));
  for (const stage of stages) {
    const name = (firstString(readKey(stage, 'stage'), readKey(stage, 'label')) ?? '').toLowerCase();
    if (!name.includes('attn') && !name.includes('attention')) continue;
    const weights = normalizeAttention(readKey(parseJsonish(readKey(stage, 'data')), 'attention'));
    if (weights.length > 0) return weights;
  }
  return [];
}

function normalizeScore(source: unknown, factors: unknown, attention: unknown): ScoreView {
  const model = isRecord(source) ? source : {};
  return {
    risk: firstNumber(readKey(model, 'risk_score'), readKey(model, 'risk'), readKey(model, 'calibrated_probability')),
    tier: asTier(readKey(model, 'risk_tier') ?? readKey(model, 'tier')),
    lgb: firstNumber(readKey(model, 'lgb_prob'), readKey(model, 'lgb_probability')),
    gru: firstNumber(readKey(model, 'gru_prob'), readKey(model, 'gru_probability')),
    modelVersion: firstString(readKey(model, 'model_version'), readKey(model, 'version')),
    observationWeek: firstString(readKey(model, 'observation_week'), readKey(model, 'week')),
    scoredAt: firstString(readKey(model, 'predicted_at'), readKey(model, 'scored_at')),
    totalMs: firstNumber(readKey(model, 'total_ms'), readKey(model, 'latency_ms')),
    factors: normalizeFactors(factors),
    attention: normalizeAttention(attention),
    firedRules: asArray(readKey(model, 'fired_rules'))
      .map((item) => firstString(item, readKey(item, 'rule_name'), readKey(item, 'rule')))
      .filter((item): item is string => item !== null),
  };
}

function normalizeWeekRow(entry: unknown, riskHint: number | null = null): WeekRow | null {
  if (!isRecord(entry)) return null;
  const week = firstString(readKey(entry, 'observation_week'), readKey(entry, 'week'), readKey(entry, 'week_label'));
  if (week === null) return null;
  return {
    week,
    weekIdx: firstNumber(readKey(entry, 'week_idx'), readKey(entry, 'week')),
    risk: firstNumber(readKey(entry, 'risk_score'), readKey(entry, 'risk'), riskHint),
    tier: asTier(readKey(entry, 'risk_tier') ?? readKey(entry, 'tier')),
    lgb: firstNumber(readKey(entry, 'lgb_prob'), readKey(entry, 'lgb')),
    gru: firstNumber(readKey(entry, 'gru_prob'), readKey(entry, 'gru')),
    values: numericFields(entry),
  };
}

function complianceFlags(source: unknown, fallback: unknown): { flags: ComplianceFlag[]; reasons: string[] } {
  const compliance = isRecord(source) ? source : {};
  const customer = isRecord(fallback) ? fallback : {};
  const flag = (key: string): boolean =>
    asBoolean(readKey(compliance, key)) || asBoolean(readKey(customer, key));
  const kycLapsed = flag('kyc_lapsed');
  const fraud = flag('fraud_flag');
  const npa = flag('legal_npa_flag');
  const restructuring = flag('existing_restructuring');
  const flags: ComplianceFlag[] = [
    { key: 'kyc', pass: 'KYC Valid', fail: 'KYC Lapsed', ok: !kycLapsed, detail: 'Regulatory outreach hold when expired' },
    { key: 'fraud', pass: 'Fraud Clear', fail: 'Fraud Flag', ok: !fraud, detail: 'Confirmed fraud blocks every channel' },
    { key: 'npa', pass: 'NPA Clear', fail: 'NPA Hold', ok: !npa, detail: 'Legal / NPA proceedings in force' },
    {
      key: 'restructuring',
      pass: 'No Restructuring',
      fail: 'Restructuring Active',
      ok: !restructuring,
      detail: 'Active plan blocks a second relief offer',
    },
  ];
  const supplied = asArray(readKey(compliance, 'hard_stop_reasons'))
    .map((item) => asString(item))
    .filter((item): item is string => item !== null);
  const derived = flags.filter((item) => !item.ok).map((item) => item.detail);
  return { flags, reasons: supplied.length > 0 ? supplied : derived };
}

function normalizeCustomer(data: unknown, id: string): CustomerView {
  const root = isRecord(data) ? data : {};
  const profile = isRecord(readKey(root, 'customer')) ? readKey(root, 'customer') : root;
  const rawHistory = asArray(readKey(root, 'history')).length > 0 ? asArray(readKey(root, 'history')) : asArray(readKey(root, 'history_weeks'));
  const history: WeekRow[] = [];
  for (const entry of rawHistory) {
    const row = normalizeWeekRow(entry);
    if (row) history.push(row);
  }
  history.sort((a, b) => a.week.localeCompare(b.week));

  const prediction = readKey(root, 'latest_prediction');
  const scoreSource = isRecord(readKey(root, 'latest_score')) ? readKey(root, 'latest_score') : isRecord(readKey(root, 'score')) ? readKey(root, 'score') : prediction;
  const factors = readKey(root, 'shap') ?? readKey(scoreSource, 'top_factors') ?? readKey(prediction, 'top_factors');
  const attention = readKey(root, 'attention') ?? readKey(scoreSource, 'attention_weights') ?? readKey(prediction, 'attention_weights');
  const score = normalizeScore(scoreSource, factors, attention);

  const latest = history.length > 0 ? history[history.length - 1] : null;
  const { flags, reasons } = complianceFlags(readKey(root, 'compliance'), profile);

  return {
    id: firstString(readKey(profile, 'customer_id'), readKey(root, 'customer_id')) ?? id,
    name: firstString(readKey(profile, 'full_name'), readKey(profile, 'name')) ?? 'Unnamed customer',
    phone: firstString(readKey(profile, 'phone_e164'), readKey(profile, 'phone')),
    email: firstString(readKey(profile, 'email')),
    segment: firstString(readKey(profile, 'customer_segment')),
    geography: firstString(readKey(profile, 'geography_zone')),
    product: firstString(readKey(profile, 'product_type')),
    vintageMonths: firstNumber(readKey(profile, 'account_vintage_months')),
    incomeInr: firstNumber(readKey(profile, 'monthly_income_inr'), latest?.values['monthly_income_inr']),
    emiInr: firstNumber(readKey(profile, 'emi_amount_inr'), latest?.values['emi_amount_inr']),
    loanInr: firstNumber(readKey(profile, 'loan_amount_inr')),
    emiRatio: firstNumber(readKey(profile, 'emi_to_income_ratio'), latest?.values['emi_to_income_ratio']),
    latestWeek: firstString(readKey(profile, 'latest_week'), score.observationWeek, latest?.week),
    updatedAt: firstString(readKey(profile, 'updated_at')),
    flags,
    hardStopReasons: reasons,
    history,
    latest: latest?.values ?? {},
    score: {
      ...score,
      risk: score.risk ?? firstNumber(readKey(profile, 'latest_risk_score'), latest?.risk ?? null),
      tier: score.tier ?? asTier(readKey(profile, 'latest_risk_tier')) ?? latest?.tier ?? null,
      observationWeek: score.observationWeek ?? firstString(readKey(profile, 'latest_week'), latest?.week),
    },
    degraded: asArray(readKey(root, 'degraded'))
      .map((item) => asString(item))
      .filter((item): item is string => item !== null),
  };
}

function normalizeIntervention(entry: unknown): InterventionView | null {
  if (!isRecord(entry)) return null;
  const eligible = asArray(readKey(entry, 'eligible_methods'))
    .map((item) => asString(item))
    .filter((item): item is string => item !== null);
  return {
    id: firstNumber(readKey(entry, 'id'), readKey(entry, 'intervention_id')),
    status: firstString(readKey(entry, 'status')) ?? 'UNKNOWN',
    channel: firstString(readKey(entry, 'channel')),
    method: firstString(readKey(entry, 'recommended_method')) as InterventionMethod | null,
    stressType: firstString(readKey(entry, 'stress_type')),
    severity: firstString(readKey(entry, 'severity')),
    narrative: firstString(readKey(entry, 'stress_narrative')),
    eligibleMethods: eligible as InterventionMethod[],
    outreach: firstString(readKey(entry, 'outreach_message')),
    tone: firstString(readKey(entry, 'message_tone')),
    week: firstString(readKey(entry, 'observation_week')),
    riskBefore: firstNumber(readKey(entry, 'counterfactual_risk_before')),
    riskAfter: firstNumber(readKey(entry, 'counterfactual_risk_after')),
    counterfactualSummary: firstString(readKey(entry, 'counterfactual_summary')),
    hardStopReason: firstString(readKey(entry, 'hard_stop_reason')),
    lastError: firstString(readKey(entry, 'last_error')),
    createdAt: firstString(readKey(entry, 'created_at')),
  };
}

interface JourneyView {
  points: WeekRow[];
  interventions: InterventionView[];
  traceCount: number;
}

function normalizeJourney(data: unknown, fallback: WeekRow[]): JourneyView {
  const root = isRecord(data) ? data : {};
  const timeline = asArray(readKey(root, 'timeline')).length > 0 ? asArray(readKey(root, 'timeline')) : asArray(data);
  const traces = asArray(readKey(root, 'traces'));

  const riskByWeek = new Map<string, number>();
  const attentionByWeek = new Map<string, number[]>();
  for (const trace of traces) {
    const week = firstString(readKey(trace, 'observation_week'), readKey(trace, 'week'));
    if (!week) continue;
    const risk = firstNumber(
      riskFromStages(readKey(trace, 'stages') ?? readKey(trace, 'stages_json')),
      readKey(trace, 'risk_score'),
    );
    if (risk !== null) riskByWeek.set(week.slice(0, 10), risk);
    const attention = attentionFromStages(readKey(trace, 'stages') ?? readKey(trace, 'stages_json'));
    if (attention.length > 0) attentionByWeek.set(week.slice(0, 10), attention);
  }

  const points: WeekRow[] = [];
  for (const entry of timeline) {
    const week = firstString(readKey(entry, 'observation_week'), readKey(entry, 'week'));
    if (!week) continue;
    const key = week.slice(0, 10);
    const row = normalizeWeekRow(entry, riskByWeek.get(key) ?? null);
    if (!row) continue;
    const attention = attentionByWeek.get(key);
    if (attention && attention.length > 0) row.values['__attention'] = attention.length;
    points.push(row);
  }
  points.sort((a, b) => a.week.localeCompare(b.week));

  const interventions: InterventionView[] = [];
  for (const entry of asArray(readKey(root, 'interventions'))) {
    const view = normalizeIntervention(entry);
    if (view) interventions.push(view);
  }

  return { points: points.length > 0 ? points : fallback, interventions, traceCount: traces.length };
}

interface WhatIfView {
  before: number;
  after: number;
  deltaPct: number;
  tierBefore: RiskTier | null;
  tierAfter: RiskTier | null;
  latencyMs: number | null;
  scoringMs: number | null;
  applied: Array<{ key: string; value: number }>;
  driverChanges: Array<{ feature: string; before: number | null; after: number | null; delta: number }>;
  modelVersion: string | null;
}

function normalizeWhatIf(data: unknown): WhatIfView | null {
  if (!isRecord(data)) return null;
  const before = firstNumber(readKey(data, 'risk_before'));
  const after = firstNumber(readKey(data, 'risk_after'));
  if (before === null || after === null) return null;
  const appliedSource = readKey(data, 'applied_overrides') ?? readKey(data, 'overrides_applied');
  const applied: Array<{ key: string; value: number }> = [];
  if (isRecord(appliedSource)) {
    for (const [key, value] of Object.entries(appliedSource)) {
      const parsed = asNumber(value);
      if (parsed !== null) applied.push({ key, value: parsed });
    }
  }
  const driverChanges: WhatIfView['driverChanges'] = [];
  for (const entry of asArray(readKey(data, 'driver_changes'))) {
    const feature = firstString(readKey(entry, 'feature'));
    if (!feature) continue;
    driverChanges.push({
      feature,
      before: firstNumber(readKey(entry, 'before')),
      after: firstNumber(readKey(entry, 'after')),
      delta: firstNumber(readKey(entry, 'delta')) ?? 0,
    });
  }
  return {
    before,
    after,
    deltaPct: firstNumber(readKey(data, 'risk_delta_pct')) ?? (before === 0 ? 0 : ((after - before) / before) * 100),
    tierBefore: asTier(readKey(data, 'risk_before_tier') ?? readKey(data, 'previous_tier') ?? readKey(data, 'tier_before')),
    tierAfter: asTier(readKey(data, 'new_tier')),
    latencyMs: firstNumber(readKey(data, 'latency_ms'), readKey(data, 'elapsed_ms')),
    scoringMs: firstNumber(readKey(data, 'scoring_latency_ms')),
    applied,
    driverChanges,
    modelVersion: firstString(readKey(data, 'model_version')),
  };
}

/* ========================================================================== */
/* what-if lever + relief configuration (LLD §5.1 exact mappings)              */
/* ========================================================================== */

interface LeverSpec {
  key: string;
  label: string;
  hint: string;
  min: number;
  max: number;
  step: number;
  format: (value: number) => string;
}

const inr = (value: number): string => formatInr(value, true);
const days = (value: number): string => `${value.toFixed(0)} d`;
const count = (value: number): string => value.toFixed(0);
const pct = (value: number): string => `${value.toFixed(0)}%`;

const LEVERS: LeverSpec[] = [
  { key: 'salary_delay_days', label: 'Salary delay', hint: 'Days the credit landed late', min: 0, max: 30, step: 1, format: days },
  { key: 'avg_daily_balance_inr', label: 'Avg daily balance', hint: 'Mean cleared balance', min: 0, max: 300000, step: 500, format: inr },
  { key: 'emi_amount_inr', label: 'EMI amount', hint: 'Monthly obligation', min: 0, max: 150000, step: 500, format: inr },
  { key: 'upi_to_lending_apps_count', label: 'UPI → lending apps', hint: 'Loan-app transfers per week', min: 0, max: 12, step: 1, format: count },
  { key: 'credit_card_utilization_pct', label: 'Card utilisation', hint: 'Share of the limit in use', min: 0, max: 100, step: 1, format: pct },
  { key: 'savings_drawdown_pct', label: 'Savings drawdown', hint: 'Portion of savings withdrawn', min: 0, max: 100, step: 1, format: pct },
];

const RELIEF_METHODS: InterventionMethod[] = ['payment_holiday', 'restructuring', 'financial_counseling'];

const METHOD_LABELS: Record<string, string> = {
  payment_holiday: 'Payment Holiday',
  restructuring: '30% Restructuring',
  financial_counseling: 'Financial Counseling',
  rm_call: 'RM Call',
  monitor_only: 'Monitor Only',
};

function methodLabel(method: string | null | undefined): string {
  if (!method) return '—';
  return METHOD_LABELS[method] ?? method.replaceAll('_', ' ');
}

function leverBaseline(spec: LeverSpec, customer: CustomerView): number | null {
  const fromHistory = asNumber(customer.latest[spec.key]);
  if (fromHistory !== null) return fromHistory;
  if (spec.key === 'emi_amount_inr') return customer.emiInr;
  return null;
}

function baselineLevers(customer: CustomerView): Record<string, number> {
  const out: Record<string, number> = {};
  for (const spec of LEVERS) {
    const base = leverBaseline(spec, customer);
    out[spec.key] = base ?? spec.min;
  }
  return out;
}

/** Deterministic relief → feature mapping, mirroring ScorerService.simulate_relief. */
function reliefOverrides(method: InterventionMethod, base: Record<string, number>): Record<string, number> | null {
  const emi = base['emi_amount_inr'] ?? 0;
  const emiRatio = base['emi_to_income_ratio'] ?? 0;
  const cashflow = base['net_cashflow_ratio'] ?? 0;
  switch (method) {
    case 'payment_holiday':
      return {
        emi_due_this_week: 0,
        emi_amount_inr: 0,
        net_cashflow_ratio: cashflow + emiRatio,
        available_funds_inr: (base['available_funds_inr'] ?? 0) + emi,
      };
    case 'restructuring':
      return {
        emi_amount_inr: emi * 0.7,
        emi_to_income_ratio: emiRatio * 0.7,
        net_cashflow_ratio: cashflow + 0.3 * emiRatio,
      };
    case 'financial_counseling':
      return {
        discretionary_spend_inr: (base['discretionary_spend_inr'] ?? 0) * 0.75,
        upi_to_lending_apps_count: 0,
        gambling_lottery_spend_inr: 0,
      };
    default:
      return null;
  }
}

/* ========================================================================== */
/* small presentational pieces (module scope only)                            */
/* ========================================================================== */

function RiskGauge({ value, tier }: { value: number | null; tier: RiskTier | null }): React.JSX.Element {
  const clamped = value === null ? 0 : Math.min(1, Math.max(0, value));
  const color = tierColor(tier);
  return (
    <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', gap: 2, minWidth: 128 }}>
      <svg viewBox="0 0 132 76" width="132" height="76" role="img" aria-label={value === null ? 'Risk unavailable' : `Calibrated default probability ${(clamped * 100).toFixed(1)} percent`}>
        <path d="M10 68 A56 56 0 0 1 122 68" fill="none" stroke="var(--surface-3)" strokeWidth="9" strokeLinecap="round" />
        <path
          d="M10 68 A56 56 0 0 1 122 68"
          fill="none"
          stroke={color}
          strokeWidth="9"
          strokeLinecap="round"
          pathLength={100}
          strokeDasharray={`${Math.max(1.5, clamped * 100)} 100`}
        />
        <text x="66" y="58" textAnchor="middle" fontSize="21" fontWeight="600" fill="var(--text)" style={{ fontFamily: 'var(--mono)' }}>
          {value === null ? '—' : `${(clamped * 100).toFixed(1)}%`}
        </text>
        <text x="66" y="72" textAnchor="middle" fontSize="8.5" fill="var(--text-3)" letterSpacing="0.08em">
          4-WEEK DEFAULT
        </text>
      </svg>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
        <RiskBadge tier={tier} />
        <span className="tiny faint">calibrated</span>
      </div>
    </div>
  );
}

function ComplianceBadge({ flag }: { flag: ComplianceFlag }): React.JSX.Element {
  return (
    <span className={`badge ${flag.ok ? 'ok' : 'err'}`} title={flag.detail}>
      {flag.ok ? <Check size={11} aria-hidden /> : <Ban size={11} aria-hidden />}
      {flag.ok ? flag.pass : flag.fail}
    </span>
  );
}

function Metric({ label, value, sub }: { label: string; value: React.ReactNode; sub?: string }): React.JSX.Element {
  return (
    <div style={{ minWidth: 0 }}>
      <div className="eyebrow">{label}</div>
      <div className="mono" style={{ fontSize: 16, fontWeight: 600, marginTop: 2 }}>
        {value}
      </div>
      {sub && <div className="tiny faint" style={{ marginTop: 2 }}>{sub}</div>}
    </div>
  );
}

function Band({ title, hint, children, actions }: { title: string; hint?: string; children: React.ReactNode; actions?: React.ReactNode }): React.JSX.Element {
  return (
    <section className="card">
      <div className="card-head" style={{ alignItems: 'flex-start' }}>
        <div>
          <h3>{title}</h3>
          {hint && <p className="tiny faint" style={{ marginTop: 2 }}>{hint}</p>}
        </div>
        {actions}
      </div>
      {children}
    </section>
  );
}

/* ========================================================================== */
/* page                                                                       */
/* ========================================================================== */

type TabId = 'risk' | 'whatif' | 'case' | 'txn';

export default function Customer360(): React.JSX.Element {
  const { id } = useParams<{ id: string }>();
  const customerId = id ?? '';
  const navigate = useNavigate();

  const customerQuery = useCustomer(customerId);
  const journeyQuery = useJourney(customerId);
  const approvedQuery = useApprovals({ status: 'APPROVED', limit: 200 });
  const voiceCreate = useVoiceSessionCreate();

  const [tab, setTab] = useState<TabId>('risk');

  const customer = useMemo(() => normalizeCustomer(customerQuery.data, customerId), [customerQuery.data, customerId]);
  const journey = useMemo(() => normalizeJourney(journeyQuery.data, customer.history), [journeyQuery.data, customer.history]);

  const approvedCase = useMemo(() => {
    const items = asArray(readKey(approvedQuery.data, 'items'));
    for (const item of items) {
      if (firstString(readKey(item, 'customer_id')) !== customerId) continue;
      const view = normalizeIntervention(item);
      if (view?.id != null) return view;
    }
    return null;
  }, [approvedQuery.data, customerId]);

  const startVoice = useCallback(async (): Promise<void> => {
    if (!approvedCase?.id) return;
    try {
      const created = await voiceCreate.mutateAsync({ interventionId: approvedCase.id });
      const response = isRecord(created) ? created : {};
      const sessionId = firstString(readKey(response, 'session_id'));
      const token = firstString(readKey(response, 'ws_token'));
      if (!sessionId || !token) return;
      try {
        window.sessionStorage.setItem(`es.voice.ws_token.${sessionId}`, token);
      } catch {
        /* storage unavailable — hand the token over as a query param */
      }
      navigate(`/voice/${encodeURIComponent(sessionId)}?token=${encodeURIComponent(token)}`);
    } catch {
      /* surfaced by the mutation error banner */
    }
  }, [approvedCase, navigate, voiceCreate]);

  const notFound = customerQuery.error instanceof ApiError && customerQuery.error.status === 404;

  if (!customerId) {
    return (
      <EmptyState
        icon={ShieldAlert}
        title="No customer selected"
        hint="Open a customer from the watchlist or the live operations feed."
        action={<Link className="btn" to="/watchlist">Go to Watchlist</Link>}
      />
    );
  }

  if (customerQuery.isPending) {
    return (
      <div aria-busy="true">
        <div className="card">
          <Skeleton className="title" />
          <Skeleton className="text" w="60%" />
          <div className="grid g4" style={{ marginTop: 18 }}>
            {[0, 1, 2, 3].map((key) => (
              <div className="card flat" key={key}>
                <Skeleton className="text" w="50%" />
                <Skeleton h={26} w="70%" style={{ marginTop: 8 }} />
              </div>
            ))}
          </div>
        </div>
      </div>
    );
  }

  if (notFound) {
    return (
      <EmptyState
        icon={ShieldAlert}
        title="Customer not found"
        hint={`No profile exists for ${customerId}. The identifier may have been mistyped, or the record was never ingested.`}
        action={<Link className="btn" to="/watchlist">Back to Watchlist</Link>}
      />
    );
  }

  if (customerQuery.isError) {
    return (
      <div>
        <ErrorBanner error={customerQuery.error} title="Customer profile failed" onRetry={() => void customerQuery.refetch()} />
        <EmptyState icon={ShieldAlert} title="Profile unavailable" hint="The API did not return this customer. Retry once the dependency recovers." />
      </div>
    );
  }

  const hardStop = customer.hardStopReasons.length > 0;

  return (
    <div>
      {/* ------------------------------------------------------------ header */}
      <div className="card" style={{ padding: 0, overflow: 'hidden', marginBottom: 'var(--space-5)' }}>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 'var(--space-5)', alignItems: 'center', justifyContent: 'space-between', padding: 'var(--space-5)' }}>
          <div style={{ minWidth: 0, flex: '1 1 320px' }}>
            <div className="eyebrow" style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
              Customer 360
              {customer.segment && <span className="chip tiny">{customer.segment}</span>}
              {customer.product && <span className="chip tiny">{customer.product}</span>}
              {customer.degraded.length > 0 && (
                <span className="chip warn tiny" title={customer.degraded.join(', ')}>
                  partial data
                </span>
              )}
            </div>
            <h1 style={{ marginTop: 4 }}>{customer.name}</h1>
            <div className="small muted" style={{ display: 'flex', flexWrap: 'wrap', gap: 14, marginTop: 6 }}>
              <span className="mono">{customer.id}</span>
              {customer.geography && (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                  <MapPin size={12} aria-hidden /> {customer.geography}
                </span>
              )}
              {customer.phone && (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                  <Phone size={12} aria-hidden /> <span className="mono">{customer.phone}</span>
                </span>
              )}
              {customer.vintageMonths !== null && <span>{customer.vintageMonths} mo vintage</span>}
              {customer.email && <span className="mono">{customer.email}</span>}
            </div>

            <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, marginTop: 14 }} aria-label="Compliance status">
              {customer.flags.map((flag) => (
                <ComplianceBadge flag={flag} key={flag.key} />
              ))}
            </div>
          </div>

          <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-5)', flexWrap: 'wrap' }}>
            <RiskGauge value={customer.score.risk} tier={customer.score.tier} />
            <div style={{ display: 'flex', flexDirection: 'column', gap: 8, minWidth: 170 }}>
              <Link className="btn" to="/approvals">
                <ClipboardList size={15} aria-hidden />
                View Approval
              </Link>
              <button
                type="button"
                className="btn primary"
                onClick={() => void startVoice()}
                disabled={!approvedCase || voiceCreate.isPending}
                title={approvedCase ? 'Claim the approved case and open the Voice Studio' : 'No approved voice case for this customer yet'}
              >
                <Mic size={15} aria-hidden />
                {voiceCreate.isPending ? 'Claiming case…' : 'Start Voice Call'}
              </button>
              <span className="tiny faint" style={{ textAlign: 'center' }}>
                {approvedCase ? `Case #${approvedCase.id} · ${methodLabel(approvedCase.method)}` : 'No approved case waiting'}
              </span>
            </div>
          </div>
        </div>

        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(140px, 1fr))', gap: 'var(--space-4)', padding: '0 var(--space-5) var(--space-5)' }}>
          <Metric label="Monthly income" value={formatInr(customer.incomeInr, true)} />
          <Metric label="EMI" value={formatInr(customer.emiInr, true)} sub={customer.emiRatio !== null ? `${(customer.emiRatio * 100).toFixed(1)}% of income` : undefined} />
          <Metric label="Loan outstanding" value={formatInr(customer.loanInr, true)} />
          <Metric
            label="Avg daily balance"
            value={formatInr(asNumber(customer.latest['avg_daily_balance_inr']), true)}
            sub="latest observed week"
          />
          <Metric label="Latest week" value={shortWeek(customer.latestWeek)} sub={customer.updatedAt ? `updated ${shortWeek(customer.updatedAt)}` : undefined} />
          <Metric
            label="Model"
            value={<span className="tiny">{customer.score.modelVersion ?? '—'}</span>}
            sub={customer.score.totalMs !== null ? `${customer.score.totalMs.toFixed(1)} ms` : undefined}
          />
        </div>

        {hardStop && (
          <div style={{ padding: '0 var(--space-5) var(--space-5)' }}>
            <div className="error-banner" role="alert" style={{ marginBottom: 0 }}>
              <AlertTriangle size={16} aria-hidden />
              <div className="msg">
                <b>Compliance hard stop in force.</b> Outreach is blocked by the deterministic policy engine: {customer.hardStopReasons.join(' · ')}.
              </div>
            </div>
          </div>
        )}

        {voiceCreate.isError && (
          <div style={{ padding: '0 var(--space-5) var(--space-5)' }}>
            <ErrorBanner error={voiceCreate.error} title="Voice session could not start" onRetry={() => void startVoice()} />
          </div>
        )}
      </div>

      {/* -------------------------------------------------------------- tabs */}
      <Tabs
        ariaLabel="Customer 360 sections"
        items={[
          { id: 'risk', label: 'Risk & Explainability' },
          { id: 'whatif', label: 'What-If Simulator' },
          { id: 'case', label: 'Agentic Case & Journey' },
          { id: 'txn', label: 'Transaction Intelligence' },
        ]}
        active={tab}
        onChange={(next) => setTab(next as TabId)}
      />

      <div style={{ marginTop: 'var(--space-5)' }}>
        {tab === 'risk' && (
          <RiskTab customer={customer} journey={journey} journeyError={journeyQuery.error} onRetryJourney={() => void journeyQuery.refetch()} />
        )}
        {tab === 'whatif' && <WhatIfTab customer={customer} />}
        {tab === 'case' && (
          <CaseTab
            customer={customer}
            journey={journey}
            journeyError={journeyQuery.error}
            onRetryJourney={() => void journeyQuery.refetch()}
          />
        )}
        {tab === 'txn' && <TxnTab customerId={customerId} customer={customer} />}
      </div>
    </div>
  );
}

/* ========================================================================== */
/* tab 1 — risk & explainability                                              */
/* ========================================================================== */

function RiskTab({
  customer,
  journey,
  journeyError,
  onRetryJourney,
}: {
  customer: CustomerView;
  journey: JourneyView;
  journeyError: unknown;
  onRetryJourney: () => void;
}): React.JSX.Element {
  const points = journey.points;
  const withRisk = points.filter((point) => point.risk !== null);

  const chartData = useMemo(
    () =>
      points.map((point) => ({
        label: shortWeek(point.week),
        week: point.week,
        calibrated: point.risk,
        lgb: point.lgb,
        gru: point.gru,
      })),
    [points],
  );

  const weekLabels = useMemo(() => points.map((point) => point.week.slice(5, 10)), [points]);
  const attention = customer.score.attention.length > 0 ? customer.score.attention : [];
  const driverSpecs = LEVERS.slice(0, 4);
  const hasChart = withRisk.length > 0;

  return (
    <div className="grid" style={{ gap: 'var(--space-4)' }}>
      {journeyError != null && (
        <ErrorBanner error={journeyError} title="Journey timeline unavailable" onRetry={onRetryJourney} />
      )}

      <Band
        title="Calibrated probability trajectory"
        hint={
          hasChart
            ? `${withRisk.length} scored week${withRisk.length === 1 ? '' : 's'} of ${points.length} observed · chronological, causal windows only`
            : 'No scored week is persisted for this window — the model has only produced the latest observation'
        }
        actions={<span className="chip tiny"><Layers size={12} aria-hidden /> {journey.traceCount} traces</span>}
      >
        {hasChart ? (
          <div style={{ width: '100%', height: 260 }} role="img" aria-label="Calibrated default probability by week">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={chartData} margin={{ top: 8, right: 8, bottom: 0, left: -18 }}>
                <CartesianGrid stroke="var(--grid)" vertical={false} />
                <XAxis dataKey="label" tickLine={false} axisLine={{ stroke: 'var(--border)' }} interval="preserveStartEnd" />
                <YAxis domain={[0, 1]} tickFormatter={(value: number) => `${Math.round(value * 100)}%`} tickLine={false} axisLine={false} width={54} />
                <Tooltip
                  contentStyle={chartTooltip.contentStyle}
                  labelStyle={chartTooltip.labelStyle}
                  formatter={(value) => (typeof value === 'number' ? `${(value * 100).toFixed(1)}%` : '—')}
                />
                <Legend iconType="plainline" />
                <Line type="monotone" dataKey="calibrated" name="Calibrated" stroke={SERIES.primary} strokeWidth={2.2} dot={{ r: 2.5 }} connectNulls={false} isAnimationActive={false} />
                <Line type="monotone" dataKey="lgb" name="LightGBM" stroke={SERIES.secondary} strokeWidth={1.6} strokeDasharray="4 3" dot={false} connectNulls isAnimationActive={false} />
                <Line type="monotone" dataKey="gru" name="AttnGRU" stroke={SERIES.tertiary} strokeWidth={1.6} strokeDasharray="2 3" dot={false} connectNulls isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        ) : (
          <EmptyState
            icon={History}
            title="Per-week calibrated probabilities not available"
            hint="The journey endpoint returned telemetry weeks without a persisted score. The latest calibrated score is shown above; behavioural drivers are charted below."
          />
        )}

        <div style={{ marginTop: 14 }}>
          <div className="tiny faint" style={{ marginBottom: 6 }}>Behavioural drivers (real 12-week telemetry)</div>
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))', gap: 14 }}>
            {driverSpecs.map((spec) => {
              const series = points
                .map((point) => asNumber(point.values[spec.key]))
                .filter((value): value is number => value !== null);
              if (series.length === 0) return null;
              const first = series[0];
              const last = series[series.length - 1];
              const direction = last > first ? 'trend-up' : last < first ? 'trend-down' : 'faint';
              return (
                <div className="card flat tight" key={spec.key}>
                  <div className="tiny faint">{spec.label}</div>
                  <div className="mono" style={{ fontSize: 15, fontWeight: 600 }}>{spec.format(last)}</div>
                  <Sparkline data={series} height={32} color={last > first ? SERIES.high : SERIES.low} ariaLabel={`${spec.label} trend`} />
                  <div className={`tiny ${direction}`}>
                    {first === last ? 'flat' : `${last > first ? '▲' : '▼'} ${spec.format(Math.abs(last - first))} vs first week`}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      </Band>

      <div className="grid g2">
        <Band title="Ensemble decomposition" hint="Same week, three estimators — the stacker weights them by history depth">
          <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
            {[
              { label: 'LightGBM (tabular TreeSHAP)', value: customer.score.lgb, color: SERIES.secondary },
              { label: 'AttnGRU (12-week sequence)', value: customer.score.gru, color: SERIES.tertiary },
              { label: 'Calibrated ensemble', value: customer.score.risk, color: SERIES.primary },
            ].map((row) => (
              <div key={row.label}>
                <div style={{ display: 'flex', justifyContent: 'space-between', gap: 10 }}>
                  <span className="small">{row.label}</span>
                  <span className="mono small">{formatPct(row.value, 1)}</span>
                </div>
                <div className="riskbar" style={{ marginTop: 5 }}>
                  <span style={{ width: `${Math.min(100, Math.max(1, (row.value ?? 0) * 100))}%`, background: row.color }} />
                </div>
              </div>
            ))}
          </div>

          <hr className="divider" />

          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
            <span className="chip tiny">
              <ShieldCheck size={12} aria-hidden /> {customer.score.firedRules.length} rule{customer.score.firedRules.length === 1 ? '' : 's'} fired
            </span>
            {customer.score.firedRules.slice(0, 6).map((rule) => (
              <span className="chip warn tiny" key={rule}>{rule}</span>
            ))}
            {customer.score.scoredAt && <span className="chip tiny">scored {shortWeek(customer.score.scoredAt)}</span>}
          </div>
        </Band>

        <Band title="Additive log-odds drivers" hint="TreeSHAP (LightGBM) + Integrated Gradients (AttnGRU), merged">
          <ShapWaterfall factors={customer.score.factors} max={9} />
        </Band>
      </div>

      <Band
        title="Attention-GRU week weighting"
        hint="How much of the sequence decision each week carried — the model attends to the newest weeks hardest"
        actions={<span className="chip tiny"><Zap size={12} aria-hidden /> {attention.length || weekLabels.length} weeks</span>}
      >
        <AttentionHeatmap weights={attention.length > 0 ? attention : weekLabels.map(() => 0)} labels={attention.length > 0 ? weekLabels.slice(-attention.length) : weekLabels} />
        {attention.length === 0 && (
          <p className="tiny faint" style={{ marginTop: 8 }}>
            No attention vector was persisted with this prediction. The strip above is the observed week axis.
          </p>
        )}
      </Band>
    </div>
  );
}

/* ========================================================================== */
/* tab 2 — what-if simulator                                                  */
/* ========================================================================== */

function WhatIfTab({ customer }: { customer: CustomerView }): React.JSX.Element {
  const baselines = useMemo(() => baselineLevers(customer), [customer]);
  const [levers, setLevers] = useState<Record<string, number> | null>(null);
  const [preset, setPreset] = useState<InterventionMethod | null>(null);
  const whatIf = useWhatIf(customer.id);
  const { mutate } = whatIf;

  const values = levers ?? baselines;
  const overrides = useMemo(() => {
    const payload: Record<string, number> = {};
    for (const spec of LEVERS) payload[spec.key] = values[spec.key];
    return payload;
  }, [values]);

  // One authoritative baseline call when the tab mounts (real model latency).
  const baselineSent = useRef(false);
  useEffect(() => {
    if (baselineSent.current) return;
    baselineSent.current = true;
    mutate({ overrides });
  }, [mutate, overrides]);

  // Debounced live re-score while the operator drags a lever.
  useEffect(() => {
    if (levers === null) return;
    const handle = window.setTimeout(() => {
      mutate({ overrides });
    }, 280);
    return () => window.clearTimeout(handle);
  }, [levers, mutate, overrides]);

  const applyLevers = useCallback(
    (next: Record<string, number>) => {
      setLevers(next);
    },
    [],
  );

  const applyPreset = useCallback(
    (method: InterventionMethod) => {
      const relief = reliefOverrides(method, { ...customer.latest, ...baselines });
      if (!relief) return;
      const next: Record<string, number> = { ...values };
      for (const spec of LEVERS) {
        const patched = asNumber(relief[spec.key]);
        if (patched !== null) next[spec.key] = patched;
      }
      setPreset(method);
      setLevers(next);
      mutate({
        overrides: { ...next, ...relief },
      });
    },
    [baselines, customer.latest, mutate, values],
  );

  const reset = useCallback(() => {
    setPreset(null);
    setLevers(null);
    mutate({ overrides: baselines });
  }, [baselines, mutate]);

  const result = normalizeWhatIf(whatIf.data);
  const before = result?.before ?? customer.score.risk;
  const after = result?.after ?? null;
  const tierBefore = result?.tierBefore ?? customer.score.tier;
  const tierAfter = result?.tierAfter ?? null;

  return (
    <div className="grid" style={{ gap: 'var(--space-4)' }}>
      <Band
        title="Live counterfactual simulator"
        hint="Every edit re-scores the causal 12-week window through the production EWS ensemble"
        actions={
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            <button type="button" className="btn sm" onClick={reset} disabled={whatIf.isPending}>
              <RefreshCw size={13} aria-hidden /> Reset
            </button>
            <span className="chip tiny mono">
              {whatIf.isPending ? 'scoring…' : result?.latencyMs != null ? `${result.latencyMs.toFixed(1)} ms` : 'idle'}
            </span>
          </div>
        }
      >
        {whatIf.isError && <ErrorBanner error={whatIf.error} title="What-If scoring failed" onRetry={() => mutate({ overrides })} />}

        <div className="grid g2" style={{ gap: 'var(--space-5)' }}>
          <div>
            <div className="tiny faint" style={{ marginBottom: 10 }}>
              <SlidersHorizontal size={12} aria-hidden /> Feature levers (absolute values for the latest week)
            </div>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
              {LEVERS.map((spec) => {
                const value = values[spec.key];
                const baseline = leverBaseline(spec, customer);
                const changed = baseline !== null && Math.abs(value - baseline) > 1e-6;
                return (
                  <div key={spec.key}>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', gap: 10 }}>
                      <label className="small" htmlFor={`lever-${spec.key}`} style={{ fontWeight: 550 }}>
                        {spec.label}
                        {changed && <span className="badge accent" style={{ marginLeft: 8 }}>edited</span>}
                      </label>
                      <span className="mono small">{spec.format(value)}</span>
                    </div>
                    <div className="tiny faint">{spec.hint}{baseline !== null ? ` · baseline ${spec.format(baseline)}` : ' · no baseline observed'}</div>
                    <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginTop: 4 }}>
                      <input
                        id={`lever-${spec.key}`}
                        type="range"
                        min={spec.min}
                        max={spec.max}
                        step={spec.step}
                        value={value}
                        onChange={(event) => applyLevers({ ...values, [spec.key]: Number(event.target.value) })}
                        style={{ flex: 1, accentColor: 'var(--accent)' }}
                      />
                      <input
                        type="number"
                        className="input"
                        aria-label={`${spec.label} exact value`}
                        min={spec.min}
                        max={spec.max}
                        step={spec.step}
                        value={Number.isFinite(value) ? value : 0}
                        onChange={(event) => {
                          const next = Number(event.target.value);
                          applyLevers({ ...values, [spec.key]: Number.isFinite(next) ? next : 0 });
                        }}
                        style={{ width: 104, padding: '5px 8px', fontFamily: 'var(--mono)' }}
                      />
                    </div>
                  </div>
                );
              })}
            </div>

            <div style={{ marginTop: 18 }}>
              <div className="tiny faint" style={{ marginBottom: 8 }}>One-click relief presets (deterministic mappings)</div>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
                {RELIEF_METHODS.map((method) => (
                  <button
                    type="button"
                    key={method}
                    className={`btn sm${preset === method ? ' primary' : ''}`}
                    onClick={() => applyPreset(method)}
                    disabled={whatIf.isPending}
                  >
                    <Sparkles size={13} aria-hidden /> {methodLabel(method)}
                  </button>
                ))}
              </div>
            </div>
          </div>

          <div>
            <div style={{ display: 'flex', gap: 'var(--space-3)', flexWrap: 'wrap' }}>
              <div className="card flat tight" style={{ flex: '1 1 140px' }}>
                <div className="eyebrow">Before</div>
                <div className="stat-value" style={{ fontSize: 26, color: tierColor(tierBefore) }}>{formatPct(before, 1)}</div>
                <RiskBadge tier={tierBefore} />
              </div>
              <div className="card flat tight" style={{ flex: '1 1 140px' }}>
                <div className="eyebrow">After</div>
                <div className="stat-value" style={{ fontSize: 26, color: tierColor(tierAfter) }}>{formatPct(after, 1)}</div>
                <RiskBadge tier={tierAfter} />
              </div>
            </div>

            <div style={{ marginTop: 12, display: 'flex', flexWrap: 'wrap', gap: 8 }}>
              {before !== null && after !== null && (
                <span className={`chip tiny ${after < before ? 'ok' : after > before ? 'danger' : ''}`}>
                  {after < before ? '▼' : after > before ? '▲' : '■'} {ppDelta(before, after)} probability
                </span>
              )}
              {tierBefore && tierAfter && tierBefore !== tierAfter && (
                <span className="chip warn tiny">tier {tierBefore} → {tierAfter}</span>
              )}
              {result?.scoringMs != null && <span className="chip tiny mono">model {result.scoringMs.toFixed(1)} ms</span>}
              {result?.modelVersion && <span className="chip tiny mono">{result.modelVersion}</span>}
            </div>

            <div style={{ marginTop: 14 }}>
              <div className="tiny faint" style={{ marginBottom: 6 }}>Applied overrides</div>
              {result && result.applied.length > 0 ? (
                <div className="table-wrap">
                  <table className="table">
                    <thead>
                      <tr><th>Feature</th><th className="num">Value</th></tr>
                    </thead>
                    <tbody>
                      {result.applied.map((entry) => (
                        <tr key={entry.key}>
                          <td className="mono tiny">{entry.key}</td>
                          <td className="num mono-cell">{entry.value.toLocaleString('en-IN', { maximumFractionDigits: 2 })}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <p className="small faint">No overrides applied — this is the observed baseline.</p>
              )}
            </div>

            {result && result.driverChanges.length > 0 && (
              <div style={{ marginTop: 14 }}>
                <div className="tiny faint" style={{ marginBottom: 6 }}>Largest driver movements (log-odds)</div>
                <div className="table-wrap">
                  <table className="table">
                    <thead>
                      <tr><th>Driver</th><th className="num">Before</th><th className="num">After</th><th className="num">Δ</th></tr>
                    </thead>
                    <tbody>
                      {result.driverChanges.map((entry) => (
                        <tr key={entry.feature}>
                          <td className="tiny">{entry.feature.replaceAll('_', ' ')}</td>
                          <td className="num mono-cell">{entry.before === null ? '—' : entry.before.toFixed(3)}</td>
                          <td className="num mono-cell">{entry.after === null ? '—' : entry.after.toFixed(3)}</td>
                          <td className={`num mono-cell ${entry.delta > 0 ? 'trend-down' : 'trend-up'}`}>
                            {entry.delta > 0 ? '+' : '−'}{Math.abs(entry.delta).toFixed(3)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        </div>
      </Band>

      <p className="tiny faint">
        Counterfactuals are computed in memory against the causal history window and are never persisted — the persisted score is
        unchanged until the next weekly ingestion.
      </p>
    </div>
  );
}

/* ========================================================================== */
/* tab 3 — agentic case & journey                                             */
/* ========================================================================== */

interface ReliefRow {
  method: InterventionMethod;
  after: number | null;
  deltaPp: number | null;
  tier: RiskTier | null;
  latencyMs: number | null;
  error: string | null;
  unsupported: boolean;
}

function CaseTab({
  customer,
  journey,
  journeyError,
  onRetryJourney,
}: {
  customer: CustomerView;
  journey: JourneyView;
  journeyError: unknown;
  onRetryJourney: () => void;
}): React.JSX.Element {
  const [reliefRows, setReliefRows] = useState<ReliefRow[]>([]);
  const [reliefBusy, setReliefBusy] = useState(false);
  const [reliefError, setReliefError] = useState<unknown>(null);
  const [selectedWeek, setSelectedWeek] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const abortRef = useRef<AbortController | null>(null);

  const latestCase = useMemo(() => {
    const sorted = [...journey.interventions].sort((a, b) => (b.week ?? '').localeCompare(a.week ?? ''));
    return sorted[0] ?? null;
  }, [journey.interventions]);

  const eligible = useMemo(() => {
    const declared = latestCase?.eligibleMethods ?? [];
    const candidates = declared.length > 0 ? declared : latestCase?.method ? [latestCase.method] : [];
    return [...new Set(candidates)];
  }, [latestCase]);

  const runRelief = useCallback(async () => {
    if (eligible.length === 0) return;
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    setReliefBusy(true);
    setReliefError(null);
    const baseline = { ...customer.latest, ...customer.emiInr !== null ? { emi_amount_inr: customer.emiInr } : {} };
    const before = customer.score.risk;
    try {
      const rows = await Promise.all(
        eligible.map(async (method): Promise<ReliefRow> => {
          const overrides = reliefOverrides(method, baseline);
          if (!overrides) {
            return { method, after: null, deltaPp: null, tier: null, latencyMs: null, error: null, unsupported: true };
          }
          try {
            const raw = await endpoints.postWhatIf(customer.id, { overrides }, controller.signal);
            const view = normalizeWhatIf(raw);
            return {
              method,
              after: view?.after ?? null,
              deltaPp: view?.after != null && before != null ? (view.after - before) * 100 : null,
              tier: view?.tierAfter ?? null,
              latencyMs: view?.latencyMs ?? null,
              error: null,
              unsupported: false,
            };
          } catch (error) {
            if (error instanceof DOMException && error.name === 'AbortError') throw error;
            return {
              method,
              after: null,
              deltaPp: null,
              tier: null,
              latencyMs: null,
              error: error instanceof Error ? error.message : 'scoring failed',
              unsupported: false,
            };
          }
        }),
      );
      setReliefRows(rows);
    } catch (error) {
      if (!(error instanceof DOMException && error.name === 'AbortError')) setReliefError(error);
    } finally {
      setReliefBusy(false);
    }
  }, [customer, eligible]);

  useEffect(() => () => abortRef.current?.abort(), []);

  const points = journey.points;
  const activeWeek = selectedWeek ?? (points.length > 0 ? points[points.length - 1].week : null);
  const activePoint = points.find((point) => point.week === activeWeek) ?? null;
  const best = reliefRows
    .filter((row) => row.deltaPp !== null)
    .sort((a, b) => (a.deltaPp ?? 0) - (b.deltaPp ?? 0))[0];

  const copyDraft = useCallback(async () => {
    const text = latestCase?.outreach;
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1800);
    } catch {
      setCopied(false);
    }
  }, [latestCase]);

  return (
    <div className="grid" style={{ gap: 'var(--space-4)' }}>
      {journeyError != null && <ErrorBanner error={journeyError} title="Journey replay unavailable" onRetry={onRetryJourney} />}

      <div className="grid g2">
        <Band title="Compliance audit checklist" hint="Deterministic policy gate — evaluated from real customer columns, never the LLM">
          <ul style={{ listStyle: 'none', margin: 0, padding: 0, display: 'flex', flexDirection: 'column', gap: 10 }}>
            {customer.flags.map((flag) => (
              <li key={flag.key} style={{ display: 'flex', gap: 10, alignItems: 'flex-start' }}>
                <span
                  style={{
                    width: 20,
                    height: 20,
                    borderRadius: '50%',
                    display: 'grid',
                    placeItems: 'center',
                    flex: 'none',
                    background: flag.ok ? 'var(--ok-soft)' : 'var(--danger-soft)',
                    color: flag.ok ? 'var(--ok)' : 'var(--danger)',
                  }}
                  aria-hidden
                >
                  {flag.ok ? <Check size={12} /> : <Ban size={12} />}
                </span>
                <div>
                  <div className="small" style={{ fontWeight: 550 }}>{flag.ok ? flag.pass : flag.fail}</div>
                  <div className="tiny faint">{flag.detail}</div>
                </div>
              </li>
            ))}
          </ul>
          <hr className="divider" />
          <div className={`chip ${customer.hardStopReasons.length > 0 ? 'danger' : 'ok'} tiny`}>
            {customer.hardStopReasons.length > 0 ? 'HARD STOPPED' : 'ELIGIBLE FOR OUTREACH'}
          </div>
        </Band>

        <Band
          title="LangGraph stress diagnosis"
          hint={latestCase ? `Case #${latestCase.id ?? '—'} · ${latestCase.status}` : 'No case has been generated for this customer'}
        >
          {latestCase ? (
            <div>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, marginBottom: 10 }}>
                {latestCase.stressType && <span className="badge medium">{latestCase.stressType.replaceAll('_', ' ')}</span>}
                {latestCase.severity && <span className="chip tiny">severity {latestCase.severity}</span>}
                <span className="chip tiny">{methodLabel(latestCase.method)}</span>
                {latestCase.channel && <span className="chip tiny">{latestCase.channel}</span>}
              </div>
              <p className="small" style={{ color: 'var(--text-2)' }}>
                {latestCase.narrative ?? 'The strategist did not persist a narrative for this case.'}
              </p>
              {latestCase.hardStopReason && (
                <p className="small" style={{ color: 'var(--danger)', marginTop: 8 }}>
                  <AlertTriangle size={13} aria-hidden /> {latestCase.hardStopReason}
                </p>
              )}
              {latestCase.counterfactualSummary && (
                <div className="card flat tight" style={{ marginTop: 12 }}>
                  <div className="eyebrow">Counterfactual summary</div>
                  <p className="small" style={{ marginTop: 4 }}>{latestCase.counterfactualSummary}</p>
                  <div className="mono tiny faint" style={{ marginTop: 6 }}>
                    {formatPct(latestCase.riskBefore, 1)} → {formatPct(latestCase.riskAfter, 1)}
                  </div>
                </div>
              )}
            </div>
          ) : (
            <EmptyState icon={Scale} title="No case on record" hint="The agentic engine only opens a case once a Medium/High score fires an early-warning rule." />
          )}
        </Band>
      </div>

      <Band
        title="Counterfactual relief comparison"
        hint="Each eligible offer is re-scored live through the production ensemble — projected risk drop, not a rule of thumb"
        actions={
          <button type="button" className="btn sm primary" onClick={() => void runRelief()} disabled={reliefBusy || eligible.length === 0}>
            <FlaskConical size={13} aria-hidden /> {reliefBusy ? 'Simulating…' : 'Simulate offers'}
          </button>
        }
      >
        {reliefError != null && <ErrorBanner error={reliefError} title="Relief simulation failed" onRetry={() => void runRelief()} />}
        {reliefRows.length > 0 ? (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Offer</th>
                  <th className="num">Projected risk</th>
                  <th className="num">Δ vs current</th>
                  <th>Tier</th>
                  <th className="num">Latency</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td><b>No action</b><span className="row-sub">observed score</span></td>
                  <td className="num mono-cell">{formatPct(customer.score.risk, 1)}</td>
                  <td className="num mono-cell">—</td>
                  <td><RiskBadge tier={customer.score.tier} /></td>
                  <td className="num mono-cell">—</td>
                </tr>
                {reliefRows.map((row) => (
                  <tr key={row.method}>
                    <td>
                      <b>{methodLabel(row.method)}</b>
                      {best?.method === row.method && <span className="badge ok" style={{ marginLeft: 8 }}>best</span>}
                      <span className="row-sub">{row.unsupported ? 'manual execution — no automated counterfactual' : row.error ?? 'ensemble re-score'}</span>
                    </td>
                    <td className="num mono-cell">{formatPct(row.after, 1)}</td>
                    <td className={`num mono-cell ${row.deltaPp == null ? '' : row.deltaPp < 0 ? 'trend-up' : 'trend-down'}`}>
                      {row.deltaPp == null ? '—' : `${row.deltaPp < 0 ? '−' : '+'}${Math.abs(row.deltaPp).toFixed(1)}pp`}
                    </td>
                    <td>{row.tier ? <RiskBadge tier={row.tier} /> : <span className="faint">—</span>}</td>
                    <td className="num mono-cell">{row.latencyMs == null ? '—' : `${row.latencyMs.toFixed(1)} ms`}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="small faint">
            {eligible.length === 0
              ? 'No eligible relief methods were recorded for this customer.'
              : 'Simulate to compare the calibrated risk drop of every eligible offer side by side.'}
          </p>
        )}
      </Band>

      <div className="grid g2">
        <Band
          title="Outreach draft"
          hint={latestCase ? `Tone: ${latestCase.tone ?? 'not set'} · channel ${latestCase.channel ?? '—'}` : 'No draft on record'}
          actions={
            <button type="button" className="btn sm" onClick={() => void copyDraft()} disabled={!latestCase?.outreach}>
              {copied ? <Check size={13} aria-hidden /> : <Copy size={13} aria-hidden />} {copied ? 'Copied' : 'Copy'}
            </button>
          }
        >
          {latestCase?.outreach ? (
            <div
              className="small"
              style={{
                background: 'var(--surface-2)',
                border: '1px solid var(--border)',
                borderRadius: 'var(--radius)',
                padding: '12px 14px',
                whiteSpace: 'pre-wrap',
                lineHeight: 1.65,
              }}
            >
              {latestCase.outreach}
            </div>
          ) : (
            <EmptyState icon={ClipboardList} title="No outreach copy" hint="The draft is generated when the case reaches the HITL gate." />
          )}
          <p className="tiny faint" style={{ marginTop: 10 }}>
            Edits are applied and persisted from the Approvals workspace — this view is a read-only draft.
          </p>
        </Band>

        <Band
          title="Journey replay"
          hint={`Read-only · ${points.length} observed week${points.length === 1 ? '' : 's'} · GET /customers/${customer.id}/journey`}
          actions={<span className="chip tiny"><History size={12} aria-hidden /> read only</span>}
        >
          {points.length === 0 ? (
            <EmptyState icon={History} title="No history window" hint="Cassandra returned no weekly snapshots for this customer." />
          ) : (
            <>
              <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', marginBottom: 12 }} role="group" aria-label="Select a week">
                {points.slice(-14).map((point) => (
                  <button
                    type="button"
                    key={point.week}
                    className={`btn sm${point.week === activeWeek ? ' primary' : ''}`}
                    onClick={() => setSelectedWeek(point.week)}
                    aria-pressed={point.week === activeWeek}
                  >
                    {shortWeek(point.week)}
                  </button>
                ))}
              </div>
              {activePoint && (
                <div className="card flat tight">
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
                    <div>
                      <div className="eyebrow">Week of {shortWeek(activePoint.week)}</div>
                      <div className="mono" style={{ fontSize: 18, fontWeight: 600 }}>{formatPct(activePoint.risk, 1)}</div>
                    </div>
                    <RiskBadge tier={activePoint.tier} />
                  </div>
                  <div className="kv" style={{ marginTop: 10 }}>
                    <div><dt>salary delay</dt><dd>{activePoint.values['salary_delay_days'] ?? '—'} d</dd></div>
                    <div><dt>avg balance</dt><dd>{formatInr(asNumber(activePoint.values['avg_daily_balance_inr']), true)}</dd></div>
                    <div><dt>card utilisation</dt><dd>{activePoint.values['credit_card_utilization_pct'] ?? '—'}%</dd></div>
                    <div><dt>lending apps</dt><dd>{activePoint.values['upi_to_lending_apps_count'] ?? '—'}</dd></div>
                    <div><dt>savings drawdown</dt><dd>{activePoint.values['savings_drawdown_pct'] ?? '—'}%</dd></div>
                    <div><dt>shock</dt><dd>{activePoint.values['external_shock_flag'] === 1 ? 'yes' : 'no'}</dd></div>
                  </div>
                  <p className="tiny faint" style={{ marginTop: 8 }}>
                    Replay is strictly historical: no write path is reachable from this view.
                  </p>
                </div>
              )}
            </>
          )}
        </Band>
      </div>
    </div>
  );
}

/* ========================================================================== */
/* tab 4 — transaction intelligence                                           */
/* ========================================================================== */

interface ParsedTxn {
  merchant: string;
  amountInr: number;
  dateIso: string | null;
  category: string | null;
}

interface ParseResult {
  rows: ParsedTxn[];
  errors: string[];
}

function parseTransactions(raw: string): ParseResult {
  const trimmed = raw.trim();
  if (trimmed === '') return { rows: [], errors: [] };

  if (trimmed.startsWith('[') || trimmed.startsWith('{')) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      return { rows: [], errors: ['The pasted JSON is not valid.'] };
    }
    const list = Array.isArray(parsed) ? parsed : asArray(readKey(parsed, 'transactions'));
    const rows: ParsedTxn[] = [];
    const errors: string[] = [];
    list.forEach((entry, index) => {
      const merchant = firstString(readKey(entry, 'merchant'), readKey(entry, 'name'), readKey(entry, 'description'));
      const amount = firstNumber(readKey(entry, 'amount_inr'), readKey(entry, 'amount'), readKey(entry, 'value'));
      if (!merchant || amount === null) {
        errors.push(`Row ${index + 1}: merchant and amount are required.`);
        return;
      }
      rows.push({
        merchant,
        amountInr: amount,
        dateIso: firstString(readKey(entry, 'txn_timestamp'), readKey(entry, 'date'), readKey(entry, 'timestamp')),
        category: firstString(readKey(entry, 'category')),
      });
    });
    return { rows, errors };
  }

  const rows: ParsedTxn[] = [];
  const errors: string[] = [];
  trimmed.split(/\r?\n/).forEach((line, index) => {
    const text = line.trim();
    if (text === '') return;
    const parts = text.split(',').map((part) => part.trim());
    const merchant = parts[0] ?? '';
    const amount = asNumber(parts[1]);
    if (merchant === '' || amount === null) {
      errors.push(`Line ${index + 1}: expected "merchant, amount".`);
      return;
    }
    rows.push({ merchant, amountInr: amount, dateIso: parts[2] ?? null, category: parts[3] ?? null });
  });
  return { rows, errors };
}

function TxnTab({ customerId, customer }: { customerId: string; customer: CustomerView }): React.JSX.Element {
  const [raw, setRaw] = useState('');
  const [applyToScore, setApplyToScore] = useState(true);
  const [parseErrors, setParseErrors] = useState<string[]>([]);
  const analyze = useTransactionsAnalyze(customerId);

  const submit = useCallback(
    (apply: boolean) => {
      const parsed = parseTransactions(raw);
      setParseErrors(parsed.errors);
      if (parsed.rows.length === 0) return;
      const transactions = parsed.rows.map((row) => {
        const wire: Record<string, unknown> = {
          merchant: row.merchant,
          amount_inr: row.amountInr,
          // The aggregation tier reads `amount`/`date`; ship both spellings so
          // the canonical EWS override maths is fed either way.
          amount: row.amountInr,
        };
        if (row.dateIso) {
          wire['txn_timestamp'] = row.dateIso;
          wire['date'] = row.dateIso;
        }
        if (row.category) wire['category'] = row.category;
        return {
          merchant: row.merchant,
          amount_inr: row.amountInr,
          txn_timestamp: row.dateIso ?? undefined,
          ...wire,
        };
      });
      analyze.mutate({ transactions, apply_to_score: apply });
    },
    [analyze, raw],
  );

  const result = isRecord(analyze.data) ? analyze.data : null;
  const classifications = useMemo(() => {
    const list = asArray(readKey(result, 'transactions') ?? readKey(result, 'classifications'));
    return list
      .filter(isRecord)
      .map((entry) => ({
        merchant: firstString(readKey(entry, 'merchant')) ?? '—',
        amount: firstNumber(readKey(entry, 'amount_inr'), readKey(entry, 'amount')),
        category: firstString(readKey(entry, 'category')) ?? 'other',
        source: firstString(readKey(entry, 'source'), readKey(entry, 'classification_source')) ?? '—',
        confidence: firstNumber(readKey(entry, 'confidence')),
        week: firstString(readKey(entry, 'week_label'), readKey(entry, 'week')),
      }));
  }, [result]);

  const derived = useMemo(() => {
    const source = readKey(result, 'overrides') ?? readKey(result, 'derived_features');
    if (!isRecord(source)) return [] as Array<{ key: string; value: number }>;
    return Object.entries(source)
      .map(([key, value]) => ({ key, value: asNumber(value) ?? 0 }))
      .sort((a, b) => Math.abs(b.value) - Math.abs(a.value));
  }, [result]);

  const preview = useMemo(() => normalizeWhatIf(readKey(result, 'score') ?? readKey(result, 'score_preview')), [result]);
  const latency = firstNumber(readKey(result, 'latency_ms'));

  const velocity = useMemo(() => {
    const fields: Array<{ key: string; label: string }> = [
      { key: 'discretionary_spend_inr', label: 'Discretionary spend' },
      { key: 'gambling_lottery_spend_inr', label: 'Gambling / lottery' },
      { key: 'upi_to_lending_apps_amount_inr', label: 'Lending-app transfers' },
      { key: 'savings_drawdown_pct', label: 'Savings drawdown' },
    ];
    return fields.map((field) => {
      const series = customer.history
        .map((row) => asNumber(row.values[field.key]))
        .filter((value): value is number => value !== null);
      const recent = series.slice(-4);
      const baseline = series.slice(-12, -4);
      const mean = (values: number[]): number =>
        values.length === 0 ? 0 : values.reduce((sum, value) => sum + value, 0) / values.length;
      const recentMean = mean(recent);
      const baselineMean = mean(baseline);
      const velocityPct =
        baselineMean === 0 ? (recentMean === 0 ? 0 : 100) : ((recentMean - baselineMean) / Math.max(baselineMean, 1)) * 100;
      return { ...field, series, recentMean, baselineMean, velocityPct };
    });
  }, [customer.history]);

  return (
    <div className="grid" style={{ gap: 'var(--space-4)' }}>
      <Band
        title="Transaction classifier"
        hint="Paste JSON (merchant, amount_inr | amount, optional date/category) or one “merchant, amount” per line"
        actions={<span className="chip tiny"><CreditCard size={12} aria-hidden /> {classifications.length} rows</span>}
      >
        <div className="grid g2" style={{ gap: 'var(--space-4)' }}>
          <div className="field">
            <label htmlFor="txn-input">Raw transactions</label>
            <textarea
              id="txn-input"
              className="textarea"
              spellCheck={false}
              value={raw}
              onChange={(event) => setRaw(event.target.value)}
              placeholder={'swiggy instamart, 1840\nparimatch, 2500\nbajaj finserv, 15000, 2026-03-02'}
              style={{ minHeight: 168, fontFamily: 'var(--mono)', fontSize: 12.5 }}
            />
            <div className="toolbar" style={{ marginTop: 8 }}>
              <button type="button" className="btn primary" onClick={() => submit(applyToScore)} disabled={analyze.isPending || raw.trim() === ''}>
                <Zap size={14} aria-hidden /> {analyze.isPending ? 'Analyzing…' : 'Analyze transactions'}
              </button>
              <label className="small" style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <input type="checkbox" checked={applyToScore} onChange={(event) => setApplyToScore(event.target.checked)} />
                Apply to EWS score
              </label>
            </div>
            {parseErrors.length > 0 && (
              <div className="error-banner" role="alert" style={{ marginTop: 10, marginBottom: 0 }}>
                <AlertTriangle size={16} aria-hidden />
                <div className="msg">
                  <b>Some rows were skipped.</b> {parseErrors.slice(0, 3).join(' ')}
                  {parseErrors.length > 3 ? ` (+${parseErrors.length - 3} more)` : ''}
                </div>
              </div>
            )}
          </div>

          <div>
            <div className="tiny faint" style={{ marginBottom: 8 }}>Derived canonical EWS features</div>
            {derived.length === 0 ? (
              <p className="small faint">Run an analysis to see the EWS overrides the classifier derives from these transactions.</p>
            ) : (
              <div className="table-wrap" style={{ maxHeight: 240, overflowY: 'auto' }}>
                <table className="table">
                  <thead><tr><th>Feature</th><th className="num">Value</th></tr></thead>
                  <tbody>
                    {derived.map((entry) => (
                      <tr key={entry.key}>
                        <td className="mono tiny">{entry.key}</td>
                        <td className="num mono-cell">{entry.value.toLocaleString('en-IN', { maximumFractionDigits: 2 })}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
            {latency !== null && <div className="tiny faint" style={{ marginTop: 8 }}>Classification + aggregation <span className="mono">{latency.toFixed(1)} ms</span></div>}
          </div>
        </div>

        {analyze.isError && <ErrorBanner error={analyze.error} title="Transaction analysis failed" onRetry={() => submit(applyToScore)} />}
      </Band>

      {preview && (
        <Band title="EWS preview" hint="The derived features are scored as overrides on the causal window — nothing is persisted">
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 'var(--space-4)', alignItems: 'center' }}>
            <div>
              <div className="eyebrow">Before</div>
              <div className="mono" style={{ fontSize: 22, fontWeight: 600 }}>{formatPct(preview.before, 1)}</div>
              <RiskBadge tier={preview.tierBefore ?? customer.score.tier} />
            </div>
            <ArrowRight size={18} aria-hidden style={{ color: 'var(--text-3)' }} />
            <div>
              <div className="eyebrow">After</div>
              <div className="mono" style={{ fontSize: 22, fontWeight: 600, color: tierColor(preview.tierAfter) }}>{formatPct(preview.after, 1)}</div>
              <RiskBadge tier={preview.tierAfter} />
            </div>
            <span className={`chip tiny ${preview.after < preview.before ? 'ok' : 'danger'}`}>
              {preview.after < preview.before ? '▼' : '▲'} {ppDelta(preview.before, preview.after)}
            </span>
            {preview.latencyMs != null && <span className="chip tiny mono">{preview.latencyMs.toFixed(1)} ms</span>}
            <button type="button" className="btn sm" onClick={() => submit(true)} disabled={analyze.isPending}>
              <RefreshCw size={13} aria-hidden /> Re-apply to EWS
            </button>
          </div>
        </Band>
      )}

      {classifications.length > 0 && (
        <Band title="Live classification" hint="Longest-match keyword rules first, one batched LLM fallback for unknown merchants">
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th>Merchant</th>
                  <th>Category</th>
                  <th>Source</th>
                  <th>Week</th>
                  <th className="num">Amount</th>
                  <th className="num">Confidence</th>
                </tr>
              </thead>
              <tbody>
                {classifications.map((row, index) => (
                  <tr key={`${row.merchant}-${index}`}>
                    <td>{row.merchant}</td>
                    <td><span className="badge neutral">{row.category.replaceAll('_', ' ')}</span></td>
                    <td className="tiny faint">{row.source}</td>
                    <td className="mono-cell">{row.week ?? '—'}</td>
                    <td className="num mono-cell">{formatInr(row.amount, false)}</td>
                    <td className="num mono-cell">{row.confidence == null ? '—' : `${(row.confidence * 100).toFixed(0)}%`}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Band>
      )}

      <Band title="12-week behavioural velocity" hint="Last 4 weeks vs the prior 8 weeks, computed from the stored weekly snapshots">
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(200px, 1fr))', gap: 14 }}>
          {velocity.map((row) => (
            <div className="card flat tight" key={row.key}>
              <div className="tiny faint">{row.label}</div>
              <div className="mono" style={{ fontSize: 16, fontWeight: 600 }}>
                {row.key.includes('_pct') ? `${row.recentMean.toFixed(1)}%` : formatInr(row.recentMean, true)}
              </div>
              <div className={`tiny ${row.velocityPct > 0 ? 'trend-down' : row.velocityPct < 0 ? 'trend-up' : 'faint'}`}>
                {row.velocityPct === 0 ? 'flat 4w vs 8w' : `${row.velocityPct > 0 ? '▲ +' : '▼ '}${row.velocityPct.toFixed(1)}% 4w vs 8w`}
              </div>
              <Sparkline
                data={row.series}
                height={34}
                color={row.velocityPct > 0 ? SERIES.high : SERIES.low}
                ariaLabel={`${row.label} velocity`}
              />
            </div>
          ))}
        </div>
        <p className="tiny faint" style={{ marginTop: 10 }}>
          <Wallet size={12} aria-hidden /> Velocity uses mean weekly spend per window, so a flat series reports 0.0% — never a false collapse.
        </p>
      </Band>

      <p className="tiny faint">
        <BadgeCheck size={12} aria-hidden /> Classification never double-classifies a row: pre-labelled categories pass through untouched.
      </p>
    </div>
  );
}
