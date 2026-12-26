/**
 * Model Report (`/models`) — LLD §9.2 #6.
 *
 * Renders the trained EWS evaluation report served from `reports/metrics.json`
 * via `GET /api/models/report`. The response shape is consumed adaptively:
 * every section renders only when its real fields exist — the page never
 * invents a number. Sections:
 *   1. Holdout model comparison table (LGB vs AttnGRU vs 0.6/0.4 baseline vs
 *      History-Aware Calibrated Stacker, plus every other entry in `results`).
 *   2. ROC & PR curves (recharts, from the real `curves` points).
 *   3. Reliability / calibration diagram with the real ECE.
 *   4. AUC-by-week chart.
 *   5. Cost-matrix tier performance + cost-based thresholds.
 *   6. Rule Prefilter vs LightGBM Cascade ablation + architecture ablations.
 */

import { useMemo } from 'react';
import {
  ResponsiveContainer,
  LineChart,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  Legend,
  ReferenceLine,
} from 'recharts';
import { BarChart3, GitBranch, Gauge, ListChecks, Workflow } from 'lucide-react';
import { useModelReport } from '../api/hooks';
import { EmptyState, ErrorBanner, Skeleton, StatCard, chartTooltip, SERIES } from '../components';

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

function readKey(source: unknown, key: string): unknown {
  if (!isRecord(source) || !(key in source)) return undefined;
  return (source as Record<string, unknown>)[key];
}

function fmt(value: number | null, digits = 4): string {
  return value == null ? '—' : value.toFixed(digits);
}

function fmtPct1(value: number | null): string {
  return value == null ? '—' : `${value.toFixed(1)}%`;
}

/* --------------------------------------------------------- report sections */

interface ModelRow {
  name: string;
  aucRoc: number | null;
  aucPr: number | null;
  brier: number | null;
  ece: number | null;
  precision: number | null;
  recall: number | null;
  f1: number | null;
  threshold: number | null;
}

type RowTag = 'deployed' | 'calibrated' | 'baseline' | 'tabular' | 'sequence' | null;

function tagModel(name: string): RowTag {
  const lower = name.toLowerCase();
  if (lower.startsWith('final')) return 'deployed';
  if (lower.includes('platt')) return 'calibrated';
  if (lower.includes('0.6/0.4')) return 'baseline';
  if (lower.includes('lightgbm (raw')) return 'tabular';
  if (lower.includes('attention-gru')) return 'sequence';
  return null;
}

const TAG_LABELS: Record<Exclude<RowTag, null>, string> = {
  deployed: 'Deployed',
  calibrated: 'Calibrated stacker',
  baseline: 'Baseline',
  tabular: 'LightGBM',
  sequence: 'AttnGRU',
};

function normalizeModelRows(results: unknown): ModelRow[] {
  if (!isRecord(results)) return [];
  const rows: ModelRow[] = [];
  for (const [name, metrics] of Object.entries(results)) {
    if (!isRecord(metrics)) continue;
    rows.push({
      name,
      aucRoc: asNumber(metrics.auc_roc),
      aucPr: asNumber(metrics.auc_pr),
      brier: asNumber(metrics.brier),
      ece: asNumber(metrics.ece),
      precision: asNumber(metrics.precision),
      recall: asNumber(metrics.recall),
      f1: asNumber(metrics.f1),
      threshold: asNumber(metrics.threshold),
    });
  }
  // Deployed FINAL model first, then the rest in their natural order.
  rows.sort((a, b) => Number(tagModel(b.name) === 'deployed') - Number(tagModel(a.name) === 'deployed'));
  return rows;
}

interface CurvePoint {
  x: number;
  y: number;
}

function normalizeCurve(raw: unknown): CurvePoint[] {
  if (!Array.isArray(raw)) return [];
  const points: CurvePoint[] = [];
  for (const entry of raw) {
    if (Array.isArray(entry) && entry.length >= 2) {
      const x = asNumber(entry[0]);
      const y = asNumber(entry[1]);
      if (x != null && y != null) points.push({ x, y });
    } else if (isRecord(entry)) {
      const x = asNumber(entry.x);
      const y = asNumber(entry.y);
      if (x != null && y != null) points.push({ x, y });
    }
  }
  return points;
}

interface Curves {
  final: CurvePoint[];
  lgb: CurvePoint[];
  gru: CurvePoint[];
  roc: boolean;
  pr: boolean;
}

function normalizeCurves(data: unknown): Curves {
  const empty: Curves = { final: [], lgb: [], gru: [], roc: false, pr: false };
  if (!isRecord(data)) return empty;
  const pickCurve = (model: string, kind: 'roc' | 'pr'): CurvePoint[] =>
    normalizeCurve(readKey(readKey(data, model), kind));
  const final = pickCurve('final', 'roc');
  const finalPr = pickCurve('final', 'pr');
  return {
    final,
    lgb: pickCurve('lgb', 'roc'),
    gru: pickCurve('gru', 'roc'),
    roc: final.length > 0,
    pr: finalPr.length > 0,
  };
}

interface ReliabilityBin {
  pred: number;
  obs: number;
  n: number;
}

function normalizeReliability(data: unknown): { calibrated: ReliabilityBin[]; uncalibrated: ReliabilityBin[] } {
  const empty: ReliabilityBin[] = [];
  if (!isRecord(data)) return { calibrated: empty, uncalibrated: empty };
  const readBins = (key: string): ReliabilityBin[] => {
    const binsRaw = readKey(data, key);
    if (!Array.isArray(binsRaw)) return [];
    const bins: ReliabilityBin[] = [];
    for (const entry of binsRaw) {
      if (Array.isArray(entry) && entry.length >= 3) {
        const pred = asNumber(entry[0]);
        const obs = asNumber(entry[1]);
        const n = asNumber(entry[2]);
        if (pred != null && obs != null && n != null) bins.push({ pred, obs, n });
      } else if (isRecord(entry)) {
        const pred = asNumber(entry.pred);
        const obs = asNumber(entry.obs);
        const n = asNumber(entry.n) ?? 0;
        if (pred != null && obs != null) bins.push({ pred, obs, n });
      }
    }
    return bins;
  };
  return { calibrated: readBins('calibrated'), uncalibrated: readBins('uncalibrated') };
}

interface WeekAuc {
  week: number;
  lgb: number | null;
  gru: number | null;
  final: number | null;
}

function normalizeByWeek(data: unknown): WeekAuc[] {
  if (!Array.isArray(data)) return [];
  const weeks: WeekAuc[] = [];
  for (const entry of data) {
    if (!isRecord(entry)) continue;
    const week = asNumber(entry.week) ?? asNumber(entry.week_idx);
    if (week == null) continue;
    weeks.push({
      week,
      lgb: asNumber(entry.lgb),
      gru: asNumber(entry.gru),
      final: asNumber(entry.final),
    });
  }
  return weeks.sort((a, b) => a.week - b.week);
}

interface TierRow {
  tier: string;
  sharePct: number | null;
  defaultRatePct: number | null;
  count: number | null;
}

function normalizeTiers(data: unknown): TierRow[] {
  if (!isRecord(data)) return [];
  const tiers: TierRow[] = [];
  for (const [tier, raw] of Object.entries(data)) {
    if (!isRecord(raw)) continue;
    tiers.push({
      tier,
      sharePct: asNumber(raw.share_pct),
      defaultRatePct: asNumber(raw.default_rate_pct),
      count: asNumber(raw.n),
    });
  }
  const order = ['High', 'Medium', 'Low'];
  return tiers.sort((a, b) => order.indexOf(a.tier) - order.indexOf(b.tier));
}

interface AblationRow {
  model: string | null;
  detail: string | null;
  params: number | null;
  aucRoc: number | null;
  aucPr: number | null;
}

function normalizeAblations(data: unknown): AblationRow[] {
  if (!Array.isArray(data)) return [];
  return data
    .filter(isRecord)
    .map((entry) => ({
      model: asString(entry.model),
      detail: asString(entry.detail),
      params: asNumber(entry.params),
      aucRoc: asNumber(entry.auc_roc),
      aucPr: asNumber(entry.auc_pr),
    }));
}

interface RuleBar {
  rule: string;
  hitPct: number;
  precisionPct: number | null;
}

interface PrefilterView {
  routedPct: number | null;
  savedPct: number | null;
  keptPct: number | null;
  dropped: number | null;
  total: number | null;
  rules: RuleBar[];
  gateAucRoc: number | null;
  gateAucPr: number | null;
}

function normalizePrefilter(data: unknown): PrefilterView {
  const empty: PrefilterView = {
    routedPct: null, savedPct: null, keptPct: null, dropped: null, total: null, rules: [], gateAucRoc: null, gateAucPr: null,
  };
  if (!isRecord(data)) return empty;
  const hits = readKey(data, 'rule_hit_rate_pct');
  const precisions = readKey(data, 'rule_precision_pct');
  const rules: RuleBar[] = isRecord(hits)
    ? Object.entries(hits)
        .map(([rule, value]) => ({
          rule,
          hitPct: asNumber(value) ?? 0,
          precisionPct: asNumber(isRecord(precisions) ? precisions[rule] : null),
        }))
        .sort((a, b) => b.hitPct - a.hitPct)
    : [];
  const gate = readKey(data, 'pipeline_with_gate');
  return {
    routedPct: asNumber(data.routed_to_ensemble_pct),
    savedPct: asNumber(data.compute_saved_pct),
    keptPct: asNumber(data.defaulters_kept_pct),
    dropped: asNumber(data.defaulters_dropped),
    total: asNumber(data.defaulters_total),
    rules,
    gateAucRoc: asNumber(readKey(gate, 'auc_roc')),
    gateAucPr: asNumber(readKey(gate, 'auc_pr')),
  };
}

interface CascadeView {
  screenThreshold: number | null;
  targetRecall: number | null;
  callsSavedPct: number | null;
  defaultersOut: number | null;
  aucRoc: number | null;
  aucPr: number | null;
}

function normalizeCascade(data: unknown): CascadeView {
  const empty: CascadeView = {
    screenThreshold: null, targetRecall: null, callsSavedPct: null, defaultersOut: null, aucRoc: null, aucPr: null,
  };
  if (!isRecord(data)) return empty;
  const pipeline = readKey(data, 'pipeline');
  return {
    screenThreshold: asNumber(data.lgb_screen_threshold),
    targetRecall: asNumber(data.target_recall),
    callsSavedPct: asNumber(data.gru_calls_saved_pct),
    defaultersOut: asNumber(data.defaulters_screened_out),
    aucRoc: asNumber(readKey(pipeline, 'auc_roc')),
    aucPr: asNumber(readKey(pipeline, 'auc_pr')),
  };
}

interface DataView {
  rows: number | null;
  customers: number | null;
  weeks: number | null;
  positiveRate: number | null;
  splitTest: number | null;
  splitCalib: number | null;
  splitTrain: number | null;
}

function normalizeDataSection(data: unknown): DataView {
  const empty: DataView = { rows: null, customers: null, weeks: null, positiveRate: null, splitTest: null, splitCalib: null, splitTrain: null };
  if (!isRecord(data)) return empty;
  const split = readKey(data, 'split');
  return {
    rows: asNumber(data.rows),
    customers: asNumber(data.customers),
    weeks: asNumber(data.weeks),
    positiveRate: asNumber(data.positive_rate),
    splitTest: asNumber(readKey(split, 'test')),
    splitCalib: asNumber(readKey(split, 'calib')),
    splitTrain: asNumber(readKey(split, 'train')),
  };
}

const RULE_LABELS: Record<string, string> = {
  salary_delayed: 'Salary delayed',
  emi_bounced: 'EMI bounced',
  missed_emi: 'Missed EMI (rolling)',
  lending_app_upi: 'UPI → lending apps',
  high_cc_utilisation: 'High card utilisation',
  negative_cashflow: 'Negative cashflow',
  balance_falling: 'Balance falling',
  late_bills: 'Late bills',
  savings_drawdown: 'Savings drawdown',
  stress_queries: 'Stress queries',
  high_emi_burden: 'High EMI burden',
  external_shock: 'External shock',
};

function ruleLabel(key: string): string {
  return RULE_LABELS[key] ?? key.replaceAll('_', ' ');
}

const TIER_COLORS: Record<string, string> = {
  High: 'var(--high)',
  Medium: 'var(--medium)',
  Low: 'var(--low)',
};

/* ======================================================================== */

export default function ModelReport(): React.JSX.Element {
  const reportQuery = useModelReport();
  const report = reportQuery.data;

  const modelRows = useMemo(() => normalizeModelRows(readKey(report, 'results')), [report]);
  const finalRow = useMemo(
    () => modelRows.find((row) => tagModel(row.name) === 'deployed') ?? null,
    [modelRows],
  );
  const curves = useMemo(() => normalizeCurves(readKey(report, 'curves')), [report]);
  const prCurves = useMemo(() => {
    const raw = readKey(report, 'curves');
    if (!isRecord(raw)) return { final: [] as CurvePoint[], lgb: [] as CurvePoint[], gru: [] as CurvePoint[] };
    return {
      final: normalizeCurve(readKey(raw, 'final') ? readKey(readKey(raw, 'final'), 'pr') : null),
      lgb: normalizeCurve(readKey(raw, 'lgb') ? readKey(readKey(raw, 'lgb'), 'pr') : null),
      gru: normalizeCurve(readKey(raw, 'gru') ? readKey(readKey(raw, 'gru'), 'pr') : null),
    };
  }, [report]);
  const reliability = useMemo(() => normalizeReliability(readKey(report, 'reliability')), [report]);
  const weekAucs = useMemo(() => normalizeByWeek(readKey(report, 'by_week')), [report]);
  const tiers = useMemo(() => normalizeTiers(readKey(report, 'tiers')), [report]);
  const ablations = useMemo(() => normalizeAblations(readKey(report, 'ablations')), [report]);
  const prefilter = useMemo(() => normalizePrefilter(readKey(report, 'prefilter')), [report]);
  const cascade = useMemo(() => normalizeCascade(readKey(report, 'cascade')), [report]);
  const dataView = useMemo(() => normalizeDataSection(readKey(report, 'data')), [report]);
  const thresholds = useMemo(() => readKey(report, 'thresholds'), [report]);

  const generatedAt = asString(readKey(report, 'generated_at'));

  /* Reliability chart data: one point per real bin, both series side by side. */
  const reliabilityData = useMemo(
    () =>
      reliability.calibrated.map((bin, i) => ({
        pred: bin.pred,
        calibrated: bin.obs,
        uncalibrated: reliability.uncalibrated[i]?.obs ?? null,
        n: bin.n,
      })),
    [reliability],
  );

  if (reportQuery.isPending) {
    return (
      <div aria-busy="true">
        <div className="skeleton title" />
        <div className="grid g4" style={{ marginTop: 18 }}>
          {[0, 1, 2, 3].map((i) => (
            <div className="card" key={i}>
              <Skeleton h={12} w="45%" />
              <Skeleton h={32} w="60%" style={{ marginTop: 10 }} />
            </div>
          ))}
        </div>
        <Skeleton h={280} w="100%" style={{ marginTop: 20 }} />
      </div>
    );
  }

  if (reportQuery.isError || report == null) {
    return (
      <div>
        <div className="page-head">
          <div>
            <div className="eyebrow">Workspace</div>
            <h1>Model Report</h1>
            <p className="lede">Holdout metrics, calibration reliability and ablation study for the EWS ensemble.</p>
          </div>
        </div>
        <div className="card">
          <ErrorBanner
            error={reportQuery.error ?? new Error('The model report response was empty.')}
            onRetry={() => void reportQuery.refetch()}
            title="Could not load the model report"
          />
          <EmptyState
            icon={BarChart3}
            title="reports/metrics.json not served"
            hint="The API could not return the trained evaluation report. Regenerate it with scripts/train_ews.py, then retry."
          />
        </div>
      </div>
    );
  }

  return (
    <div>
      <div className="page-head">
        <div>
          <div className="eyebrow">Workspace</div>
          <h1>Model Report</h1>
          <p className="lede">
            Holdout evaluation of the Early Signal ensemble — discrimination, calibration, tier
            economics and the prefilter/cascade ablations.
          </p>
        </div>
        <div className="toolbar">
          {generatedAt && <span className="chip tiny">Generated <span className="mono">{generatedAt}</span></span>}
          {dataView.rows != null && <span className="chip tiny"><span className="mono">{dataView.rows.toLocaleString()}</span>&nbsp;rows</span>}
          {dataView.splitTest != null && <span className="chip tiny">Holdout <span className="mono">{dataView.splitTest.toLocaleString()}</span></span>}
        </div>
      </div>

      {/* ---------- headline metrics (real FINAL row) ---------- */}
      <div className="grid g4" aria-label="Headline holdout metrics">
        <StatCard label="AUC-ROC" value={finalRow ? fmt(finalRow.aucRoc) : '—'} sub={finalRow?.name ?? undefined} icon={Gauge} />
        <StatCard label="AUC-PR" value={finalRow ? fmt(finalRow.aucPr) : '—'} sub={dataView.positiveRate != null ? `Positive rate ${(dataView.positiveRate * 100).toFixed(1)}%` : undefined} icon={Gauge} />
        <StatCard label="Brier score" value={finalRow ? fmt(finalRow.brier) : '—'} sub="Lower is better" icon={Gauge} />
        <StatCard label="ECE" value={finalRow ? fmt(finalRow.ece) : '—'} sub="After Platt calibration" icon={Gauge} />
      </div>

      {/* ---------- holdout comparison table ---------- */}
      {modelRows.length > 0 && (
        <section className="section" aria-label="Holdout model comparison">
          <div className="section-head">
            <div>
              <h2>Holdout Model Comparison</h2>
              <p>Every model evaluated on the untouched holdout set ({dataView.splitTest != null ? `${dataView.splitTest.toLocaleString()} rows` : 'test split'}).</p>
            </div>
          </div>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th scope="col">Model</th>
                  <th scope="col" className="num">AUC-ROC</th>
                  <th scope="col" className="num">AUC-PR</th>
                  <th scope="col" className="num">Brier</th>
                  <th scope="col" className="num">ECE</th>
                  <th scope="col" className="num">Precision</th>
                  <th scope="col" className="num">Recall</th>
                  <th scope="col" className="num">F1</th>
                  <th scope="col" className="num">Threshold</th>
                </tr>
              </thead>
              <tbody>
                {modelRows.map((row) => {
                  const tag = tagModel(row.name);
                  return (
                    <tr key={row.name} style={tag === 'deployed' ? { background: 'var(--accent-soft)' } : undefined}>
                      <td>
                        <b style={{ fontWeight: tag === 'deployed' ? 600 : 550 }}>{row.name}</b>
                        {tag && (
                          <span className="badge accent" style={{ marginLeft: 8, fontSize: 10.5 }}>
                            {TAG_LABELS[tag]}
                          </span>
                        )}
                      </td>
                      <td className="num mono-cell">{fmt(row.aucRoc)}</td>
                      <td className="num mono-cell">{fmt(row.aucPr)}</td>
                      <td className="num mono-cell">{fmt(row.brier)}</td>
                      <td className="num mono-cell">{fmt(row.ece)}</td>
                      <td className="num mono-cell">{row.precision != null ? fmtPct1(row.precision) : '—'}</td>
                      <td className="num mono-cell">{row.recall != null ? fmtPct1(row.recall) : '—'}</td>
                      <td className="num mono-cell">{row.f1 != null ? fmtPct1(row.f1) : '—'}</td>
                      <td className="num mono-cell">{fmt(row.threshold, 3)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {/* ---------- ROC & PR curves ---------- */}
      {(curves.roc || curves.pr) && (
        <section className="section" aria-label="Discrimination curves">
          <div className="section-head">
            <div>
              <h2>Discrimination — ROC &amp; Precision-Recall</h2>
              <p>Curve points are served straight from the training report; no interpolation is added.</p>
            </div>
          </div>
          <div className="grid g2">
            {curves.roc && (
              <div className="card">
                <div className="card-head"><h3>ROC curve</h3></div>
                <div style={{ width: '100%', height: 300 }} role="img" aria-label="Receiver operating characteristic curves for LightGBM, AttnGRU and the deployed stacker">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart margin={{ top: 8, right: 16, bottom: 18, left: 0 }}>
                      <CartesianGrid stroke="var(--grid)" />
                      <XAxis
                        type="number"
                        dataKey="x"
                        domain={[0, 1]}
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'False positive rate', position: 'insideBottom', offset: -10, fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <YAxis
                        type="number"
                        domain={[0, 1]}
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'True positive rate', angle: -90, position: 'insideLeft', fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <Tooltip {...chartTooltip} />
                      <Legend iconType="plainline" />
                      <ReferenceLine
                        segment={[{ x: 0, y: 0 }, { x: 1, y: 1 }]}
                        stroke="var(--border-strong)"
                        strokeDasharray="4 4"
                        ifOverflow="extendDomain"
                      />
                      {curves.lgb.length > 0 && (
                        <Line data={curves.lgb} dataKey="y" name="LightGBM" stroke={SERIES.secondary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      )}
                      {curves.gru.length > 0 && (
                        <Line data={curves.gru} dataKey="y" name="AttnGRU" stroke={SERIES.tertiary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      )}
                      <Line data={curves.final} dataKey="y" name="Deployed stacker" stroke={SERIES.primary} strokeWidth={2.2} dot={false} isAnimationActive={false} />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>
            )}
            {curves.pr && (
              <div className="card">
                <div className="card-head"><h3>Precision–Recall curve</h3></div>
                {dataView.positiveRate != null && (
                  <p className="tiny faint" style={{ marginBottom: 6 }}>
                    Dashed line: the positive-class prevalence ({fmtPct1(dataView.positiveRate * 100)}).
                  </p>
                )}
                <div style={{ width: '100%', height: 286 }} role="img" aria-label="Precision recall curves for LightGBM, AttnGRU and the deployed stacker">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart margin={{ top: 8, right: 16, bottom: 18, left: 0 }}>
                      <CartesianGrid stroke="var(--grid)" />
                      <XAxis
                        type="number"
                        dataKey="x"
                        domain={[0, 1]}
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'Recall', position: 'insideBottom', offset: -10, fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <YAxis
                        type="number"
                        domain={[0, 1]}
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'Precision', angle: -90, position: 'insideLeft', fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <Tooltip {...chartTooltip} />
                      <Legend iconType="plainline" />
                      {dataView.positiveRate != null && (
                        <ReferenceLine y={dataView.positiveRate} stroke="var(--border-strong)" strokeDasharray="4 4" />
                      )}
                      {prCurves.lgb.length > 0 && (
                        <Line data={prCurves.lgb} dataKey="y" name="LightGBM" stroke={SERIES.secondary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      )}
                      {prCurves.gru.length > 0 && (
                        <Line data={prCurves.gru} dataKey="y" name="AttnGRU" stroke={SERIES.tertiary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      )}
                      {prCurves.final.length > 0 && (
                        <Line data={prCurves.final} dataKey="y" name="Deployed stacker" stroke={SERIES.primary} strokeWidth={2.2} dot={false} isAnimationActive={false} />
                      )}
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>
            )}
          </div>
        </section>
      )}

      {/* ---------- reliability / calibration ---------- */}
      {reliabilityData.length > 0 && (
        <section className="section" aria-label="Calibration reliability">
          <div className="section-head">
            <div>
              <h2>Reliability &amp; Calibration</h2>
              <p>Empirical default rate vs mean predicted probability, before and after Platt calibration.</p>
            </div>
            {finalRow?.ece != null && (
              <span className="badge ok" style={{ fontSize: 12.5 }}>
                ECE {finalRow.ece.toFixed(4)} — calibrated
              </span>
            )}
          </div>
          <div className="grid g2">
            <div className="card">
              <div style={{ width: '100%', height: 300 }} role="img" aria-label="Reliability diagram comparing predicted probabilities to observed default rates">
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart data={reliabilityData} margin={{ top: 8, right: 16, bottom: 18, left: 0 }}>
                    <CartesianGrid stroke="var(--grid)" />
                    <XAxis
                      type="number"
                      dataKey="pred"
                      domain={[0, 1]}
                      tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                      stroke="var(--border-strong)"
                      label={{ value: 'Mean predicted probability', position: 'insideBottom', offset: -10, fill: 'var(--text-3)', fontSize: 11 }}
                    />
                    <YAxis
                      type="number"
                      domain={[0, 1]}
                      tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                      stroke="var(--border-strong)"
                      label={{ value: 'Observed default rate', angle: -90, position: 'insideLeft', fill: 'var(--text-3)', fontSize: 11 }}
                    />
                    <Tooltip
                      {...chartTooltip}
                      formatter={(value, name, item) => {
                        const n = isRecord(item?.payload) ? item.payload.n : null;
                        return [typeof value === 'number' ? value.toFixed(3) : String(value), n != null ? `${String(name)} (n=${String(n)})` : String(name)];
                      }}
                    />
                    <Legend iconType="plainline" />
                    <ReferenceLine
                      segment={[{ x: 0, y: 0 }, { x: 1, y: 1 }]}
                      stroke="var(--border-strong)"
                      strokeDasharray="4 4"
                      ifOverflow="extendDomain"
                    />
                    {reliability.uncalibrated.length > 0 && (
                      <Line dataKey="uncalibrated" name="Uncalibrated" stroke={SERIES.secondary} strokeWidth={1.6} dot={{ r: 2.5 }} isAnimationActive={false} connectNulls />
                    )}
                    <Line dataKey="calibrated" name="Calibrated (Platt)" stroke={SERIES.primary} strokeWidth={2.2} dot={{ r: 3 }} isAnimationActive={false} />
                  </LineChart>
                </ResponsiveContainer>
              </div>
              <p className="tiny faint" style={{ marginTop: 6 }}>
                The diagonal is perfect calibration. Bin counts (n) are shown in the tooltip.
              </p>
            </div>

            {/* AUC by week */}
            {weekAucs.length > 0 && (
              <div className="card">
                <div className="card-head"><h3>AUC by observation week</h3></div>
                <div style={{ width: '100%', height: 300 }} role="img" aria-label="Area under the ROC curve by observation week for LightGBM, AttnGRU and the deployed stacker">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={weekAucs} margin={{ top: 8, right: 16, bottom: 18, left: 0 }}>
                      <CartesianGrid stroke="var(--grid)" />
                      <XAxis
                        dataKey="week"
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'Observation week', position: 'insideBottom', offset: -10, fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <YAxis
                        domain={['auto', 'auto']}
                        tick={{ fill: 'var(--text-3)', fontSize: 11 }}
                        stroke="var(--border-strong)"
                        label={{ value: 'AUC-ROC', angle: -90, position: 'insideLeft', fill: 'var(--text-3)', fontSize: 11 }}
                      />
                      <Tooltip {...chartTooltip} formatter={(value) => (typeof value === 'number' ? value.toFixed(4) : String(value))} />
                      <Legend iconType="plainline" />
                      <Line dataKey="lgb" name="LightGBM" stroke={SERIES.secondary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      <Line dataKey="gru" name="AttnGRU" stroke={SERIES.tertiary} strokeWidth={1.8} dot={false} isAnimationActive={false} />
                      <Line dataKey="final" name="Deployed stacker" stroke={SERIES.primary} strokeWidth={2.2} dot={false} isAnimationActive={false} />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>
            )}
          </div>
        </section>
      )}

      {/* ---------- cost-matrix tier performance ---------- */}
      {tiers.length > 0 && (
        <section className="section" aria-label="Tier performance and cost matrix">
          <div className="section-head">
            <div>
              <h2>Cost-Matrix Tier Performance</h2>
              <p>Cost-based thresholds route customers into action tiers; default rates are measured on holdout.</p>
            </div>
            {isRecord(thresholds) && (
              <div className="toolbar">
                {asNumber(thresholds.medium) != null && (
                  <span className="chip warn">Medium ≥ <span className="mono">{(asNumber(thresholds.medium) ?? 0).toFixed(3)}</span></span>
                )}
                {asNumber(thresholds.high) != null && (
                  <span className="chip danger">High ≥ <span className="mono">{(asNumber(thresholds.high) ?? 0).toFixed(3)}</span></span>
                )}
                {asNumber(thresholds.cost_fn) != null && asNumber(thresholds.cost_fp) != null && (
                  <span className="chip">Cost FN:FP = <span className="mono">{(asNumber(thresholds.cost_fn) ?? 0).toFixed(0)}:{(asNumber(thresholds.cost_fp) ?? 0).toFixed(0)}</span></span>
                )}
              </div>
            )}
          </div>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th scope="col">Tier</th>
                  <th scope="col" className="num">Share of scored rows</th>
                  <th scope="col" className="num">Customers (n)</th>
                  <th scope="col" className="num">Observed default rate</th>
                </tr>
              </thead>
              <tbody>
                {tiers.map((tier) => (
                  <tr key={tier.tier}>
                    <td>
                      <b style={{ color: TIER_COLORS[tier.tier] ?? 'var(--text)', fontWeight: 600 }}>{tier.tier}</b>
                    </td>
                    <td className="num mono-cell">{fmtPct1(tier.sharePct)}</td>
                    <td className="num mono-cell">{tier.count != null ? tier.count.toLocaleString() : '—'}</td>
                    <td className="num mono-cell">{fmtPct1(tier.defaultRatePct)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {/* ---------- prefilter vs cascade ablation ---------- */}
      {(prefilter.routedPct != null || cascade.callsSavedPct != null) && (
        <section className="section" aria-label="Prefilter versus cascade ablation">
          <div className="section-head">
            <div>
              <h2>Rule Prefilter vs LightGBM Cascade</h2>
              <p>How much compute the early-exit stages save, and what recall they preserve.</p>
            </div>
          </div>
          <div className="grid g2">
            {prefilter.routedPct != null && (
              <div className="card">
                <div className="card-head">
                  <h3><ListChecks size={15} aria-hidden style={{ display: 'inline', verticalAlign: '-2px', marginRight: 6 }} />RBI Rule Prefilter</h3>
                </div>
                <div className="kv" style={{ marginBottom: 14 }}>
                  <div><dt>Routed to ensemble</dt><dd>{fmtPct1(prefilter.routedPct)}</dd></div>
                  {prefilter.savedPct != null && <div><dt>Compute saved</dt><dd>{fmtPct1(prefilter.savedPct)}</dd></div>}
                  {prefilter.keptPct != null && <div><dt>Defaulters kept</dt><dd>{fmtPct1(prefilter.keptPct)}</dd></div>}
                  {prefilter.dropped != null && prefilter.total != null && (
                    <div><dt>Defaulters dropped</dt><dd>{prefilter.dropped} / {prefilter.total.toLocaleString()}</dd></div>
                  )}
                  {prefilter.gateAucRoc != null && <div><dt>With-gate AUC-ROC</dt><dd>{fmt(prefilter.gateAucRoc)}</dd></div>}
                  {prefilter.gateAucPr != null && <div><dt>With-gate AUC-PR</dt><dd>{fmt(prefilter.gateAucPr)}</dd></div>}
                </div>
                {prefilter.rules.length > 0 && (
                  <>
                    <p className="eyebrow" style={{ marginBottom: 8 }}>Rule hit rate (precision in tooltip)</p>
                    <div>
                      {prefilter.rules.map((rule) => (
                        <div key={rule.rule} style={{ display: 'grid', gridTemplateColumns: '170px 1fr 52px', gap: 10, alignItems: 'center', padding: '5px 0' }}>
                          <span className="small" style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={`${ruleLabel(rule.rule)} — precision ${rule.precisionPct != null ? fmtPct1(rule.precisionPct) : '—'}`}>
                            {ruleLabel(rule.rule)}
                          </span>
                          <span className="riskbar" style={{ height: 8 }}>
                            <span style={{ width: `${Math.min(100, rule.hitPct)}%`, background: 'var(--series-2)' }} />
                          </span>
                          <span className="mono tiny num" style={{ textAlign: 'right' }}>{fmtPct1(rule.hitPct)}</span>
                        </div>
                      ))}
                    </div>
                  </>
                )}
              </div>
            )}
            {cascade.callsSavedPct != null && (
              <div className="card">
                <div className="card-head">
                  <h3><GitBranch size={15} aria-hidden style={{ display: 'inline', verticalAlign: '-2px', marginRight: 6 }} />LightGBM → AttnGRU Cascade</h3>
                </div>
                <div className="kv">
                  <div><dt>GRU calls saved</dt><dd>{fmtPct1(cascade.callsSavedPct)}</dd></div>
                  {cascade.screenThreshold != null && <div><dt>LGB screen threshold</dt><dd>{cascade.screenThreshold.toFixed(4)}</dd></div>}
                  {cascade.targetRecall != null && <div><dt>Target recall</dt><dd>{fmtPct1(cascade.targetRecall * 100)}</dd></div>}
                  {cascade.defaultersOut != null && <div><dt>Defaulters screened out</dt><dd>{cascade.defaultersOut}</dd></div>}
                  {cascade.aucRoc != null && <div><dt>Cascade AUC-ROC</dt><dd>{fmt(cascade.aucRoc)}</dd></div>}
                  {cascade.aucPr != null && <div><dt>Cascade AUC-PR</dt><dd>{fmt(cascade.aucPr)}</dd></div>}
                </div>
                {finalRow?.aucRoc != null && cascade.aucRoc != null && (
                  <p className="tiny faint" style={{ marginTop: 12 }}>
                    Full-ensemble AUC-ROC is <span className="mono">{finalRow.aucRoc.toFixed(4)}</span>; the cascade keeps{' '}
                    <span className="mono">{((cascade.aucRoc / finalRow.aucRoc) * 100).toFixed(2)}%</span> of it while skipping{' '}
                    <span className="mono">{fmtPct1(cascade.callsSavedPct)}</span> of GRU calls.
                  </p>
                )}
              </div>
            )}
          </div>
        </section>
      )}

      {/* ---------- architecture ablations ---------- */}
      {ablations.length > 0 && (
        <section className="section" aria-label="Architecture ablations">
          <div className="section-head">
            <div>
              <h2>Architecture Ablations</h2>
              <p>Every ablation run recorded in the training report.</p>
            </div>
            <span className="chip"><Workflow size={13} aria-hidden />&nbsp;<span className="mono">{ablations.length}</span>&nbsp;runs</span>
          </div>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th scope="col">Model</th>
                  <th scope="col">Configuration</th>
                  <th scope="col" className="num">Params</th>
                  <th scope="col" className="num">AUC-ROC</th>
                  <th scope="col" className="num">AUC-PR</th>
                </tr>
              </thead>
              <tbody>
                {ablations.map((row, i) => (
                  <tr key={`${row.model ?? 'run'}-${i}`}>
                    <td><b style={{ fontWeight: 550 }}>{row.model ?? '—'}</b></td>
                    <td className="small" style={{ color: 'var(--text-2)' }}>{row.detail ?? '—'}</td>
                    <td className="num mono-cell">{row.params != null ? row.params.toLocaleString() : '—'}</td>
                    <td className="num mono-cell">{fmt(row.aucRoc)}</td>
                    <td className="num mono-cell">{fmt(row.aucPr)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </div>
  );
}
