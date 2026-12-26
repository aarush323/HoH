/**
 * Watchlist (`/watchlist`) — LLD §9.2 #2.
 *
 * - KPI strip computed from real `/api/dashboard/stats` SQL (Total Monitored,
 *   High/Medium INR exposure, Pending Approvals, Resolution/Acceptance rate).
 * - Shock × Geography matrix from `/api/dashboard/shocks`.
 * - Server-paginated, sortable, filterable customer table (search, tier pills,
 *   shock/geography filters, risk/tier/name/week/EMI sorting) with the
 *   backend-computed week-over-week risk delta rendered in percentage points.
 *
 * Every number on this page traces to an API response — there are no
 * hardcoded fallbacks, no random data and no silent failures.
 */

import { useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { ChevronDown, ChevronUp, ArrowUpDown, IndianRupee, Search, ShieldCheck, Users, X } from 'lucide-react';
import type { Customer, ShockBreakdownRow } from '../api/types';
import { useCustomers, useDashboardStats, useShocks } from '../api/hooks';
import { formatInr, formatPct } from '../components/StatCard';
import {
  EmptyState,
  ErrorBanner,
  RiskBadge,
  Skeleton,
  StatCard,
} from '../components';

/* ------------------------------------------------------------------ utils */

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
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
  if (typeof value === 'string' && value.length > 0) return value;
  if (typeof value === 'number') return String(value);
  return null;
}

function readKey(source: unknown, key: string): unknown {
  if (!isRecord(source) || !(key in source)) return undefined;
  return (source as Record<string, unknown>)[key];
}

/** Rates arrive as 0..1 ratios (or occasionally already-scaled percents). */
function normalizeRate(value: unknown): number | null {
  const rate = asNumber(value);
  if (rate == null || rate < 0) return null;
  return rate <= 1 ? rate : rate / 100;
}

/* --------------------------------------------------------- dashboard stats */

interface StatsView {
  totalMonitored: number | null;
  high: number | null;
  medium: number | null;
  low: number | null;
  exposureInr: number | null;
  pendingApprovals: number | null;
  resolutionRate: number | null;
  acceptanceRate: number | null;
  generatedAt: string | null;
}

function tierCountFrom(source: unknown, tier: string): number | null {
  if (Array.isArray(source)) {
    for (const row of source) {
      const name = asString(readKey(row, 'tier')) ?? asString(readKey(row, 'risk_tier'));
      if (name === tier) return asNumber(readKey(row, 'count'));
    }
    return null;
  }
  return asNumber(readKey(source, tier));
}

function normalizeStats(data: unknown): StatsView {
  const nested = readKey(data, 'stats');
  const root = isRecord(nested) ? nested : data;
  const tierCounts = readKey(data, 'tier_counts');
  const total = asNumber(readKey(root, 'total_monitored'));
  const high = tierCountFrom(tierCounts, 'High') ?? asNumber(readKey(root, 'high_count'));
  const medium = tierCountFrom(tierCounts, 'Medium') ?? asNumber(readKey(root, 'medium_count'));
  const low = tierCountFrom(tierCounts, 'Low') ?? asNumber(readKey(root, 'low_count'));
  return {
    totalMonitored: total,
    high,
    medium,
    low,
    exposureInr:
      asNumber(readKey(root, 'exposure_inr_high_medium')) ??
      asNumber(readKey(root, 'high_medium_exposure_inr')),
    pendingApprovals: asNumber(readKey(root, 'pending_approvals')),
    resolutionRate: normalizeRate(readKey(root, 'resolution_rate')),
    acceptanceRate: normalizeRate(readKey(root, 'acceptance_rate')),
    generatedAt: asString(readKey(root, 'generated_at')),
  };
}

/* ------------------------------------------------------------ shock matrix */

interface ShockMatrix {
  shockTypes: string[];
  geographies: string[];
  cells: Map<string, number>;
  total: number;
}

function normalizeShocks(data: unknown): ShockMatrix {
  let rows: unknown[] = [];
  if (Array.isArray(data)) rows = data;
  else if (isRecord(data)) {
    const preferred = readKey(data, 'shocks') ?? readKey(data, 'items') ?? readKey(data, 'rows');
    if (Array.isArray(preferred)) rows = preferred;
  }
  const parsed: ShockBreakdownRow[] = [];
  for (const row of rows) {
    const zone = asString(readKey(row, 'geography_zone'));
    const shock = asString(readKey(row, 'shock_type'));
    const count = asNumber(readKey(row, 'count'));
    if (zone && shock && count != null) parsed.push({ geography_zone: zone, shock_type: shock, count });
  }

  const shockTypes = [...new Set(parsed.map((r) => r.shock_type))].sort();
  const geographies = [...new Set(parsed.map((r) => r.geography_zone))].sort();
  const cells = new Map<string, number>();
  let total = 0;
  for (const row of parsed) {
    cells.set(`${row.shock_type}\u0000${row.geography_zone}`, row.count);
    total += row.count;
  }
  return { shockTypes, geographies, cells, total };
}

const SHOCK_LABELS: Record<string, string> = {
  income_shock: 'Income shock',
  overspending: 'Overspending',
  structural: 'Structural',
  debt_overload: 'Debt overload',
};

function shockLabel(key: string): string {
  return SHOCK_LABELS[key] ?? key.replaceAll('_', ' ');
}

/* --------------------------------------------------------------- sorting */

/* ---------------------------------------------------------- delta renderer */

function DeltaPill({ deltaPp }: { deltaPp: number | null | undefined }): React.JSX.Element {
  const delta = typeof deltaPp === 'number' && Number.isFinite(deltaPp) ? deltaPp : null;
  if (delta == null) return <span className="faint tiny">—</span>;
  const points = delta * 100;
  if (Math.abs(points) < 0.05) return <span className="mono tiny" style={{ color: 'var(--text-3)' }}>· 0.0pp</span>;
  const rising = points > 0;
  return (
    <span
      className="mono tiny"
      style={{ fontWeight: 600, color: rising ? 'var(--high)' : 'var(--low)' }}
      aria-label={`Week-over-week risk ${rising ? 'up' : 'down'} ${Math.abs(points).toFixed(1)} percentage points`}
    >
      {rising ? '▲' : '▼'} {rising ? '+' : '−'}
      {Math.abs(points).toFixed(1)}pp
    </span>
  );
}

/* --------------------------------------------------------- debounce helper */

function useDebounced<T>(value: T, delayMs: number): T {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), delayMs);
    return () => clearTimeout(timer);
  }, [value, delayMs]);
  return debounced;
}

/* ======================================================================== */

const PAGE_SIZES = [25, 50] as const;

export default function Watchlist(): React.JSX.Element {
  const navigate = useNavigate();

  /* ---------- filters ---------- */
  const [search, setSearch] = useState('');
  const debouncedSearch = useDebounced(search, 350);
  const [tier, setTier] = useState<'all' | 'High' | 'Medium' | 'Low'>('all');
  const [shock, setShock] = useState('all');
  const [geography, setGeography] = useState('all');
  const [sort, setSort] = useState('latest_risk_score');
  const [order, setOrder] = useState<'asc' | 'desc'>('desc');
  const [pageSize, setPageSize] = useState<number>(25);
  const [offset, setOffset] = useState(0);
  const searchRef = useRef<HTMLInputElement | null>(null);

  const hasActiveFilters =
    search !== '' || tier !== 'all' || shock !== 'all' || geography !== 'all';

  /** Every filter/sort/page-size change also resets pagination explicitly. */
  const resetPage = (): void => setOffset(0);

  /* ---------- server data ---------- */
  const statsQuery = useDashboardStats();
  const shocksQuery = useShocks();
  const matrix = useMemo(() => normalizeShocks(shocksQuery.data), [shocksQuery.data]);

  const customersQuery = useCustomers({
    tier: tier === 'all' ? undefined : tier,
    shock_type: shock === 'all' ? undefined : shock,
    geography: geography === 'all' ? undefined : geography,
    q: debouncedSearch.trim() === '' ? undefined : debouncedSearch.trim(),
    sort,
    order,
    limit: pageSize,
    offset,
  });

  const stats = useMemo(() => normalizeStats(statsQuery.data), [statsQuery.data]);
  const page = customersQuery.data;
  const items: Customer[] = useMemo(() => page?.items ?? [], [page]);
  const total = page?.total ?? 0;
  const rangeStart = total === 0 ? 0 : offset + 1;
  const rangeEnd = Math.min(offset + items.length, total);

  /* Geography options come from the real shock matrix; keep any extra zones
     present in the current page of customers as well. */
  const geographyOptions = useMemo(() => {
    const zones = new Set(matrix.geographies);
    for (const item of items) {
      const zone = item.geography_zone;
      if (zone) zones.add(zone);
    }
    return [...zones].sort();
  }, [matrix.geographies, items]);

  const toggleSort = (columnId: string): void => {
    resetPage();
    if (sort === columnId) {
      setOrder(order === 'desc' ? 'asc' : 'desc');
    } else {
      setSort(columnId);
      setOrder('desc');
    }
  };

  return (
    <div>
      <div className="page-head">
        <div>
          <div className="eyebrow">Workspace</div>
          <h1>Watchlist</h1>
          <p className="lede">
            Portfolio KPIs, the live shock × geography matrix, and the risk-ranked customer table —
            paginated, sorted and filtered on the server.
          </p>
        </div>
        {stats.generatedAt && (
          <span className="chip tiny">Stats generated <span className="mono">{new Date(stats.generatedAt).toLocaleTimeString()}</span></span>
        )}
      </div>

      {statsQuery.isError && (
        <ErrorBanner error={statsQuery.error} onRetry={() => void statsQuery.refetch()} title="Dashboard stats failed" />
      )}

      {/* ---------- KPI strip ---------- */}
      <div className="grid g4" aria-label="Portfolio KPIs">
        <StatCard
          label="Total Monitored"
          value={stats.totalMonitored ?? '—'}
          icon={Users}
          loading={statsQuery.isPending}
          sub={
            stats.high != null && stats.medium != null && stats.low != null ? (
              <>
                <span style={{ color: 'var(--high)', fontWeight: 550 }}>{stats.high} High</span>
                {' · '}
                <span style={{ color: 'var(--medium)', fontWeight: 550 }}>{stats.medium} Medium</span>
                {' · '}
                <span style={{ color: 'var(--low)', fontWeight: 550 }}>{stats.low} Low</span>
              </>
            ) : undefined
          }
        />
        <StatCard
          label="High/Med Exposure"
          value={stats.exposureInr != null ? formatInr(stats.exposureInr, true) : '—'}
          icon={IndianRupee}
          loading={statsQuery.isPending}
          sub="Monthly EMI exposure of High + Medium tier customers"
        />
        <StatCard
          label="Pending Approvals"
          value={stats.pendingApprovals ?? '—'}
          icon={ShieldCheck}
          loading={statsQuery.isPending}
          sub="Cases waiting in the HITL queue"
        />
        <StatCard
          label="Resolution Rate"
          value={stats.resolutionRate != null ? formatPct(stats.resolutionRate, 1) : '—'}
          unit={stats.resolutionRate != null ? 'resolved' : undefined}
          loading={statsQuery.isPending}
          sub={
            stats.acceptanceRate != null ? (
              <>
                Dispatch acceptance <b className="mono">{formatPct(stats.acceptanceRate, 1)}</b>
              </>
            ) : undefined
          }
        />
      </div>

      {/* ---------- shock × geography matrix ---------- */}
      <section className="section" aria-label="Shock breakdown by geography">
        <div className="section-head">
          <div>
            <h2>Shock × Geography</h2>
            <p>Customers currently flagged with an external shock, by zone (real snapshot data).</p>
          </div>
          {matrix.total > 0 && <span className="chip"><span className="mono">{matrix.total}</span>&nbsp;shocked customers</span>}
        </div>
        {shocksQuery.isError ? (
          <ErrorBanner error={shocksQuery.error} onRetry={() => void shocksQuery.refetch()} title="Shock breakdown failed" />
        ) : shocksQuery.isPending ? (
          <Skeleton h={120} w="100%" />
        ) : matrix.shockTypes.length === 0 || matrix.geographies.length === 0 ? (
          <div className="card flat">
            <EmptyState
              title="No external shocks on record"
              hint="When the scoring pipeline flags external_shock_flag on any customer, the zone × shock matrix builds itself here."
            />
          </div>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <caption className="tiny faint" style={{ textAlign: 'left', padding: '8px 14px' }}>
                Rows: shock type · Columns: geography zone · Cells: monitored customer counts
              </caption>
              <thead>
                <tr>
                  <th scope="col">Shock type</th>
                  {matrix.geographies.map((zone) => (
                    <th scope="col" key={zone} className="num">{zone}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {matrix.shockTypes.map((shockType) => (
                  <tr key={shockType}>
                    <td style={{ fontWeight: 550 }}>{shockLabel(shockType)}</td>
                    {matrix.geographies.map((zone) => {
                      const count = matrix.cells.get(`${shockType}\u0000${zone}`) ?? null;
                      return (
                        <td className="num mono-cell" key={zone}>
                          {count == null ? (
                            <span className="faint">·</span>
                          ) : (
                            <span
                              style={{
                                fontWeight: count > 0 ? 600 : 400,
                                color: count > 0 ? 'var(--text)' : 'var(--text-3)',
                              }}
                            >
                              {count}
                            </span>
                          )}
                        </td>
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* ---------- customer table ---------- */}
      <section className="section" aria-label="Customer watchlist table">
        <div className="section-head">
          <div>
            <h2>Customer Risk Table</h2>
            <p>Server-paginated and sorted · deltas are week-over-week risk changes in percentage points.</p>
          </div>
          {customersQuery.isFetching && !customersQuery.isPending && <span className="chip">Updating…</span>}
        </div>

        <div className="toolbar" style={{ marginBottom: 'var(--space-4)' }}>
          <div className="search">
            <Search size={15} aria-hidden />
            <input
              ref={searchRef}
              className="input"
              type="search"
              placeholder="Search id, name or email…"
              aria-label="Search customers"
              value={search}
              onChange={(e) => {
                setSearch(e.target.value);
                resetPage();
              }}
            />
          </div>

          <div className="seg" role="group" aria-label="Filter by risk tier">
            {(['all', 'High', 'Medium', 'Low'] as const).map((t) => (
              <button key={t} type="button" className={tier === t ? 'on' : ''} aria-pressed={tier === t} onClick={() => { setTier(t); resetPage(); }}>
                {t === 'all' ? 'All tiers' : t}
              </button>
            ))}
          </div>

          <div className="field" style={{ minWidth: 170 }}>
            <label htmlFor="shock-filter">Shock</label>
            <select
              id="shock-filter"
              className="select"
              value={shock}
              onChange={(e) => {
                setShock(e.target.value);
                resetPage();
              }}
            >
              <option value="all">All shocks</option>
              {matrix.shockTypes.map((s) => (
                <option key={s} value={s}>{shockLabel(s)}</option>
              ))}
            </select>
          </div>

          <div className="field" style={{ minWidth: 150 }}>
            <label htmlFor="geo-filter">Geography</label>
            <select
              id="geo-filter"
              className="select"
              value={geography}
              onChange={(e) => {
                setGeography(e.target.value);
                resetPage();
              }}
            >
              <option value="all">All zones</option>
              {geographyOptions.map((zone) => (
                <option key={zone} value={zone}>{zone}</option>
              ))}
            </select>
          </div>

          {hasActiveFilters && (
            <button
              type="button"
              className="btn ghost sm"
              onClick={() => {
                setSearch('');
                setTier('all');
                setShock('all');
                setGeography('all');
                resetPage();
                searchRef.current?.focus();
              }}
            >
              <X size={13} aria-hidden />
              Clear filters
            </button>
          )}
        </div>

        {customersQuery.isError ? (
          <ErrorBanner error={customersQuery.error} onRetry={() => void customersQuery.refetch()} title="Watchlist query failed" />
        ) : customersQuery.isPending ? (
          <div className="card" aria-busy="true">
            {[0, 1, 2, 3, 4, 5].map((row) => (
              <Skeleton key={row} h={40} w="100%" style={{ marginBottom: 8 }} />
            ))}
          </div>
        ) : items.length === 0 ? (
          <div className="card">
            <EmptyState
              icon={Users}
              title={hasActiveFilters ? 'No customers match the current filters' : 'No monitored customers yet'}
              hint={
                hasActiveFilters
                  ? 'Loosen the search, tier, shock or geography filters and try again.'
                  : 'Customers appear here once the scoring pipeline writes their first weekly risk score.'
              }
              action={
                hasActiveFilters ? (
                  <button
                    type="button"
                    className="btn"
                    onClick={() => {
                      setSearch('');
                      setTier('all');
                      setShock('all');
                      setGeography('all');
                      resetPage();
                    }}
                  >
                    Clear all filters
                  </button>
                ) : undefined
              }
            />
          </div>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th scope="col" aria-sort={sort === 'full_name' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="full_name" label="Customer" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col" aria-sort={sort === 'geography_zone' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="geography_zone" label="Geography" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col" aria-sort={sort === 'risk_tier' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="risk_tier" label="Tier" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col" className="num" aria-sort={sort === 'latest_risk_score' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="latest_risk_score" label="Risk score" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col">Δ WoW</th>
                  <th scope="col" className="num" aria-sort={sort === 'monthly_income_inr' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="monthly_income_inr" label="Income" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col" className="num" aria-sort={sort === 'emi_amount_inr' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="emi_amount_inr" label="EMI" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                  <th scope="col" aria-sort={sort === 'latest_week' ? (order === 'desc' ? 'descending' : 'ascending') : 'none'}>
                    <SortButton column="latest_week" label="Latest week" sort={sort} order={order} onToggle={toggleSort} />
                  </th>
                </tr>
              </thead>
              <tbody>
                {items.map((customer) => (
                  <tr
                    key={customer.customer_id}
                    className="click"
                    tabIndex={0}
                    aria-label={`Open Customer 360 for ${customer.full_name || customer.customer_id}`}
                    onClick={() => void navigate(`/customers/${encodeURIComponent(customer.customer_id)}`)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') void navigate(`/customers/${encodeURIComponent(customer.customer_id)}`);
                    }}
                  >
                    <td>
                      <b style={{ fontWeight: 550 }}>{customer.full_name || '—'}</b>
                      <span className="row-sub mono">{customer.customer_id}</span>
                    </td>
                    <td>{customer.geography_zone ?? <span className="faint">—</span>}</td>
                    <td>
                      <RiskBadge tier={customer.latest_risk_tier ?? null} />
                    </td>
                    <td className="num mono-cell">
                      {customer.latest_risk_score != null ? `${(customer.latest_risk_score * 100).toFixed(1)}%` : '—'}
                    </td>
                    <td className="num">
                      <DeltaPill deltaPp={customer.risk_delta_pp} />
                    </td>
                    <td className="num mono-cell">
                      {customer.monthly_income_inr != null ? formatInr(customer.monthly_income_inr, true) : '—'}
                    </td>
                    <td className="num mono-cell">
                      {customer.emi_amount_inr != null ? formatInr(customer.emi_amount_inr, true) : '—'}
                    </td>
                    <td className="mono-cell">{customer.latest_week ?? '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>

            <div
              className="toolbar"
              style={{ justifyContent: 'space-between', padding: '12px 14px', borderTop: '1px solid var(--border)' }}
            >
              <span className="tiny faint">
                Showing <span className="mono">{rangeStart}–{rangeEnd}</span> of <span className="mono">{total}</span> customers
              </span>
              <div className="toolbar">
                <div className="seg" aria-label="Rows per page">
                  {PAGE_SIZES.map((size) => (
                    <button
                      key={size}
                      type="button"
                      className={pageSize === size ? 'on' : ''}
                      aria-pressed={pageSize === size}
                      onClick={() => { setPageSize(size); resetPage(); }}
                    >
                      {size}
                    </button>
                  ))}
                </div>
                <button
                  type="button"
                  className="btn sm"
                  disabled={offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - pageSize))}
                >
                  <ChevronUp size={14} aria-hidden />
                  Prev
                </button>
                <button
                  type="button"
                  className="btn sm"
                  disabled={rangeEnd >= total}
                  onClick={() => setOffset(offset + pageSize)}
                >
                  Next
                  <ChevronDown size={14} aria-hidden />
                </button>
              </div>
            </div>
          </div>
        )}
      </section>
    </div>
  );
}

/* ------------------------------------------------------------- sort header */

function SortButton({
  column,
  label,
  sort,
  order,
  onToggle,
}: {
  column: string;
  label: string;
  sort: string;
  order: 'asc' | 'desc';
  onToggle: (column: string) => void;
}): React.JSX.Element {
  const active = sort === column;
  return (
    <button
      type="button"
      className="th-sort"
      style={{ display: 'inline-flex', alignItems: 'center', gap: 4, font: 'inherit', color: active ? 'var(--text)' : 'inherit' }}
      aria-label={`Sort by ${label}${active ? `, currently ${order === 'desc' ? 'descending' : 'ascending'}` : ''}`}
      onClick={() => onToggle(column)}
    >
      {label}
      {active ? (
        order === 'desc' ? (
          <ChevronDown size={12} aria-hidden />
        ) : (
          <ChevronUp size={12} aria-hidden />
        )
      ) : (
        <ArrowGlyph />
      )}
    </button>
  );
}

function ArrowGlyph(): React.JSX.Element {
  return <ArrowUpDown size={11} aria-hidden style={{ opacity: 0.45 }} />;
}
