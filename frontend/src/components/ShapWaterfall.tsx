/**
 * ShapWaterfall — additive log-odds driver chart.
 * Diverging horizontal bars from a zero axis: contributions pushing risk up
 * extend right (risk color), reductions extend left (safe color).
 */

import type { Attribution } from '../api/types';

export interface ShapWaterfallProps {
  factors: Attribution[];
  /** Number of drivers to display (sorted by |contribution| desc). Default 8. */
  max?: number;
  /** Human-readable value formatter for the feature value meta line. */
  formatValue?: (value: number | null) => string;
}

const defaultFormatValue = (v: number | null): string =>
  v == null ? '' : Math.abs(v) >= 1000 ? v.toLocaleString('en-IN', { maximumFractionDigits: 0 }) : v.toFixed(2);

function prettyFeature(feature: string): string {
  return feature.replaceAll('_', ' ');
}

export function ShapWaterfall({ factors, max = 8, formatValue = defaultFormatValue }: ShapWaterfallProps): React.JSX.Element {
  const sorted = [...factors].sort((a, b) => Math.abs(b.contribution) - Math.abs(a.contribution)).slice(0, max);
  if (sorted.length === 0) {
    return <p className="small faint">No attribution available for this score.</p>;
  }
  const scale = Math.max(0.0001, ...sorted.map((f) => Math.abs(f.contribution)));

  return (
    <div role="img" aria-label="Log-odds contribution waterfall">
      {sorted.map((f) => {
        const widthPct = (Math.abs(f.contribution) / scale) * 50;
        const up = f.contribution > 0;
        return (
          <div className="factor" key={f.feature}>
            <div style={{ minWidth: 0 }}>
              <div className="factor-name" title={f.feature}>
                {f.label ?? prettyFeature(f.feature)}
              </div>
              <div className="factor-meta">
                {formatValue(f.value)}
                {f.sources && f.sources.length > 0 ? ` · ${f.sources.join(' + ')}` : ''}
              </div>
            </div>
            <div className="fbar">
              <div className="axis" aria-hidden />
              <div
                className="bar"
                style={{
                  left: up ? '50%' : `${50 - widthPct}%`,
                  width: `${widthPct}%`,
                  background: up ? 'var(--high)' : 'var(--low)',
                  opacity: 0.85,
                }}
              />
            </div>
            <div className={`mono small ${up ? 'trend-down' : 'trend-up'}`} style={{ textAlign: 'right' }}>
              {up ? '+' : '−'}
              {Math.abs(f.contribution).toFixed(3)}
            </div>
          </div>
        );
      })}
      <div className="tiny faint" style={{ marginTop: 10, display: 'flex', gap: 16 }}>
        <span>
          <span style={{ color: 'var(--high)' }}>■</span> pushes risk up
        </span>
        <span>
          <span style={{ color: 'var(--low)' }}>■</span> pulls risk down
        </span>
        <span style={{ marginLeft: 'auto' }}>log-odds units</span>
      </div>
    </div>
  );
}
