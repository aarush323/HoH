/**
 * RiskBadge — semantic tier badge (High / Medium / Low). Used ONLY for risk data.
 */

import type { RiskTier } from '../api/types';

export function RiskBadge({ tier, score }: { tier: RiskTier | null | undefined; score?: number | null }): React.JSX.Element | null {
  if (!tier) return <span className="badge neutral">—</span>;
  return (
    <span className={`badge ${tier.toLowerCase()}`}>
      {tier}
      {typeof score === 'number' && <span className="mono" style={{ fontWeight: 500 }}>{(score * 100).toFixed(1)}%</span>}
    </span>
  );
}

export function RiskBar({ value, tier }: { value: number; tier: RiskTier | null | undefined }): React.JSX.Element {
  const color = tier === 'High' ? 'var(--high)' : tier === 'Medium' ? 'var(--medium)' : 'var(--low)';
  return (
    <div className="riskbar" role="img" aria-label={`Risk ${Math.round(value * 100)} percent`}>
      <span style={{ width: `${Math.min(100, Math.max(2, value * 100))}%`, background: color }} />
    </div>
  );
}
