/**
 * Sparkline & chart helpers on top of recharts — shared tooltip style, series colors.
 */
/* eslint-disable react-refresh/only-export-components -- chart constants and
   the Sparkline component form one cohesive chart module */

import { ResponsiveContainer, Area, AreaChart, Line, LineChart } from 'recharts';

export const chartTooltip = {
  contentStyle: {
    background: 'var(--surface)',
    border: '1px solid var(--border)',
    borderRadius: 12,
    fontSize: 12.5,
    boxShadow: 'var(--shadow-md)',
  },
  labelStyle: { color: 'var(--text-2)' },
} as const;

export const SERIES = {
  primary: 'var(--series-1)',
  secondary: 'var(--series-2)',
  tertiary: 'var(--series-3)',
  high: 'var(--high)',
  medium: 'var(--medium)',
  low: 'var(--low)',
} as const;

export interface SparklineProps {
  /** Numeric series, oldest → newest. */
  data: number[];
  height?: number;
  color?: string;
  /** Render as a filled area (default) or a bare line. */
  variant?: 'area' | 'line';
  ariaLabel?: string;
}

export function Sparkline({ data, height = 44, color = SERIES.primary, variant = 'area', ariaLabel }: SparklineProps): React.JSX.Element {
  const points = data.map((y, i) => ({ i, y }));
  const id = `spark-${color.replace(/[^a-z0-9]/gi, '')}`;

  if (variant === 'line') {
    return (
      <div style={{ width: '100%', height }} role="img" aria-label={ariaLabel ?? 'Trend sparkline'}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={points} margin={{ top: 4, right: 2, bottom: 2, left: 2 }}>
            <Line type="monotone" dataKey="y" stroke={color} strokeWidth={1.8} dot={false} isAnimationActive={false} />
          </LineChart>
        </ResponsiveContainer>
      </div>
    );
  }

  return (
    <div style={{ width: '100%', height }} role="img" aria-label={ariaLabel ?? 'Trend sparkline'}>
      <ResponsiveContainer width="100%" height="100%">
        <AreaChart data={points} margin={{ top: 4, right: 2, bottom: 2, left: 2 }}>
          <defs>
            <linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={color} stopOpacity={0.28} />
              <stop offset="100%" stopColor={color} stopOpacity={0.02} />
            </linearGradient>
          </defs>
          <Area type="monotone" dataKey="y" stroke={color} strokeWidth={1.8} fill={`url(#${id})`} dot={false} isAnimationActive={false} />
        </AreaChart>
      </ResponsiveContainer>
    </div>
  );
}
