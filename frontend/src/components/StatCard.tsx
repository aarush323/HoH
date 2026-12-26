/**
 * StatCard — KPI card with optional icon, unit, trend and loading skeleton.
 */
/* eslint-disable react-refresh/only-export-components -- INR/percent formatters
   are intentionally co-located with the KPI card */

import type { ComponentType, ReactNode } from 'react';
import { Skeleton } from './Skeleton';

export interface StatCardProps {
  label: string;
  value: ReactNode;
  unit?: string;
  sub?: ReactNode;
  icon?: ComponentType<{ size?: number | string; 'aria-hidden'?: boolean }>;
  loading?: boolean;
}

export function StatCard({ label, value, unit, sub, icon: Icon, loading = false }: StatCardProps): React.JSX.Element {
  if (loading) {
    return (
      <div className="card" aria-busy="true">
        <div className="stat-label">{label}</div>
        <Skeleton h={34} w="55%" style={{ marginTop: 10 }} />
        <Skeleton className="text" w="40%" style={{ marginTop: 6 }} />
      </div>
    );
  }
  return (
    <div className="card">
      <div className="stat-label">
        {Icon && (
          <span className="stat-icon" style={{ width: 26, height: 26, borderRadius: 8 }}>
            <Icon size={14} aria-hidden />
          </span>
        )}
        {label}
      </div>
      <div className="stat-value">
        {value}
        {unit && <span className="unit">{unit}</span>}
      </div>
      {sub != null && <div className="stat-sub">{sub}</div>}
    </div>
  );
}

/** Format INR amounts with Indian grouping for KPI cards. */
export function formatInr(value: number | null | undefined, compact = false): string {
  if (value == null || Number.isNaN(value)) return '—';
  if (compact && Math.abs(value) >= 1_00_000) {
    if (Math.abs(value) >= 1_00_00_000) return `₹${(value / 1_00_00_000).toFixed(2)} Cr`;
    return `₹${(value / 1_00_000).toFixed(1)} L`;
  }
  return `₹${Math.round(value).toLocaleString('en-IN')}`;
}

/** Format a probability 0..1 as a percentage with fixed precision. */
export function formatPct(value: number | null | undefined, digits = 1): string {
  if (value == null || Number.isNaN(value)) return '—';
  return `${(value * 100).toFixed(digits)}%`;
}
