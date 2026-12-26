/**
 * Canonical UI labels/colors for domain concepts shared across pages.
 */

import type { InterventionMethod } from './types';

export const METHOD_LABELS: Record<InterventionMethod, string> = {
  payment_holiday: 'Payment Holiday',
  restructuring: 'Restructuring',
  financial_counseling: 'Financial Counseling',
  rm_call: 'RM Call',
  monitor_only: 'Monitor Only',
};

export function methodLabel(method: string | null | undefined): string {
  if (!method) return '—';
  return METHOD_LABELS[method as InterventionMethod] ?? method.replaceAll('_', ' ');
}

export function riskTierColor(tier: string | null | undefined): string {
  if (tier === 'High') return 'var(--high)';
  if (tier === 'Medium') return 'var(--medium)';
  if (tier === 'Low') return 'var(--low)';
  return 'var(--accent)';
}
