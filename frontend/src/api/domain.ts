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

export function humanizeToken(value: string | null | undefined): string {
  if (!value) return '—';
  return value.replaceAll('_', ' ');
}

export function methodLabel(method: string | null | undefined): string {
  if (!method) return '—';
  return METHOD_LABELS[method as InterventionMethod] ?? humanizeToken(method);
}

export const STAGE_LABELS: Record<string, string> = {
  kafka_ingest: 'Kafka Ingest',
  cassandra_window: 'Cassandra 12w Seek',
  causal_trends: 'Causal Trends',
  rbi_rules: 'RBI Rules',
  lightgbm: 'LightGBM TreeSHAP',
  sequence_window: 'Seq Window',
  attn_gru: 'AttnGRU',
  meta_stacker: 'Meta-Stacker',
  calibration: 'Platt Calibration',
  policy_gate: 'Policy Gate',
  langgraph_hitl: 'LangGraph HITL',
  // Legacy stage keys retained in older stored traces.
  cassandra_seek: 'Cassandra 12w Seek',
  lgb_shap: 'LightGBM TreeSHAP',
  seq_window: 'Seq Window',
};

export function stageLabel(stage: string | null | undefined): string {
  if (!stage) return '—';
  return STAGE_LABELS[stage] ?? humanizeToken(stage);
}

export function riskTierColor(tier: string | null | undefined): string {
  if (tier === 'High') return 'var(--high)';
  if (tier === 'Medium') return 'var(--medium)';
  if (tier === 'Low') return 'var(--low)';
  return 'var(--accent)';
}
