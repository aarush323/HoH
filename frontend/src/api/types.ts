/**
 * Early Signal — canonical API domain types.
 * Mirrors the FastAPI Pydantic schemas in src/api/schemas.py and route responses.
 */

/* ---------- Enums ---------- */

export type RiskTier = 'High' | 'Medium' | 'Low';

export type Channel = 'voice' | 'whatsapp' | 'email' | 'none';

export type InterventionStatus =
  | 'PENDING_APPROVAL'
  | 'APPROVED'
  | 'IN_PROGRESS'
  | 'EXECUTED'
  | 'FAILED'
  | 'REJECTED'
  | 'HARD_STOPPED';

export type StressType = 'income_shock' | 'overspending' | 'structural' | 'debt_overload';

export type InterventionMethod =
  | 'payment_holiday'
  | 'restructuring'
  | 'financial_counseling'
  | 'rm_call'
  | 'monitor_only';

export type Role = 'ANALYST' | 'APPROVER' | 'ADMIN';

export type VoiceOutcome =
  | 'accepted_payment_holiday'
  | 'accepted_restructuring'
  | 'counsellor_requested'
  | 'resolved'
  | 'escalated'
  | 'no_answer'
  | (string & {});

/* ---------- Scoring & explainability ---------- */

/** Additive log-odds driver (merged TreeSHAP + Integrated Gradients). */
export interface Attribution {
  feature: string;
  label?: string;
  value: number | null;
  contribution: number;
  sources?: string[];
}

/** One timed stage of the 11-stage scoring + agentic pipeline trace. */
export interface StageTrace {
  stage: string;
  label?: string;
  ms: number;
  detail?: Record<string, unknown>;
}

export interface ScoreResult {
  risk_score: number;
  risk_tier: RiskTier;
  lgb_prob: number;
  gru_prob: number;
  meta_raw_prob?: number | null;
  model_version: string;
  top_factors: Attribution[];
  attention_weights: number[];
  fired_rules: string[];
  stages: StageTrace[];
  total_ms?: number;
  scored_at?: string;
  observation_week?: string;
  week_idx?: number;
  latency_ms?: number;
}

/* ---------- Telemetry (canonical 46-col record) ---------- */

export interface TelemetryRecord {
  customer_id: string;
  observation_week: string;
  week_idx: number;
  age?: number;
  customer_segment?: string;
  geography_zone?: string;
  product_type?: string;
  account_vintage_months?: number;
  emi_to_income_ratio?: number;
  monthly_income_inr?: number;
  emi_amount_inr?: number;
  salary_delay_days?: number;
  salary_drop_pct?: number;
  avg_daily_balance_inr?: number;
  balance_trend_pct?: number;
  net_cashflow_ratio?: number;
  savings_drawdown_pct?: number;
  savings_withdrawal_count?: number;
  utility_payment_delay_days?: number;
  num_bills_paid_late_last_4w?: number;
  discretionary_spend_inr?: number;
  discretionary_vs_4w_avg_pct?: number;
  gambling_lottery_spend_inr?: number;
  gambling_4w_change_pct?: number;
  upi_to_lending_apps_count?: number;
  upi_to_lending_apps_amount_inr?: number;
  atm_vs_4w_avg_pct?: number;
  auto_debit_failures?: number;
  credit_card_utilization_pct?: number;
  credit_inquiries_last_30d?: number;
  paying_minimum_only_flag?: number;
  mobile_app_logins?: number;
  financial_stress_queries?: number;
  customer_service_calls?: number;
  emi_due_this_week?: number;
  available_funds_inr?: number;
  emi_paid_flag?: number;
  emi_bounced_flag?: number;
  missed_emi_count_rolling?: number;
  balance_velocity?: number;
  salary_delay_delta?: number;
  discretionary_velocity?: number;
  upi_lending_delta?: number;
  savings_drawdown_velocity?: number;
  external_shock_flag?: number;
  shock_type?: string | null;
  ingested_at?: string;
}

/* ---------- Customers ---------- */

export interface Customer {
  customer_id: string;
  full_name: string;
  phone_e164?: string | null;
  email?: string | null;
  age?: number | null;
  customer_segment?: string | null;
  geography_zone?: string | null;
  product_type?: string | null;
  account_vintage_months?: number | null;
  monthly_income_inr?: number | null;
  emi_amount_inr?: number | null;
  loan_amount_inr?: number | null;
  emi_to_income_ratio?: number | null;
  fraud_flag: boolean;
  legal_npa_flag: boolean;
  existing_restructuring: boolean;
  kyc_lapsed: boolean;
  latest_week?: string | null;
  latest_risk_score?: number | null;
  latest_risk_tier?: RiskTier | null;
  latest_shock_type?: string | null;
  prev_risk_score?: number | null;
  risk_delta_pp?: number | null;
  updated_at?: string;
}

export interface WeeklySnapshot {
  observation_week: string;
  week_idx?: number;
  risk_score?: number | null;
  risk_tier?: RiskTier | null;
  lgb_prob?: number | null;
  gru_prob?: number | null;
  salary_delay_days?: number | null;
  avg_daily_balance_inr?: number | null;
  net_cashflow_ratio?: number | null;
  discretionary_spend_inr?: number | null;
  savings_drawdown_pct?: number | null;
  credit_card_utilization_pct?: number | null;
  missed_emi_count_rolling?: number | null;
  external_shock_flag?: number;
  shock_type?: string | null;
}

export interface ComplianceInfo {
  fraud_flag: boolean;
  legal_npa_flag: boolean;
  existing_restructuring: boolean;
  kyc_lapsed: boolean;
  hard_stop_reasons?: string[];
}

export interface CustomerDetailResponse {
  customer: Customer;
  compliance: ComplianceInfo;
  history: WeeklySnapshot[];
  latest_prediction: Record<string, unknown> | null;
  score: {
    risk_score: number | null;
    risk_tier: RiskTier | null;
    lgb_prob: number | null;
    gru_prob: number | null;
    model_version: string | null;
    observation_week: string | null;
    predicted_at: string | null;
  } | null;
  shap: Attribution[];
  attention: number[];
  degraded: string[];
}

export interface ScoreTrace {
  observation_week?: string;
  scored_at?: string;
  model_version?: string;
  total_ms?: number | null;
  stages?: StageTrace[];
  attention_weights?: number[];
}

export interface JourneyResponse {
  customer_id: string;
  read_only: boolean;
  timeline: WeeklySnapshot[];
  traces: ScoreTrace[];
  interventions: Intervention[];
}

/* ---------- What-If & Transaction Intelligence ---------- */

export interface DriverChange {
  feature: string;
  before: number | null;
  after: number | null;
  delta: number;
}

export interface WhatIfResult {
  customer_id: string;
  risk_before: number;
  risk_after: number;
  risk_delta_pct: number;
  new_tier: string;
  previous_tier?: string | null;
  risk_before_tier?: string | null;
  model_version?: string | null;
  latency_ms: number;
  scoring_latency_ms?: number | null;
  overrides_applied: Record<string, number>;
  driver_changes: DriverChange[];
  observation_week?: string | null;
  top_factors?: Attribution[];
  attention_weights?: number[];
  fired_rules?: string[];
  stages?: StageTrace[];
}

export interface TxnAnalyzeResult {
  customer_id: string;
  transaction_count: number;
  transactions: Array<Record<string, unknown>>;
  overrides: Record<string, number>;
  score: WhatIfResult | null;
  latency_ms: number;
  categories?: Record<string, unknown>;
}

/* ---------- Dashboard & model report ---------- */

export interface PortfolioStats {
  total_monitored: number;
  high_count: number;
  medium_count: number;
  low_count: number;
  exposure_inr_high_medium: number;
  income_inr_high_medium: number;
  pending_approvals: number;
  executed: number;
  failed: number;
  rejected: number;
  hard_stopped: number;
  in_progress: number;
  approved: number;
  total_cases: number;
  resolution_rate: number;
  acceptance_rate: number;
}

export interface TierCountRow {
  tier: RiskTier;
  count: number;
}

export interface ChannelMixRow {
  channel: Channel;
  count: number;
}

export interface RiskTrendRow {
  observation_week: string;
  model_version?: string | null;
  avg_risk_score: number;
  high: number;
  medium: number;
  low: number;
  scored: number;
}

export interface VoiceOutcomes {
  total_calls: number;
  completed: number;
  failed: number;
  escalated: number;
  accepted: number;
  avg_duration_sec: number | null;
  avg_turns: number | null;
  avg_asr_ms: number | null;
  avg_llm_ms: number | null;
  avg_tts_ms: number | null;
}

export interface InterventionOutcomeRow {
  method: InterventionMethod | null;
  status: InterventionStatus;
  count: number;
}

export interface DashboardSnapshot {
  stats: PortfolioStats;
  tier_counts: TierCountRow[];
  channel_mix: ChannelMixRow[];
  shock_breakdown: ShockBreakdownRow[];
  risk_trend: RiskTrendRow[];
  voice_outcomes: VoiceOutcomes;
  intervention_outcomes: InterventionOutcomeRow[];
}

export interface ShockBreakdownRow {
  geography_zone: string;
  shock_type: string;
  count: number;
}

export interface DashboardShocksResponse {
  shocks: ShockBreakdownRow[];
  total_shocked_customers?: number | null;
  by_geography: Array<{ geography_zone: string; customers: number }>;
}

export interface ModelReport {
  model_version?: string;
  trained_at?: string;
  auc_roc?: number | null;
  auc_pr?: number | null;
  brier?: number | null;
  ece?: number | null;
  reliability_bins?: Array<[number, number, number]> | null;
  roc_curve?: Array<[number, number]> | null;
  pr_curve?: Array<[number, number]> | null;
  auc_by_week?: Array<{ week_idx: number; auc: number }> | null;
  models?: Array<{ name: string; auc_roc: number; auc_pr?: number | null; brier?: number | null }> | null;
  ablations?: Array<{ name: string; description?: string; auc_roc: number; delta?: number }> | null;
  tier_performance?: Array<{ tier: RiskTier; precision: number; recall: number; count: number }> | null;
  [key: string]: unknown;
}

/* ---------- Interventions / Approvals ---------- */

export interface Intervention {
  id: number;
  customer_id: string;
  customer_name?: string | null;
  observation_week: string;
  prediction_id?: number | null;
  graph_thread_id?: string | null;
  status: InterventionStatus;
  stress_type?: StressType | null;
  severity?: string | null;
  stress_narrative?: string | null;
  recommended_method: InterventionMethod | null;
  eligible_methods?: InterventionMethod[];
  channel: Channel | null;
  outreach_message?: string | null;
  message_tone?: string | null;
  counterfactual_risk_before?: number | null;
  counterfactual_risk_after?: number | null;
  counterfactual_summary?: string | null;
  hard_stop_reason?: string | null;
  last_error?: string | null;
  approved_by?: string | null;
  approved_at?: string | null;
  rejected_by?: string | null;
  rejected_at?: string | null;
  rejection_reason?: string | null;
  executed_at?: string | null;
  created_at?: string;
  updated_at?: string;
}

export type ApprovalStatusFilter = InterventionStatus | 'ALL';

export interface ApprovalsResponse {
  items: Intervention[];
  total: number;
  limit: number;
  offset: number;
  summary: Partial<Record<ApprovalStatusFilter, number>> & Record<string, number>;
}

export interface ApprovalActionResponse {
  id: number | string;
  status: string;
  previous_status?: string | null;
  actor_id: string;
  actor_role: string;
  resumed: boolean;
  resume_error?: string | null;
  dispatched: boolean;
  intervention?: Intervention | null;
}

/* ---------- Audit ---------- */

export interface AuditEvent {
  id: number;
  correlation_id?: string | null;
  entity_type: string;
  entity_id: string;
  action: string;
  actor_id?: string | null;
  actor_role?: Role | null;
  payload?: Record<string, unknown> | null;
  created_at: string;
}

export interface AuditListResponse {
  items: AuditEvent[];
  total: number;
  limit: number;
  offset: number;
  outcomes: {
    status_counts?: Record<string, number>;
    [key: string]: unknown;
  };
}

/* ---------- Voice ---------- */

export interface VoiceSessionCreateRequest {
  intervention_id: number;
  max_turns?: number;
}

export interface VoiceSessionCreateResponse {
  session_id: string;
  intervention_id: number | string;
  customer_id?: string | null;
  status: string;
  ws_token: string;
  token_type: 'bearer';
  expires_in: number;
  ws_path: string;
  max_turns: number;
  started_at?: string | null;
}

export interface VoiceEndResponse {
  session_id: string;
  status: string;
  intervention_status?: string | null;
  outcome?: VoiceOutcome | null;
  duration_sec?: number | null;
  turns_taken?: number | null;
  ended_at?: string | null;
}

/* ---------- Auth ---------- */

export interface UserOut {
  id: string;
  email: string;
  full_name?: string | null;
  role: Role;
  is_active: boolean;
}

export interface LoginResponse {
  access_token: string;
  refresh_token: string;
  token_type: 'bearer';
  expires_in: number;
  user: UserOut;
}

export interface MeResponse {
  user: UserOut;
  permissions: string[];
}

/* ---------- Health / replay / ingest ---------- */

export interface HealthResponse {
  status: 'ok' | string;
  service: string;
  version: string;
  demo_mode: boolean;
}

export interface ReadinessCheck {
  ok: boolean;
  detail?: string;
}

export interface ReadyResponse {
  status: 'ready' | 'degraded' | string;
  checks: Record<string, ReadinessCheck>;
}

export interface IngestAcceptedResponse {
  status: 'accepted';
  event_id: string;
  correlation_id: string;
  customer_id: string;
  topic: string;
}

export interface ReplayControl {
  action: 'start' | 'stop';
  rate?: number;
  limit?: number;
  customer_ids?: string[];
}

export interface ReplayResponse {
  running: boolean;
  status: string;
  rate?: number | null;
  limit?: number | null;
  processed: number;
  started_at?: string | null;
  detail?: string | null;
}

/* ---------- SSE live events (Redis channel sse:live) ---------- */

export type LiveEventType =
  | 'risk_scored'
  | 'approval_created'
  | 'hard_stopped'
  | 'intervention_executed'
  | 'intervention_failed'
  | 'heartbeat'
  | (string & {});

export interface LiveEvent {
  event_id: string;
  type: LiveEventType;
  correlation_id?: string;
  occurred_at?: string;
  customer_id?: string;
  customer_name?: string;
  observation_week?: string;
  week_idx?: number;
  prediction_id?: number | string | null;
  intervention_id?: number | string | null;
  risk_score?: number;
  risk_tier?: RiskTier;
  status?: InterventionStatus | string;
  channel?: Channel;
  method?: InterventionMethod;
  shock_type?: string | null;
  geography_zone?: string | null;
  total_ms?: number;
  message?: string;
  reason?: string;
  error?: string;
  model_version?: string;
  provider_message_id?: string | null;
  graph_thread_id?: string | null;
  top_factors?: Attribution[];
  fired_rules?: string[];
  payload?: Record<string, unknown>;
}

/* ---------- Pagination envelope ---------- */

export interface Paginated<T> {
  items: T[];
  total: number;
  limit: number;
  offset: number;
}
