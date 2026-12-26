/**
 * Early Signal — endpoint functions for every canonical API route.
 * Thin wrappers over the typed client; React Query hooks consume these.
 */

import { request, tokenStore, type RequestOptions } from './http';
import type {
  ApprovalActionResponse,
  ApprovalStatusFilter,
  ApprovalsResponse,
  AuditListResponse,
  Customer,
  CustomerDetailResponse,
  DashboardShocksResponse,
  DashboardSnapshot,
  IngestAcceptedResponse,
  InterventionMethod,
  JourneyResponse,
  LoginResponse,
  MeResponse,
  ModelReport,
  Paginated,
  ReadinessCheck,
  ReadyResponse,
  ReplayControl,
  ReplayResponse,
  TelemetryRecord,
  TxnAnalyzeResult,
  VoiceEndResponse,
  VoiceSessionCreateResponse,
  WhatIfResult,
} from './types';

/* ---------- Auth ---------- */

export function login(email: string, password: string, signal?: AbortSignal): Promise<LoginResponse> {
  return request<LoginResponse>('/auth/login', { method: 'POST', body: { email, password }, signal, auth: false });
}

export function refresh(refreshToken: string, signal?: AbortSignal): Promise<LoginResponse> {
  return request<LoginResponse>('/auth/refresh', { method: 'POST', body: { refresh_token: refreshToken }, signal, auth: false });
}

export function getMe(signal?: AbortSignal): Promise<MeResponse> {
  return request<MeResponse>('/auth/me', { signal });
}

/* ---------- Health ---------- */

export interface HealthStatus {
  status: string;
  service?: string;
  version?: string;
  demo_mode?: boolean;
  checks?: Record<string, ReadinessCheck>;
  [key: string]: unknown;
}

export function getHealth(signal?: AbortSignal): Promise<HealthStatus> {
  return request<HealthStatus>('/health', { signal, auth: false });
}

export function getReady(signal?: AbortSignal): Promise<ReadyResponse & HealthStatus> {
  return request<ReadyResponse & HealthStatus>('/ready', { signal, auth: false });
}

/* ---------- Ingest & replay ---------- */

export function ingestTelemetry(record: TelemetryRecord, signal?: AbortSignal): Promise<IngestAcceptedResponse> {
  return request<IngestAcceptedResponse>('/ingest', { method: 'POST', body: record, signal });
}

export function controlReplay(control: ReplayControl, signal?: AbortSignal): Promise<ReplayResponse> {
  return request<ReplayResponse>('/stream/replay', { method: 'POST', body: control, signal });
}

/* ---------- Dashboard ---------- */

export function getDashboardStats(signal?: AbortSignal): Promise<DashboardSnapshot> {
  return request<DashboardSnapshot>('/dashboard/stats', { signal });
}

export function getDashboardShocks(signal?: AbortSignal): Promise<DashboardShocksResponse> {
  return request<DashboardShocksResponse>('/dashboard/shocks', { signal });
}

export function getModelReport(signal?: AbortSignal): Promise<ModelReport> {
  return request<ModelReport>('/models/report', { signal });
}

/* ---------- Customers ---------- */

export interface CustomerQuery {
  tier?: string;
  shock_type?: string;
  geography?: string;
  q?: string;
  sort?: string;
  order?: 'asc' | 'desc';
  limit?: number;
  offset?: number;
  signal?: AbortSignal;
}

export function getCustomers({ signal, ...params }: CustomerQuery): Promise<Paginated<Customer>> {
  return request<Paginated<Customer>>('/customers', { signal }, params);
}

export function getCustomer(customerId: string, signal?: AbortSignal): Promise<CustomerDetailResponse> {
  return request<CustomerDetailResponse>(`/customers/${encodeURIComponent(customerId)}`, { signal });
}

export function getCustomerJourney(customerId: string, signal?: AbortSignal): Promise<JourneyResponse> {
  return request<JourneyResponse>(`/customers/${encodeURIComponent(customerId)}/journey`, { signal });
}

export interface WhatIfBody {
  overrides: Record<string, number>;
  explain_seq?: boolean;
  observation_week?: string;
}

export function postWhatIf(customerId: string, body: WhatIfBody, signal?: AbortSignal): Promise<WhatIfResult> {
  return request<WhatIfResult>(`/customers/${encodeURIComponent(customerId)}/score/what-if`, {
    method: 'POST',
    body,
    signal,
  });
}

export interface TxnAnalyzeBody {
  transactions: Array<{ txn_id?: string; txn_timestamp?: string; merchant: string; amount_inr: number; amount?: number; mcc?: string; category?: string }>;
  apply_to_score?: boolean;
  explain_seq?: boolean;
  observation_week?: string;
}

export function postTransactionsAnalyze(customerId: string, body: TxnAnalyzeBody, signal?: AbortSignal): Promise<TxnAnalyzeResult> {
  return request<TxnAnalyzeResult>(`/customers/${encodeURIComponent(customerId)}/transactions/analyze`, {
    method: 'POST',
    body,
    signal,
  });
}

/* ---------- Approvals & audit ---------- */

export interface ApprovalQuery {
  status?: ApprovalStatusFilter;
  customer_id?: string;
  limit?: number;
  offset?: number;
  signal?: AbortSignal;
}

export function getApprovals({ signal, status, customer_id, limit, offset }: ApprovalQuery): Promise<ApprovalsResponse> {
  return request<ApprovalsResponse>('/approvals', { signal }, { status, customer_id, limit, offset });
}

export interface ApproveBody {
  edited_message?: string;
  edited_method?: InterventionMethod;
  note?: string;
}

export function approveIntervention(id: number, body: ApproveBody = {}, signal?: AbortSignal): Promise<ApprovalActionResponse> {
  return request<ApprovalActionResponse>(`/approvals/${id}/approve`, { method: 'POST', body, signal });
}

export function rejectIntervention(id: number, reason: string, signal?: AbortSignal): Promise<ApprovalActionResponse> {
  return request<ApprovalActionResponse>(`/approvals/${id}/reject`, { method: 'POST', body: { reason }, signal });
}

export function retryIntervention(id: number, signal?: AbortSignal): Promise<ApprovalActionResponse> {
  return request<ApprovalActionResponse>(`/approvals/${id}/retry`, { method: 'POST', body: {}, signal });
}

export interface AuditQuery {
  entity_type?: string;
  entity_id?: string;
  limit?: number;
  offset?: number;
  signal?: AbortSignal;
}

export function getAudit({ signal, ...params }: AuditQuery): Promise<AuditListResponse> {
  return request<AuditListResponse>('/audit', { signal }, params);
}

/* ---------- Voice ---------- */

export function createVoiceSession(interventionId: number, maxTurns?: number, signal?: AbortSignal): Promise<VoiceSessionCreateResponse> {
  return request<VoiceSessionCreateResponse>('/voice/sessions', {
    method: 'POST',
    body: maxTurns === undefined ? { intervention_id: interventionId } : { intervention_id: interventionId, max_turns: maxTurns },
    signal,
  });
}

export function endVoiceSession(sessionId: string, signal?: AbortSignal): Promise<VoiceEndResponse> {
  return request<VoiceEndResponse>(`/voice/sessions/${encodeURIComponent(sessionId)}/end`, {
    method: 'POST',
    body: {},
    signal,
  });
}

/* ---------- SSE stream helper ---------- */

export function buildLiveStreamUrl(): string {
  const token = tokenStore.access;
  return `/api/stream${token ? `?token=${encodeURIComponent(token)}` : ''}`;
}

export type { RequestOptions };
