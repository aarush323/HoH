/**
 * Early Signal — React Query hooks over the canonical API surface.
 * Query keys are centralized so SSE live events can invalidate precisely.
 */

import {
  QueryClient,
  keepPreviousData,
  useMutation,
  useQuery,
  useQueryClient,
  type UseMutationResult,
  type UseQueryResult,
} from '@tanstack/react-query';
import * as api from './endpoints';
import type {
  ApprovalActionResponse,
  ApprovalStatusFilter,
  ApprovalsResponse,
  AuditListResponse,
  Customer,
  CustomerDetailResponse,
  DashboardShocksResponse,
  DashboardSnapshot,
  JourneyResponse,
  ModelReport,
  Paginated,
  ReplayControl,
  ReplayResponse,
  TxnAnalyzeResult,
  VoiceEndResponse,
  VoiceSessionCreateResponse,
  WhatIfResult,
} from './types';

/* ---------- Query client ---------- */

export const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 15_000,
      retry: (failureCount, error) => {
        const status = typeof error === 'object' && error !== null && 'status' in error
          ? (error as { status: number }).status
          : 0;
        if (status >= 400 && status < 500) return false;
        return failureCount < 2;
      },
      refetchOnWindowFocus: false,
    },
  },
});

export const qk = {
  health: ['health'] as const,
  dashboardStats: ['dashboard', 'stats'] as const,
  dashboardShocks: ['dashboard', 'shocks'] as const,
  modelReport: ['models', 'report'] as const,
  customers: (params: object) => ['customers', params] as const,
  customer: (id: string) => ['customer', id] as const,
  journey: (id: string) => ['journey', id] as const,
  approvals: (status: ApprovalStatusFilter, params: Record<string, unknown>) => ['approvals', status, params] as const,
  audit: (params: Record<string, unknown>) => ['audit', params] as const,
};

/* ---------- Dashboard / models ---------- */

export function useDashboardStats(): UseQueryResult<DashboardSnapshot> {
  return useQuery({ queryKey: qk.dashboardStats, queryFn: ({ signal }) => api.getDashboardStats(signal) });
}

export function useShocks(): UseQueryResult<DashboardShocksResponse> {
  return useQuery({ queryKey: qk.dashboardShocks, queryFn: ({ signal }) => api.getDashboardShocks(signal) });
}

export function useModelReport(): UseQueryResult<ModelReport> {
  return useQuery({ queryKey: qk.modelReport, queryFn: ({ signal }) => api.getModelReport(signal) });
}

/* ---------- Customers ---------- */

export interface CustomersParams {
  tier?: string;
  shock_type?: string;
  geography?: string;
  q?: string;
  sort?: string;
  order?: 'asc' | 'desc';
  limit?: number;
  offset?: number;
}

export function useCustomers(params: CustomersParams): UseQueryResult<Paginated<Customer>> {
  return useQuery({
    queryKey: qk.customers(params),
    queryFn: ({ signal }) => api.getCustomers({ ...params, signal }),
    placeholderData: keepPreviousData,
  });
}

export function useCustomer(customerId: string): UseQueryResult<CustomerDetailResponse> {
  return useQuery({
    queryKey: qk.customer(customerId),
    queryFn: ({ signal }) => api.getCustomer(customerId, signal),
    enabled: customerId.length > 0,
  });
}

export function useJourney(customerId: string, enabled = true): UseQueryResult<JourneyResponse> {
  return useQuery({
    queryKey: qk.journey(customerId),
    queryFn: ({ signal }) => api.getCustomerJourney(customerId, signal),
    enabled: enabled && customerId.length > 0,
  });
}

export interface WhatIfVariables {
  body: api.WhatIfBody;
  signal?: AbortSignal;
}

export function useWhatIf(customerId: string): UseMutationResult<WhatIfResult, Error, WhatIfVariables> {
  return useMutation({
    mutationFn: ({ body, signal }) => api.postWhatIf(customerId, body, signal),
    retry: false,
  });
}

export function useTransactionsAnalyze(customerId: string): UseMutationResult<TxnAnalyzeResult, Error, api.TxnAnalyzeBody> {
  return useMutation({
    mutationFn: (body) => api.postTransactionsAnalyze(customerId, body),
    retry: false,
  });
}

/* ---------- Approvals & audit ---------- */

export interface ApprovalsParams {
  status: ApprovalStatusFilter;
  customer_id?: string;
  limit?: number;
  offset?: number;
}

export function useApprovals({ status, customer_id, limit = 25, offset = 0 }: ApprovalsParams): UseQueryResult<ApprovalsResponse> {
  return useQuery({
    queryKey: qk.approvals(status, { limit, offset, customer_id }),
    queryFn: ({ signal }) => api.getApprovals({ status, customer_id, limit, offset, signal }),
    placeholderData: keepPreviousData,
  });
}

function useInterventionMutation<TVars>(
  mutator: (vars: TVars, signal?: AbortSignal) => Promise<ApprovalActionResponse>,
): UseMutationResult<ApprovalActionResponse, Error, TVars> {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (vars) => mutator(vars),
    retry: false,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['approvals'] });
      void qc.invalidateQueries({ queryKey: qk.dashboardStats });
      void qc.invalidateQueries({ queryKey: ['audit'] });
      void qc.invalidateQueries({ queryKey: ['customer'] });
    },
  });
}

export function useApprove(): UseMutationResult<ApprovalActionResponse, Error, { id: number; body?: api.ApproveBody }> {
  return useInterventionMutation(({ id, body }) => api.approveIntervention(id, body ?? {}));
}

export function useReject(): UseMutationResult<ApprovalActionResponse, Error, { id: number; reason: string }> {
  return useInterventionMutation(({ id, reason }) => api.rejectIntervention(id, reason));
}

export function useRetry(): UseMutationResult<ApprovalActionResponse, Error, { id: number }> {
  return useInterventionMutation(({ id }) => api.retryIntervention(id));
}

export function useAudit(params: { entity_type?: string; entity_id?: string; limit?: number; offset?: number } = {}): UseQueryResult<AuditListResponse> {
  return useQuery({
    queryKey: qk.audit(params),
    queryFn: ({ signal }) => api.getAudit({ ...params, signal }),
    placeholderData: keepPreviousData,
  });
}

/* ---------- Voice ---------- */

export function useVoiceSessionCreate(): UseMutationResult<VoiceSessionCreateResponse, Error, { interventionId: number; maxTurns?: number }> {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ interventionId, maxTurns }) => api.createVoiceSession(interventionId, maxTurns),
    retry: false,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['approvals'] });
      void qc.invalidateQueries({ queryKey: qk.dashboardStats });
    },
  });
}

export function useEndVoiceSession(): UseMutationResult<VoiceEndResponse, Error, string> {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (sessionId) => api.endVoiceSession(sessionId),
    retry: false,
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['approvals'] });
      void qc.invalidateQueries({ queryKey: qk.dashboardStats });
      void qc.invalidateQueries({ queryKey: ['audit'] });
    },
  });
}

/* ---------- Replay control (LiveOps) ---------- */

export function useReplayControl(): UseMutationResult<ReplayResponse, Error, ReplayControl> {
  return useMutation({
    mutationFn: (control) => api.controlReplay(control),
    retry: false,
  });
}
