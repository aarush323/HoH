/**
 * Unit tests for the typed API client core — ApiError semantics, query builder,
 * and single-flight 401 refresh retry behavior (mocked fetch, no backend).
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ApiError, request, tokenStore, resetRefreshInFlight } from './http';

describe('ApiError', () => {
  it('carries status, message and detail', () => {
    const err = new ApiError({ status: 409, message: 'Already approved', detail: { x: 1 } });
    expect(err.status).toBe(409);
    expect(err.message).toBe('Already approved');
    expect(err.detail).toEqual({ x: 1 });
    expect(err.name).toBe('ApiError');
  });

  it('maps statuses to human hints', () => {
    expect(new ApiError({ status: 403, message: 'denied' }).hint).toContain('role');
    expect(new ApiError({ status: 503, message: 'down' }).hint).toContain('unavailable');
    expect(new ApiError({ status: 418, message: 'teapot' }).hint).toBeNull();
  });

  it('wraps aborts and network failures', () => {
    const abort = new DOMException('aborted', 'AbortError');
    expect(ApiError.from(abort, '/api/x').message).toBe('Request aborted');
    const boom = ApiError.from(new TypeError('fetch failed'), '/api/x');
    expect(boom.status).toBe(0);
    expect(boom.message).toContain('Network error');
  });
});

describe('request()', () => {
  beforeEach(() => {
    tokenStore.clear();
    resetRefreshInFlight();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('sends Bearer auth and parses JSON', async () => {
    tokenStore.set({ access_token: 'tok-1', refresh_token: 'r-1' });
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { 'Content-Type': 'application/json', 'X-Correlation-ID': 'corr-9' },
      }),
    );
    vi.stubGlobal('fetch', fetchMock);

    const data = await request<{ ok: boolean }>('/customers');
    expect(data.ok).toBe(true);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe('/api/customers');
    expect((init.headers as Record<string, string>)['Authorization']).toBe('Bearer tok-1');
  });

  it('omits auth header when auth:false', async () => {
    tokenStore.set({ access_token: 'tok-1', refresh_token: 'r-1' });
    const fetchMock = vi.fn().mockResolvedValue(new Response('{}', { status: 200 }));
    vi.stubGlobal('fetch', fetchMock);

    await request('/auth/login', { method: 'POST', body: { email: 'a', password: 'b' }, auth: false });
    const [, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect((init.headers as Record<string, string>)['Authorization']).toBeUndefined();
  });

  it('auto-refreshes once on 401 and retries with the new token', async () => {
    tokenStore.set({ access_token: 'expired', refresh_token: 'good-refresh' });
    let calls = 0;
    const fetchMock = vi.fn().mockImplementation(async (url: string) => {
      if (url.endsWith('/auth/refresh')) {
        return new Response(
          JSON.stringify({ access_token: 'fresh', refresh_token: 'rotated' }),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }
      calls += 1;
      if (calls === 1) {
        return new Response(JSON.stringify({ detail: 'Token expired' }), { status: 401 });
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });
    vi.stubGlobal('fetch', fetchMock);

    const data = await request<{ ok: boolean }>('/dashboard/stats');
    expect(data.ok).toBe(true);
    expect(calls).toBe(2);
    expect(tokenStore.access).toBe('fresh');
    // Third data call (if any) uses the rotated refresh token.
    expect(tokenStore.refresh).toBe('rotated');
  });

  it('surfaces 4xx as ApiError with backend detail message', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ detail: 'Intervention is not PENDING_APPROVAL' }), { status: 409 }),
    );
    vi.stubGlobal('fetch', fetchMock);

    await expect(request('/approvals/1/approve', { method: 'POST', body: {} })).rejects.toMatchObject({
      status: 409,
      message: 'Intervention is not PENDING_APPROVAL',
    });
  });

  it('serializes query params and drops null/undefined', async () => {
    const fetchMock = vi.fn().mockResolvedValue(new Response('[]', { status: 200 }));
    vi.stubGlobal('fetch', fetchMock);

    await request('/customers', { signal: undefined }, { tier: 'High', q: '', limit: 25, offset: undefined });
    const [url] = fetchMock.mock.calls[0] as unknown as [string];
    expect(url).toBe('/api/customers?tier=High&limit=25');
  });
});
