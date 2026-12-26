/**
 * Early Signal — typed fetch client.
 * - Relative base URL only (`/api`) — zero hardcoded localhost.
 * - JWT Bearer auth with single-flight auto-refresh on 401.
 * - AbortController support on every call.
 * - `ApiError` carries HTTP status + parsed backend detail + correlation id.
 */

export const API_BASE = '/api';

/* ---------- Auth token store ---------- */

const ACCESS_KEY = 'es.access_token';
const REFRESH_KEY = 'es.refresh_token';

export interface TokenPair {
  access_token: string;
  refresh_token: string;
}

function safeGet(key: string): string | null {
  try {
    return window.localStorage.getItem(key);
  } catch {
    return null;
  }
}

function safeSet(key: string, value: string | null): void {
  try {
    if (value === null) window.localStorage.removeItem(key);
    else window.localStorage.setItem(key, value);
  } catch {
    /* storage unavailable (private mode) — session-only auth */
  }
}

export const tokenStore = {
  get access(): string | null {
    return safeGet(ACCESS_KEY);
  },
  get refresh(): string | null {
    return safeGet(REFRESH_KEY);
  },
  set(tokens: TokenPair): void {
    safeSet(ACCESS_KEY, tokens.access_token);
    safeSet(REFRESH_KEY, tokens.refresh_token);
  },
  clear(): void {
    safeSet(ACCESS_KEY, null);
    safeSet(REFRESH_KEY, null);
  },
};

/* ---------- ApiError ---------- */

export interface ApiErrorInit {
  status: number;
  message: string;
  detail?: unknown;
  correlationId?: string;
  url?: string;
}

export class ApiError extends Error {
  readonly status: number;
  readonly detail?: unknown;
  readonly correlationId?: string;
  readonly url?: string;

  constructor(init: ApiErrorInit) {
    super(init.message);
    this.name = 'ApiError';
    this.status = init.status;
    this.detail = init.detail;
    this.correlationId = init.correlationId;
    this.url = init.url;
  }

  /** Human-readable hint for inline error banners. */
  get hint(): string | null {
    if (this.status === 401) return 'Your session expired. Please sign in again.';
    if (this.status === 403) return 'Your role does not permit this action.';
    if (this.status === 409) return 'This item changed state moments ago. Refresh and retry.';
    if (this.status === 422) return 'The submitted data failed validation.';
    if (this.status === 503) return 'A backend dependency is unavailable. Try again shortly.';
    if (this.status >= 500) return 'Server error. The team has been notified.';
    return null;
  }

  static from(err: unknown, url?: string): ApiError {
    if (err instanceof ApiError) return err;
    if (err instanceof DOMException && err.name === 'AbortError') {
      return new ApiError({ status: 0, message: 'Request aborted', url });
    }
    const message = err instanceof Error ? err.message : String(err);
    return new ApiError({ status: 0, message: `Network error: ${message}`, url });
  }
}

export function isAbortError(error: unknown): boolean {
  return error instanceof ApiError && error.status === 0 && error.message === 'Request aborted';
}

/* ---------- Single-flight refresh ---------- */

let refreshInFlight: Promise<string | null> | null = null;

export interface RefreshTokenResponse {
  access_token?: string;
  refresh_token?: string;
}

/** Exchange the refresh token for a new pair. Returns the new access token or null. */
export async function refreshAccessToken(): Promise<string | null> {
  const refreshToken = tokenStore.refresh;
  if (!refreshToken) return null;
  if (refreshInFlight) return refreshInFlight;

  refreshInFlight = (async () => {
    try {
      const res = await fetch(`${API_BASE}/auth/refresh`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ refresh_token: refreshToken }),
      });
      if (!res.ok) {
        tokenStore.clear();
        return null;
      }
      const data = (await res.json()) as RefreshTokenResponse;
      if (!data.access_token) {
        tokenStore.clear();
        return null;
      }
      // Refresh-token rotation when the backend issues a new one.
      tokenStore.set({
        access_token: data.access_token,
        refresh_token: data.refresh_token ?? refreshToken,
      });
      return data.access_token;
    } catch {
      return null;
    } finally {
      refreshInFlight = null;
    }
  })();

  return refreshInFlight;
}

/** Test/local seam: clear an in-flight refresh (used between auth sessions). */
export function resetRefreshInFlight(): void {
  refreshInFlight = null;
}

/* ---------- Request core ---------- */

export interface RequestOptions {
  method?: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  body?: unknown;
  signal?: AbortSignal;
  /** Skip attaching the Bearer token (public endpoints). */
  auth?: boolean;
  /** Retry once after a successful token refresh on 401. Default true. */
  retryOn401?: boolean;
}

function buildQuery(params?: Record<string, string | number | boolean | undefined | null>): string {
  if (!params) return '';
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    search.set(key, String(value));
  }
  const qs = search.toString();
  return qs ? `?${qs}` : '';
}

export function extractCorrelationId(headers: Headers): string | undefined {
  return headers.get('X-Correlation-ID') ?? headers.get('x-correlation-id') ?? undefined;
}

async function parseError(res: Response, url: string): Promise<ApiError> {
  const correlationId = extractCorrelationId(res.headers);
  let detail: unknown;
  let message = `Request failed with status ${res.status}`;
  try {
    const text = await res.text();
    if (text) {
      try {
        const parsed: unknown = JSON.parse(text);
        detail = parsed;
        if (typeof parsed === 'object' && parsed !== null) {
          const obj = parsed as Record<string, unknown>;
          if (typeof obj['detail'] === 'string') message = obj['detail'];
          else if (obj['detail'] !== undefined) {
            // FastAPI validation arrays — surface the first message.
            const d = obj['detail'];
            if (Array.isArray(d) && d.length > 0 && typeof d[0] === 'object' && d[0] !== null) {
              const first = d[0] as Record<string, unknown>;
              const msg = typeof first['msg'] === 'string' ? first['msg'] : 'Validation failed';
              const loc = Array.isArray(first['loc']) ? first['loc'].join('.') : '';
              message = loc ? `${msg} (${loc})` : msg;
            }
          } else if (typeof obj['message'] === 'string') message = obj['message'];
        }
      } catch {
        message = text.slice(0, 300);
      }
    }
  } catch {
    /* body unreadable — keep default message */
  }
  return new ApiError({ status: res.status, message, detail, correlationId, url });
}

/** Typed JSON request against the `/api` gateway. */
export async function request<T>(
  path: string,
  options: RequestOptions = {},
  query?: Record<string, string | number | boolean | undefined | null>,
): Promise<T> {
  const { method = 'GET', body, signal, auth = true, retryOn401 = true } = options;
  const url = `${API_BASE}${path}${buildQuery(query)}`;

  const doFetch = async (accessToken: string | null): Promise<Response> => {
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    if (auth && accessToken) headers['Authorization'] = `Bearer ${accessToken}`;
    return fetch(url, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal,
    });
  };

  let res: Response;
  try {
    res = await doFetch(tokenStore.access);
  } catch (err) {
    throw ApiError.from(err, url);
  }

  if (res.status === 401 && auth && retryOn401) {
    const newAccess = await refreshAccessToken();
    if (newAccess) {
      try {
        res = await doFetch(newAccess);
      } catch (err) {
        throw ApiError.from(err, url);
      }
    }
  }

  if (!res.ok) {
    throw await parseError(res, url);
  }

  if (res.status === 204) return undefined as T;
  try {
    return (await res.json()) as T;
  } catch (err) {
    throw new ApiError({
      status: res.status,
      message: 'Malformed JSON response from server',
      correlationId: extractCorrelationId(res.headers),
      url,
      detail: err instanceof Error ? err.message : undefined,
    });
  }
}

/** Build a relative `/api/stream` URL carrying the access token for SSE/WS auth. */
export function buildStreamUrl(
  path: string,
  token: string,
  extraParams?: Record<string, string>,
): string {
  const params = new URLSearchParams({ token, ...extraParams });
  return `${API_BASE}${path}?${params.toString()}`;
}
