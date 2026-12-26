/**
 * Early Signal — LiveStreamContext.
 * A single SSE connection to the relative `/api/stream` endpoint.
 * - Token rides as a query param (EventSource cannot send headers).
 * - Manual fetch-stream parsing gives us exponential backoff + clean aborts.
 * - Events are deduplicated by `event_id`.
 * - Mount ONLY inside the authenticated tree (App.tsx guarantees this).
 */
/* eslint-disable react-refresh/only-export-components -- the useLiveStream hook
   is intentionally co-located with its Provider */

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { buildStreamUrl, refreshAccessToken, tokenStore } from '../api/http';
import { useAuth } from '../auth/AuthContext';
import type { LiveEvent } from '../api/types';

export type StreamStatus = 'connecting' | 'open' | 'reconnecting' | 'closed';

export interface LiveStreamStatusValue {
  status: StreamStatus;
  /** Monotonic reconnect attempt counter (drives UI "Reconnecting…" copy). */
  attempts: number;
}

export interface LiveStreamEventsValue {
  /** Bounded newest-first buffer of deduplicated events. */
  events: LiveEvent[];
  /** Drop buffered events (e.g. when the operator acknowledges the alert rail). */
  clear: () => void;
}

const LiveStreamStatusContext = createContext<LiveStreamStatusValue | null>(null);
const LiveStreamEventsContext = createContext<LiveStreamEventsValue | null>(null);

/** Ring-buffer capacity for the in-memory event feed. */
const MAX_EVENTS = 200;
/** Dedup index capacity — older ids fall out as new ones arrive. */
const MAX_SEEN = 1000;

const MIN_BACKOFF_MS = 800;
const MAX_BACKOFF_MS = 15_000;

function backoffDelay(attempt: number): number {
  return Math.min(MAX_BACKOFF_MS, MIN_BACKOFF_MS * 2 ** attempt);
}

export function LiveStreamProvider({ children }: { children: ReactNode }): React.JSX.Element {
  const { logout } = useAuth();
  const logoutRef = useRef(logout);
  const [status, setStatus] = useState<StreamStatus>('connecting');
  const [events, setEvents] = useState<LiveEvent[]>([]);
  const [attempts, setAttempts] = useState(0);

  useEffect(() => {
    logoutRef.current = logout;
  }, [logout]);

  const seenIds = useRef<Set<string>>(new Set());
  const seenOrder = useRef<string[]>([]);
  const abortRef = useRef<AbortController | null>(null);
  const runIdRef = useRef(0);

  const clear = useCallback((): void => {
    setEvents([]);
  }, []);

  useEffect(() => {
    const runId = ++runIdRef.current;
    let stopped = false;
    let authRetried = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const controller = new AbortController();
    abortRef.current = controller;

    const markSeen = (id: string): boolean => {
      if (seenIds.current.has(id)) return false;
      seenIds.current.add(id);
      seenOrder.current.push(id);
      while (seenOrder.current.length > MAX_SEEN) {
        const evicted = seenOrder.current.shift();
        if (evicted) seenIds.current.delete(evicted);
      }
      return true;
    };

    /** Parse one SSE "data:" payload into a LiveEvent, tolerating keepalives. */
    const handlePayload = (payload: string): void => {
      if (!payload) return;
      try {
        const parsed = JSON.parse(payload) as Partial<LiveEvent> & {
          event_id?: string;
          type?: string;
          recommended_method?: LiveEvent['method'];
          event?: string;
        };
        // Heartbeats keep the connection warm but never enter the feed.
        if (parsed.type === 'heartbeat') return;
        const eventId = parsed.event_id ?? `${parsed.occurred_at ?? ''}:${parsed.type ?? 'evt'}:${parsed.customer_id ?? ''}`;
        if (!markSeen(eventId)) return;
        const event: LiveEvent = {
          event_id: eventId,
          type: parsed.type ?? 'unknown',
          correlation_id: parsed.correlation_id,
          occurred_at: parsed.occurred_at ?? new Date().toISOString(),
          customer_id: parsed.customer_id,
          customer_name: parsed.customer_name,
          observation_week: parsed.observation_week,
          week_idx: parsed.week_idx,
          prediction_id: parsed.prediction_id,
          intervention_id: parsed.intervention_id,
          risk_score: parsed.risk_score,
          risk_tier: parsed.risk_tier,
          status: parsed.status,
          channel: parsed.channel,
          method: parsed.method ?? parsed.recommended_method,
          shock_type: parsed.shock_type,
          geography_zone: parsed.geography_zone,
          total_ms: parsed.total_ms,
          message: parsed.message ?? parsed.reason ?? parsed.error,
          reason: parsed.reason,
          error: parsed.error,
          model_version: parsed.model_version,
          provider_message_id: parsed.provider_message_id,
          graph_thread_id: parsed.graph_thread_id,
          top_factors: parsed.top_factors,
          fired_rules: parsed.fired_rules,
          payload: parsed.payload,
        };
        setEvents((prev) => [event, ...prev].slice(0, MAX_EVENTS));
      } catch {
        /* Non-JSON keepalive/comment payload — ignore. */
      }
    };

    /** Read an SSE body, splitting on the double-newline event delimiter. */
    const consume = async (res: Response): Promise<void> => {
      const reader = res.body?.getReader();
      if (!reader) throw new Error('SSE stream returned no body');
      const decoder = new TextDecoder();
      let buffer = '';
      for (;;) {
        const { done, value } = await reader.read();
        if (done || stopped || controller.signal.aborted) break;
        buffer += decoder.decode(value, { stream: true });
        let sep: number;
        while ((sep = buffer.indexOf('\n\n')) !== -1) {
          const chunk = buffer.slice(0, sep);
          buffer = buffer.slice(sep + 2);
          // SSE spec: ignore ":" comments, collect data: lines, honour event type.
          if (chunk.startsWith(':')) continue;
          const dataLines = chunk
            .split('\n')
            .filter((line) => line.startsWith('data:'))
            .map((line) => line.slice(5).trimStart());
          if (dataLines.length > 0) handlePayload(dataLines.join('\n'));
        }
      }
    };

    const connect = async (attempt = 0): Promise<void> => {
      if (stopped || runIdRef.current !== runId) return;
      const token = tokenStore.access;
      if (!token) {
        setStatus('closed');
        logoutRef.current();
        return;
      }
      setStatus(attempt === 0 ? 'connecting' : 'reconnecting');
      if (attempt > 0) setAttempts(attempt);

      try {
        const res = await fetch(buildStreamUrl('/stream', token), {
          headers: { Accept: 'text/event-stream' },
          signal: controller.signal,
          // Never cache stream negotiations.
          cache: 'no-store',
        });
        if (res.status === 401 || res.status === 403) {
          // Re-mint once via the single-flight refresh; otherwise end the session.
          if (!authRetried) {
            authRetried = true;
            setStatus('reconnecting');
            const refreshed = await refreshAccessToken();
            if (stopped || controller.signal.aborted) return;
            if (refreshed) {
              timer = setTimeout(() => void connect(attempt + 1), 50);
              return;
            }
          }
          setStatus('closed');
          logoutRef.current();
          return;
        }
        if (!res.ok || !res.body) throw new Error(`SSE HTTP ${res.status}`);
        authRetried = false;
        setStatus('open');
        setAttempts(0);
        await consume(res);
        // Server closed or body ended cleanly — reconnect with backoff.
        if (!stopped && !controller.signal.aborted) {
          timer = setTimeout(() => void connect(attempt + 1), backoffDelay(attempt));
        }
      } catch (err) {
        if (stopped || controller.signal.aborted) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        timer = setTimeout(() => void connect(attempt + 1), backoffDelay(attempt));
      }
    };

    void connect();

    return () => {
      stopped = true;
      if (timer) clearTimeout(timer);
      controller.abort();
      if (abortRef.current === controller) abortRef.current = null;
    };
  }, []);

  const statusValue = useMemo<LiveStreamStatusValue>(
    () => ({ status, attempts }),
    [status, attempts],
  );
  const eventsValue = useMemo<LiveStreamEventsValue>(
    () => ({ events, clear }),
    [events, clear],
  );

  return (
    <LiveStreamStatusContext.Provider value={statusValue}>
      <LiveStreamEventsContext.Provider value={eventsValue}>{children}</LiveStreamEventsContext.Provider>
    </LiveStreamStatusContext.Provider>
  );
}

export function useLiveStreamStatus(): LiveStreamStatusValue {
  const ctx = useContext(LiveStreamStatusContext);
  if (!ctx) throw new Error('useLiveStreamStatus must be used inside <LiveStreamProvider>');
  return ctx;
}

export function useLiveStreamEvents(): LiveStreamEventsValue {
  const ctx = useContext(LiveStreamEventsContext);
  if (!ctx) throw new Error('useLiveStreamEvents must be used inside <LiveStreamProvider>');
  return ctx;
}
