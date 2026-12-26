/**
 * Early Signal — Voice Studio (LLD §9.2 #5).
 * Browser-native streaming voice intervention console backed by `useVoiceSocket`:
 * mic permission flow, deterministic canvas waveform, VAD / Push-to-Talk,
 * barge-in indicator, mute / hang-up, live transcript with intent badges and
 * latency pills, text-turn fallback, and post-call summary.
 */

import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  CheckCircle2,
  Clock,
  Mic,
  MicOff,
  PhoneOff,
  Radio,
  Send,
  ShieldAlert,
  Volume2,
  VolumeX,
} from 'lucide-react';
import { useEndVoiceSession } from '../api/hooks';
import { ErrorBanner } from '../components/ErrorBanner';
import { EmptyState } from '../components/EmptyState';
import { Skeleton } from '../components/Skeleton';
import {
  useVoiceSocket,
  type MicStatus,
  type VoiceConnectionStatus,
  type VoiceServerEvent,
} from '../realtime/useVoiceSocket';

/* ---------- protocol metadata ---------- */

const STAGES = [
  { id: 'opening', label: 'Opening' },
  { id: 'offer_presented', label: 'Offer presented' },
  { id: 'clarification_or_tips', label: 'Clarify / tips' },
  { id: 'closing', label: 'Closing' },
] as const;

type VoiceStage = (typeof STAGES)[number]['id'];

function isVoiceStage(value: string | undefined): value is VoiceStage {
  return value != null && STAGES.some((s) => s.id === value);
}

function stageIndex(stage: VoiceStage): number {
  return STAGES.findIndex((s) => s.id === stage);
}

const ESCALATING_INTENTS = new Set(['distressed', 'dispute', 'request_human', 'legal_threat']);

function intentTone(intent: string): string {
  if (ESCALATING_INTENTS.has(intent)) return 'err';
  if (intent === 'accept_offer' || intent === 'doing_fine') return 'ok';
  if (intent === 'decline_offer' || intent === 'stop_contact' || intent === 'struggling') return 'warn';
  if (intent === 'unclear') return 'neutral';
  return 'accent';
}

function humanize(value: string | undefined): string {
  if (!value) return '—';
  return value.replaceAll('_', ' ');
}

/* ---------- formatting helpers ---------- */

function formatElapsed(totalSec: number): string {
  const secs = Math.max(0, Math.floor(totalSec));
  const m = Math.floor(secs / 60);
  const s = secs % 60;
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function outcomeTone(outcome: string | undefined, escalate: boolean): string {
  if (escalate || outcome === 'escalated') return 'err';
  if (outcome === 'accepted_payment_holiday' || outcome === 'accepted_restructuring' || outcome === 'resolved') return 'ok';
  if (outcome === 'counsellor_requested') return 'warn';
  return 'neutral';
}

/* ---------- session token storage ---------- */

function tokenKey(sessionId: string): string {
  return `es.voice.ws_token.${sessionId}`;
}

function readStoredToken(sessionId: string | undefined, queryToken: string | null): string | null {
  if (!sessionId) return null;
  if (queryToken) return queryToken;
  try {
    return window.sessionStorage.getItem(tokenKey(sessionId));
  } catch {
    return null;
  }
}

function storeToken(sessionId: string, token: string): void {
  try {
    window.sessionStorage.setItem(tokenKey(sessionId), token);
  } catch {
    /* storage blocked — query token still works for this load */
  }
}

/* ---------- transcript model ---------- */

interface TranscriptEntry {
  id: string;
  speaker: 'user' | 'agent';
  turn?: number;
  text: string;
  asrMs?: number;
  quality?: string;
  intent?: string;
  stage?: string;
}

interface TurnMetrics {
  asrMs?: number;
  llmMs?: number;
  ttsMs?: number;
}

interface CallSummary {
  outcome?: string;
  escalate: boolean;
  turnsTaken?: number;
  durationSec: number;
  fromServer: boolean;
}

/* ---------- deterministic canvas waveform ---------- */

function Waveform({ level, active }: { level: number; active: boolean }): React.JSX.Element {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const levelRef = useRef(level);
  const activeRef = useRef(active);

  useEffect(() => {
    levelRef.current = level;
  }, [level]);
  useEffect(() => {
    activeRef.current = active;
  }, [active]);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    const BARS = 96;
    const bars: number[] = new Array<number>(BARS).fill(0);
    let raf = 0;
    let lastStep = 0;

    const resize = (): void => {
      const rect = canvas.getBoundingClientRect();
      const dpr = window.devicePixelRatio || 1;
      canvas.width = Math.max(1, Math.round(rect.width * dpr));
      canvas.height = Math.max(1, Math.round(rect.height * dpr));
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    };
    resize();
    window.addEventListener('resize', resize);

    const draw = (now: number): void => {
      raf = requestAnimationFrame(draw);
      const rect = canvas.getBoundingClientRect();
      if (rect.width <= 0 || rect.height <= 0) return;

      if (now - lastStep >= 33) {
        lastStep = now;
        const target = activeRef.current ? Math.min(1, levelRef.current * 6) : 0;
        const prev = bars[BARS - 1] ?? 0;
        bars.shift();
        bars.push(prev + (target - prev) * 0.55);
      }

      const styles = getComputedStyle(canvas);
      const accent = styles.getPropertyValue('--accent').trim() || '#4f46e5';
      const accentSoft = styles.getPropertyValue('--accent-soft').trim() || '#eef2ff';
      const border = styles.getPropertyValue('--border').trim() || '#e2e8f0';

      const w = rect.width;
      const h = rect.height;
      ctx.clearRect(0, 0, w, h);

      ctx.strokeStyle = border;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(0, h / 2);
      ctx.lineTo(w, h / 2);
      ctx.stroke();

      const gap = 2;
      const barW = Math.max(1, (w - gap * (BARS - 1)) / BARS);
      for (let i = 0; i < BARS; i++) {
        const value = bars[i] ?? 0;
        const barH = Math.max(2, value * (h - 12));
        const x = i * (barW + gap);
        const y = (h - barH) / 2;
        ctx.fillStyle = value > 0.02 ? accent : accentSoft;
        ctx.fillRect(x, y, barW, barH);
      }
    };

    raf = requestAnimationFrame(draw);
    return () => {
      cancelAnimationFrame(raf);
      window.removeEventListener('resize', resize);
    };
  }, []);

  return (
    <canvas
      ref={canvasRef}
      style={{
        width: '100%',
        height: 96,
        display: 'block',
        borderRadius: 'var(--radius-sm)',
        background: 'var(--surface-2)',
        border: '1px solid var(--border)',
      }}
      role="img"
      aria-label={active ? 'Live microphone waveform' : 'Microphone waveform (inactive)'}
    />
  );
}

/* ---------- transcript bubble ---------- */

function TranscriptBubble({ entry, metrics }: { entry: TranscriptEntry; metrics?: TurnMetrics }): React.JSX.Element {
  const isUser = entry.speaker === 'user';
  const asrMs = entry.asrMs ?? metrics?.asrMs;
  const llmMs = metrics?.llmMs;
  const ttsMs = metrics?.ttsMs;
  const hasPills = asrMs != null || llmMs != null || ttsMs != null || entry.quality != null;

  return (
    <div style={{ display: 'flex', justifyContent: isUser ? 'flex-end' : 'flex-start' }}>
      <div
        style={{
          maxWidth: '82%',
          padding: '10px 12px',
          borderRadius: 'var(--radius)',
          border: '1px solid var(--border)',
          background: isUser ? 'var(--accent-soft)' : 'var(--surface-2)',
          color: 'var(--text)',
        }}
      >
        <div className="toolbar" style={{ gap: 6, marginBottom: 4 }}>
          <span className="tiny faint">
            {isUser ? 'Customer' : 'Agent'}
            {entry.turn != null ? ` · turn ${entry.turn}` : ''}
          </span>
          {entry.intent && (
            <span className={`badge ${intentTone(entry.intent)}`}>{humanize(entry.intent)}</span>
          )}
          {entry.stage && <span className="tiny faint">· {humanize(entry.stage)}</span>}
        </div>
        <p style={{ margin: 0, fontSize: 13.5, lineHeight: 1.55, whiteSpace: 'pre-wrap' }}>{entry.text}</p>
        {hasPills && (
          <div className="toolbar" style={{ gap: 6, marginTop: 8 }}>
            {asrMs != null && <span className="ms-pill">ASR {Math.round(asrMs)} ms</span>}
            {llmMs != null && <span className="ms-pill">LLM {Math.round(llmMs)} ms</span>}
            {ttsMs != null && <span className="ms-pill">TTS 1st byte {Math.round(ttsMs)} ms</span>}
            {entry.quality && <span className="ms-pill">{entry.quality}</span>}
          </div>
        )}
      </div>
    </div>
  );
}

/* ---------- status metadata ---------- */

function connectionMeta(status: VoiceConnectionStatus): { label: string; dot: string } {
  switch (status) {
    case 'open':
      return { label: 'Connected', dot: 'ok' };
    case 'connecting':
      return { label: 'Connecting…', dot: 'warn' };
    case 'error':
      return { label: 'Connection error', dot: 'err' };
    case 'closed':
      return { label: 'Call ended', dot: 'err' };
    default:
      return { label: 'Idle', dot: 'warn' };
  }
}

function micMeta(
  status: MicStatus,
  muted: boolean,
  mode: 'vad' | 'ptt',
): { label: string; tone: string } {
  if (status === 'off') return { label: 'Mic off', tone: '' };
  if (status === 'starting') return { label: 'Requesting mic…', tone: 'warn' };
  if (status === 'denied') return { label: 'Mic denied', tone: 'danger' };
  if (status === 'error') return { label: 'Mic unavailable', tone: 'danger' };
  if (mode === 'ptt') return muted ? { label: 'PTT idle (muted)', tone: 'warn' } : { label: 'PTT live', tone: 'ok' };
  return muted ? { label: 'Mic muted', tone: 'warn' } : { label: 'Mic live', tone: 'ok' };
}

/* ---------- page ---------- */

export default function VoiceStudio(): React.JSX.Element {
  const { sessionId } = useParams<{ sessionId: string }>();
  const [searchParams] = useSearchParams();
  const queryToken = searchParams.get('token');

  const [token] = useState<string | null>(() => readStoredToken(sessionId, queryToken));

  useEffect(() => {
    if (sessionId && queryToken) storeToken(sessionId, queryToken);
  }, [sessionId, queryToken]);

  const hasSession = Boolean(sessionId && token);

  const [customerName, setCustomerName] = useState<string | null>(null);
  const [maxTurns, setMaxTurns] = useState<number | null>(null);
  const [stage, setStage] = useState<VoiceStage>('opening');
  const [sessionReady, setSessionReady] = useState(false);
  const [entries, setEntries] = useState<TranscriptEntry[]>([]);
  const [metricsByTurn, setMetricsByTurn] = useState<Record<number, TurnMetrics>>({});
  const [summary, setSummary] = useState<CallSummary | null>(null);
  const [eventError, setEventError] = useState<unknown>(null);
  const [ending, setEnding] = useState(false);
  const [mode, setMode] = useState<'vad' | 'ptt'>('vad');
  const [bargeInCount, setBargeInCount] = useState(0);
  const [textInput, setTextInput] = useState('');

  const seqRef = useRef(0);
  const latestTurnRef = useRef(0);
  const elapsedSecRef = useRef(0);
  const fallbackTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const endAttemptedRef = useRef(false);
  const scrollRef = useRef<HTMLDivElement | null>(null);

  const clearFallbackTimer = useCallback((): void => {
    if (fallbackTimerRef.current) {
      clearTimeout(fallbackTimerRef.current);
      fallbackTimerRef.current = null;
    }
  }, []);

  const handleEvent = useCallback(
    (event: VoiceServerEvent): void => {
      if (event.turn != null) {
        latestTurnRef.current = Math.max(latestTurnRef.current, event.turn);
      }
      switch (event.type) {
        case 'session_ready': {
          if (event.customer_name) setCustomerName(event.customer_name);
          if (typeof event.max_turns === 'number') setMaxTurns(event.max_turns);
          if (isVoiceStage(event.stage)) setStage(event.stage);
          setSessionReady(true);
          setEventError(null);
          break;
        }
        case 'agent_audio_start': {
          if (event.text != null) {
            const id = `agent-${event.turn ?? 'x'}-${seqRef.current++}`;
            setEntries((prev) => [
              ...prev,
              { id, speaker: 'agent', turn: event.turn, text: event.text ?? '' },
            ]);
          }
          break;
        }
        case 'user_transcript_final': {
          const id = `user-${event.turn ?? 'x'}-${seqRef.current++}`;
          setEntries((prev) => [
            ...prev,
            {
              id,
              speaker: 'user',
              turn: event.turn,
              text: event.text ?? '',
              asrMs: event.asr_ms,
              quality: event.quality,
            },
          ]);
          break;
        }
        case 'intent_detected': {
          const turn = event.turn;
          if (isVoiceStage(event.stage)) setStage(event.stage);
          setEntries((prev) => {
            if (turn == null) return prev;
            for (let i = prev.length - 1; i >= 0; i--) {
              const entry = prev[i];
              if (entry.speaker === 'user' && entry.turn === turn) {
                const next = prev.slice();
                next[i] = { ...entry, intent: event.intent, stage: event.stage };
                return next;
              }
            }
            return prev;
          });
          break;
        }
        case 'metrics': {
          const turn = event.turn;
          if (turn == null) break;
          setMetricsByTurn((prev) => {
            const existing = prev[turn] ?? {};
            return {
              ...prev,
              [turn]: {
                asrMs: event.asr_ms ?? existing.asrMs,
                llmMs: event.llm_ms ?? existing.llmMs,
                ttsMs: event.tts_first_byte_ms ?? existing.ttsMs,
              },
            };
          });
          break;
        }
        case 'call_ended': {
          clearFallbackTimer();
          setEnding(false);
          const serverDuration = event.duration_sec;
          if (serverDuration != null) elapsedSecRef.current = serverDuration;
          setSummary({
            outcome: event.outcome,
            escalate: Boolean(event.escalate),
            turnsTaken: event.turns_taken ?? latestTurnRef.current,
            durationSec: serverDuration ?? elapsedSecRef.current,
            fromServer: true,
          });
          break;
        }
        case 'error': {
          setEventError(new Error(event.message ?? `Voice error (${event.code ?? 'unknown'})`));
          break;
        }
        default:
          break;
      }
    },
    [clearFallbackTimer],
  );

  const voice = useVoiceSocket({
    sessionId: sessionId ?? '',
    token: token ?? '',
    onEvent: handleEvent,
    autoConnect: hasSession,
  });

  const { setMuted } = voice;
  const endMutation = useEndVoiceSession();

  useEffect(() => {
    elapsedSecRef.current = voice.elapsedSec;
  }, [voice.elapsedSec]);

  // Keep the AudioWorklet mute flag aligned with VAD vs PTT idle state.
  useEffect(() => {
    const canInteract = sessionReady && voice.status === 'open' && !summary && !ending;
    if (!canInteract) return;
    setMuted(mode === 'ptt');
  }, [mode, setMuted, sessionReady, voice.status, summary, ending]);

  useEffect(() => {
    if (scrollRef.current) scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
  }, [entries.length, voice.agentSpeaking]);

  useEffect(() => {
    return () => clearFallbackTimer();
  }, [clearFallbackTimer]);

  // Server closed the socket without delivering call_ended — settle the session via REST.
  useEffect(() => {
    if (!sessionReady || summary || !sessionId) return;
    if (voice.status !== 'closed' && voice.status !== 'error') return;
    if (endAttemptedRef.current) return;
    endAttemptedRef.current = true;
    clearFallbackTimer();
    setEnding(false);
    endMutation.mutate(sessionId, {
      onSuccess: (res) => {
        setSummary((prev) =>
          prev ?? {
            outcome: res.outcome ?? undefined,
            escalate: false,
            turnsTaken: res.turns_taken ?? latestTurnRef.current,
            durationSec: res.duration_sec ?? elapsedSecRef.current,
            fromServer: true,
          },
        );
      },
      onError: (err) => {
        setEventError(err);
        setSummary((prev) =>
          prev ?? {
            escalate: false,
            turnsTaken: latestTurnRef.current,
            durationSec: elapsedSecRef.current,
            fromServer: false,
          },
        );
      },
    });
  }, [voice.status, sessionReady, summary, sessionId, endMutation, clearFallbackTimer]);

  const canInteract = sessionReady && voice.status === 'open' && !summary && !ending;
  const currentStageIdx = stageIndex(stage);
  const turnsTaken = useMemo(
    () => summary?.turnsTaken ?? entries.reduce((max, e) => Math.max(max, e.turn ?? 0), 0),
    [summary, entries],
  );
  const conn = connectionMeta(voice.status);
  const mic = micMeta(voice.micStatus, voice.muted, mode);

  const endCallFallback = useCallback((): void => {
    if (!sessionId || endAttemptedRef.current) return;
    endAttemptedRef.current = true;
    endMutation.mutate(sessionId, {
      onSuccess: (res) => {
        setEnding(false);
        setSummary((prev) =>
          prev ?? {
            outcome: res.outcome ?? undefined,
            escalate: false,
            turnsTaken: res.turns_taken ?? latestTurnRef.current,
            durationSec: res.duration_sec ?? elapsedSecRef.current,
            fromServer: true,
          },
        );
      },
      onError: (err) => {
        setEnding(false);
        setEventError(err);
        setSummary((prev) =>
          prev ?? {
            escalate: false,
            turnsTaken: latestTurnRef.current,
            durationSec: elapsedSecRef.current,
            fromServer: false,
          },
        );
      },
    });
  }, [sessionId, endMutation]);

  const handleHangup = (): void => {
    if (ending || summary || !canInteract) return;
    setEnding(true);
    voice.hangup();
    clearFallbackTimer();
    fallbackTimerRef.current = setTimeout(() => {
      fallbackTimerRef.current = null;
      endCallFallback();
    }, 2500);
  };

  const submitTextTurn = (e: FormEvent): void => {
    e.preventDefault();
    const trimmed = textInput.trim();
    if (!trimmed || !canInteract) return;
    voice.sendTextTurn(trimmed);
    setTextInput('');
  };

  const handleBargeIn = (): void => {
    voice.sendBargeIn();
    setBargeInCount((n) => n + 1);
  };

  /* ----- missing / invalid token states (after hooks) ----- */

  if (!sessionId || !token) {
    return (
      <div>
        <div className="page-head">
          <div>
            <div className="eyebrow">Workspace</div>
            <h1>Voice Studio</h1>
            <p className="lede">Launch a voice session from an approved voice intervention.</p>
          </div>
        </div>
        <div className="card">
          <EmptyState
            icon={Mic}
            title="Voice session token missing"
            hint="Voice Studio links are minted by an approver from the Approvals workspace. Open an approved voice case and choose Launch Voice Studio."
            action={
              <Link to="/approvals" className="btn primary">
                <ArrowLeft size={15} aria-hidden />
                Back to Approvals
              </Link>
            }
          />
        </div>
      </div>
    );
  }

  if (!sessionReady && (voice.status === 'error' || voice.status === 'closed')) {
    return (
      <div>
        <div className="page-head">
          <div>
            <div className="eyebrow">Workspace</div>
            <h1>Voice Studio</h1>
            <p className="lede">
              Session <span className="mono">{sessionId}</span>
            </p>
          </div>
        </div>
        <div className="card">
          <EmptyState
            icon={AlertTriangle}
            title="Voice session could not connect"
            hint="The session token may have expired, the call may already be closed, or the realtime endpoint is unreachable. Launch a fresh session from Approvals."
            action={
              <Link to="/approvals" className="btn primary">
                <ArrowLeft size={15} aria-hidden />
                Back to Approvals
              </Link>
            }
          />
        </div>
      </div>
    );
  }

  return (
    <div>
      <div className="page-head">
        <div>
          <div className="eyebrow">Workspace</div>
          <h1>Voice Studio</h1>
          <p className="lede">
            {customerName ? `Live intervention call with ${customerName}` : 'Browser-native voice intervention call'}
            {maxTurns != null ? ` · max ${maxTurns} turns` : ''}
          </p>
        </div>
        <div className="toolbar">
          <span className="chip mono">Session {sessionId.slice(0, 8)}</span>
          <Link to="/approvals" className="btn ghost sm">
            <ArrowLeft size={14} aria-hidden />
            Approvals
          </Link>
        </div>
      </div>

      <div className="card flat tight" style={{ marginBottom: 14 }}>
        <div className="toolbar" style={{ justifyContent: 'space-between', flexWrap: 'wrap' }}>
          <div className="toolbar" style={{ flexWrap: 'wrap' }}>
            <span className="status-pill" role="status" aria-live="polite">
              <span className={`status-dot ${conn.dot}`} aria-hidden />
              <Radio size={12} aria-hidden />
              {conn.label}
            </span>
            <span className="ms-pill" title="Wall-clock call duration">
              <Clock size={12} aria-hidden style={{ verticalAlign: '-2px', marginRight: 4 }} />
              {formatElapsed(voice.elapsedSec)}
            </span>
            <span className={`chip ${mic.tone}`}>
              {voice.micStatus === 'on' && !voice.muted ? <Volume2 size={12} aria-hidden /> : <VolumeX size={12} aria-hidden />}
              {mic.label}
            </span>
          </div>
          <div className="toolbar" style={{ flexWrap: 'wrap' }}>
            <span className={`chip ${voice.agentSpeaking ? 'warn' : ''}`} aria-live="polite">
              <Activity size={12} aria-hidden />
              {voice.agentSpeaking ? 'Agent speaking' : 'Agent idle'}
            </span>
            {bargeInCount > 0 && <span className="chip">Barge-ins {bargeInCount}</span>}
          </div>
        </div>
      </div>

      {eventError != null && (
        <div style={{ marginBottom: 14 }}>
          <ErrorBanner key={String(eventError)} error={eventError} title="Voice call error" />
        </div>
      )}

      {summary && (
        <div className="card" style={{ marginBottom: 16 }}>
          <div className="card-head">
            <div>
              <div className="eyebrow">Post-call summary</div>
              <h3>Call complete</h3>
            </div>
            <span className={`badge ${outcomeTone(summary.outcome, summary.escalate)}`}>
              {summary.outcome ? humanize(summary.outcome) : 'Ended'}
            </span>
          </div>
          <div className="grid" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))', marginTop: 14 }}>
            <div className="card flat tight">
              <div className="eyebrow">Wall-clock duration</div>
              <div className="mono" style={{ fontSize: 20, fontWeight: 600, marginTop: 4 }}>{formatElapsed(summary.durationSec)}</div>
            </div>
            <div className="card flat tight">
              <div className="eyebrow">Turns taken</div>
              <div className="mono" style={{ fontSize: 20, fontWeight: 600, marginTop: 4 }}>{turnsTaken}</div>
            </div>
            <div className="card flat tight">
              <div className="eyebrow">Outcome</div>
              <div style={{ fontSize: 14, fontWeight: 600, marginTop: 6 }}>{summary.outcome ? humanize(summary.outcome) : 'Ended without outcome'}</div>
            </div>
            <div className="card flat tight">
              <div className="eyebrow">Escalated</div>
              <div style={{ fontSize: 14, fontWeight: 600, marginTop: 6, color: summary.escalate ? 'var(--high)' : 'var(--ok)' }}>
                {summary.escalate ? 'Yes — handoff required' : 'No'}
              </div>
            </div>
          </div>
          {!summary.fromServer && (
            <p className="tiny faint" style={{ marginTop: 10 }}>
              <AlertTriangle size={12} aria-hidden style={{ verticalAlign: '-2px', marginRight: 4 }} />
              Summary reconstructed locally because the server summary could not be retrieved.
            </p>
          )}
          <div className="toolbar" style={{ marginTop: 16 }}>
            <Link to="/approvals" className="btn primary">
              <ArrowLeft size={14} aria-hidden />
              Back to Approvals
            </Link>
          </div>
        </div>
      )}

      <div
        style={{
          display: 'grid',
          gap: 16,
          gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 380px), 1fr))',
          alignItems: 'start',
        }}
      >
        {/* Transcript + text fallback */}
        <div className="card">
          <div className="card-head">
            <div>
              <div className="eyebrow">Live transcript</div>
              <h3>{customerName ?? 'Customer call'}</h3>
            </div>
            <div className="toolbar" role="list" aria-label="Call stage" style={{ gap: 6 }}>
              {STAGES.map((s, idx) => {
                const done = currentStageIdx >= 0 && idx < currentStageIdx;
                const current = idx === currentStageIdx;
                return (
                  <span
                    key={s.id}
                    role="listitem"
                    className="chip"
                    aria-current={current ? 'step' : undefined}
                    style={
                      current
                        ? { borderColor: 'var(--accent-border)', background: 'var(--accent-soft)', color: 'var(--accent)' }
                        : done
                          ? { opacity: 0.75 }
                          : { opacity: 0.55 }
                    }
                  >
                    <span className="mono">{idx + 1}</span>
                    {s.label}
                  </span>
                );
              })}
            </div>
          </div>

          {!sessionReady ? (
            <div style={{ marginTop: 16 }}>
              <Skeleton h={56} />
              <div style={{ height: 10 }} />
              <Skeleton h={56} />
              <p className="tiny faint" style={{ marginTop: 12 }}>Connecting to voice session…</p>
            </div>
          ) : (
            <div
              ref={scrollRef}
              aria-live="polite"
              aria-label="Call transcript"
              style={{
                marginTop: 14,
                maxHeight: 440,
                minHeight: 260,
                overflowY: 'auto',
                display: 'flex',
                flexDirection: 'column',
                gap: 10,
                paddingRight: 4,
              }}
            >
              {entries.length === 0 && (
                <EmptyState
                  icon={Mic}
                  title="Waiting for the agent opening…"
                  hint="The opening message appears here. Enable your microphone or use the text-turn fallback to respond."
                />
              )}
              {entries.map((entry) => (
                <TranscriptBubble
                  key={entry.id}
                  entry={entry}
                  metrics={entry.turn != null ? metricsByTurn[entry.turn] : undefined}
                />
              ))}
              {ending && !summary && <span className="tiny faint">Ending call…</span>}
              {!canInteract && !summary && !ending && <span className="tiny faint">Call is not active.</span>}
            </div>
          )}

          <hr className="divider" />

          <form onSubmit={submitTextTurn} aria-label="Text turn fallback">
            <label htmlFor="voice-text-turn" className="eyebrow" style={{ display: 'block', marginBottom: 6 }}>
              Text-turn fallback
            </label>
            <div className="toolbar" style={{ gap: 8 }}>
              <input
                id="voice-text-turn"
                className="input"
                type="text"
                autoComplete="off"
                placeholder={canInteract ? 'Type a customer reply, e.g. “yes, please”' : 'Call ended — input disabled'}
                value={textInput}
                onChange={(e) => setTextInput(e.target.value)}
                disabled={!canInteract}
                style={{ flex: 1, minWidth: 0 }}
              />
              <button type="submit" className="btn primary sm" disabled={!canInteract || textInput.trim().length === 0}>
                <Send size={14} aria-hidden />
                Send
              </button>
            </div>
            <p className="hint" style={{ marginTop: 6 }}>
              Sends a text turn over the same WebSocket; works without microphone permission.
            </p>
          </form>
        </div>

        {/* Audio controls */}
        <div className="card">
          <div className="card-head">
            <div>
              <div className="eyebrow">Audio controls</div>
              <h3>Microphone & barge-in</h3>
            </div>
            <span className={`badge ${voice.micStatus === 'on' ? (voice.muted ? 'warn' : 'ok') : voice.micStatus === 'denied' || voice.micStatus === 'error' ? 'err' : 'neutral'}`}>
              {mic.label}
            </span>
          </div>

          <div style={{ marginTop: 14 }}>
            <Waveform level={voice.micLevel} active={voice.micStatus === 'on' && !voice.muted && canInteract} />
            <div className="toolbar" style={{ marginTop: 8, justifyContent: 'space-between' }}>
              <span className="tiny faint">Input level</span>
              <span className="tiny faint mono">16 kHz PCM16 · VAD 650 ms EOU</span>
            </div>
          </div>

          <hr className="divider" />

          {voice.micStatus === 'off' && (
            <div className="card flat tight" style={{ marginBottom: 12 }}>
              <p className="small muted" style={{ marginTop: 0 }}>
                Microphone access is required for spoken turns. The browser will ask for permission.
              </p>
              <button
                type="button"
                className="btn primary"
                onClick={() => void voice.startMic()}
                disabled={!canInteract}
              >
                <Mic size={15} aria-hidden />
                Enable microphone
              </button>
            </div>
          )}

          {voice.micStatus === 'starting' && (
            <p className="small muted" role="status" style={{ marginBottom: 12 }}>
              Requesting microphone permission…
            </p>
          )}

          {voice.micStatus === 'denied' && (
            <div className="error-banner" role="alert" style={{ marginBottom: 12 }}>
              <ShieldAlert size={16} aria-hidden />
              <div className="msg">
                <b>Microphone permission denied.</b> Allow microphone access in your browser settings, then retry — or use the text-turn fallback.
              </div>
              <button
                type="button"
                className="btn sm"
                onClick={() => void voice.startMic()}
                disabled={!canInteract}
              >
                Retry access
              </button>
            </div>
          )}

          {voice.micStatus === 'error' && (
            <div className="error-banner" role="alert" style={{ marginBottom: 12 }}>
              <AlertTriangle size={16} aria-hidden />
              <div className="msg">
                <b>Microphone unavailable.</b> Check that a microphone is connected and not in use by another app, then retry — or use the text-turn fallback.
              </div>
              <button
                type="button"
                className="btn sm"
                onClick={() => void voice.startMic()}
                disabled={!canInteract}
              >
                Retry mic
              </button>
            </div>
          )}

          {voice.micStatus === 'on' && (
            <>
              <div className="seg" role="group" aria-label="Microphone capture mode">
                <button
                  type="button"
                  className={mode === 'vad' ? 'active' : ''}
                  aria-pressed={mode === 'vad'}
                  onClick={() => {
                    setMode('vad');
                    voice.setMuted(false);
                  }}
                >
                  VAD (hands-free)
                </button>
                <button
                  type="button"
                  className={mode === 'ptt' ? 'active' : ''}
                  aria-pressed={mode === 'ptt'}
                  onClick={() => {
                    setMode('ptt');
                    voice.setMuted(true);
                  }}
                >
                  Push-to-Talk
                </button>
              </div>

              {mode === 'vad' ? (
                <button
                  type="button"
                  className="btn"
                  style={{ width: '100%', justifyContent: 'center', marginTop: 10 }}
                  onClick={() => voice.setMuted(!voice.muted)}
                  aria-pressed={voice.muted}
                  disabled={!canInteract}
                >
                  {voice.muted ? <MicOff size={15} aria-hidden /> : <Mic size={15} aria-hidden />}
                  {voice.muted ? 'Unmute microphone' : 'Mute microphone'}
                </button>
              ) : (
                <button
                  type="button"
                  className="btn primary"
                  style={{ width: '100%', justifyContent: 'center', marginTop: 10, touchAction: 'none' }}
                  aria-pressed={!voice.muted}
                  disabled={!canInteract}
                  onPointerDown={(e) => {
                    e.currentTarget.setPointerCapture(e.pointerId);
                    voice.setMuted(false);
                  }}
                  onPointerUp={() => voice.setMuted(true)}
                  onPointerCancel={() => voice.setMuted(true)}
                  onKeyDown={(e) => {
                    if (e.key === ' ' || e.key === 'Enter') {
                      e.preventDefault();
                      voice.setMuted(false);
                    }
                  }}
                  onKeyUp={(e) => {
                    if (e.key === ' ' || e.key === 'Enter') voice.setMuted(true);
                  }}
                  onBlur={() => voice.setMuted(true)}
                >
                  <Mic size={15} aria-hidden />
                  {voice.muted ? 'Hold to talk' : 'Listening — release to mute'}
                </button>
              )}

              <button
                type="button"
                className="btn"
                style={{ width: '100%', justifyContent: 'center', marginTop: 8 }}
                onClick={() => {
                  voice.stopMic();
                  setMode('vad');
                }}
                disabled={!canInteract}
              >
                <MicOff size={15} aria-hidden />
                Turn microphone off
              </button>
            </>
          )}

          <hr className="divider" />

          <div className={`card flat tight`} style={{ marginBottom: 12 }}>
            <div className="toolbar" style={{ justifyContent: 'space-between' }}>
              <div className="toolbar">
                <Activity size={15} aria-hidden className={voice.agentSpeaking ? 'live-dot' : undefined} />
                <b className="small">{voice.agentSpeaking ? 'Agent speaking' : 'Agent idle'}</b>
              </div>
              <span className="tiny faint">{bargeInCount > 0 ? `${bargeInCount} barge-in${bargeInCount === 1 ? '' : 's'}` : 'No barge-ins'}</span>
            </div>
            <p className="hint" style={{ marginTop: 6 }}>
              Barge in to stop the agent's audio and take the floor mid-utterance.
            </p>
            <button
              type="button"
              className={`btn sm${voice.agentSpeaking ? ' danger' : ''}`}
              style={{ marginTop: 8 }}
              onClick={handleBargeIn}
              disabled={!canInteract || !voice.agentSpeaking}
            >
              <Volume2 size={14} aria-hidden />
              Barge in
            </button>
          </div>

          <button
            type="button"
            className="btn danger"
            style={{ width: '100%', justifyContent: 'center' }}
            onClick={handleHangup}
            disabled={!canInteract || ending}
          >
            {ending ? (
              <>
                <Clock size={15} aria-hidden />
                Ending call…
              </>
            ) : (
              <>
                <PhoneOff size={15} aria-hidden />
                Hang up
              </>
            )}
          </button>
          {voice.status === 'open' && !summary && !ending && (
            <p className="hint" style={{ marginTop: 8 }}>
              Hang up ends the call and settles the intervention as executed.
            </p>
          )}

          {summary && (
            <div className="toolbar" style={{ marginTop: 12, justifyContent: 'center' }}>
              <span className={`badge ${summary.escalate ? 'err' : 'ok'}`}>
                {summary.escalate ? <ShieldAlert size={11} aria-hidden /> : <CheckCircle2 size={11} aria-hidden />}
                {summary.escalate ? 'Escalated' : 'Call settled'}
              </span>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
