/**
 * Early Signal — useVoiceSocket.
 * Browser-native streaming voice client for WS /ws/voice/{session_id}:
 * - AudioWorklet 16 kHz PCM16 mic capture (inline worklet blob, linear resample)
 * - Web Audio streaming playback queue with gapless sequential scheduling
 * - `audio_clear` barge-in flush of the TTS queue
 * - Mute, hangup, barge-in, text-turn fallback, real wall-clock timer
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

/* ---------- Server event shape (LLD §7.2) ---------- */

export interface VoiceServerEvent {
  type: string;
  turn?: number;
  text?: string;
  session_id?: string;
  customer_name?: string;
  max_turns?: number;
  stage?: string;
  intent?: string;
  quality?: string;
  escalate_reason?: string;
  asr_ms?: number;
  llm_ms?: number;
  tts_first_byte_ms?: number;
  code?: string;
  message?: string;
  recoverable?: boolean;
  outcome?: string;
  escalate?: boolean;
  turns_taken?: number;
  duration_sec?: number;
}

export type VoiceConnectionStatus = 'idle' | 'connecting' | 'open' | 'closed' | 'error';
export type MicStatus = 'off' | 'starting' | 'on' | 'denied' | 'error';

export interface UseVoiceSocketOptions {
  sessionId: string;
  /** Short-lived ws_token minted by POST /api/voice/sessions. */
  token: string;
  onEvent?: (event: VoiceServerEvent) => void;
  /** Auto-connect on mount. Default true. */
  autoConnect?: boolean;
}

export interface UseVoiceSocketResult {
  status: VoiceConnectionStatus;
  micStatus: MicStatus;
  muted: boolean;
  /** Agent TTS currently audible (drives the Barge-In indicator). */
  agentSpeaking: boolean;
  /** Real wall-clock seconds since the socket opened (whole-second UI ticks). */
  elapsedSec: number;
  /** Latest mic input level 0..1 read imperatively by the waveform loop. */
  getMicLevel: () => number;
  startMic: () => Promise<void>;
  stopMic: () => void;
  setMuted: (value: boolean) => void;
  sendTextTurn: (text: string) => void;
  sendBargeIn: () => void;
  hangup: () => void;
}

/* ---------- Inline AudioWorklet: 16 kHz PCM16 capture ---------- */

const WORKLET_SRC = `
class PcmCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    // 40 ms frames @ 16 kHz target
    this.frameTarget = 640;
    this.ratio = sampleRate / 16000;
    this.queue = new Float32Array(65536);
    this.qLen = 0;
    this.qRead = 0;
    this.out = new Float32Array(this.frameTarget);
    this.outLen = 0;
    this.muted = false;
    this.port.onmessage = (e) => {
      if (e.data && e.data.type === 'mute') this.muted = !!e.data.value;
    };
  }
  process(inputs) {
    const input = inputs[0];
    if (!input || input.length === 0) return true;
    const ch = input[0];
    if (!ch) return true;

    // Append input, compacting consumed head-room.
    if (this.qLen + ch.length > this.queue.length) {
      this.queue.copyWithin(0, this.qRead, this.qLen);
      this.qLen -= this.qRead;
      this.qRead = 0;
    }
    if (this.qLen + ch.length > this.queue.length) {
      // Still overflowing (should not happen) — drop oldest.
      const drop = this.qLen + ch.length - this.queue.length;
      this.qRead = Math.min(this.qLen, this.qRead + drop);
    }
    this.queue.set(ch, this.qLen);
    this.qLen += ch.length;

    // Linear-interpolation resample to 16 kHz.
    const ratio = this.ratio;
    let read = this.qRead;
    while (read + 1 < this.qLen && this.outLen < this.frameTarget) {
      const i = Math.floor(read);
      const frac = read - i;
      this.out[this.outLen++] = this.queue[i] * (1 - frac) + this.queue[i + 1] * frac;
      read += ratio;
    }
    this.qRead = read;

    if (this.outLen >= this.frameTarget) {
      if (!this.muted) {
        const pcm = new Int16Array(this.frameTarget);
        for (let i = 0; i < this.frameTarget; i++) {
          const s = Math.max(-1, Math.min(1, this.out[i]));
          pcm[i] = s < 0 ? s * 0x8000 : s * 0x7fff;
        }
        this.port.postMessage({ type: 'pcm', buffer: pcm.buffer, level: this.rms(this.out) }, [pcm.buffer]);
      } else {
        // Keep level flowing so the waveform shows silence while muted.
        this.port.postMessage({ type: 'pcm', buffer: new Int16Array(this.frameTarget).buffer, level: 0 });
      }
      this.outLen = 0;
    }
    return true;
  }
  rms(buf) {
    let sum = 0;
    for (let i = 0; i < this.outLen; i++) sum += buf[i] * buf[i];
    return this.outLen ? Math.sqrt(sum / this.outLen) : 0;
  }
}
registerProcessor('pcm-capture', PcmCaptureProcessor);
`;

let workletUrl: string | null = null;
function getWorkletUrl(): string {
  if (!workletUrl) {
    workletUrl = URL.createObjectURL(new Blob([WORKLET_SRC], { type: 'application/javascript' }));
  }
  return workletUrl;
}

/** Raw PCM16 mono 16 kHz fallback decode when the codec is unknown to the browser. */
function pcm16ToAudioBuffer(ctx: BaseAudioContext, bytes: ArrayBuffer): AudioBuffer {
  const ints = new Int16Array(bytes);
  const samples = new Float32Array(ints.length);
  for (let i = 0; i < ints.length; i++) samples[i] = ints[i] / 32768;
  const buffer = ctx.createBuffer(1, Math.max(1, samples.length), 16000);
  buffer.copyToChannel(samples, 0);
  return buffer;
}

/* ---------- Hook ---------- */

export function useVoiceSocket(options: UseVoiceSocketOptions): UseVoiceSocketResult {
  const { sessionId, token, onEvent, autoConnect = true } = options;

  const [status, setStatus] = useState<VoiceConnectionStatus>('idle');
  const [micStatus, setMicStatus] = useState<MicStatus>('off');
  const [muted, setMutedState] = useState(false);
  const [agentSpeaking, setAgentSpeaking] = useState(false);
  const [elapsedSec, setElapsedSec] = useState(0);

  // Mutable resources — never trigger reconnects on re-render.
  const wsRef = useRef<WebSocket | null>(null);
  const ctxRef = useRef<AudioContext | null>(null);
  const workletRef = useRef<AudioWorkletNode | null>(null);
  const streamRef = useRef<MediaStream | null>(null);
  const gainRef = useRef<GainNode | null>(null);
  const sourcesRef = useRef<Set<AudioBufferSourceNode>>(new Set());
  const nextStartRef = useRef(0);
  const playbackEpochRef = useRef(0);
  const audioChainRef = useRef<Promise<void>>(Promise.resolve());
  const startedAtRef = useRef<number | null>(null);
  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const levelRef = useRef(0);
  const onEventRef = useRef(onEvent);
  useEffect(() => {
    onEventRef.current = onEvent;
  }, [onEvent]);

  const emit = useCallback((event: VoiceServerEvent): void => {
    onEventRef.current?.(event);
  }, []);

  const getMicLevel = useCallback((): number => levelRef.current, []);

  /* ----- mic teardown (declared before connect — referenced in WS handlers) ----- */

  const stopMic = useCallback((): void => {
    workletRef.current?.disconnect();
    workletRef.current = null;
    streamRef.current?.getTracks().forEach((t) => t.stop());
    streamRef.current = null;
    setMicStatus('off');
    levelRef.current = 0;
  }, []);

  /* ----- playback queue ----- */

  const ensureCtx = useCallback(async (): Promise<AudioContext> => {
    if (!ctxRef.current || ctxRef.current.state === 'closed') {
      const Ctor = window.AudioContext;
      const ctx = new Ctor({ sampleRate: 16000 });
      gainRef.current = ctx.createGain();
      gainRef.current.connect(ctx.destination);
      ctxRef.current = ctx;
    }
    if (ctxRef.current.state === 'suspended') await ctxRef.current.resume();
    return ctxRef.current;
  }, []);

  const flushPlayback = useCallback((): void => {
    playbackEpochRef.current += 1;
    audioChainRef.current = Promise.resolve();
    for (const src of sourcesRef.current) {
      try {
        src.onended = null;
        src.stop();
      } catch {
        /* already stopped */
      }
    }
    sourcesRef.current.clear();
    nextStartRef.current = 0;
    setAgentSpeaking(false);
  }, []);

  const enqueueAudio = useCallback(
    (bytes: ArrayBuffer): Promise<void> => {
      const epoch = playbackEpochRef.current;
      const next = audioChainRef.current.then(async () => {
        if (epoch !== playbackEpochRef.current) return;
        const ctx = await ensureCtx();
        if (epoch !== playbackEpochRef.current) return;
        let buffer: AudioBuffer;
        try {
          buffer = await ctx.decodeAudioData(bytes.slice(0));
        } catch {
          // Not a container the browser knows — treat as raw PCM16 mono 16 kHz.
          buffer = pcm16ToAudioBuffer(ctx, bytes);
        }
        if (epoch !== playbackEpochRef.current || ctxRef.current !== ctx || ctx.state === 'closed') return;
        const now = ctx.currentTime;
        const start = Math.max(now + 0.02, nextStartRef.current);
        const src = ctx.createBufferSource();
        src.buffer = buffer;
        src.connect(gainRef.current as GainNode);
        src.onended = () => {
          sourcesRef.current.delete(src);
          if (sourcesRef.current.size === 0) setAgentSpeaking(false);
        };
        src.start(start);
        sourcesRef.current.add(src);
        nextStartRef.current = start + buffer.duration;
        setAgentSpeaking(true);
      }).catch(() => {
        /* decode/playback failure — skip this frame without breaking the chain */
      });
      audioChainRef.current = next;
      return next;
    },
    [ensureCtx],
  );

  /* ----- websocket ----- */

  const connect = useCallback((): void => {
    if (wsRef.current && (wsRef.current.readyState === WebSocket.OPEN || wsRef.current.readyState === WebSocket.CONNECTING)) {
      return;
    }
    setStatus('connecting');
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const url = `${proto}//${window.location.host}/ws/voice/${encodeURIComponent(sessionId)}?token=${encodeURIComponent(token)}`;
    const ws = new WebSocket(url);
    ws.binaryType = 'arraybuffer';
    wsRef.current = ws;

    ws.onopen = () => {
      if (wsRef.current !== ws) return;
      setStatus('open');
      startedAtRef.current = Date.now();
      setElapsedSec(0);
      if (timerRef.current) clearInterval(timerRef.current);
      timerRef.current = setInterval(() => {
        if (startedAtRef.current !== null) {
          setElapsedSec(Math.floor((Date.now() - startedAtRef.current) / 1000));
        }
      }, 1000);
    };

    ws.onmessage = (msg: MessageEvent): void => {
      if (wsRef.current !== ws) return;
      if (typeof msg.data === 'string') {
        try {
          const event = JSON.parse(msg.data) as VoiceServerEvent;
          if (event.type === 'audio_clear') flushPlayback();
          if (event.type === 'call_ended') {
            flushPlayback();
            stopMic();
            if (startedAtRef.current !== null) {
              setElapsedSec(event.duration_sec ?? (Date.now() - startedAtRef.current) / 1000);
            }
          }
          emit(event);
        } catch {
          /* non-JSON control frame — ignore */
        }
      } else if (msg.data instanceof ArrayBuffer) {
        void enqueueAudio(msg.data);
      }
    };

    ws.onerror = () => {
      if (wsRef.current !== ws) return;
      setStatus('error');
    };

    ws.onclose = () => {
      if (wsRef.current !== ws) return;
      setStatus((prev) => (prev === 'error' ? 'error' : 'closed'));
      if (timerRef.current) {
        clearInterval(timerRef.current);
        timerRef.current = null;
      }
    };
  }, [sessionId, token, enqueueAudio, flushPlayback, emit, stopMic]);

  /* ----- mic capture ----- */

  const startMic = useCallback(async (): Promise<void> => {
    if (micStatus === 'on' || micStatus === 'starting') return;
    setMicStatus('starting');
    try {
      const ctx = await ensureCtx();
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          channelCount: 1,
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
        },
      });
      streamRef.current = stream;
      await ctx.audioWorklet.addModule(getWorkletUrl());
      const source = ctx.createMediaStreamSource(stream);
      const worklet = new AudioWorkletNode(ctx, 'pcm-capture');
      worklet.port.onmessage = (e: MessageEvent) => {
        const data = e.data as { type: string; buffer?: ArrayBuffer; level?: number };
        if (data.type === 'pcm') {
          if (typeof data.level === 'number') levelRef.current = data.level;
          if (data.buffer && wsRef.current?.readyState === WebSocket.OPEN) {
            wsRef.current.send(data.buffer);
          }
        }
      };
      source.connect(worklet);
      // Do NOT connect worklet to destination — avoid echo; capture only.
      workletRef.current = worklet;
      worklet.port.postMessage({ type: 'mute', value: muted });
      setMicStatus('on');
    } catch (err) {
      workletRef.current?.disconnect();
      workletRef.current = null;
      streamRef.current?.getTracks().forEach((t) => t.stop());
      streamRef.current = null;
      levelRef.current = 0;
      if (err instanceof DOMException && (err.name === 'NotAllowedError' || err.name === 'SecurityError')) {
        setMicStatus('denied');
      } else {
        setMicStatus('error');
      }
    }
  }, [ensureCtx, micStatus, muted]);

  /* ----- controls ----- */

  const setMuted = useCallback((value: boolean): void => {
    setMutedState(value);
    workletRef.current?.port.postMessage({ type: 'mute', value });
  }, []);

  const sendJson = useCallback((payload: Record<string, unknown>): void => {
    const ws = wsRef.current;
    if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify(payload));
  }, []);

  const sendTextTurn = useCallback(
    (text: string): void => {
      const trimmed = text.trim();
      if (trimmed) sendJson({ type: 'text_turn', text: trimmed });
    },
    [sendJson],
  );

  const sendBargeIn = useCallback((): void => {
    flushPlayback();
    sendJson({ type: 'barge_in' });
  }, [flushPlayback, sendJson]);

  const hangup = useCallback((): void => {
    const ws = wsRef.current;
    sendJson({ type: 'hangup' });
    // Give the server a moment to deliver call_ended before tearing down.
    setTimeout(() => {
      if (ws && wsRef.current === ws) wsRef.current?.close(1000, 'client-hangup');
    }, 250);
  }, [sendJson]);

  /* ----- lifecycle ----- */

  useEffect(() => {
    let connectTimer: ReturnType<typeof setTimeout> | null = null;
    if (autoConnect) {
      // Defer one tick so React StrictMode's mount/cleanup/mount probe never opens a throwaway socket.
      connectTimer = setTimeout(() => {
        connectTimer = null;
        connect();
      }, 0);
    }
    return () => {
      if (connectTimer) clearTimeout(connectTimer);
      stopMic();
      flushPlayback();
      if (timerRef.current) {
        clearInterval(timerRef.current);
        timerRef.current = null;
      }
      const ws = wsRef.current;
      wsRef.current = null;
      if (ws) {
        ws.onopen = null;
        ws.onmessage = null;
        ws.onerror = null;
        ws.onclose = null;
        ws.close(1000, 'unmount');
      }
      const ctx = ctxRef.current;
      ctxRef.current = null;
      if (ctx && ctx.state !== 'closed') void ctx.close();
    };
  }, [autoConnect, connect, stopMic, flushPlayback]);

  return useMemo(
    () => ({
      status,
      micStatus,
      muted,
      agentSpeaking,
      elapsedSec,
      getMicLevel,
      startMic,
      stopMic,
      setMuted,
      sendTextTurn,
      sendBargeIn,
      hangup,
    }),
    [status, micStatus, muted, agentSpeaking, elapsedSec, getMicLevel, startMic, stopMic, setMuted, sendTextTurn, sendBargeIn, hangup],
  );
}
