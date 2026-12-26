import { act, renderHook, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useVoiceSocket } from './useVoiceSocket';

type DecodeCall = {
  bytes: ArrayBuffer;
  resolve: (buffer: AudioBuffer) => void;
};

class MockWebSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;

  url: string;
  readyState = MockWebSocket.CONNECTING;
  binaryType = '';
  sent: unknown[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: (() => void) | null = null;

  constructor(url: string) {
    this.url = url;
    sockets.push(this);
  }

  open(): void {
    this.readyState = MockWebSocket.OPEN;
    this.onopen?.();
  }

  receive(data: string | ArrayBuffer): void {
    this.onmessage?.({ data } as MessageEvent);
  }

  send(data: unknown): void {
    this.sent.push(data);
  }

  close(): void {
    this.readyState = MockWebSocket.CLOSED;
  }
}

let sockets: MockWebSocket[] = [];
let decodeCalls: DecodeCall[] = [];
let started: Array<{ start: number; duration: number }> = [];
let stopped = 0;

class MockAudioContext {
  state = 'running';
  currentTime = 0;
  destination = {};
  sampleRate = 16000;

  createGain() {
    return { connect: vi.fn() };
  }

  close() {
    this.state = 'closed';
    return Promise.resolve();
  }

  decodeAudioData(bytes: ArrayBuffer): Promise<AudioBuffer> {
    return new Promise((resolve) => {
      decodeCalls.push({ bytes, resolve });
    });
  }

  createBufferSource() {
    const source = {
      buffer: null as AudioBuffer | null,
      connect: vi.fn(),
      start: vi.fn((start: number) => {
        started.push({ start, duration: source.buffer?.duration ?? 0 });
      }),
      stop: vi.fn(() => {
        stopped += 1;
      }),
      onended: null as (() => void) | null,
    };
    return source;
  }
}

function setAudio(value: AudioBuffer['duration']) {
  return { duration: value } as AudioBuffer;
}

beforeEach(() => {
  sockets = [];
  decodeCalls = [];
  started = [];
  stopped = 0;
  vi.stubGlobal('WebSocket', MockWebSocket);
  Object.defineProperty(window, 'AudioContext', {
    configurable: true,
    writable: true,
    value: MockAudioContext,
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
});

async function connectHook() {
  const hook = renderHook(() =>
    useVoiceSocket({ sessionId: 'sess-1', token: 'tok-1', autoConnect: true }),
  );
  await waitFor(() => expect(sockets).toHaveLength(1));
  act(() => sockets[0].open());
  return hook;
}

describe('useVoiceSocket playback queue', () => {
  it('serializes decode and schedules chunks gaplessly in arrival order', async () => {
    await connectHook();
    const first = new ArrayBuffer(8);
    const second = new ArrayBuffer(8);

    act(() => {
      sockets[0].receive(first);
      sockets[0].receive(second);
    });

    await waitFor(() => expect(decodeCalls).toHaveLength(1));
    expect(decodeCalls[0].bytes.byteLength).toBe(first.byteLength);

    await act(async () => {
      decodeCalls[0].resolve(setAudio(1));
    });

    await waitFor(() => expect(decodeCalls).toHaveLength(2));
    expect(decodeCalls[1].bytes.byteLength).toBe(second.byteLength);
    expect(started).toHaveLength(1);
    expect(started[0]).toEqual({ start: 0.02, duration: 1 });

    await act(async () => {
      decodeCalls[1].resolve(setAudio(0.5));
    });

    await waitFor(() => expect(started).toHaveLength(2));
    expect(started[1]).toEqual({ start: 1.02, duration: 0.5 });
  });

  it('drops in-flight decoded audio after barge-in but plays later chunks', async () => {
    await connectHook();
    const stale = new ArrayBuffer(8);
    const fresh = new ArrayBuffer(8);

    act(() => sockets[0].receive(stale));
    await waitFor(() => expect(decodeCalls).toHaveLength(1));

    act(() => sockets[0].receive(JSON.stringify({ type: 'audio_clear' })));
    await act(async () => {
      decodeCalls[0].resolve(setAudio(1));
    });
    await Promise.resolve();

    expect(started).toHaveLength(0);
    expect(stopped).toBe(0);

    act(() => sockets[0].receive(fresh));
    await waitFor(() => expect(decodeCalls).toHaveLength(2));
    await act(async () => {
      decodeCalls[1].resolve(setAudio(0.25));
    });

    await waitFor(() => expect(started).toHaveLength(1));
    expect(started[0]).toEqual({ start: 0.02, duration: 0.25 });
    expect(decodeCalls[1].bytes.byteLength).toBe(fresh.byteLength);
  });

  it('stopping sources on barge-in silences already scheduled audio', async () => {
    await connectHook();
    act(() => sockets[0].receive(new ArrayBuffer(8)));
    await waitFor(() => expect(decodeCalls).toHaveLength(1));
    await act(async () => {
      decodeCalls[0].resolve(setAudio(1));
    });
    await waitFor(() => expect(started).toHaveLength(1));

    act(() => sockets[0].receive(JSON.stringify({ type: 'audio_clear' })));
    expect(stopped).toBe(1);
  });
});
