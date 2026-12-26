import { describe, expect, it, vi } from 'vitest';
import { humanizeToken, methodLabel, riskTierColor, stageLabel } from './domain';
import {
  asArray,
  asBoolean,
  asNumber,
  asString,
  asTier,
  firstNumber,
  firstString,
  isRecord,
  parseJsonish,
  readKey,
} from './normalize';
import { clearVoiceToken, readVoiceToken, storeVoiceToken, voiceTokenKey } from '../realtime/voiceToken';

describe('canonical normalize helpers', () => {
  it('coerces lenient scalar payloads consistently', () => {
    expect(asNumber(12)).toBe(12);
    expect(asNumber('12.5')).toBe(12.5);
    expect(asNumber('')).toBeNull();
    expect(asNumber('nope')).toBeNull();
    expect(asNumber(Number.NaN)).toBeNull();
    expect(asString(' ok ')).toBe(' ok ');
    expect(asString(7)).toBe('7');
    expect(asString('   ')).toBeNull();
    expect(asBoolean(true)).toBe(true);
    expect(asBoolean('true')).toBe(true);
    expect(asBoolean('false')).toBe(false);
    expect(asArray([1, 2])).toEqual([1, 2]);
    expect(asArray({})).toEqual([]);
  });

  it('reads nested keys and first non-empty values safely', () => {
    const source = { a: { b: 4 }, '': undefined };
    expect(isRecord(source)).toBe(true);
    expect(isRecord([])).toBe(false);
    expect(readKey(source, 'a')).toEqual({ b: 4 });
    expect(readKey(null, 'a')).toBeUndefined();
    expect(firstNumber(null, '', '3', 4)).toBe(3);
    expect(firstNumber(null, 'x')).toBeNull();
    expect(firstString('', 0, 'x')).toBe('0');
    expect(firstString(null, '  ')).toBeNull();
  });

  it('normalizes tier and json fields', () => {
    expect(asTier('HIGH')).toBe('High');
    expect(asTier(' Medium ')).toBe('Medium');
    expect(asTier('low')).toBe('Low');
    expect(asTier('unknown')).toBeNull();
    expect(parseJsonish('{"a":1}')).toEqual({ a: 1 });
    expect(parseJsonish('not json')).toBeNull();
    expect(parseJsonish({ a: 1 })).toEqual({ a: 1 });
  });
});

describe('canonical domain labels', () => {
  it('maps intervention methods and risk tier colors', () => {
    expect(methodLabel('payment_holiday')).toBe('Payment Holiday');
    expect(methodLabel('custom_method')).toBe('custom method');
    expect(methodLabel(null)).toBe('—');
    expect(humanizeToken('shock_type')).toBe('shock type');
    expect(humanizeToken(null)).toBe('—');
    expect(stageLabel('kafka_ingest')).toBe('Kafka Ingest');
    expect(stageLabel('cassandra_window')).toBe('Cassandra 12w Seek');
    expect(stageLabel('future_stage')).toBe('future stage');
    expect(stageLabel('cassandra_seek')).toBe('Cassandra 12w Seek');
    expect(stageLabel('lgb_shap')).toBe('LightGBM TreeSHAP');
    expect(stageLabel('seq_window')).toBe('Seq Window');
    expect(stageLabel(undefined)).toBe('—');
    expect(riskTierColor('High')).toBe('var(--high)');
    expect(riskTierColor('Medium')).toBe('var(--medium)');
    expect(riskTierColor('Low')).toBe('var(--low)');
    expect(riskTierColor('Other')).toBe('var(--accent)');
  });
});

describe('voice token handoff', () => {
  it('round-trips tokens through memory and sessionStorage per session', async () => {
    expect(voiceTokenKey('s1')).toBe('es.voice.ws_token.s1');
    expect(storeVoiceToken('s1', 'tok-1')).toBe(true);
    expect(window.sessionStorage.getItem(voiceTokenKey('s1'))).toBe('tok-1');
    expect(readVoiceToken('s1')).toBe('tok-1');
    expect(readVoiceToken('s2')).toBeNull();
    expect(readVoiceToken(undefined)).toBeNull();

    // Simulate a tab reload: a fresh module has no memory entry and reads sessionStorage.
    vi.resetModules();
    const reloaded = await import('../realtime/voiceToken');
    expect(reloaded.readVoiceToken('s1')).toBe('tok-1');

    clearVoiceToken('s1');
    expect(window.sessionStorage.getItem(voiceTokenKey('s1'))).toBeNull();
    expect(readVoiceToken('s1')).toBeNull();
  });

  it('reports storage failures without throwing', () => {
    const setItem = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('quota', 'QuotaExceededError');
    });
    expect(storeVoiceToken('s3', 'tok-3')).toBe(false);
    setItem.mockRestore();

    const getItem = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => {
      throw new DOMException('denied', 'SecurityError');
    });
    expect(readVoiceToken('s3')).toBe('tok-3');
    expect(readVoiceToken('s4')).toBeNull();
    getItem.mockRestore();
  });
});
