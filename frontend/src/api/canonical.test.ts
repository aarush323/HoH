import { describe, expect, it, vi } from 'vitest';
import { methodLabel, riskTierColor } from './domain';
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
import { readVoiceToken, storeVoiceToken, voiceTokenKey } from '../realtime/voiceToken';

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
    expect(riskTierColor('High')).toBe('var(--high)');
    expect(riskTierColor('Medium')).toBe('var(--medium)');
    expect(riskTierColor('Low')).toBe('var(--low)');
    expect(riskTierColor('Other')).toBe('var(--accent)');
  });
});

describe('voice token handoff', () => {
  it('round-trips tokens through sessionStorage per session', () => {
    expect(voiceTokenKey('s1')).toBe('es.voice.ws_token.s1');
    expect(storeVoiceToken('s1', 'tok-1')).toBe(true);
    expect(readVoiceToken('s1')).toBe('tok-1');
    expect(readVoiceToken('s2')).toBeNull();
    expect(readVoiceToken(undefined)).toBeNull();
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
    expect(readVoiceToken('s3')).toBeNull();
    getItem.mockRestore();
  });
});
