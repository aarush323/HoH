/**
 * Short-lived voice session token handoff (voice launch → Voice Studio).
 * Stored in sessionStorage scoped to the browser tab; never appended to URLs.
 */

export function voiceTokenKey(sessionId: string): string {
  return `es.voice.ws_token.${sessionId}`;
}

export function storeVoiceToken(sessionId: string, token: string): boolean {
  try {
    window.sessionStorage.setItem(voiceTokenKey(sessionId), token);
    return true;
  } catch {
    return false;
  }
}

export function readVoiceToken(sessionId: string | undefined): string | null {
  if (!sessionId) return null;
  try {
    return window.sessionStorage.getItem(voiceTokenKey(sessionId));
  } catch {
    return null;
  }
}
