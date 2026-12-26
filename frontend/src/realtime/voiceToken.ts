/**
 * Short-lived voice session token handoff (voice launch → Voice Studio).
 * Kept in memory for the SPA navigation and mirrored to sessionStorage scoped
 * to the browser tab for reloads; never appended to URLs.
 */

const memoryTokens = new Map<string, string>();

export function voiceTokenKey(sessionId: string): string {
  return `es.voice.ws_token.${sessionId}`;
}

export function storeVoiceToken(sessionId: string, token: string): boolean {
  memoryTokens.set(sessionId, token);
  try {
    window.sessionStorage.setItem(voiceTokenKey(sessionId), token);
    return true;
  } catch {
    return false;
  }
}

export function readVoiceToken(sessionId: string | undefined): string | null {
  if (!sessionId) return null;
  const memory = memoryTokens.get(sessionId);
  if (memory) return memory;
  try {
    return window.sessionStorage.getItem(voiceTokenKey(sessionId));
  } catch {
    return null;
  }
}

export function clearVoiceToken(sessionId: string): void {
  memoryTokens.delete(sessionId);
  try {
    window.sessionStorage.removeItem(voiceTokenKey(sessionId));
  } catch {
    /* storage unavailable — memory entry is already gone */
  }
}
