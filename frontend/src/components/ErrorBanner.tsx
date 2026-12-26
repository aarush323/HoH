/**
 * Early Signal — inline error strip. Never silent-fail.
 */
/* eslint-disable react-refresh/only-export-components -- describeError is a
   small helper intentionally co-located with the banner */

import { useState } from 'react';
import { AlertTriangle, RotateCcw, X } from 'lucide-react';
import { ApiError } from '../api/http';

export interface ErrorBannerProps {
  error: unknown;
  /** Optional retry handler; renders a retry affordance when provided. */
  onRetry?: () => void;
  title?: string;
}

export function describeError(error: unknown): string {
  if (error instanceof ApiError) {
    const hint = error.hint;
    return hint ? `${error.message} — ${hint}` : error.message;
  }
  if (error instanceof Error) return error.message;
  return String(error);
}

export function ErrorBanner({ error, onRetry, title = 'Request failed' }: ErrorBannerProps): React.JSX.Element | null {
  const [dismissed, setDismissed] = useState(false);
  if (!error || dismissed) return null;

  return (
    <div className="error-banner" role="alert">
      <AlertTriangle size={16} aria-hidden />
      <div className="msg">
        <b>{title}.</b> {describeError(error)}
      </div>
      {onRetry && (
        <button type="button" onClick={onRetry} aria-label="Retry request">
          <RotateCcw size={14} aria-hidden />
        </button>
      )}
      <button type="button" onClick={() => setDismissed(true)} aria-label="Dismiss error">
        <X size={14} aria-hidden />
      </button>
    </div>
  );
}
