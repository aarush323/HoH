/**
 * ErrorBoundary — React class error boundary with a quiet-precision fallback panel.
 */

import { Component, type ErrorInfo, type ReactNode } from 'react';
import { AlertTriangle, RotateCcw } from 'lucide-react';

interface ErrorBoundaryProps {
  children: ReactNode;
  /** Optional compact mode for embedding inside panels. */
  compact?: boolean;
}

interface ErrorBoundaryState {
  error: Error | null;
}

export class ErrorBoundary extends Component<ErrorBoundaryProps, ErrorBoundaryState> {
  state: ErrorBoundaryState = { error: null };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { error };
  }

  componentDidCatch(error: Error, info: ErrorInfo): void {
    // Surface for observability tooling; the UI stays quiet.
    console.error('[EarlySignal] Unhandled UI error:', error, info.componentStack);
  }

  private reset = (): void => {
    this.setState({ error: null });
  };

  render(): ReactNode {
    const { error } = this.state;
    const { children, compact } = this.props;
    if (!error) return children;

    if (compact) {
      return (
        <div className="error-banner" role="alert">
          <AlertTriangle size={16} aria-hidden />
          <span className="msg">Panel failed to render: {error.message}</span>
          <button type="button" onClick={this.reset} aria-label="Retry rendering this panel">
            <RotateCcw size={14} aria-hidden />
          </button>
        </div>
      );
    }

    return (
      <div className="empty" role="alert">
        <div className="empty-icon" style={{ color: 'var(--danger)', background: 'var(--danger-soft)' }}>
          <AlertTriangle size={20} aria-hidden />
        </div>
        <b>Something went wrong</b>
        <p>{error.message}</p>
        <button type="button" className="btn" onClick={this.reset}>
          <RotateCcw size={14} aria-hidden />
          Try again
        </button>
      </div>
    );
  }
}
