/**
 * ConfirmDialog — accessible confirmation modal.
 * role=dialog + aria-modal, Escape and backdrop close, focus trap, initial
 * focus on the cancel action (safe default for destructive confirmations).
 */

import { useCallback, useEffect, useRef } from 'react';
import { createPortal } from 'react-dom';
import { AlertTriangle } from 'lucide-react';

export interface ConfirmDialogProps {
  open: boolean;
  title: string;
  message?: React.ReactNode;
  confirmLabel?: string;
  cancelLabel?: string;
  /** `danger` tints the confirm action red. Default `primary`. */
  tone?: 'primary' | 'danger';
  busy?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}

const FOCUSABLE = 'button:not([disabled]), [href], input:not([disabled]), select, textarea, [tabindex]:not([tabindex="-1"])';

export function ConfirmDialog({
  open,
  title,
  message,
  confirmLabel = 'Confirm',
  cancelLabel = 'Cancel',
  tone = 'primary',
  busy = false,
  onConfirm,
  onCancel,
}: ConfirmDialogProps): React.JSX.Element | null {
  const panelRef = useRef<HTMLDivElement | null>(null);

  const trapFocus = useCallback((e: KeyboardEvent): void => {
    if (e.key === 'Escape') {
      e.preventDefault();
      onCancel();
      return;
    }
    if (e.key !== 'Tab' || !panelRef.current) return;
    const focusable = Array.from(panelRef.current.querySelectorAll<HTMLElement>(FOCUSABLE));
    if (focusable.length === 0) return;
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault();
      first.focus();
    }
  }, [onCancel]);

  useEffect(() => {
    if (!open) return;
    // Initial focus lands on the cancel (safe) action.
    const cancelBtn = panelRef.current?.querySelector<HTMLButtonElement>('[data-dialog-cancel]');
    cancelBtn?.focus();
    document.addEventListener('keydown', trapFocus);
    document.body.style.overflow = 'hidden';
    return () => {
      document.removeEventListener('keydown', trapFocus);
      document.body.style.overflow = '';
    };
  }, [open, trapFocus]);

  if (!open) return null;

  return createPortal(
    <div
      className="modal-backdrop"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onCancel();
      }}
    >
      <div className="modal" role="dialog" aria-modal="true" aria-labelledby="confirm-dialog-title" ref={panelRef} style={{ maxWidth: 440 }}>
        <div className="modal-head">
          <h3 id="confirm-dialog-title" style={{ display: 'flex', alignItems: 'center', gap: 9 }}>
            {tone === 'danger' && <AlertTriangle size={17} aria-hidden style={{ color: 'var(--danger)' }} />}
            {title}
          </h3>
        </div>
        {message != null && <div className="modal-body">{message}</div>}
        <div className="modal-foot">
          <button type="button" className="btn" onClick={onCancel} disabled={busy} data-dialog-cancel>
            {cancelLabel}
          </button>
          <button type="button" className={`btn ${tone === 'danger' ? 'danger' : 'primary'}`} onClick={onConfirm} disabled={busy}>
            {busy ? 'Working…' : confirmLabel}
          </button>
        </div>
      </div>
    </div>,
    document.body,
  );
}
