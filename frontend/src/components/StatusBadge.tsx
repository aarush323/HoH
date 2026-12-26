/**
 * StatusBadge — intervention lifecycle status (LLD §4.2 state machine).
 */
/* eslint-disable react-refresh/only-export-components -- statusLabel helper is
   intentionally co-located with the badge */

import type { InterventionStatus } from '../api/types';

const STATUS_META: Record<InterventionStatus, { cls: string; label: string }> = {
  PENDING_APPROVAL: { cls: 'medium', label: 'Pending Approval' },
  APPROVED: { cls: 'accent', label: 'Approved' },
  IN_PROGRESS: { cls: 'info', label: 'In Progress' },
  EXECUTED: { cls: 'ok', label: 'Executed' },
  FAILED: { cls: 'err', label: 'Failed' },
  REJECTED: { cls: 'neutral', label: 'Rejected' },
  HARD_STOPPED: { cls: 'err', label: 'Hard-Stopped' },
};

export function StatusBadge({ status }: { status: InterventionStatus }): React.JSX.Element {
  const meta = STATUS_META[status] ?? { cls: 'neutral', label: status };
  return <span className={`badge ${meta.cls}`}>{meta.label}</span>;
}

export function statusLabel(status: InterventionStatus): string {
  return STATUS_META[status]?.label ?? status;
}
