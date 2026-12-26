/**
 * EmptyState — quiet placeholder with optional action.
 */

import type { ComponentType, ReactNode } from 'react';

export interface EmptyStateProps {
  icon?: ComponentType<{ size?: number | string; 'aria-hidden'?: boolean }>;
  title: string;
  hint?: string;
  action?: ReactNode;
}

export function EmptyState({ icon: Icon, title, hint, action }: EmptyStateProps): React.JSX.Element {
  return (
    <div className="empty">
      {Icon && (
        <div className="empty-icon">
          <Icon size={20} aria-hidden />
        </div>
      )}
      <b>{title}</b>
      {hint && <p>{hint}</p>}
      {action && <div>{action}</div>}
    </div>
  );
}
