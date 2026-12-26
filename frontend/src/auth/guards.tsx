/**
 * Early Signal — RBAC route guards.
 * RequireAuth: redirects anonymous users to /login preserving the return path.
 * RequireRole: renders children only for permitted roles, else an inline 403 panel.
 */

import type { ReactNode } from 'react';
import { Navigate, useLocation } from 'react-router-dom';
import { ShieldOff } from 'lucide-react';
import { useAuth } from './AuthContext';
import type { Role } from '../api/types';

export function RequireAuth({ children }: { children: ReactNode }): React.JSX.Element {
  const { status } = useAuth();
  const location = useLocation();

  if (status === 'loading') {
    return (
      <div className="shell" aria-busy="true">
        <div className="container">
          <div className="skeleton title" />
          <div className="grid g4" style={{ marginTop: 16 }}>
            <div className="skeleton block" />
            <div className="skeleton block" />
            <div className="skeleton block" />
            <div className="skeleton block" />
          </div>
        </div>
      </div>
    );
  }

  if (status === 'anonymous') {
    const returnTo = encodeURIComponent(location.pathname + location.search);
    return <Navigate to={`/login?return=${returnTo}`} replace />;
  }

  return <>{children}</>;
}

export function RequireRole({ roles, children }: { roles: Role[]; children: ReactNode }): React.JSX.Element {
  const { hasRole } = useAuth();

  if (hasRole(...roles)) return <>{children}</>;

  return (
    <div className="empty" role="alert">
      <div className="empty-icon">
        <ShieldOff size={20} aria-hidden />
      </div>
      <b>Insufficient permissions</b>
      <p>
        This action requires the {roles.join(' or ')} role. Ask an administrator if you believe this is a mistake.
      </p>
    </div>
  );
}
