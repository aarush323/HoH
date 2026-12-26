/**
 * Early Signal — AuthContext: JWT session, RBAC helpers, route guards.
 */
/* eslint-disable react-refresh/only-export-components -- hooks and constants
   are intentionally co-located with their Provider component */

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { resetRefreshInFlight, tokenStore } from '../api/http';
import { getMe, login as loginApi } from '../api/endpoints';
import type { LoginResponse, Role, UserOut } from '../api/types';

export type AuthStatus = 'loading' | 'authenticated' | 'anonymous';

export interface AuthContextValue {
  status: AuthStatus;
  user: UserOut | null;
  permissions: string[];
  accessToken: string | null;
  login: (email: string, password: string) => Promise<UserOut>;
  logout: () => void;
  /** RBAC helper: ADMIN passes every check; otherwise membership is required. */
  hasRole: (...roles: Role[]) => boolean;
}

const AuthContext = createContext<AuthContextValue | null>(null);

const ROLE_RANK: Record<Role, number> = { ANALYST: 1, APPROVER: 2, ADMIN: 3 };

export function AuthProvider({ children }: { children: ReactNode }): React.JSX.Element {
  const [status, setStatus] = useState<AuthStatus>('loading');
  const [user, setUser] = useState<UserOut | null>(null);
  const [permissions, setPermissions] = useState<string[]>([]);
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    const boot = async (): Promise<void> => {
      if (!tokenStore.access) {
        setStatus('anonymous');
        return;
      }
      try {
        const me = await getMe();
        if (!mounted.current) return;
        setUser(me.user);
        setPermissions(me.permissions);
        setStatus('authenticated');
      } catch {
        tokenStore.clear();
        if (!mounted.current) return;
        setUser(null);
        setPermissions([]);
        setStatus('anonymous');
      }
    };
    void boot();
    return () => {
      mounted.current = false;
    };
  }, []);

  const login = useCallback(async (email: string, password: string): Promise<UserOut> => {
    const tokens: LoginResponse = await loginApi(email, password);
    tokenStore.set(tokens);
    const me = await getMe();
    setUser(me.user);
    setPermissions(me.permissions);
    setStatus('authenticated');
    return me.user;
  }, []);

  const logout = useCallback((): void => {
    tokenStore.clear();
    resetRefreshInFlight();
    setUser(null);
    setPermissions([]);
    setStatus('anonymous');
  }, []);

  const hasRole = useCallback(
    (...roles: Role[]): boolean => {
      if (!user) return false;
      if (user.role === 'ADMIN') return true;
      return roles.some((r) => ROLE_RANK[user.role] >= ROLE_RANK[r]);
    },
    [user],
  );

  const value = useMemo<AuthContextValue>(
    () => ({ status, user, permissions, accessToken: tokenStore.access, login, logout, hasRole }),
    [status, user, permissions, login, logout, hasRole],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used inside <AuthProvider>');
  return ctx;
}

export const DEMO_PASSWORD = 'EarlySignal!123';

/** Seeded demo accounts for the local role switcher. */
export const DEMO_ACCOUNTS: Array<{ role: Role; email: string; label: string }> = [
  { role: 'ANALYST', email: 'analyst@earlysignal.local', label: 'Analyst' },
  { role: 'APPROVER', email: 'approver@earlysignal.local', label: 'Approver' },
  { role: 'ADMIN', email: 'admin@earlysignal.local', label: 'Admin' },
];
