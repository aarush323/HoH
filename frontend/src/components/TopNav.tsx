/**
 * Top navigation — brand, workspace nav, SSE status pill, theme toggle, user menu.
 */
/* eslint-disable react-refresh/only-export-components -- NAV_ITEMS routes and
   ROLE_LABEL are shared nav metadata co-located with the nav component */

import { useEffect, useRef, useState } from 'react';
import { NavLink } from 'react-router-dom';
import { LogOut, Menu, Radio, ShieldCheck, UserRound } from 'lucide-react';
import { Logo, Wordmark } from './Logo';
import { ThemeToggle } from './ThemeToggle';
import { useLiveStreamStatus } from '../realtime/LiveStreamContext';
import { useAuth } from '../auth/AuthContext';
import type { Role } from '../api/types';

export interface NavItem {
  to: string;
  label: string;
}

export const NAV_ITEMS: NavItem[] = [
  { to: '/', label: 'Live Ops' },
  { to: '/watchlist', label: 'Watchlist' },
  { to: '/approvals', label: 'Approvals' },
  { to: '/models', label: 'Model Report' },
];

export const ROLE_LABEL: Record<Role, string> = {
  ANALYST: 'Analyst',
  APPROVER: 'Approver',
  ADMIN: 'Admin',
};

function StreamStatusPill(): React.JSX.Element {
  const { status, attempts } = useLiveStreamStatus();
  const dot = status === 'open' ? 'ok' : status === 'closed' ? 'err' : 'warn';
  const label =
    status === 'open'
      ? 'Connected'
      : status === 'connecting'
        ? 'Connecting…'
        : status === 'reconnecting'
          ? `Reconnecting${attempts > 1 ? ` · ${attempts}` : ''}`
          : 'Stream offline';
  return (
    <span className="status-pill" title="Live Kafka → EWS → Agent event stream">
      <span className={`status-dot ${dot}`} aria-hidden />
      <Radio size={12} aria-hidden />
      {label}
    </span>
  );
}

export function UserMenu(): React.JSX.Element {
  const { user, logout } = useAuth();
  const [open, setOpen] = useState(false);
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent): void => {
      if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', onDown);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('mousedown', onDown);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  if (!user) return <div style={{ width: 34 }} />;

  const displayName = user.full_name?.trim() || user.email;
  const initials = displayName
    .split(/\s+/)
    .map((p) => p[0])
    .slice(0, 2)
    .join('')
    .toUpperCase();

  return (
    <div className="user-menu" ref={ref}>
      <button
        type="button"
        className="icon-btn"
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label="Account menu"
        onClick={() => setOpen((v) => !v)}
      >
        <span className="mono" style={{ fontSize: 12, fontWeight: 600 }}>{initials || <UserRound size={15} aria-hidden />}</span>
      </button>
      {open && (
        <div className="user-menu-panel" role="menu">
          <div className="who">
            <b>{displayName}</b>
            <span>{user.email}</span>
            <div style={{ marginTop: 6 }}>
              <span className="badge accent">
                <ShieldCheck size={11} aria-hidden />
                {ROLE_LABEL[user.role]}
              </span>
            </div>
          </div>
          <button
            type="button"
            role="menuitem"
            className="menu-item danger"
            onClick={() => {
              setOpen(false);
              logout();
            }}
          >
            <LogOut size={14} aria-hidden />
            Sign out
          </button>
        </div>
      )}
    </div>
  );
}

export function TopNav({ onOpenDrawer }: { onOpenDrawer: () => void }): React.JSX.Element {
  return (
    <header className="topbar">
      <div className="topbar-inner">
        <button type="button" className="icon-btn hamburger" aria-label="Open navigation" onClick={onOpenDrawer}>
          <Menu size={17} aria-hidden />
        </button>
        <NavLink to="/" className="brand" aria-label="Early Signal home">
          <Logo size={26} />
          <Wordmark />
        </NavLink>
        <nav className="nav" aria-label="Primary">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.to === '/'}
              className={({ isActive }) => `nav-item${isActive ? ' active' : ''}`}
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="topbar-right">
          <StreamStatusPill />
          <ThemeToggle />
          <UserMenu />
        </div>
      </div>
    </header>
  );
}
