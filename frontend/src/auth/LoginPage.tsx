/**
 * Early Signal — Login page (quiet precision fintech styling).
 * Includes a dev role-switcher hint for the three seeded demo accounts.
 */

import { useState, type FormEvent } from 'react';
import { AlertTriangle, ArrowRight, KeyRound, Mail, ShieldCheck, UserCog } from 'lucide-react';
import { ApiError } from '../api/http';
import { DEMO_ACCOUNTS, DEMO_PASSWORD, useAuth } from './AuthContext';
import { Logo } from '../components/Logo';

export default function LoginPage(): React.JSX.Element {
  const { login } = useAuth();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const submit = async (e: FormEvent): Promise<void> => {
    e.preventDefault();
    if (busy) return;
    setBusy(true);
    setError(null);
    try {
      await login(email.trim(), password);
    } catch (err) {
      const apiErr = ApiError.from(err);
      setError(apiErr.status === 401 ? 'Invalid email or password.' : apiErr.message);
    } finally {
      setBusy(false);
    }
  };

  const fillDemo = (demoEmail: string): void => {
    setEmail(demoEmail);
    setPassword(DEMO_PASSWORD);
    setError(null);
  };

  return (
    <div className="login-wrap">
      <div className="login-card">
        <div className="login-brand">
          <Logo size={36} />
          <div>
            <div className="brand-name">
              Early <em>Signal</em>
            </div>
            <div className="tiny faint">Pre-delinquency intervention console</div>
          </div>
        </div>

        <div className="card" style={{ padding: 26 }}>
          <h1 style={{ fontSize: 20, marginBottom: 4 }}>Sign in</h1>
          <p className="small muted" style={{ marginBottom: 18 }}>
            Use your operator credentials to access the live risk console.
          </p>

          <form onSubmit={(e) => void submit(e)} noValidate>
            <div className="field" style={{ marginBottom: 14 }}>
              <label htmlFor="login-email">Email</label>
              <div className="search" style={{ maxWidth: 'none' }}>
                <Mail size={15} aria-hidden />
                <input
                  id="login-email"
                  className="input"
                  type="email"
                  autoComplete="username"
                  placeholder="you@earlysignal.local"
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  required
                />
              </div>
            </div>

            <div className="field" style={{ marginBottom: 6 }}>
              <label htmlFor="login-password">Password</label>
              <div className="search" style={{ maxWidth: 'none' }}>
                <KeyRound size={15} aria-hidden />
                <input
                  id="login-password"
                  className="input"
                  type="password"
                  autoComplete="current-password"
                  placeholder="••••••••••"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  required
                />
              </div>
            </div>

            {error && (
              <div className="error-banner" role="alert" style={{ marginTop: 14 }}>
                <AlertTriangle size={16} aria-hidden />
                <span className="msg">{error}</span>
              </div>
            )}

            <button type="submit" className="btn primary" disabled={busy} style={{ width: '100%', marginTop: 16, justifyContent: 'center' }}>
              {busy ? 'Signing in…' : 'Sign in'}
              {!busy && <ArrowRight size={15} aria-hidden />}
            </button>
          </form>
        </div>

        <div className="card flat" style={{ marginTop: 14, padding: 16 }}>
          <div className="stat-label" style={{ marginBottom: 10 }}>
            <UserCog size={14} aria-hidden />
            Dev role switcher
          </div>
          <div className="toolbar" role="group" aria-label="Quick demo account fill">
            {DEMO_ACCOUNTS.map((acct) => (
              <button key={acct.role} type="button" className="chip" onClick={() => fillDemo(acct.email)}>
                {acct.role === 'ADMIN' ? <ShieldCheck size={13} aria-hidden /> : null}
                {acct.label}
              </button>
            ))}
          </div>
          <p className="tiny faint" style={{ marginTop: 10 }}>
            Fills seeded demo credentials (analyst@ / approver@ / admin@) — local development only.
          </p>
        </div>
      </div>
    </div>
  );
}
