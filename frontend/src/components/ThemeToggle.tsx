/**
 * Theme toggle — auto / light / dark segmented control.
 * `auto` clears the attribute so `prefers-color-scheme` in tokens.css rules.
 */
/* eslint-disable react-refresh/only-export-components -- the useResolvedTheme
   hook is intentionally co-located with the toggle */

import { useCallback, useEffect, useState } from 'react';
import { Monitor, Moon, Sun } from 'lucide-react';

export type ThemeMode = 'auto' | 'light' | 'dark';

const STORAGE_KEY = 'es.theme';

function applyMode(mode: ThemeMode): void {
  const root = document.documentElement;
  if (mode === 'auto') {
    delete root.dataset.theme;
  } else {
    root.dataset.theme = mode;
  }
}

export function ThemeToggle(): React.JSX.Element {
  const [mode, setMode] = useState<ThemeMode>(() => {
    try {
      const stored = window.localStorage.getItem(STORAGE_KEY);
      if (stored === 'light' || stored === 'dark' || stored === 'auto') return stored;
    } catch {
      /* storage unavailable */
    }
    return 'auto';
  });

  useEffect(() => {
    applyMode(mode);
    try {
      window.localStorage.setItem(STORAGE_KEY, mode);
    } catch {
      /* storage unavailable */
    }
    return () => {
      // When unmounting with auto, let the OS preference stand.
      if (mode === 'auto') applyMode('auto');
    };
  }, [mode]);

  const select = useCallback((next: ThemeMode): void => setMode(next), []);

  return (
    <div className="seg" role="group" aria-label="Color theme" style={{ padding: 2 }}>
      {(
        [
          { id: 'auto' as const, label: 'Auto', Icon: Monitor },
          { id: 'light' as const, label: 'Light', Icon: Sun },
          { id: 'dark' as const, label: 'Dark', Icon: Moon },
        ]
      ).map(({ id, label, Icon }) => (
        <button
          key={id}
          type="button"
          className={mode === id ? 'on' : ''}
          aria-pressed={mode === id}
          title={`${label} theme`}
          onClick={() => select(id)}
        >
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 5 }}>
            <Icon size={13} aria-hidden />
            <span className="small" style={{ display: 'none' }}>{label}</span>
          </span>
          <span className="sr-only" style={{ position: 'absolute', width: 1, height: 1, overflow: 'hidden', clip: 'rect(0 0 0 0)' }}>
            {label}
          </span>
        </button>
      ))}
    </div>
  );
}

/** Current resolved theme — handy for chart color selection. */
export function useResolvedTheme(): 'light' | 'dark' {
  const [resolved, setResolved] = useState<'light' | 'dark'>(() =>
    document.documentElement.dataset.theme === 'dark' ||
    (!document.documentElement.dataset.theme && window.matchMedia('(prefers-color-scheme: dark)').matches)
      ? 'dark'
      : 'light',
  );

  const sync = useCallback((): void => {
    const attr = document.documentElement.dataset.theme;
    const prefersDark = window.matchMedia('(prefers-color-scheme: dark)').matches;
    setResolved(attr === 'dark' || (!attr && prefersDark) ? 'dark' : 'light');
  }, []);

  useEffect(() => {
    const observer = new MutationObserver(sync);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    const onChange = (): void => sync();
    mq.addEventListener('change', onChange);
    // Initial value comes from the useState initializer; observers keep it fresh.
    return () => {
      observer.disconnect();
      mq.removeEventListener('change', onChange);
    };
  }, [sync]);

  return resolved;
}
