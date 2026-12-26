/**
 * Early Signal brand mark — signal pulse in a rounded square.
 */

export function Logo({ size = 28 }: { size?: number }): React.JSX.Element {
  return (
    <svg width={size} height={size} viewBox="0 0 32 32" aria-hidden focusable="false">
      <rect width="32" height="32" rx="9" fill="var(--accent)" />
      <path
        d="M7 19.5h4l2.5-8 3.5 11 2.5-6.5H25"
        stroke="var(--on-accent)"
        strokeWidth="2.4"
        fill="none"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle cx="25" cy="19.5" r="1.7" fill="var(--on-accent)" />
    </svg>
  );
}

export function Wordmark({ nameOnly = false }: { nameOnly?: boolean }): React.JSX.Element {
  return (
    <span className="brand-name">
      Early <em>Signal</em>
      {!nameOnly && <span className="tiny faint" style={{ marginLeft: 8, letterSpacing: '0.02em' }}>EWS Console</span>}
    </span>
  );
}
