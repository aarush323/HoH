/**
 * Skeleton — shimmer placeholders for loading states.
 */

export function Skeleton({ w, h, className = '', style }: { w?: number | string; h?: number | string; className?: string; style?: React.CSSProperties }): React.JSX.Element {
  return <div className={`skeleton ${className}`} style={{ width: w, height: h, ...style }} aria-hidden />;
}

export function SkeletonText({ lines = 3 }: { lines?: number }): React.JSX.Element {
  return (
    <div aria-hidden>
      {Array.from({ length: lines }, (_, i) => (
        <Skeleton key={i} className="text" w={i === lines - 1 ? '55%' : '92%'} />
      ))}
    </div>
  );
}

export function SkeletonCard(): React.JSX.Element {
  return (
    <div className="card" aria-hidden>
      <Skeleton className="text" w="38%" />
      <Skeleton h={30} w="60%" style={{ margin: '10px 0' }} />
      <Skeleton className="text" w="45%" />
    </div>
  );
}
