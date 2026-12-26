/**
 * AttentionHeatmap — per-week AttnGRU attention weights as a tinted cell strip.
 */

export interface AttentionHeatmapProps {
  /** Attention weights per week, oldest → newest. */
  weights: number[];
  /** Labels for each week (defaults to W1..Wn). */
  labels?: string[];
  height?: number;
}

/** Indigo tint interpolating from surface-2 (low) to accent (high). */
function cellColor(intensity: number): string {
  const t = Math.min(1, Math.max(0, intensity));
  if (t < 0.05) return 'var(--surface-2)';
  const start = [99, 102, 241]; // accent dark-base for alpha blending
  const alpha = 0.12 + t * 0.88;
  return `rgba(${start[0]}, ${start[1]}, ${start[2]}, ${alpha.toFixed(2)})`;
}

export function AttentionHeatmap({ weights, labels, height = 64 }: AttentionHeatmapProps): React.JSX.Element {
  if (weights.length === 0) {
    return <p className="small faint">No attention weights available.</p>;
  }
  const max = Math.max(...weights, 1e-9);

  return (
    <div>
      <div className="attn-grid" style={{ height }} role="img" aria-label={`Attention weights across ${weights.length} weeks`}>
        {weights.map((w, i) => {
          const intensity = w / max;
          return (
            <div
              className="attn-cell"
              key={i}
              title={`${labels?.[i] ?? `Week ${i + 1}`}: attention ${(w * 100).toFixed(1)}%`}
            >
              <i style={{ height: `${Math.max(4, intensity * 100)}%`, background: cellColor(intensity) }} />
            </div>
          );
        })}
      </div>
      <div className="attn-grid" style={{ height: 'auto', marginTop: 4 }}>
        {weights.map((_, i) => (
          <em className="attn-cell" key={i} style={{ alignItems: 'center' }}>
            {labels?.[i] ?? `W${i + 1}`}
          </em>
        ))}
      </div>
    </div>
  );
}
