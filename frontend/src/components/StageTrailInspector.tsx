/**
 * StageTrailInspector — the 11-stage scoring + agentic pipeline timeline.
 * Each stage shows its wall-clock duration; structured payloads expand inline.
 */

import { useState } from 'react';
import { ChevronDown } from 'lucide-react';
import type { StageTrace } from '../api/types';

export interface StageTrailInspectorProps {
  stages: StageTrace[];
  /** Total pipeline duration in ms (falls back to the stage sum). */
  totalMs?: number;
}

function formatMs(ms: number): string {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  return `${ms < 10 ? ms.toFixed(1) : Math.round(ms)} ms`;
}

const STAGE_LABELS: Record<string, string> = {
  kafka_ingest: 'Kafka Ingest',
  cassandra_seek: 'Cassandra 12w Seek',
  causal_trends: 'Causal Trends',
  rbi_rules: 'RBI Rules',
  lgb_shap: 'LightGBM TreeSHAP',
  seq_window: 'Seq Window',
  attn_gru: 'AttnGRU',
  meta_stacker: 'Meta-Stacker',
  calibration: 'Platt Calibration',
  policy_gate: 'Policy Gate',
  langgraph_hitl: 'LangGraph HITL',
};

export function StageTrailInspector({ stages, totalMs }: StageTrailInspectorProps): React.JSX.Element {
  const [expanded, setExpanded] = useState<number | null>(null);

  if (stages.length === 0) {
    return <p className="small faint">No pipeline trace recorded for this score.</p>;
  }

  const sum = stages.reduce((acc, s) => acc + (s.ms ?? 0), 0);
  const total = totalMs ?? sum;

  return (
    <div>
      <div className="tiny faint" style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 12 }}>
        <span>
          {stages.length} stages · total <span className="mono">{formatMs(total)}</span>
        </span>
        <span>tap a stage to inspect its data</span>
      </div>
      <ol className="trail">
        {stages.map((stage, i) => {
          const label = stage.label ?? STAGE_LABELS[stage.stage] ?? stage.stage;
          const isOpen = expanded === i;
          return (
            <li className={`trail-step ${stage.ms > 0 ? 'done' : ''}`} key={`${stage.stage}-${i}`}>
              <span className="trail-num">{i + 1}</span>
              <div style={{ minWidth: 0 }}>
                <div className="trail-title">
                  <b>{label}</b>
                  <span className="ms-pill">{formatMs(stage.ms)}</span>
                </div>
                {stage.detail && Object.keys(stage.detail).length > 0 && (
                  <>
                    <button
                      type="button"
                      className="menu-item"
                      style={{ width: 'auto', padding: '4px 8px', marginTop: 4 }}
                      aria-expanded={isOpen}
                      onClick={() => setExpanded(isOpen ? null : i)}
                    >
                      <ChevronDown size={13} aria-hidden style={{ transform: isOpen ? 'rotate(180deg)' : 'none', transition: 'transform 0.15s' }} />
                      {isOpen ? 'Hide data' : 'View data'}
                    </button>
                    {isOpen && (
                      <pre
                        className="mono tiny"
                        style={{
                          background: 'var(--surface-2)',
                          border: '1px solid var(--border)',
                          borderRadius: 10,
                          padding: '10px 12px',
                          overflowX: 'auto',
                          marginTop: 6,
                        }}
                      >
                        {JSON.stringify(stage.detail, null, 2)}
                      </pre>
                    )}
                  </>
                )}
              </div>
            </li>
          );
        })}
      </ol>
    </div>
  );
}
