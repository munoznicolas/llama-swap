import { useMemo, useRef, useState } from 'react';
import type { WorkerInfo } from './nodes';

export interface PoolEvent {
  id: number;
  worker: string;
  model: string;
  origin: string;
  prev_model?: string;
  swap: boolean;
  cold_load: boolean;
  enqueued_at: string;
  started_at: string;
  ended_at?: string;
  wait_sec: number;
  run_sec: number;
  status: string;
}

export interface WorkerMetrics {
  requests: number;
  warm_hits: number;
  swaps: number;
  busy_sec: number;
  wait_sec: number;
}

export interface PoolMetrics {
  total_requests: number;
  warm_hits: number;
  cold_loads: number;
  swaps: number;
  errors: number;
  avg_wait_sec: number;
  max_wait_sec: number;
  avg_run_sec: number;
  swap_rate_pct: number;
  per_worker: Record<string, WorkerMetrics>;
}

interface GanttItem {
  key: string;
  worker: string;
  model: string;
  origin: string;
  prev_model?: string;
  swap: boolean;
  cold_load: boolean;
  start_ms: number;
  end_ms: number;
  wait_sec: number;
  run_sec: number;
  status: string;
}

const MODEL_COLORS = [
  '#38bdf8',
  '#34d399',
  '#a78bfa',
  '#fbbf24',
  '#fb923c',
  '#f472b6',
  '#2dd4bf',
];

const MODEL_PREFERRED: Record<string, string> = {
  qwen4: '#38bdf8',
  'ltx25-msr': '#34d399',
  'z-image-turbo': '#a78bfa',
  'ic-light': '#fbbf24',
};

function fmtSec(sec: number): string {
  const s = Math.max(0, Number(sec || 0));
  if (s < 60) return `${s.toFixed(s < 10 ? 1 : 0)}s`;
  const m = Math.floor(s / 60);
  const r = Math.round(s % 60);
  return `${m}m ${String(r).padStart(2, '0')}s`;
}

function parseMs(raw?: string): number | null {
  if (!raw) return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? ms : null;
}

function colorForModel(model: string, map: Map<string, string>): string {
  const existing = map.get(model);
  if (existing) return existing;
  const next = MODEL_PREFERRED[model] || MODEL_COLORS[map.size % MODEL_COLORS.length];
  map.set(model, next);
  return next;
}

export default function Timeline({
  workers,
  events,
  metrics,
  nowIso,
  queueLength,
}: {
  workers: WorkerInfo[];
  events: PoolEvent[];
  metrics: PoolMetrics;
  nowIso?: string;
  queueLength: number;
}) {
  const [zoom, setZoom] = useState(1);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const scrollRef = useRef<HTMLDivElement | null>(null);

  const { items, minMs, totalSec, modelColors, activeModels } = useMemo(() => {
    const nowMs = parseMs(nowIso) ?? Date.now();
    const list: GanttItem[] = [];

    for (const ev of events) {
      const sMs = parseMs(ev.started_at);
      if (sMs === null) continue;
      const eMs = parseMs(ev.ended_at) ?? sMs + Math.max(100, ev.run_sec * 1000);
      list.push({
        key: `ev-${ev.id}-${ev.worker}-${ev.started_at}`,
        worker: ev.worker,
        model: ev.model || 'unknown',
        origin: ev.origin || 'direct',
        prev_model: ev.prev_model,
        swap: Boolean(ev.swap),
        cold_load: Boolean(ev.cold_load),
        start_ms: sMs,
        end_ms: Math.max(sMs + 200, eMs),
        wait_sec: Number(ev.wait_sec || 0),
        run_sec: Number(ev.run_sec || 0),
        status: ev.status || 'ok',
      });
    }

    for (const wk of workers) {
      if (!wk.busy) continue;
      const sMs = parseMs(wk.active_started_at) ?? nowMs - wk.active_seconds * 1000;
      const eMs = Math.max(sMs + 200, nowMs);
      list.push({
        key: `live-${wk.name}-${wk.active_req_id ?? sMs}`,
        worker: wk.name,
        model: wk.active_model || wk.loaded_model || 'unknown',
        origin: wk.active_origin || 'direct',
        prev_model: wk.active_prev_model,
        swap: Boolean(wk.active_swap),
        cold_load: Boolean(wk.active_cold_load),
        start_ms: sMs,
        end_ms: eMs,
        wait_sec: Number(wk.active_wait_sec || 0),
        run_sec: Math.max(0, (eMs - sMs) / 1000),
        status: 'running',
      });
    }

    list.sort((a, b) => a.start_ms - b.start_ms);

    const colors = new Map<string, string>();
    const modelTotals = new Map<string, number>();
    let min = Number.POSITIVE_INFINITY;
    let max = Number.NEGATIVE_INFINITY;

    for (const item of list) {
      colorForModel(item.model, colors);
      modelTotals.set(item.model, (modelTotals.get(item.model) || 0) + item.run_sec);
      const itemStartWithWait = item.start_ms - item.wait_sec * 1000;
      if (itemStartWithWait < min) min = itemStartWithWait;
      if (item.end_ms > max) max = item.end_ms;
    }

    if (!Number.isFinite(min) || !Number.isFinite(max)) {
      return {
        items: list,
        minMs: nowMs,
        totalSec: 1,
        modelColors: colors,
        activeModels: [] as Array<[string, number]>,
      };
    }

    const span = Math.max(10, (max - min) / 1000);
    const models = Array.from(modelTotals.entries()).sort((a, b) => b[1] - a[1]);
    return {
      items: list,
      minMs: min,
      totalSec: span,
      modelColors: colors,
      activeModels: models,
    };
  }, [events, workers, nowIso]);

  const selected = useMemo(() => {
    if (items.length === 0) return null;
    if (selectedKey) {
      const found = items.find((i) => i.key === selectedKey);
      if (found) return found;
    }
    return items[items.length - 1];
  }, [items, selectedKey]);

  const tickCount = Math.max(6, Math.round(6 * zoom));
  const ticks = Array.from({ length: tickCount }, (_, i) => {
    const pct = (i / (tickCount - 1)) * 100;
    const sec = (totalSec * i) / (tickCount - 1);
    return { pct, sec };
  });

  const handleWheel = (ev: React.WheelEvent<HTMLDivElement>) => {
    const scroller = scrollRef.current;
    if (!scroller) return;
    if (ev.altKey || ev.ctrlKey) {
      ev.preventDefault();
      const factor = ev.deltaY < 0 ? 1.25 : 0.8;
      setZoom((prev) => Math.max(1, Math.min(12, Number((prev * factor).toFixed(2)))));
    }
  };

  const recentEvents = useMemo(() => [...events].reverse().slice(0, 20), [events]);

  return (
    <div className="tl-wrap">
      <div className="kpi-grid">
        <div className="kpi-card">
          <span className="kpi-label">Requests</span>
          <span className="kpi-val">{metrics.total_requests}</span>
          <span className="kpi-sub">{metrics.errors} errores</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Warm hits</span>
          <span className="kpi-val kpi-ok">{metrics.warm_hits}</span>
          <span className="kpi-sub">{metrics.cold_loads} cold loads</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Swaps</span>
          <span className="kpi-val kpi-warn">
            {metrics.swaps}{' '}
            <small className="kpi-unit">({metrics.swap_rate_pct.toFixed(0)}%)</small>
          </span>
          <span className="kpi-sub">cambios de modelo</span>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Espera en cola</span>
          <span className="kpi-val">
            {fmtSec(metrics.avg_wait_sec)}{' '}
            <small className="kpi-unit">/ {fmtSec(metrics.max_wait_sec)} máx</small>
          </span>
          <span className="kpi-sub">{queueLength} en cola ahora</span>
        </div>
      </div>

      <section className="tl-panel">
        <div className="tl-head">
          <div className="tl-head-left">
            <h2>Timeline por nodo</h2>
            <span className="tl-sub">Espera en cola, ejecución, hits en caliente y swaps</span>
          </div>
          <div className="tl-controls">
            <button type="button" className="tb-btn" onClick={() => setZoom((z) => Math.max(1, Number((z / 1.35).toFixed(2))))}>
              −
            </button>
            <span className="node-tag mono">{Math.round(zoom * 100)}%</span>
            <button type="button" className="tb-btn" onClick={() => setZoom((z) => Math.min(12, Number((z * 1.35).toFixed(2))))}>
              +
            </button>
            <button type="button" className="tb-btn" onClick={() => setZoom(1)}>
              Ajustar
            </button>
          </div>
        </div>

        {items.length === 0 ? (
          <div className="queue-empty">
            Todavía no hay requests registrados en esta sesión de <code>pool-proxy</code>.
          </div>
        ) : (
          <>
            <div className="gantt-legend">
              {activeModels.map(([model, sec]) => (
                <span key={model} className="gantt-chip">
                  <i className="gantt-swatch" style={{ background: modelColors.get(model) || '#94a3b8' }} />
                  <strong>{model}</strong> {fmtSec(sec)}
                </span>
              ))}
              <span className="gantt-chip">
                <i className="gantt-swatch swatch-wait" />
                espera en cola
              </span>
              <span className="gantt-chip">
                <i className="gantt-swatch swatch-swap" />
                ⇄ swap de modelo
              </span>
              <span className="gantt-chip">
                <i className="gantt-swatch swatch-running" />
                en curso
              </span>
            </div>

            <div className="gantt-scroller">
              <div className="gantt-labels">
                <div className="gantt-label-axis">Tiempo</div>
                {workers.map((wk) => {
                  const wm = metrics.per_worker?.[wk.name];
                  const stateCls = !wk.healthy ? 'dot-err' : wk.paused ? 'dot-warn' : wk.busy ? 'dot-busy' : 'dot-ok';
                  return (
                    <div key={wk.name} className="gantt-label-row">
                      <span className="gantt-node-name">
                        <span className={`dot ${stateCls}`} />
                        {wk.name}
                      </span>
                      <span className="gantt-node-sub mono">
                        {wk.loaded_model || 'unloaded'}
                        {wm ? ` · ${wm.requests} req · ${wm.swaps} sw` : ''}
                      </span>
                    </div>
                  );
                })}
              </div>

              <div className="gantt-scroll-area" ref={scrollRef} onWheel={handleWheel}>
                <div className="gantt-inner" style={{ width: `${Math.round(zoom * 100)}%` }}>
                  <div className="gantt-axis">
                    {ticks.map((t, idx) => (
                      <span key={idx} className="gantt-tick" style={{ left: `${t.pct.toFixed(2)}%` }}>
                        {fmtSec(t.sec)}
                      </span>
                    ))}
                  </div>
                  {workers.map((wk) => (
                    <div key={wk.name} className="gantt-track">
                      {items
                        .filter((item) => item.worker === wk.name)
                        .map((item) => {
                          const leftPct = Math.max(0, ((item.start_ms - minMs) / 1000 / totalSec) * 100);
                          const widthPct = Math.max(0.6, ((item.end_ms - item.start_ms) / 1000 / totalSec) * 100);
                          const waitLeftPct = Math.max(0, ((item.start_ms - item.wait_sec * 1000 - minMs) / 1000 / totalSec) * 100);
                          const waitWidthPct = Math.max(0, leftPct - waitLeftPct);
                          const bg = item.status === 'error' ? '#ef4444' : modelColors.get(item.model) || '#94a3b8';
                          const isSel = selected?.key === item.key;
                          const label = item.swap ? `⇄ ${item.model}` : item.model;
                          const transition = item.swap
                            ? `swap: ${item.prev_model || '?'} → ${item.model}`
                            : item.cold_load
                              ? 'cold load'
                              : 'warm hit';
                          const title = `${item.worker} · ${item.model} · ${item.origin} · espera ${fmtSec(item.wait_sec)} · run ${fmtSec(item.run_sec)} · ${transition} · ${item.status}`;
                          return (
                            <div key={item.key}>
                              {item.wait_sec >= 0.5 && waitWidthPct > 0.1 && (
                                <div
                                  className="gantt-wait-bar"
                                  title={`Espera en cola: ${fmtSec(item.wait_sec)} (${item.model})`}
                                  style={{ left: `${waitLeftPct.toFixed(3)}%`, width: `${waitWidthPct.toFixed(3)}%` }}
                                />
                              )}
                              <div
                                className={`gantt-bar${item.swap ? ' is-swap' : ''}${item.cold_load ? ' is-cold' : ''}${item.status === 'running' ? ' is-running' : ''}${isSel ? ' is-selected' : ''}`}
                                style={{ left: `${leftPct.toFixed(3)}%`, width: `${widthPct.toFixed(3)}%`, backgroundColor: bg }}
                                title={title}
                                onClick={() => setSelectedKey(item.key)}
                              >
                                {widthPct >= 6 ? label : ''}
                              </div>
                            </div>
                          );
                        })}
                    </div>
                  ))}
                </div>
              </div>
            </div>

            {selected && (
              <div className="gantt-detail">
                <div>
                  <strong>{selected.worker}</strong> · <code>{selected.model}</code> · <span>{selected.origin}</span>
                </div>
                <div className="gantt-detail-meta mono">
                  {selected.swap
                    ? `swap: ${selected.prev_model || '?'} → ${selected.model}`
                    : selected.cold_load
                      ? 'cold load'
                      : 'warm hit'}
                  {' · '}espera: {fmtSec(selected.wait_sec)}
                  {' · '}run: {fmtSec(selected.run_sec)}
                  {' · '}estado: {selected.status}
                </div>
              </div>
            )}
          </>
        )}
      </section>

      {recentEvents.length > 0 && (
        <section className="tl-panel">
          <div className="tl-head">
            <h2>Historial reciente ({recentEvents.length})</h2>
          </div>
          <div className="table-wrapper">
            <table className="history-table">
              <thead>
                <tr>
                  <th>Nodo</th>
                  <th>Modelo</th>
                  <th>Origen</th>
                  <th>Tipo</th>
                  <th>Espera</th>
                  <th>Duración</th>
                  <th>Estado</th>
                </tr>
              </thead>
              <tbody>
                {recentEvents.map((ev) => (
                  <tr key={`${ev.id}-${ev.started_at}`}>
                    <td className="mono">{ev.worker}</td>
                    <td>
                      <span className="model-pill">{ev.model}</span>
                    </td>
                    <td>{ev.origin || 'direct'}</td>
                    <td className="mono">
                      {ev.swap ? `⇄ ${ev.prev_model || '?'}→` : ev.cold_load ? 'cold' : 'warm'}
                    </td>
                    <td className="mono">{fmtSec(ev.wait_sec)}</td>
                    <td className="mono">{fmtSec(ev.run_sec)}</td>
                    <td className={ev.status === 'error' ? 'st-err' : 'st-ok'}>{ev.status}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </div>
  );
}
