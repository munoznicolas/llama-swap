import { useEffect, useMemo, useState } from 'react';
import type { WorkerInfo } from './nodes';

export interface PoolEvent {
  id: number;
  attempt?: number;
  worker: string;
  model: string;
  origin: string;
  prev_model?: string;
  endpoint?: string;
  http_method?: string;
  is_stream?: boolean;
  swap: boolean;
  cold_load: boolean;
  enqueued_at: string;
  started_at: string;
  ended_at?: string;
  started_at_ms?: number;
  ended_at_ms?: number;
  wait_sec: number;
  ttfb_sec?: number;
  run_sec: number;
  total_sec?: number;
  http_status?: number;
  status: string;
  error_msg?: string;
  req_bytes?: number;
  resp_bytes?: number;
  prompt_tokens?: number;
  completion_tokens?: number;
  total_tokens?: number;
  tokens_per_sec?: number;
}

export interface WorkerMetrics {
  requests: number;
  warm_hits: number;
  swaps: number;
  busy_sec: number;
  wait_sec: number;
  utilization_pct?: number;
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
  avg_ttfb_sec?: number;
  swap_rate_pct: number;
  total_prompt_tokens?: number;
  total_completion_tokens?: number;
  per_worker: Record<string, WorkerMetrics>;
}

type RangeKey = '1h' | '4h' | '12h' | '1d' | '3d' | '1w';

interface RangePreset {
  key: RangeKey;
  label: string;
  ms: number;
  stepMs: number;
  mode: 'time' | 'datetime' | 'date';
}

const TIME_RANGES: RangePreset[] = [
  { key: '1h', label: '1H', ms: 1 * 3600_000, stepMs: 10 * 60_000, mode: 'time' },
  { key: '4h', label: '4H', ms: 4 * 3600_000, stepMs: 30 * 60_000, mode: 'time' },
  { key: '12h', label: '12H', ms: 12 * 3600_000, stepMs: 2 * 3600_000, mode: 'time' },
  { key: '1d', label: '1D', ms: 24 * 3600_000, stepMs: 4 * 3600_000, mode: 'time' },
  { key: '3d', label: '3D', ms: 3 * 24 * 3600_000, stepMs: 12 * 3600_000, mode: 'datetime' },
  { key: '1w', label: '1W', ms: 7 * 24 * 3600_000, stepMs: 24 * 3600_000, mode: 'date' },
];

const RANGE_STORAGE_KEY = 'pool_timeline_range';

function readInitialRange(): RangeKey {
  try {
    const saved = window.localStorage.getItem(RANGE_STORAGE_KEY);
    if (TIME_RANGES.some((r) => r.key === saved)) {
      return saved as RangeKey;
    }
  } catch {
    // ignore storage errors
  }
  return '1h';
}

interface TelemetryResponse {
  now_iso?: string;
  from_ms: number;
  to_ms: number;
  events: PoolEvent[];
  metrics: PoolMetrics;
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
  ttfb_sec?: number;
  run_sec: number;
  status: string;
  prompt_tokens?: number;
  completion_tokens?: number;
  tokens_per_sec?: number;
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

const TIME_HM_FMT = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

const TIME_HMS_FMT = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

const DATE_DM_FMT = new Intl.DateTimeFormat(undefined, {
  day: '2-digit',
  month: '2-digit',
});

function fmtTimeHM(ms: number): string {
  return TIME_HM_FMT.format(new Date(ms));
}

function fmtTimeHMS(ms: number): string {
  return TIME_HMS_FMT.format(new Date(ms));
}

function fmtDateDM(ms: number): string {
  return DATE_DM_FMT.format(new Date(ms));
}

function fmtAxisTick(ms: number, mode: RangePreset['mode']): string {
  const d = new Date(ms);
  const isMidnight = d.getHours() === 0 && d.getMinutes() === 0;
  if (mode === 'date') {
    return fmtDateDM(ms);
  }
  if (mode === 'datetime' || isMidnight) {
    return `${fmtDateDM(ms)} ${fmtTimeHM(ms)}`;
  }
  return fmtTimeHM(ms);
}

function fmtSec(sec: number): string {
  const s = Math.max(0, Number(sec || 0));
  if (s < 60) return `${s.toFixed(s < 10 ? 1 : 0)}s`;
  const m = Math.floor(s / 60);
  const r = Math.round(s % 60);
  return `${m}m ${String(r).padStart(2, '0')}s`;
}

function parseMs(raw?: string, fallbackMs?: number): number | null {
  if (typeof fallbackMs === 'number' && fallbackMs > 0) return fallbackMs;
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

function buildTimeTicks(startMs: number, endMs: number, preset: RangePreset) {
  const spanMs = Math.max(1, endMs - startMs);
  const startDate = new Date(startMs);
  const localMidnight = new Date(
    startDate.getFullYear(),
    startDate.getMonth(),
    startDate.getDate(),
  ).getTime();
  const offsetFromMidnight = startMs - localMidnight;
  const firstTick = localMidnight + Math.ceil(offsetFromMidnight / preset.stepMs) * preset.stepMs;

  const ticks: Array<{ pct: number; label: string; ms: number }> = [];
  for (let t = firstTick; t <= endMs; t += preset.stepMs) {
    const pct = ((t - startMs) / spanMs) * 100;
    if (pct < 2.5 || pct > 97.5) continue;
    ticks.push({
      pct,
      ms: t,
      label: fmtAxisTick(t, preset.mode),
    });
  }
  return ticks;
}

export default function Timeline({
  workers,
  fallbackEvents,
  fallbackMetrics,
  eventsVersion,
  nowIso,
  queueLength,
}: {
  workers: WorkerInfo[];
  fallbackEvents: PoolEvent[];
  fallbackMetrics: PoolMetrics;
  eventsVersion: number;
  nowIso?: string;
  queueLength: number;
}) {
  const [rangeKey, setRangeKey] = useState<RangeKey>(readInitialRange);
  const [telemetry, setTelemetry] = useState<TelemetryResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  const preset = useMemo(
    () => TIME_RANGES.find((r) => r.key === rangeKey) ?? TIME_RANGES[0],
    [rangeKey],
  );

  const handleSelectRange = (next: RangeKey) => {
    setRangeKey(next);
    try {
      window.localStorage.setItem(RANGE_STORAGE_KEY, next);
    } catch {
      // ignore storage errors
    }
  };

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    fetch(`/pool/telemetry?range=${encodeURIComponent(rangeKey)}`, {
      signal: controller.signal,
    })
      .then((res) => (res.ok ? res.json() : null))
      .then((data: TelemetryResponse | null) => {
        if (data) {
          setTelemetry(data);
        }
      })
      .catch(() => {})
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });

    return () => controller.abort();
  }, [rangeKey, eventsVersion]);

  const events = telemetry?.events ?? fallbackEvents;
  const metrics = telemetry?.metrics ?? fallbackMetrics;

  const { items, windowStartMs, windowEndMs, modelColors, activeModels } = useMemo(() => {
    const nowMs = parseMs(nowIso) ?? telemetry?.to_ms ?? Date.now();
    const endMs = nowMs;
    const startMs = endMs - preset.ms;
    const list: GanttItem[] = [];

    for (const ev of events) {
      const sMs = parseMs(ev.started_at, ev.started_at_ms);
      if (sMs === null) continue;
      const eMs = parseMs(ev.ended_at, ev.ended_at_ms) ?? sMs + Math.max(100, ev.run_sec * 1000);
      if (eMs < startMs || sMs > endMs) continue;
      list.push({
        key: `ev-${ev.id}-${ev.attempt ?? 1}-${ev.worker}-${ev.started_at}`,
        worker: ev.worker,
        model: ev.model || 'unknown',
        origin: ev.origin || 'direct',
        prev_model: ev.prev_model,
        swap: Boolean(ev.swap),
        cold_load: Boolean(ev.cold_load),
        start_ms: sMs,
        end_ms: Math.max(sMs + 200, eMs),
        wait_sec: Number(ev.wait_sec || 0),
        ttfb_sec: ev.ttfb_sec,
        run_sec: Number(ev.run_sec || 0),
        status: ev.status || 'ok',
        prompt_tokens: ev.prompt_tokens,
        completion_tokens: ev.completion_tokens,
        tokens_per_sec: ev.tokens_per_sec,
      });
    }

    for (const wk of workers) {
      if (!wk.busy) continue;
      const sMs = parseMs(wk.active_started_at) ?? nowMs - wk.active_seconds * 1000;
      const eMs = Math.max(sMs + 200, nowMs);
      if (eMs < startMs || sMs > endMs) continue;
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

    for (const item of list) {
      colorForModel(item.model, colors);
      modelTotals.set(item.model, (modelTotals.get(item.model) || 0) + item.run_sec);
    }

    const models = Array.from(modelTotals.entries()).sort((a, b) => b[1] - a[1]);
    return {
      items: list,
      windowStartMs: startMs,
      windowEndMs: endMs,
      modelColors: colors,
      activeModels: models,
    };
  }, [events, workers, nowIso, telemetry?.to_ms, preset.ms]);

  const selected = useMemo(() => {
    if (items.length === 0) return null;
    if (selectedKey) {
      const found = items.find((i) => i.key === selectedKey);
      if (found) return found;
    }
    return items[items.length - 1];
  }, [items, selectedKey]);

  const ticks = useMemo(
    () => buildTimeTicks(windowStartMs, windowEndMs, preset),
    [windowStartMs, windowEndMs, preset],
  );

  const windowSpanMs = Math.max(1, windowEndMs - windowStartMs);
  const recentEvents = useMemo(() => [...events].reverse().slice(0, 50), [events]);

  return (
    <div className="tl-wrap">
      <div className="kpi-grid">
        <div className="kpi-card">
          <span className="kpi-label">Requests ({preset.label})</span>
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
          </div>
          <div className="tl-controls">
            <div className="range-group" role="group" aria-label="Rango temporal">
              {TIME_RANGES.map((r) => (
                <button
                  key={r.key}
                  type="button"
                  aria-pressed={rangeKey === r.key}
                  className={`range-chip mono${rangeKey === r.key ? ' is-active' : ''}`}
                  onClick={() => handleSelectRange(r.key)}
                >
                  {r.label}
                </button>
              ))}
            </div>
          </div>
        </div>

        {items.length === 0 ? (
          <div className="queue-empty">
            {loading
              ? 'Cargando telemetría…'
              : `No hay requests registrados en la última ventana de ${preset.label}.`}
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
                <div className="gantt-label-axis">Hora</div>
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

              <div className="gantt-scroll-area">
                <div className="gantt-inner">
                  <div className="gantt-axis">
                    {ticks.map((t) => (
                      <span key={t.ms} className="gantt-tick" style={{ left: `${t.pct.toFixed(2)}%` }}>
                        {t.label}
                      </span>
                    ))}
                  </div>
                  {workers.map((wk) => (
                    <div key={wk.name} className="gantt-track">
                      {items
                        .filter((item) => item.worker === wk.name)
                        .map((item) => {
                          const visStart = Math.max(windowStartMs, item.start_ms);
                          const visEnd = Math.min(windowEndMs, item.end_ms);
                          const leftPct = Math.max(0, ((visStart - windowStartMs) / windowSpanMs) * 100);
                          const widthPct = Math.max(0.45, ((visEnd - visStart) / windowSpanMs) * 100);

                          const waitStart = Math.max(windowStartMs, item.start_ms - item.wait_sec * 1000);
                          const waitLeftPct = Math.max(0, ((waitStart - windowStartMs) / windowSpanMs) * 100);
                          const waitWidthPct = Math.max(0, leftPct - waitLeftPct);

                          const bg = item.status === 'error' || item.status === 'failover'
                            ? '#ef4444'
                            : modelColors.get(item.model) || '#94a3b8';
                          const isSel = selected?.key === item.key;
                          const label = item.swap ? `⇄ ${item.model}` : item.model;
                          const transition = item.swap
                            ? `swap: ${item.prev_model || '?'} → ${item.model}`
                            : item.cold_load
                              ? 'cold load'
                              : 'warm hit';
                          const timeRange = `${fmtTimeHMS(item.start_ms)}–${fmtTimeHMS(item.end_ms)}`;
                          const title = `${timeRange} · ${item.worker} · ${item.model} · ${item.origin} · espera ${fmtSec(item.wait_sec)} · run ${fmtSec(item.run_sec)} · ${transition} · ${item.status}`;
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
                  {fmtTimeHMS(selected.start_ms)}–{fmtTimeHMS(selected.end_ms)}
                  {' · '}
                  {selected.swap
                    ? `swap: ${selected.prev_model || '?'} → ${selected.model}`
                    : selected.cold_load
                      ? 'cold load'
                      : 'warm hit'}
                  {' · '}espera: {fmtSec(selected.wait_sec)}
                  {typeof selected.ttfb_sec === 'number' ? ` · ttfb: ${fmtSec(selected.ttfb_sec)}` : ''}
                  {' · '}run: {fmtSec(selected.run_sec)}
                  {typeof selected.completion_tokens === 'number'
                    ? ` · ${selected.completion_tokens} tok${typeof selected.tokens_per_sec === 'number' ? ` (${selected.tokens_per_sec} t/s)` : ''}`
                    : ''}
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
                  <th>Hora</th>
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
                {recentEvents.map((ev) => {
                  const sMs = parseMs(ev.started_at, ev.started_at_ms);
                  const timeLabel = sMs !== null
                    ? (preset.mode === 'time' ? fmtTimeHMS(sMs) : `${fmtDateDM(sMs)} ${fmtTimeHM(sMs)}`)
                    : '—';
                  return (
                    <tr key={`${ev.id}-${ev.attempt ?? 1}-${ev.started_at}`}>
                      <td className="mono">{timeLabel}</td>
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
                      <td className={ev.status === 'error' || ev.status === 'failover' ? 'st-err' : 'st-ok'}>
                        {ev.status}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </div>
  );
}
