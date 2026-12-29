import { useState } from 'react';
import { Handle, Position, type NodeProps } from '@xyflow/react';

export interface WorkerInfo {
  name: string;
  url: string;
  healthy: boolean;
  paused: boolean;
  busy: boolean;
  loaded_model: string;
  available_models: string[];
  active_req_id?: number;
  active_model: string;
  active_origin: string;
  active_prev_model?: string;
  active_swap?: boolean;
  active_cold_load?: boolean;
  active_started_at?: string;
  active_wait_sec?: number;
  active_seconds: number;
}

export interface QueueItem {
  id: number;
  model: string;
  origin: string;
  wait_seconds: number;
}

export function OriginNode({ data }: NodeProps) {
  const { name, activeCount, queuedCount } = data as {
    name: string;
    activeCount: number;
    queuedCount: number;
  };
  const active = activeCount > 0 || queuedCount > 0;

  return (
    <div className={`node-card ${active ? 'is-busy' : ''}`} style={{ minWidth: 180 }}>
      <div className="node-header">
        <span className="node-title">
          <span className={`dot ${active ? 'dot-busy' : 'dot-ok'}`} />
          {name}
        </span>
      </div>
      <div className="node-row">
        <span>En vuelo / Cola</span>
        <span className="mono">
          {activeCount} / {queuedCount}
        </span>
      </div>
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

export function QueueNode({ data }: NodeProps) {
  const { queueLength, maxSticky, maxWait, onSaveSettings } = data as {
    queueLength: number;
    maxSticky: number;
    maxWait: number;
    onSaveSettings: (maxSticky: number, maxWait: number) => Promise<void>;
  };

  const [editing, setEditing] = useState(false);
  const [stickyDraft, setStickyDraft] = useState(String(maxSticky));
  const [waitDraft, setWaitDraft] = useState(String(maxWait));
  const [saving, setSaving] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  const openEditor = () => {
    setStickyDraft(String(maxSticky));
    setWaitDraft(String(maxWait));
    setErr(null);
    setEditing(true);
  };

  const handleSave = async (e: React.FormEvent) => {
    e.preventDefault();
    const s = Number.parseInt(stickyDraft, 10);
    const w = Number.parseInt(waitDraft, 10);
    if (!Number.isFinite(s) || s < 0 || !Number.isFinite(w) || w < 0) {
      setErr('Usa enteros ≥ 0 (0 desactiva)');
      return;
    }
    setSaving(true);
    setErr(null);
    try {
      await onSaveSettings(s, w);
      setEditing(false);
    } catch {
      setErr('No se pudo guardar');
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className={`node-card ${queueLength > 0 ? 'is-busy' : ''}`} style={{ minWidth: 215 }}>
      <Handle type="target" position={Position.Left} />
      <div className="node-header">
        <span className="node-title">pool-proxy</span>
        <span className="node-tag">:8080</span>
      </div>
      <div className="node-row">
        <span>Queue</span>
        <span className="model-pill">{queueLength} pendientes</span>
      </div>
      {!editing ? (
        <div className="node-row">
          <span>Anti-starvation</span>
          <button
            type="button"
            className="inline-edit-btn nodrag mono"
            title="Editar configuración anti-starvation"
            onClick={openEditor}
          >
            {maxSticky} req · {maxWait}s
          </button>
        </div>
      ) : (
        <form className="node-settings-form nodrag" onSubmit={handleSave}>
          <div className="node-row">
            <label htmlFor="as-sticky">Sticky (req)</label>
            <input
              id="as-sticky"
              type="number"
              min={0}
              step={1}
              className="node-input mono"
              value={stickyDraft}
              onChange={(e) => setStickyDraft(e.target.value)}
            />
          </div>
          <div className="node-row">
            <label htmlFor="as-wait">Wait (s)</label>
            <input
              id="as-wait"
              type="number"
              min={0}
              step={1}
              className="node-input mono"
              value={waitDraft}
              onChange={(e) => setWaitDraft(e.target.value)}
            />
          </div>
          {err && <div className="node-err">{err}</div>}
          <div className="node-actions">
            <button type="submit" className="node-btn node-btn-primary" disabled={saving}>
              {saving ? 'Guardando…' : 'Guardar'}
            </button>
            <button
              type="button"
              className="node-btn"
              disabled={saving}
              onClick={() => setEditing(false)}
            >
              Cancelar
            </button>
          </div>
        </form>
      )}
      <Handle type="source" position={Position.Right} />
    </div>
  );
}

export function WorkerNode({ data }: NodeProps) {
  const { worker, onTogglePause, toggling } = data as {
    worker: WorkerInfo;
    onTogglePause: (name: string, paused: boolean) => void;
    toggling: boolean;
  };

  const stateLabel = !worker.healthy
    ? 'Offline'
    : worker.paused
      ? 'Paused'
      : worker.busy
        ? 'Busy'
        : 'Idle';
  const dotClass = !worker.healthy
    ? 'dot-err'
    : worker.paused
      ? 'dot-warn'
      : worker.busy
        ? 'dot-busy'
        : 'dot-ok';

  return (
    <div
      className={`node-card ${worker.busy ? 'is-busy' : ''} ${!worker.healthy ? 'is-offline' : ''}`}
      style={{ minWidth: 250 }}
    >
      <Handle type="target" position={Position.Left} />
      <div className="node-header">
        <span className="node-title">
          <span className={`dot ${dotClass}`} />
          {worker.name}
        </span>
        <span className="node-tag">{stateLabel}</span>
      </div>

      <div className="node-row">
        <span>Cargado</span>
        <span className="model-pill">{worker.loaded_model || 'unloaded'}</span>
      </div>

      {worker.available_models.length > 0 && (
        <div className="node-row">
          <span>Disponibles</span>
          <span className="mono">{worker.available_models.join(', ')}</span>
        </div>
      )}

      {worker.busy && (
        <div className="node-active">
          {worker.active_origin || 'direct'} · {worker.active_model} · {worker.active_seconds}s
        </div>
      )}

      <button
        type="button"
        className="node-btn nodrag"
        disabled={toggling || !worker.healthy}
        onClick={() => onTogglePause(worker.name, worker.paused)}
      >
        {worker.paused ? 'Resume' : 'Pause'}
      </button>
    </div>
  );
}
