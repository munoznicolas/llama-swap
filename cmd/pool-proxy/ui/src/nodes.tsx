import { Handle, Position, type NodeProps } from '@xyflow/react';

export interface WorkerInfo {
  name: string;
  url: string;
  healthy: boolean;
  paused: boolean;
  busy: boolean;
  loaded_model: string;
  available_models: string[];
  active_model: string;
  active_origin: string;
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
  const { queueLength, maxSticky, maxWait } = data as {
    queueLength: number;
    maxSticky: number;
    maxWait: number;
  };

  return (
    <div className={`node-card ${queueLength > 0 ? 'is-busy' : ''}`} style={{ minWidth: 205 }}>
      <Handle type="target" position={Position.Left} />
      <div className="node-header">
        <span className="node-title">pool-proxy</span>
        <span className="node-tag">:8080</span>
      </div>
      <div className="node-row">
        <span>Queue</span>
        <span className="model-pill">{queueLength} pendientes</span>
      </div>
      <div className="node-row">
        <span>Anti-starvation</span>
        <span className="mono">
          {maxSticky} req · {maxWait}s
        </span>
      </div>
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
