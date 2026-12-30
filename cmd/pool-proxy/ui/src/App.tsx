import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Background,
  BackgroundVariant,
  Controls,
  ReactFlow,
  type Edge,
  type Node,
} from '@xyflow/react';
import { OriginNode, QueueNode, WorkerNode, type QueueItem, type WorkerInfo } from './nodes';
import Timeline, { type PoolEvent, type PoolMetrics } from './Timeline';

interface PoolStatus {
  now_iso?: string;
  workers: WorkerInfo[];
  queue_length: number;
  queue: QueueItem[];
  events: PoolEvent[];
  events_version?: number;
  metrics: PoolMetrics;
  recent_origins: string[];
  max_sticky_requests: number;
  max_wait_seconds: number;
}

const NODE_TYPES = {
  origin: OriginNode,
  queue: QueueNode,
  worker: WorkerNode,
};

const EMPTY_METRICS: PoolMetrics = {
  total_requests: 0,
  warm_hits: 0,
  cold_loads: 0,
  swaps: 0,
  errors: 0,
  avg_wait_sec: 0,
  max_wait_sec: 0,
  avg_run_sec: 0,
  swap_rate_pct: 0,
  per_worker: {},
};

const INITIAL_STATUS: PoolStatus = {
  workers: [],
  queue_length: 0,
  queue: [],
  events: [],
  metrics: EMPTY_METRICS,
  recent_origins: [],
  max_sticky_requests: 0,
  max_wait_seconds: 0,
};

export default function App() {
  const [status, setStatus] = useState<PoolStatus>(INITIAL_STATUS);
  const [connected, setConnected] = useState(false);
  const [toggling, setToggling] = useState<string | null>(null);
  const [tab, setTab] = useState<'timeline' | 'topology'>('timeline');

  useEffect(() => {
    let closed = false;
    fetch('/pool/status')
      .then((r) => (r.ok ? r.json() : null))
      .then((data) => {
        if (!closed && data) setStatus(data);
      })
      .catch(() => {});

    const es = new EventSource('/pool/events');
    es.onopen = () => setConnected(true);
    es.onerror = () => setConnected(false);
    es.onmessage = (ev) => {
      try {
        setStatus(JSON.parse(ev.data));
        setConnected(true);
      } catch {
        // ignore malformed event
      }
    };
    return () => {
      closed = true;
      es.close();
    };
  }, []);

  const handleTogglePause = useCallback(async (name: string, currentlyPaused: boolean) => {
    setToggling(name);
    try {
      const action = currentlyPaused ? 'resume' : 'pause';
      const res = await fetch(`/pool/workers/${encodeURIComponent(name)}/${action}`, {
        method: 'POST',
      });
      if (res.ok) {
        setStatus(await res.json());
      }
    } finally {
      setToggling(null);
    }
  }, []);

  const handleSaveSettings = useCallback(async (maxSticky: number, maxWait: number) => {
    const res = await fetch('/pool/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        max_sticky_requests: maxSticky,
        max_wait_seconds: maxWait,
      }),
    });
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}`);
    }
    setStatus(await res.json());
  }, []);

  const { nodes, edges } = useMemo(() => {
    const originSet = new Set<string>(status.recent_origins);
    for (const q of status.queue) originSet.add(q.origin || 'direct');
    for (const w of status.workers) {
      if (w.busy && w.active_origin) originSet.add(w.active_origin);
    }
    const origins = Array.from(originSet).sort();
    if (origins.length === 0) origins.push('esperando clientes');

    const outNodes: Node[] = [];
    const outEdges: Edge[] = [];

    const maxRows = Math.max(origins.length, status.workers.length, 1);
    const centerY = ((maxRows - 1) * 145) / 2;

    origins.forEach((origin, i) => {
      const activeCount = status.workers.filter((w) => w.busy && w.active_origin === origin).length;
      const queuedCount = status.queue.filter((q) => (q.origin || 'direct') === origin).length;
      const id = `origin:${origin}`;
      outNodes.push({
        id,
        type: 'origin',
        position: { x: 40, y: i * 115 },
        data: { name: origin, activeCount, queuedCount },
      });
      outEdges.push({
        id: `e:${id}->queue`,
        source: id,
        target: 'queue',
        animated: activeCount > 0 || queuedCount > 0,
      });
    });

    outNodes.push({
      id: 'queue',
      type: 'queue',
      position: { x: 340, y: centerY },
      data: {
        queueLength: status.queue_length,
        maxSticky: status.max_sticky_requests,
        maxWait: status.max_wait_seconds,
        onSaveSettings: handleSaveSettings,
      },
    });

    status.workers.forEach((worker, i) => {
      const id = `worker:${worker.name}`;
      outNodes.push({
        id,
        type: 'worker',
        position: { x: 660, y: i * 175 },
        data: {
          worker,
          onTogglePause: handleTogglePause,
          toggling: toggling === worker.name,
        },
      });
      outEdges.push({
        id: `e:queue->${id}`,
        source: 'queue',
        target: id,
        animated: worker.busy,
        label: worker.busy ? worker.active_model : undefined,
      });
    });

    return { nodes: outNodes, edges: outEdges };
  }, [status, handleTogglePause, handleSaveSettings, toggling]);

  const onlineCount = status.workers.filter((w) => w.healthy && !w.paused).length;

  return (
    <div className="layout">
      <header className="topbar">
        <div className="topbar-title">
          <span>llama-swap · Pool & Recursos</span>
          <span className="live-pill">
            <span className={`dot ${connected ? 'dot-ok' : 'dot-warn'}`} />
            {connected ? 'Live' : 'Reconnecting'}
          </span>
        </div>
        <div className="topbar-meta">
          <span>
            {onlineCount}/{status.workers.length} nodos activos
          </span>
          <span>·</span>
          <span>{status.queue_length} en cola</span>
          <span>·</span>
          <span>{status.metrics?.swaps ?? 0} swaps</span>
        </div>
      </header>

      <nav className="tabs" role="tablist" aria-label="Vistas de llama-swap">
        <button
          type="button"
          role="tab"
          aria-selected={tab === 'timeline'}
          className={`tab-btn ${tab === 'timeline' ? 'is-active' : ''}`}
          onClick={() => setTab('timeline')}
        >
          Timeline (Nodos)
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={tab === 'topology'}
          className={`tab-btn ${tab === 'topology' ? 'is-active' : ''}`}
          onClick={() => setTab('topology')}
        >
          Topología
        </button>
      </nav>

      {tab === 'timeline' ? (
        <Timeline
          workers={status.workers}
          fallbackEvents={status.events || []}
          fallbackMetrics={status.metrics || EMPTY_METRICS}
          eventsVersion={status.events_version ?? 0}
          nowIso={status.now_iso}
          queueLength={status.queue_length}
        />
      ) : (
        <main className="canvas-wrap" aria-label="Diagrama de nodos y cola">
          <ReactFlow
            nodes={nodes}
            edges={edges}
            nodeTypes={NODE_TYPES}
            fitView
            fitViewOptions={{ padding: 0.25 }}
            nodesConnectable={false}
            proOptions={{ hideAttribution: true }}
          >
            <Background variant={BackgroundVariant.Dots} gap={20} size={1} />
            <Controls showInteractive={false} />
          </ReactFlow>
        </main>
      )}

      <section className="queue-panel">
        <div className="queue-header">
          <h2 id="queue-caption">Queue de prompts ({status.queue_length})</h2>
        </div>
        {status.queue.length === 0 ? (
          <div className="queue-empty">Sin prompts esperando en cola.</div>
        ) : (
          <div tabIndex={0} role="region" aria-labelledby="queue-caption" className="table-wrapper">
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>Origen</th>
                  <th>Modelo</th>
                  <th>Espera</th>
                </tr>
              </thead>
              <tbody>
                {status.queue.map((item, idx) => (
                  <tr key={item.id}>
                    <th scope="row" className="mono">
                      {idx + 1}
                    </th>
                    <td>{item.origin || 'direct'}</td>
                    <td>
                      <span className="model-pill">{item.model}</span>
                    </td>
                    <td className="mono">{item.wait_seconds}s</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
