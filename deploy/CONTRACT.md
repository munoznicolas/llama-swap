# Contrato Multi-Modelo (`qwen-worker` / `llama-swap`)

Todos los clientes (locales en `qwen-worker` o vía túnel SSH desde tu PC) hablan contra:

- **Base URL**: `http://127.0.0.1:8080`
- **Web UI / Activity**: `http://127.0.0.1:8080/ui`

## 1. Descubrir modelos disponibles

```http
GET /v1/models
```

Devuelve cada modelo configurado en `deploy/config.yaml` junto con sus `aliases` y estado (`loaded` / `unloaded`).

## 2. Enviar un prompt a un modelo específico

Usa el contrato estándar OpenAI; el modelo se selecciona en el campo `"model"` del JSON:

```http
POST /v1/chat/completions
Content-Type: application/json
X-Session-ID: pc-flip-studio
```

```json
{
  "model": "qwen4",
  "messages": [
    { "role": "user", "content": "Hola" }
  ]
}
```

- `X-Session-ID` es opcional, pero recomendado para identificar qué proyecto originó el pedido en `/ui`.
- También soportado en `/v1/completions`, `/v1/embeddings` y `/v1/responses`.
- Si el `"model"` no existe en `config.yaml`, `llama-swap` responde error HTTP (`400`/`404`).

## 3. Planificación con mezcla de modelos A y B

1. **Afinidad por modelo cargado**: si el modelo **A** está corriendo y llega un pedido de **B**, **B** se encola esperando que **A** termine; mientras tanto, nuevos pedidos de **A** entran por *fast-path* sin provocar swap (`A, B, A, B -> A, A, B, B`).
2. **Anti-starvation** (`routing.scheduler.settings.fifo` en `deploy/config.yaml`):
   - `maxStickyRequests: 5` — como máximo 5 pedidos nuevos de **A** se cuelan delante de un **B** encolado.
   - `maxWaitSeconds: 120` — si **B** lleva 120s esperando, el siguiente **A** cede el paso.
   - Al terminar los pedidos de **A** ya en vuelo, `llama-swap` hace swap a **B** y luego retoma los **A** que quedaron en cola.
3. **Liberación de VRAM**: tras `ttl: 300` segundos sin tráfico, `llama-swap` descarga el modelo activo.

## 4. Cómo agregar un Modelo B

1. Descargar el GGUF en `qwen-worker` (ej. `C:\models\model-b\model-b.gguf`) y opcionalmente en tu PC.
2. Descomentar y ajustar el bloque `model-b:` en `deploy/config.yaml` (y `deploy/config.local.yaml`).
3. Copiar `deploy/config.yaml` a `qwen-worker:C:\tools\llama-swap\config.yaml` y reiniciar la tarea `\cdrama-qwen4-worker`.

## 5. Modo Pool 2-PC (`pool-proxy`)

Desde tu PC, ejecutá `start-qwen-pool.ps1` para exponer ambos nodos detrás de `http://127.0.0.1:8080`:

- `GET /pool/status` — estado de `qwen-worker` (`:8082` vía SSH) y `local-pc` (`:8081`), modelo cargado y cola.
- `POST /pool/workers/{name}/pause` — pausa temporalmente una PC (ej. `local-pc` o `qwen-worker` para jugar).
- `POST /pool/workers/{name}/resume` — reactiva la PC pausada.
- Cada respuesta incluye el header `X-Pool-Worker` indicando qué PC atendió el pedido.

