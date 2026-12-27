# Guía de Integración — Punto Único de Entrada de Prompts (`llama-swap` + `pool-proxy`)

Usá esta guía como punto de partida para conectar cualquier proyecto (`cdrama-study`, `pc-flip-studio`, `manga-es-overlay`, scripts o extensiones) al gateway local de modelos sin duplicar servidores, túneles SSH ni lógica de cola.

---

## 1. Punto Único de Entrada y Responsabilidades

| Entorno | Base URL única | Qué hay detrás |
| :--- | :--- | :--- |
| **Tu PC** (modo pool 2-PC) | `http://127.0.0.1:8080` | `pool-proxy.exe` → `qwen-worker` (`:8082` vía SSH, prioridad 1) + `local-pc` (`:8081`, prioridad 2) |
| **Tu PC** (solo remoto, fallback) | `http://127.0.0.1:8080` | Túnel SSH directo (`qwen-tunnel.ps1`) → `qwen-worker:127.0.0.1:8080` |
| **PC de `qwen-worker`** (local) | `http://127.0.0.1:8080` | `llama-swap.exe` → `llama-server.exe` on-demand |

### Qué resuelve el gateway (no reimplementar en tus apps)
- Carga **on-demand** del modelo pedido y descarga automática por inactividad (`ttl: 300s`).
- Distribución automática entre las 2 PCs (modelos distintos **A** y **B** corren en paralelo; ráfagas del mismo modelo usan ambas PCs).
- Afinidad por modelo ya cargado (0 swaps innecesarios) + anti-starvation (`maxStickyRequests: 5`, `maxWaitSeconds: 120`).
- Failover automático si una PC está apagada o pausada.
- CORS abierto (`*`) para extensiones de navegador.

### Qué NO debe hacer un proyecto cliente
- **No** levantar su propio `llama-server.exe` ni gestionar procesos de GPU.
- **No** abrir túneles SSH dedicados por proyecto si el gateway ya responde en `http://127.0.0.1:8080/v1/models`.
- **No** asumir que el modelo ya está cargado en VRAM al enviar el primer request.

---

## 2. Contrato HTTP (Estándar OpenAI)

### 2.1 Descubrimiento y Health Check (`GET /v1/models`)
- Rápido (`<50 ms`), **no dispara carga de modelos**.
- Usar siempre este endpoint para chequear disponibilidad antes de arrancar un flujo.

```http
GET http://127.0.0.1:8080/v1/models
```

Respuesta:
```json
{
  "object": "list",
  "data": [
    {
      "id": "qwen4",
      "object": "model",
      "owned_by": "llama-swap",
      "meta": {
        "llamaswap": {
          "aliases": ["qwen4-vision", "qwen4-35b-a3b", "Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf"]
        }
      },
      "status": { "value": "unloaded" }
    }
  ]
}
```

### 2.2 Inferencia (`POST /v1/chat/completions`)
También soportado: `/v1/completions`, `/v1/embeddings`, `/v1/responses`.

- **Selección de modelo**: siempre en el campo `"model"` del JSON (ej. `"qwen4"`, `"qwen4-35b-a3b"`, o el ID del modelo B cuando se configure).
- **Header OBLIGATORIO de origen**: `X-Session-ID: <nombre-del-proyecto>` (ej. `cdrama-study`, `pc-flip-studio`, `manga-es-overlay`). **No es opcional**: `pool-proxy` rechaza con **HTTP `400 Bad Request`** cualquier request de inferencia sin `X-Session-ID` para garantizar trazabilidad de orígenes en la cola y en `/pool/ui/`.
- **Header de respuesta del pool**: `X-Pool-Worker` indica qué PC atendió el pedido (`qwen-worker` o `local-pc`).
- **Visión / Multimodal**: enviar `content` como array con `{ "type": "image_url", "image_url": { "url": "data:image/jpeg;base64,..." } }` y `{ "type": "text", "text": "..." }`. Límite de body en `pool-proxy`: **64 MiB**.
- **JSON estricto**: usar `response_format: { "type": "json_schema", "json_schema": { "name": "...", "strict": true, "schema": { ... } } }`.
- **Desactivar *thinking* en Qwen4** (recomendado para baja latencia / JSON estricto, ver benchmarks de `cdrama-study`): incluir `"chat_template_kwargs": { "enable_thinking": false }` en el body.

---

## 3. Reglas Obligatorias para Clientes

| Regla | Recomendación concreta | Motivo |
| :--- | :--- | :--- |
| **Configuración** | Leer `LLM_BASE_URL` (default `http://127.0.0.1:8080`) y `LLM_MODEL` (default `qwen4`) | Evita URLs/modelos hardcodeados y permite cambiar de modelo sin tocar código. |
| **Header `X-Session-ID`** | **Obligatorio** en toda llamada de inferencia (`<nombre-proyecto>`) | Sin este header el gateway devuelve `400 Bad Request` (`missing required header: X-Session-ID`). |
| **Timeout health check** | `3–5 s` contra `GET /v1/models` | Falla rápido si el gateway no está levantado. |
| **Timeout inferencia** | **≥ 120 s** (recomendado `180 s` en batches/visión) | Un arranque en frío o swap de modelo tarda ~15–40 s antes del primer token. |
| **Cancelación** | Propagar `AbortSignal` / `context` / timeout del cliente | Si el cliente corta la conexión, el gateway saca el pedido de la cola y no desperdicia GPU. |
| **Concurrencia** | Batches de 1 modelo: **1–2 en paralelo** | 2 aprovecha ambas PCs (2x); disparar decenas en paralelo con timeouts cortos solo provoca timeouts en cola. |
| **Parsing de respuesta** | Limpiar `<think>...</think>` y fences ` ```json ` antes de `JSON.parse` | Modelos de razonamiento como Qwen4 pueden emitir bloques `<think>` si no se desactivan. |

---

## 4. Manejo de Errores

| Error / Status | Causa probable | Acción recomendada en el cliente |
| :--- | :--- | :--- |
| `ECONNREFUSED` / fallo de red | El gateway no está corriendo en `:8080` | Indicar al usuario ejecutar `start-qwen-pool.ps1` (o `qwen-tunnel.ps1`). |
| `503 Service Unavailable` | Todos los workers están caídos o pausados | Mostrar aviso claro; revisar `GET /pool/status` o reactivar con `/resume`. |
| `429 Too Many Requests` | Se superó `concurrencyLimit` (50) | Aplicar backoff exponencial corto y reintentar. |
| `400 Bad Request` (`missing required header: X-Session-ID`) | El cliente omitió el header obligatorio `X-Session-ID` | Agregar `X-Session-ID: <nombre-proyecto>` en todos los requests de inferencia. |
| `400` / `404` | `"model"` no existe en ningún worker sano | Consultar `GET /v1/models` y validar el nombre/alias configurado. |
| Timeout en cliente | Cold-start + inferencia larga o cola saturada | Verificar timeout ≥ 120s y no exceder 2 requests concurrentes por batch. |

---

## 5. Ejemplos Copy-Paste

### Python (`requests`, ej. `cdrama-study`)
```python
import os, re, json, requests

BASE_URL = os.getenv("LLM_BASE_URL", "http://127.0.0.1:8080").rstrip("/")
MODEL = os.getenv("LLM_MODEL", "qwen4")

def check_health() -> list[str]:
    r = requests.get(f"{BASE_URL}/v1/models", timeout=5)
    r.raise_for_status()
    return [m["id"] for m in r.json().get("data", [])]

def chat(messages: list[dict], model: str = MODEL, json_schema: dict | None = None, no_think: bool = True) -> str:
    payload = {"model": model, "temperature": 0.2, "messages": messages}
    if no_think:
        payload["chat_template_kwargs"] = {"enable_thinking": False}
    if json_schema:
        payload["response_format"] = {
            "type": "json_schema",
            "json_schema": {"name": "output", "strict": True, "schema": json_schema},
        }

    r = requests.post(
        f"{BASE_URL}/v1/chat/completions",
        headers={"Content-Type": "application/json", "X-Session-ID": "cdrama-study"},
        json=payload,
        timeout=180,
    )
    r.raise_for_status()
    content = r.json()["choices"][0]["message"]["content"]
    return re.sub(r"<think>[\s\S]*?</think>", "", content, flags=re.I).strip()
```

### TypeScript / Node (`fetch`, ej. `pc-flip-studio`)
```ts
const BASE_URL = (process.env.LLM_BASE_URL ?? 'http://127.0.0.1:8080').replace(/\/+$/, '');
const MODEL = process.env.LLM_MODEL ?? 'qwen4';

export async function callLocalLLM(messages: unknown[], model = MODEL): Promise<string> {
  const res = await fetch(`${BASE_URL}/v1/chat/completions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Session-ID': 'mi-proyecto',
    },
    signal: AbortSignal.timeout(180_000),
    body: JSON.stringify({ model, temperature: 0.1, messages }),
  });
  if (!res.ok) throw new Error(`LLM HTTP ${res.status}: ${await res.text()}`);
  const data = (await res.json()) as { choices?: Array<{ message?: { content?: string } }> };
  const raw = data.choices?.[0]?.message?.content ?? '';
  return raw.replace(/<think>[\s\S]*?<\/think>/gi, '').trim();
}
```

### Chrome Extension / Browser (`fetch` multimodal, ej. `manga-es-overlay`)
```js
const res = await fetch(`${localUrl.replace(/\/+$/, '')}/v1/chat/completions`, {
  method: 'POST',
  headers: {
    'Content-Type': 'application/json',
    'X-Session-ID': 'manga-es-overlay',
  },
  signal: AbortSignal.timeout(120_000),
  body: JSON.stringify({
    model: 'qwen4',
    temperature: 0.2,
    messages: [{
      role: 'user',
      content: [
        { type: 'image_url', image_url: { url: imageDataUrl } },
        { type: 'text', text: prompt },
      ],
    }],
  }),
});
```

### PowerShell / cURL rápido
```powershell
# Health check (no carga modelos)
Invoke-RestMethod http://127.0.0.1:8080/v1/models

# Estado del pool 2-PC
Invoke-RestMethod http://127.0.0.1:8080/pool/status
```

---

## 6. Operación del Pool y Alta de Nuevos Modelos

- **Arrancar pool 2-PC (en tu PC)**: `C:\Users\munoz\.gemini\antigravity\scratch\start-qwen-pool.ps1`
- **Pausar una PC** (ej. para jugar sin bajar el pool):
  ```powershell
  Invoke-RestMethod -Method Post http://127.0.0.1:8080/pool/workers/local-pc/pause
  Invoke-RestMethod -Method Post http://127.0.0.1:8080/pool/workers/local-pc/resume
  ```
- **Web UIs de `llama-swap`**:
  - Local (`local-pc`): `http://127.0.0.1:8081/ui`
  - Remota (`qwen-worker`): `http://127.0.0.1:8082/ui`
- **Agregar un Modelo B**:
  1. Descargar el modelo en `qwen-worker` (y opcionalmente en tu PC).
  2. Agregar el bloque del modelo en `deploy/config.yaml` (y `deploy/config.local.yaml` si corre en ambas PCs) usando `--host 127.0.0.1 --port ${PORT}` y `ttl: 300`.
  3. Copiar `deploy/config.yaml` a `qwen-worker:C:\tools\llama-swap\config.yaml` y reiniciar la tarea `\cdrama-qwen4-worker`.

---

## 7. Checklist de Migración para Otros Proyectos

Usá esta lista (o pegásela a un agente junto con este archivo) al adaptar cualquier otro repo:

- [ ] **URL y modelo configurables**: apuntar por defecto a `http://127.0.0.1:8080` y `model: "qwen4"` (o el modelo específico que use el flujo).
- [ ] **Eliminar arranque local de `llama-server`**: borrar o desactivar scripts del proyecto que intenten spawnear `llama-server.exe` directamente.
- [ ] **Health check en `/v1/models`**: verificar conectividad con timeout corto (`3–5s`) antes de correr batches.
- [ ] **Header `X-Session-ID` (obligatorio)**: enviar el nombre del proyecto en cada request de inferencia (sin este header el pool responde `400`).
- [ ] **Timeouts y cancelación**: usar `>= 120s` en inferencia y propagar cancelación del usuario/proceso.
- [ ] **Sanitización de salida**: limpiar `<think>...</think>` y fences ` ```json ` si el proyecto parsea JSON.
- [ ] **Concurrencia controlada**: limitar batches a 1–2 workers concurrentes para aprovechar las 2 PCs sin disparar timeouts.
- [ ] **Manejo de `503`/red caída**: mostrar mensaje accionable indicando levantar `start-qwen-pool.ps1` o revisar `/pool/status`.
