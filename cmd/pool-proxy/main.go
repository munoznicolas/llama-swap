package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
	"gopkg.in/yaml.v3"
)

const (
	defaultListen        = "127.0.0.1:8080"
	maxRequestBodyBytes  = 64 << 20 // 64 MiB for multimodal base64 images
	defaultProbeInterval = 5 * time.Second
)

type Config struct {
	Listen            string         `yaml:"listen"`
	MaxStickyRequests int            `yaml:"maxStickyRequests"`
	MaxWaitSeconds    int            `yaml:"maxWaitSeconds"`
	Workers           []WorkerConfig `yaml:"workers"`
}

type WorkerConfig struct {
	Name string `yaml:"name"`
	URL  string `yaml:"url"`
}

type worker struct {
	name         string
	baseURL      *url.URL
	client       *http.Client
	healthy      bool
	paused       bool
	busy         bool
	loadedModel  string
	stickyGrants int
	models       map[string]bool
	modelItems   []json.RawMessage
}

func (w *worker) supports(model string) bool {
	if model == "" || len(w.models) == 0 {
		return true
	}
	return w.models[model]
}

type queuedReq struct {
	model      string
	enqueuedAt time.Time
	ctx        context.Context
	assign     chan *worker
}

type Pool struct {
	cfg     Config
	workers []*worker
	mu      sync.Mutex
	queue   []*queuedReq
	now     func() time.Time
}

func NewPool(cfg Config) (*Pool, error) {
	if cfg.Listen == "" {
		cfg.Listen = defaultListen
	}
	if len(cfg.Workers) == 0 {
		return nil, errors.New("at least one worker must be configured")
	}

	workers := make([]*worker, 0, len(cfg.Workers))
	for _, wc := range cfg.Workers {
		u, err := url.Parse(strings.TrimRight(wc.URL, "/"))
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("invalid worker url for %q: %q", wc.Name, wc.URL)
		}
		tr := &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        16,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   false,
			DisableCompression:  false,
			ExpectContinueTimeout: 1 * time.Second,
		}
		workers = append(workers, &worker{
			name:    wc.Name,
			baseURL: u,
			client:  &http.Client{Transport: tr},
			models:  make(map[string]bool),
		})
	}

	return &Pool{
		cfg:     cfg,
		workers: workers,
		now:     time.Now,
	}, nil
}

// ProbeAll refreshes health, available models, and currently loaded model for every worker.
func (p *Pool) ProbeAll(ctx context.Context) {
	var wg sync.WaitGroup
	for _, w := range p.workers {
		wg.Add(1)
		go func(w *worker) {
			defer wg.Done()
			p.probeWorker(ctx, w)
		}(w)
	}
	wg.Wait()

	p.mu.Lock()
	p.dispatchLocked()
	p.mu.Unlock()
}

func (p *Pool) probeWorker(ctx context.Context, w *worker) {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, w.baseURL.String()+"/v1/models", nil)
	if err != nil {
		return
	}
	resp, err := w.client.Do(req)
	if err != nil {
		p.mu.Lock()
		w.healthy = false
		p.mu.Unlock()
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || resp.StatusCode != http.StatusOK {
		p.mu.Lock()
		w.healthy = false
		p.mu.Unlock()
		return
	}

	var parsed struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		p.mu.Lock()
		w.healthy = false
		p.mu.Unlock()
		return
	}

	models := make(map[string]bool, len(parsed.Data))
	loaded := ""
	for _, raw := range parsed.Data {
		id := gjson.GetBytes(raw, "id").String()
		if id != "" {
			models[id] = true
		}
		for _, alias := range gjson.GetBytes(raw, "meta.llamaswap.aliases").Array() {
			if a := alias.String(); a != "" {
				models[a] = true
			}
		}
		status := gjson.GetBytes(raw, "status.value").String()
		if status == "ready" || status == "loading" {
			loaded = id
		}
	}

	p.mu.Lock()
	w.healthy = true
	w.models = models
	w.modelItems = parsed.Data
	if !w.busy {
		w.loadedModel = loaded
	}
	p.mu.Unlock()
}

func (p *Pool) acquire(ctx context.Context, model string) (*worker, error) {
	qr := &queuedReq{
		model:      model,
		enqueuedAt: p.now(),
		ctx:        ctx,
		assign:     make(chan *worker, 1),
	}

	p.mu.Lock()
	if !p.hasEligibleWorkerLocked(model) {
		p.mu.Unlock()
		return nil, errors.New("no healthy unpaused worker available for model")
	}
	p.queue = append(p.queue, qr)
	p.dispatchLocked()
	p.mu.Unlock()

	select {
	case w := <-qr.assign:
		return w, nil
	case <-ctx.Done():
		p.mu.Lock()
		p.removeQueuedLocked(qr)
		// If a worker was already assigned concurrently, release it back.
		select {
		case w := <-qr.assign:
			w.busy = false
			p.dispatchLocked()
		default:
		}
		p.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (p *Pool) release(w *worker, failed bool) {
	p.mu.Lock()
	w.busy = false
	if failed {
		w.healthy = false
	}
	p.dispatchLocked()
	p.mu.Unlock()
}

func (p *Pool) hasEligibleWorkerLocked(model string) bool {
	for _, w := range p.workers {
		if w.healthy && !w.paused && w.supports(model) {
			return true
		}
	}
	return false
}

func (p *Pool) removeQueuedLocked(target *queuedReq) {
	kept := p.queue[:0]
	for _, q := range p.queue {
		if q != target {
			kept = append(kept, q)
		}
	}
	p.queue = kept
}

func (p *Pool) pruneCancelledLocked() {
	if len(p.queue) == 0 {
		return
	}
	kept := p.queue[:0]
	for _, q := range p.queue {
		if q.ctx.Err() != nil {
			continue
		}
		kept = append(kept, q)
	}
	p.queue = kept
}

func (p *Pool) shouldYieldAffinityLocked(w *worker) (bool, bool) {
	hasOther := false
	var oldestOther time.Time
	for _, q := range p.queue {
		if q.model == w.loadedModel || !w.supports(q.model) {
			continue
		}
		hasOther = true
		if oldestOther.IsZero() || q.enqueuedAt.Before(oldestOther) {
			oldestOther = q.enqueuedAt
		}
	}
	if !hasOther {
		return false, false
	}
	if p.cfg.MaxStickyRequests > 0 && w.stickyGrants >= p.cfg.MaxStickyRequests {
		return true, true
	}
	if p.cfg.MaxWaitSeconds > 0 && !oldestOther.IsZero() && p.now().Sub(oldestOther) >= time.Duration(p.cfg.MaxWaitSeconds)*time.Second {
		return true, true
	}
	return false, true
}

func (p *Pool) popMatchingLocked(pred func(*queuedReq) bool) *queuedReq {
	for i, q := range p.queue {
		if pred(q) {
			p.queue = append(p.queue[:i], p.queue[i+1:]...)
			return q
		}
	}
	return nil
}

// dispatchLocked matches idle workers to queued requests in 3 passes:
//  1. Zero-swap affinity: idle worker already has the requested model loaded.
//  2. Cold worker: idle worker has no model loaded (loads distinct models in parallel).
//  3. Swap: idle worker swaps to the oldest supported queued request.
func (p *Pool) dispatchLocked() {
	p.pruneCancelledLocked()
	for len(p.queue) > 0 {
		dispatched := false

		// Pass 1: Affinity match (zero swap).
		for _, w := range p.workers {
			if !w.healthy || w.paused || w.busy || w.loadedModel == "" {
				continue
			}
			yield, hasOther := p.shouldYieldAffinityLocked(w)
			if yield {
				continue
			}
			q := p.popMatchingLocked(func(q *queuedReq) bool { return q.model == w.loadedModel })
			if q == nil {
				continue
			}
			if hasOther {
				w.stickyGrants++
			}
			w.busy = true
			q.assign <- w
			dispatched = true
			break
		}
		if dispatched {
			continue
		}

		// Pass 2: Cold idle worker (no model loaded yet).
		for _, w := range p.workers {
			if !w.healthy || w.paused || w.busy || w.loadedModel != "" {
				continue
			}
			q := p.popMatchingLocked(func(q *queuedReq) bool { return w.supports(q.model) })
			if q == nil {
				continue
			}
			w.loadedModel = q.model
			w.stickyGrants = 0
			w.busy = true
			q.assign <- w
			dispatched = true
			break
		}
		if dispatched {
			continue
		}

		// Pass 3: Swap an idle worker to the oldest waiting request it supports.
		for _, w := range p.workers {
			if !w.healthy || w.paused || w.busy {
				continue
			}
			q := p.popMatchingLocked(func(q *queuedReq) bool { return w.supports(q.model) })
			if q == nil {
				continue
			}
			w.loadedModel = q.model
			w.stickyGrants = 0
			w.busy = true
			q.assign <- w
			dispatched = true
			break
		}
		if !dispatched {
			break
		}
	}
}

func (p *Pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Permissive CORS for browser extensions (e.g. manga-es-overlay).
	if origin := r.Header.Get("Origin"); origin != "" {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		if reqHdrs := r.Header.Get("Access-Control-Request-Headers"); reqHdrs != "" {
			w.Header().Set("Access-Control-Allow-Headers", reqHdrs)
		} else {
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Session-ID")
		}
	}
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
		p.handleModels(w)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/pool/status":
		p.handleStatus(w)
		return
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/pool/workers/"):
		p.handleWorkerControl(w, r)
		return
	}

	p.handleProxy(w, r)
}

func (p *Pool) handleModels(w http.ResponseWriter) {
	p.mu.Lock()
	seen := make(map[string]bool)
	items := make([]json.RawMessage, 0)
	for _, wk := range p.workers {
		if !wk.healthy || wk.paused {
			continue
		}
		for _, raw := range wk.modelItems {
			id := gjson.GetBytes(raw, "id").String()
			if id == "" || seen[id] {
				continue
			}
			seen[id] = true
			items = append(items, raw)
		}
	}
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   items,
	})
}

func (p *Pool) handleStatus(w http.ResponseWriter) {
	p.mu.Lock()
	type workerStatus struct {
		Name        string `json:"name"`
		URL         string `json:"url"`
		Healthy     bool   `json:"healthy"`
		Paused      bool   `json:"paused"`
		Busy        bool   `json:"busy"`
		LoadedModel string `json:"loaded_model"`
	}
	ws := make([]workerStatus, 0, len(p.workers))
	for _, wk := range p.workers {
		ws = append(ws, workerStatus{
			Name:        wk.name,
			URL:         wk.baseURL.String(),
			Healthy:     wk.healthy,
			Paused:      wk.paused,
			Busy:        wk.busy,
			LoadedModel: wk.loadedModel,
		})
	}
	queued := make([]string, 0, len(p.queue))
	for _, q := range p.queue {
		queued = append(queued, q.model)
	}
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"workers":       ws,
		"queue_length":  len(queued),
		"queued_models": queued,
	})
}

func (p *Pool) handleWorkerControl(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/pool/workers/")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 || (parts[1] != "pause" && parts[1] != "resume") {
		http.Error(w, "expected /pool/workers/{name}/pause or /resume", http.StatusBadRequest)
		return
	}
	name, action := parts[0], parts[1]

	p.mu.Lock()
	var target *worker
	for _, wk := range p.workers {
		if wk.name == name {
			target = wk
			break
		}
	}
	if target == nil {
		p.mu.Unlock()
		http.Error(w, "unknown worker: "+name, http.StatusNotFound)
		return
	}
	target.paused = action == "pause"
	if !target.paused {
		p.dispatchLocked()
	}
	p.mu.Unlock()

	p.handleStatus(w)
}

func (p *Pool) handleProxy(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	if len(body) > maxRequestBodyBytes {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return
	}

	model := ""
	if r.Method == http.MethodPost && len(body) > 0 {
		model = strings.TrimSpace(gjson.GetBytes(body, "model").String())
	}

	var lastErr error
	for attempt := 0; attempt < len(p.workers); attempt++ {
		wk, err := p.acquire(r.Context(), model)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, err.Error()), http.StatusServiceUnavailable)
			return
		}

		targetURL := wk.baseURL.String() + r.URL.RequestURI()
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bytes.NewReader(body))
		if err != nil {
			p.release(wk, false)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for k, vals := range r.Header {
			if strings.EqualFold(k, "Host") {
				continue
			}
			for _, v := range vals {
				outReq.Header.Add(k, v)
			}
		}

		resp, err := wk.client.Do(outReq)
		if err != nil {
			lastErr = err
			if r.Context().Err() != nil {
				p.release(wk, false)
				return
			}
			// Transport failure before response headers: mark worker unhealthy and fail over.
			p.release(wk, true)
			log.Printf("pool-proxy: worker %s failed (%v), failing over", wk.name, err)
			continue
		}

		for k, vals := range resp.Header {
			// Avoid duplicate CORS headers when pool-proxy already set them.
			if strings.HasPrefix(strings.ToLower(k), "access-control-") {
				continue
			}
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.Header().Set("X-Pool-Worker", wk.name)
		w.WriteHeader(resp.StatusCode)
		if flusher, ok := w.(http.Flusher); ok {
			buf := make([]byte, 32*1024)
			for {
				n, readErr := resp.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write(buf[:n])
					flusher.Flush()
				}
				if readErr != nil {
					break
				}
			}
		} else {
			_, _ = io.Copy(w, resp.Body)
		}
		resp.Body.Close()
		p.release(wk, false)
		return
	}

	msg := "all workers failed"
	if lastErr != nil {
		msg = lastErr.Error()
	}
	http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, msg), http.StatusBadGateway)
}

func main() {
	cfgPath := flag.String("config", "deploy/pool.yaml", "path to pool YAML config")
	flag.Parse()

	raw, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatalf("pool-proxy: failed to read config %s: %v", *cfgPath, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		log.Fatalf("pool-proxy: failed to parse config %s: %v", *cfgPath, err)
	}

	pool, err := NewPool(cfg)
	if err != nil {
		log.Fatalf("pool-proxy: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool.ProbeAll(ctx)
	go func() {
		ticker := time.NewTicker(defaultProbeInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pool.ProbeAll(ctx)
			}
		}
	}()

	log.Printf("pool-proxy listening on http://%s (%d workers)", pool.cfg.Listen, len(pool.workers))
	if err := http.ListenAndServe(pool.cfg.Listen, pool); err != nil {
		log.Fatalf("pool-proxy: %v", err)
	}
}
