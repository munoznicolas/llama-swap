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
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tidwall/gjson"
	"gopkg.in/yaml.v3"
)

const (
	defaultListen        = "127.0.0.1:8080"
	maxRequestBodyBytes  = 64 << 20 // 64 MiB for multimodal base64 images
	defaultProbeInterval = 5 * time.Second
	recentOriginTTL      = 30 * time.Minute
)

type Config struct {
	Listen            string         `yaml:"listen"`
	MaxStickyRequests int            `yaml:"maxStickyRequests"`
	MaxWaitSeconds    int            `yaml:"maxWaitSeconds"`
	Workers           []WorkerConfig `yaml:"workers"`
}

type WorkerConfig struct {
	Name                string   `yaml:"name"`
	URL                 string   `yaml:"url"`
	Cmd                 []string `yaml:"cmd"`
	RestartDelaySeconds int      `yaml:"restartDelaySeconds"`
}

type worker struct {
	name         string
	baseURL      *url.URL
	client       *http.Client
	healthy      bool
	paused       bool
	busy         bool
	loadedModel  string
	activeModel  string
	activeOrigin string
	activeSince  time.Time
	stickyGrants int
	models       map[string]bool
	modelIDs     []string
	modelItems   []json.RawMessage
}

func (w *worker) supports(model string) bool {
	if model == "" || len(w.models) == 0 {
		return true
	}
	return w.models[model]
}

type queuedReq struct {
	id         uint64
	model      string
	origin     string
	enqueuedAt time.Time
	ctx        context.Context
	assign     chan *worker
}

type Pool struct {
	cfg           Config
	cfgPath       string
	workers       []*worker
	mu            sync.Mutex
	queue         []*queuedReq
	nextReqID     uint64
	recentOrigins map[string]time.Time
	subs          map[chan struct{}]struct{}
	now           func() time.Time
	ui            http.Handler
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
			MaxIdleConns:          16,
			IdleConnTimeout:       90 * time.Second,
			ForceAttemptHTTP2:     false,
			DisableCompression:    false,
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
		cfg:           cfg,
		workers:       workers,
		recentOrigins: make(map[string]time.Time),
		subs:          make(map[chan struct{}]struct{}),
		now:           time.Now,
		ui:            uiHandler(),
	}, nil
}

func (p *Pool) notifyLocked() {
	for ch := range p.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (p *Pool) subscribe() (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	p.mu.Lock()
	p.subs[ch] = struct{}{}
	p.mu.Unlock()
	return ch, func() {
		p.mu.Lock()
		delete(p.subs, ch)
		p.mu.Unlock()
	}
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
	p.notifyLocked()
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
	modelIDs := make([]string, 0, len(parsed.Data))
	loaded := ""
	for _, raw := range parsed.Data {
		id := gjson.GetBytes(raw, "id").String()
		if id != "" {
			models[id] = true
			modelIDs = append(modelIDs, id)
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
	w.modelIDs = modelIDs
	w.modelItems = parsed.Data
	if !w.busy {
		w.loadedModel = loaded
	}
	p.mu.Unlock()
}

func extractOrigin(r *http.Request) string {
	return strings.TrimSpace(r.Header.Get("X-Session-ID"))
}

func (p *Pool) acquire(ctx context.Context, model, origin string) (*worker, error) {
	p.mu.Lock()
	if !p.hasEligibleWorkerLocked(model) {
		p.mu.Unlock()
		return nil, errors.New("no healthy unpaused worker available for model")
	}
	p.nextReqID++
	now := p.now()
	if origin != "" {
		p.recentOrigins[origin] = now
	}
	qr := &queuedReq{
		id:         p.nextReqID,
		model:      model,
		origin:     origin,
		enqueuedAt: now,
		ctx:        ctx,
		assign:     make(chan *worker, 1),
	}
	p.queue = append(p.queue, qr)
	p.dispatchLocked()
	p.notifyLocked()
	p.mu.Unlock()

	select {
	case w := <-qr.assign:
		return w, nil
	case <-ctx.Done():
		p.mu.Lock()
		p.removeQueuedLocked(qr)
		select {
		case w := <-qr.assign:
			w.busy = false
			w.activeModel = ""
			w.activeOrigin = ""
			w.activeSince = time.Time{}
			p.dispatchLocked()
		default:
		}
		p.notifyLocked()
		p.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (p *Pool) release(w *worker, failed bool) {
	p.mu.Lock()
	w.busy = false
	w.activeModel = ""
	w.activeOrigin = ""
	w.activeSince = time.Time{}
	if failed {
		w.healthy = false
	}
	p.dispatchLocked()
	p.notifyLocked()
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

func (p *Pool) assignLocked(w *worker, q *queuedReq, resetSticky bool) {
	w.loadedModel = q.model
	w.activeModel = q.model
	w.activeOrigin = q.origin
	w.activeSince = p.now()
	if resetSticky {
		w.stickyGrants = 0
	}
	w.busy = true
	q.assign <- w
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
			p.assignLocked(w, q, false)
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
			p.assignLocked(w, q, true)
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
			p.assignLocked(w, q, true)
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
	case r.Method == http.MethodGet && (r.URL.Path == "/" || r.URL.Path == "/pool/ui"):
		http.Redirect(w, r, "/pool/ui/", http.StatusFound)
		return
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/pool/ui/"):
		p.ui.ServeHTTP(w, r)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
		p.handleModels(w)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/pool/status":
		p.handleStatus(w)
		return
	case r.Method == http.MethodGet && r.URL.Path == "/pool/events":
		p.handleEvents(w, r)
		return
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/pool/workers/"):
		p.handleWorkerControl(w, r)
		return
	case r.Method == http.MethodPost && r.URL.Path == "/pool/settings":
		p.handleSettings(w, r)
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

func (p *Pool) statusSnapshotLocked() map[string]any {
	now := p.now()
	type workerStatus struct {
		Name            string   `json:"name"`
		URL             string   `json:"url"`
		Healthy         bool     `json:"healthy"`
		Paused          bool     `json:"paused"`
		Busy            bool     `json:"busy"`
		LoadedModel     string   `json:"loaded_model"`
		AvailableModels []string `json:"available_models"`
		ActiveModel     string   `json:"active_model"`
		ActiveOrigin    string   `json:"active_origin"`
		ActiveSeconds   int      `json:"active_seconds"`
	}
	type queueItem struct {
		ID          uint64 `json:"id"`
		Model       string `json:"model"`
		Origin      string `json:"origin"`
		WaitSeconds int    `json:"wait_seconds"`
	}

	ws := make([]workerStatus, 0, len(p.workers))
	for _, wk := range p.workers {
		activeSec := 0
		if wk.busy && !wk.activeSince.IsZero() {
			activeSec = max(0, int(now.Sub(wk.activeSince).Seconds()))
		}
		avail := wk.modelIDs
		if avail == nil {
			avail = []string{}
		}
		ws = append(ws, workerStatus{
			Name:            wk.name,
			URL:             wk.baseURL.String(),
			Healthy:         wk.healthy,
			Paused:          wk.paused,
			Busy:            wk.busy,
			LoadedModel:     wk.loadedModel,
			AvailableModels: avail,
			ActiveModel:     wk.activeModel,
			ActiveOrigin:    wk.activeOrigin,
			ActiveSeconds:   activeSec,
		})
	}

	queuedModels := make([]string, 0, len(p.queue))
	queueItems := make([]queueItem, 0, len(p.queue))
	for _, q := range p.queue {
		queuedModels = append(queuedModels, q.model)
		queueItems = append(queueItems, queueItem{
			ID:          q.id,
			Model:       q.model,
			Origin:      q.origin,
			WaitSeconds: max(0, int(now.Sub(q.enqueuedAt).Seconds())),
		})
	}

	origins := make([]string, 0, len(p.recentOrigins))
	for name, seenAt := range p.recentOrigins {
		if now.Sub(seenAt) > recentOriginTTL {
			delete(p.recentOrigins, name)
			continue
		}
		origins = append(origins, name)
	}
	sort.Strings(origins)

	return map[string]any{
		"workers":             ws,
		"queue_length":        len(queueItems),
		"queued_models":       queuedModels,
		"queue":               queueItems,
		"recent_origins":      origins,
		"max_sticky_requests": p.cfg.MaxStickyRequests,
		"max_wait_seconds":    p.cfg.MaxWaitSeconds,
	}
}

func (p *Pool) handleStatus(w http.ResponseWriter) {
	p.mu.Lock()
	snap := p.statusSnapshotLocked()
	p.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

func (p *Pool) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch, unsub := p.subscribe()
	defer unsub()

	writeEvent := func() bool {
		p.mu.Lock()
		payload, err := json.Marshal(p.statusSnapshotLocked())
		p.mu.Unlock()
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !writeEvent() {
		return
	}

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ch:
			if !writeEvent() {
				return
			}
		case <-ticker.C:
			if !writeEvent() {
				return
			}
		}
	}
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
	p.notifyLocked()
	p.mu.Unlock()

	p.handleStatus(w)
}

func (p *Pool) handleSettings(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MaxStickyRequests *int `json:"max_sticky_requests"`
		MaxWaitSeconds    *int `json:"max_wait_seconds"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}
	if req.MaxStickyRequests == nil && req.MaxWaitSeconds == nil {
		http.Error(w, "provide max_sticky_requests and/or max_wait_seconds", http.StatusBadRequest)
		return
	}
	if (req.MaxStickyRequests != nil && *req.MaxStickyRequests < 0) ||
		(req.MaxWaitSeconds != nil && *req.MaxWaitSeconds < 0) {
		http.Error(w, "settings must be >= 0", http.StatusBadRequest)
		return
	}

	p.mu.Lock()
	if req.MaxStickyRequests != nil {
		p.cfg.MaxStickyRequests = *req.MaxStickyRequests
	}
	if req.MaxWaitSeconds != nil {
		p.cfg.MaxWaitSeconds = *req.MaxWaitSeconds
	}
	sticky, wait := p.cfg.MaxStickyRequests, p.cfg.MaxWaitSeconds
	cfgPath := p.cfgPath
	p.dispatchLocked()
	p.notifyLocked()
	p.mu.Unlock()

	if cfgPath != "" {
		if err := persistAntiStarvation(cfgPath, sticky, wait); err != nil {
			log.Printf("pool-proxy: failed to persist settings to %s: %v", cfgPath, err)
		}
	}

	p.handleStatus(w)
}

func persistAntiStarvation(path string, maxSticky, maxWait int) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return errors.New("expected YAML mapping at root")
	}
	root := doc.Content[0]
	setYAMLInt(root, "maxStickyRequests", maxSticky)
	setYAMLInt(root, "maxWaitSeconds", maxWait)

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	return os.WriteFile(path, buf.Bytes(), 0644)
}

func setYAMLInt(mapping *yaml.Node, key string, val int) {
	strVal := fmt.Sprintf("%d", val)
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			mapping.Content[i+1].Kind = yaml.ScalarNode
			mapping.Content[i+1].Tag = "!!int"
			mapping.Content[i+1].Value = strVal
			return
		}
	}
	mapping.Content = append(mapping.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strVal},
	)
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

	origin := extractOrigin(r)
	if origin == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"missing required header: X-Session-ID","type":"invalid_request_error"}}`))
		return
	}

	model := ""
	if r.Method == http.MethodPost && len(body) > 0 {
		model = strings.TrimSpace(gjson.GetBytes(body, "model").String())
	}

	var lastErr error
	for attempt := 0; attempt < len(p.workers); attempt++ {
		wk, err := p.acquire(r.Context(), model, origin)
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
	pool.cfgPath = *cfgPath

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	job, err := newProcessJob()
	if err != nil {
		log.Printf("pool-proxy: warning: could not create process job: %v", err)
	}
	defer job.close()

	supWG := StartSupervisedWorkers(ctx, cfg.Workers, job)

	// Give supervised children a brief head start before the first health probe.
	hasSupervised := false
	for _, wc := range cfg.Workers {
		if len(wc.Cmd) > 0 {
			hasSupervised = true
			break
		}
	}
	if hasSupervised {
		select {
		case <-time.After(1500 * time.Millisecond):
		case <-ctx.Done():
			supWG.Wait()
			return
		}
	}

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

	srv := &http.Server{
		Addr:    pool.cfg.Listen,
		Handler: pool,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("pool-proxy listening on http://%s (%d workers) — UI: http://%s/pool/ui/", pool.cfg.Listen, len(pool.workers), pool.cfg.Listen)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("pool-proxy: %v", err)
	}
	supWG.Wait()
}
