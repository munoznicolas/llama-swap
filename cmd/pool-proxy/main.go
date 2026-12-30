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
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tidwall/gjson"
	"gopkg.in/yaml.v3"
)

const (
	defaultListen        = "127.0.0.1:8080"
	maxRequestBodyBytes  = 128 << 20 // 128 MiB for multimodal base64 images and video inputs
	defaultProbeInterval = 5 * time.Second
	recentOriginTTL      = 30 * time.Minute
	maxHistoryEvents     = 200
)

type poolEvent struct {
	ID                   uint64   `json:"id"`
	Attempt              int      `json:"attempt,omitempty"`
	Worker               string   `json:"worker"`
	Model                string   `json:"model"`
	Origin               string   `json:"origin"`
	PrevModel            string   `json:"prev_model,omitempty"`
	Endpoint             string   `json:"endpoint,omitempty"`
	HTTPMethod           string   `json:"http_method,omitempty"`
	IsStream             bool     `json:"is_stream,omitempty"`
	Swap                 bool     `json:"swap"`
	ColdLoad             bool     `json:"cold_load"`
	QueueDepthAtEnqueue  int      `json:"queue_depth_at_enqueue,omitempty"`
	ActiveWorkersAtStart int      `json:"active_workers_at_start,omitempty"`
	EnqueuedAt           string   `json:"enqueued_at"`
	StartedAt            string   `json:"started_at"`
	EndedAt              string   `json:"ended_at,omitempty"`
	StartedAtMs          int64    `json:"started_at_ms,omitempty"`
	EndedAtMs            int64    `json:"ended_at_ms,omitempty"`
	WaitSec              float64  `json:"wait_sec"`
	TTFBSec              *float64 `json:"ttfb_sec,omitempty"`
	RunSec               float64  `json:"run_sec"`
	TotalSec             float64  `json:"total_sec,omitempty"`
	HTTPStatus           int      `json:"http_status,omitempty"`
	Status               string   `json:"status"`
	ErrorMsg             string   `json:"error_msg,omitempty"`
	ReqBytes             int      `json:"req_bytes,omitempty"`
	RespBytes            int      `json:"resp_bytes,omitempty"`
	PromptTokens         *int     `json:"prompt_tokens,omitempty"`
	CompletionTokens     *int     `json:"completion_tokens,omitempty"`
	TotalTokens          *int     `json:"total_tokens,omitempty"`
	TokensPerSec         *float64 `json:"tokens_per_sec,omitempty"`
}

type Config struct {
	Listen            string         `yaml:"listen"`
	MaxStickyRequests int            `yaml:"maxStickyRequests"`
	MaxWaitSeconds    int            `yaml:"maxWaitSeconds"`
	TelemetryDBPath   string         `yaml:"telemetryDbPath"`
	Workers           []WorkerConfig `yaml:"workers"`
}

type WorkerConfig struct {
	Name                string   `yaml:"name"`
	URL                 string   `yaml:"url"`
	Cmd                 []string `yaml:"cmd"`
	RestartDelaySeconds int      `yaml:"restartDelaySeconds"`
}

type worker struct {
	name                 string
	baseURL              *url.URL
	client               *http.Client
	healthy              bool
	probeInitialized     bool
	paused               bool
	busy                 bool
	loadedModel          string
	activeReqID          uint64
	activeAttempt        int
	activeModel          string
	activeOrigin         string
	activePrevModel      string
	activeEndpoint       string
	activeHTTPMethod     string
	activeReqBytes       int
	activeQueueDepth     int
	activeWorkersAtStart int
	activeSwap           bool
	activeColdLoad       bool
	activeEnqueuedAt     time.Time
	activeSince          time.Time
	stickyGrants         int
	models               map[string]bool
	modelIDs             []string
	modelItems           []json.RawMessage
}

func (w *worker) supports(model string) bool {
	if model == "" || len(w.models) == 0 {
		return true
	}
	return w.models[model]
}

type acquireMeta struct {
	attempt    int
	endpoint   string
	httpMethod string
	reqBytes   int
}

type releaseOutcome struct {
	failed           bool
	status           string
	httpStatus       int
	isStream         bool
	ttfbSec          *float64
	respBytes        int
	errorMsg         string
	promptTokens     *int
	completionTokens *int
	totalTokens      *int
	tokensPerSec     *float64
}

type queuedReq struct {
	id         uint64
	attempt    int
	model      string
	origin     string
	endpoint   string
	httpMethod string
	reqBytes   int
	queueDepth int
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
	events        []poolEvent
	eventsVersion uint64
	recentOrigins map[string]time.Time
	subs          map[chan struct{}]struct{}
	now           func() time.Time
	ui            http.Handler
	store         *telemetryStore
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

func (p *Pool) recordWorkerStateAsync(ev workerStateEvent) {
	if p.store == nil {
		return
	}
	if err := p.store.RecordWorkerState(context.Background(), ev); err != nil {
		log.Printf("pool-proxy: failed to record worker state for %s: %v", ev.Worker, err)
	}
}

func (p *Pool) probeWorker(ctx context.Context, w *worker) {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	markUnhealthy := func(detail string) {
		var stateEv *workerStateEvent
		p.mu.Lock()
		wasHealthy := w.healthy
		wasInit := w.probeInitialized
		w.healthy = false
		w.probeInitialized = true
		if !wasInit || wasHealthy {
			stateEv = &workerStateEvent{
				TS:          p.now(),
				Worker:      w.name,
				EventType:   "unhealthy",
				Healthy:     false,
				Paused:      w.paused,
				LoadedModel: w.loadedModel,
				Detail:      detail,
			}
		}
		p.mu.Unlock()
		if stateEv != nil {
			p.recordWorkerStateAsync(*stateEv)
		}
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, w.baseURL.String()+"/v1/models", nil)
	if err != nil {
		return
	}
	resp, err := w.client.Do(req)
	if err != nil {
		markUnhealthy(err.Error())
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || resp.StatusCode != http.StatusOK {
		detail := fmt.Sprintf("http %d", resp.StatusCode)
		if err != nil {
			detail = err.Error()
		}
		markUnhealthy(detail)
		return
	}

	var parsed struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		markUnhealthy("invalid json")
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

	var stateEvents []workerStateEvent
	p.mu.Lock()
	wasHealthy := w.healthy
	wasInit := w.probeInitialized
	prevLoaded := w.loadedModel
	now := p.now()
	w.healthy = true
	w.probeInitialized = true
	w.models = models
	w.modelIDs = modelIDs
	w.modelItems = parsed.Data
	if !w.busy {
		w.loadedModel = loaded
	}
	if !wasInit || !wasHealthy {
		stateEvents = append(stateEvents, workerStateEvent{
			TS:          now,
			Worker:      w.name,
			EventType:   "healthy",
			Healthy:     true,
			Paused:      w.paused,
			LoadedModel: w.loadedModel,
		})
	} else if !w.busy && prevLoaded != w.loadedModel {
		stateEvents = append(stateEvents, workerStateEvent{
			TS:          now,
			Worker:      w.name,
			EventType:   "model_changed",
			Healthy:     true,
			Paused:      w.paused,
			LoadedModel: w.loadedModel,
			Detail:      prevLoaded + "->" + w.loadedModel,
		})
	}
	p.mu.Unlock()

	for _, ev := range stateEvents {
		p.recordWorkerStateAsync(ev)
	}
}

func extractOrigin(r *http.Request) string {
	return strings.TrimSpace(r.Header.Get("X-Session-ID"))
}

func (p *Pool) acquire(ctx context.Context, model, origin string, meta acquireMeta) (*worker, error) {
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
	attempt := meta.attempt
	if attempt <= 0 {
		attempt = 1
	}
	qr := &queuedReq{
		id:         p.nextReqID,
		attempt:    attempt,
		model:      model,
		origin:     origin,
		endpoint:   meta.endpoint,
		httpMethod: meta.httpMethod,
		reqBytes:   meta.reqBytes,
		queueDepth: len(p.queue),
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

func (p *Pool) release(w *worker, out releaseOutcome) {
	var recorded *poolEvent
	p.mu.Lock()
	now := p.now()
	if w.busy && !w.activeSince.IsZero() {
		enq := w.activeEnqueuedAt
		if enq.IsZero() {
			enq = w.activeSince
		}
		waitSec := w.activeSince.Sub(enq).Seconds()
		if waitSec < 0 {
			waitSec = 0
		}
		runSec := now.Sub(w.activeSince).Seconds()
		if runSec < 0 {
			runSec = 0
		}
		status := out.status
		if status == "" {
			if out.failed {
				status = "error"
			} else {
				status = "ok"
			}
		}
		tps := out.tokensPerSec
		if tps == nil && out.completionTokens != nil && *out.completionTokens > 0 && runSec > 0.01 {
			v := round2(float64(*out.completionTokens) / runSec)
			tps = &v
		}
		ev := poolEvent{
			ID:                   w.activeReqID,
			Attempt:              w.activeAttempt,
			Worker:               w.name,
			Model:                w.activeModel,
			Origin:               w.activeOrigin,
			PrevModel:            w.activePrevModel,
			Endpoint:             w.activeEndpoint,
			HTTPMethod:           w.activeHTTPMethod,
			IsStream:             out.isStream,
			Swap:                 w.activeSwap,
			ColdLoad:             w.activeColdLoad,
			QueueDepthAtEnqueue:  w.activeQueueDepth,
			ActiveWorkersAtStart: w.activeWorkersAtStart,
			EnqueuedAt:           enq.UTC().Format(time.RFC3339Nano),
			StartedAt:            w.activeSince.UTC().Format(time.RFC3339Nano),
			EndedAt:              now.UTC().Format(time.RFC3339Nano),
			StartedAtMs:          w.activeSince.UTC().UnixMilli(),
			EndedAtMs:            now.UTC().UnixMilli(),
			WaitSec:              round2(waitSec),
			TTFBSec:              out.ttfbSec,
			RunSec:               round2(runSec),
			TotalSec:             round2(waitSec + runSec),
			HTTPStatus:           out.httpStatus,
			Status:               status,
			ErrorMsg:             out.errorMsg,
			ReqBytes:             w.activeReqBytes,
			RespBytes:            out.respBytes,
			PromptTokens:         out.promptTokens,
			CompletionTokens:     out.completionTokens,
			TotalTokens:          out.totalTokens,
			TokensPerSec:         tps,
		}
		recorded = &ev
		p.events = append(p.events, ev)
		if len(p.events) > maxHistoryEvents {
			p.events = append([]poolEvent(nil), p.events[len(p.events)-maxHistoryEvents:]...)
		}
		p.eventsVersion++
	}
	w.busy = false
	w.activeReqID = 0
	w.activeAttempt = 0
	w.activeModel = ""
	w.activeOrigin = ""
	w.activePrevModel = ""
	w.activeEndpoint = ""
	w.activeHTTPMethod = ""
	w.activeReqBytes = 0
	w.activeQueueDepth = 0
	w.activeWorkersAtStart = 0
	w.activeSwap = false
	w.activeColdLoad = false
	w.activeEnqueuedAt = time.Time{}
	w.activeSince = time.Time{}
	if out.failed {
		w.healthy = false
	}
	p.dispatchLocked()
	p.notifyLocked()
	store := p.store
	p.mu.Unlock()

	if recorded != nil && store != nil {
		if err := store.RecordRequest(context.Background(), *recorded); err != nil {
			log.Printf("pool-proxy: failed to persist telemetry event %d: %v", recorded.ID, err)
		}
	}
}

func round2(v float64) float64 {
	return float64(int(v*100+0.5)) / 100
}

func (p *Pool) hasEligibleWorkerLocked(model string) bool {
	for _, w := range p.workers {
		if w.healthy && !w.paused && w.supports(model) {
			return true
		}
	}
	return false
}

func (p *Pool) hasOtherEligibleWorker(model string, exclude *worker) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.workers {
		if w != exclude && w.healthy && !w.paused && w.supports(model) {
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
	activeCount := 1
	for _, other := range p.workers {
		if other != w && other.busy {
			activeCount++
		}
	}
	prev := w.loadedModel
	w.activePrevModel = prev
	w.activeSwap = prev != "" && q.model != "" && prev != q.model
	w.activeColdLoad = prev == "" && q.model != ""
	w.activeReqID = q.id
	w.activeAttempt = q.attempt
	w.activeEndpoint = q.endpoint
	w.activeHTTPMethod = q.httpMethod
	w.activeReqBytes = q.reqBytes
	w.activeQueueDepth = q.queueDepth
	w.activeWorkersAtStart = activeCount
	w.activeEnqueuedAt = q.enqueuedAt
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
	case r.Method == http.MethodGet && r.URL.Path == "/favicon.ico":
		faviconHandler().ServeHTTP(w, r)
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
	case r.Method == http.MethodGet && r.URL.Path == "/pool/telemetry":
		p.handleTelemetry(w, r)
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
		ActiveReqID     uint64   `json:"active_req_id,omitempty"`
		ActiveModel     string   `json:"active_model"`
		ActiveOrigin    string   `json:"active_origin"`
		ActivePrevModel string   `json:"active_prev_model,omitempty"`
		ActiveSwap      bool     `json:"active_swap,omitempty"`
		ActiveColdLoad  bool     `json:"active_cold_load,omitempty"`
		ActiveStartedAt string   `json:"active_started_at,omitempty"`
		ActiveWaitSec   float64  `json:"active_wait_sec,omitempty"`
		ActiveSeconds   int      `json:"active_seconds"`
	}
	type queueItem struct {
		ID          uint64 `json:"id"`
		Model       string `json:"model"`
		Origin      string `json:"origin"`
		WaitSeconds int    `json:"wait_seconds"`
	}

	ws := make([]workerStatus, 0, len(p.workers))
	workerNames := make([]string, 0, len(p.workers))
	for _, wk := range p.workers {
		workerNames = append(workerNames, wk.name)
		activeSec := 0
		activeStartedAt := ""
		activeWaitSec := 0.0
		if wk.busy && !wk.activeSince.IsZero() {
			activeSec = max(0, int(now.Sub(wk.activeSince).Seconds()))
			activeStartedAt = wk.activeSince.UTC().Format(time.RFC3339Nano)
			if !wk.activeEnqueuedAt.IsZero() {
				wsec := wk.activeSince.Sub(wk.activeEnqueuedAt).Seconds()
				if wsec > 0 {
					activeWaitSec = round2(wsec)
				}
			}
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
			ActiveReqID:     wk.activeReqID,
			ActiveModel:     wk.activeModel,
			ActiveOrigin:    wk.activeOrigin,
			ActivePrevModel: wk.activePrevModel,
			ActiveSwap:      wk.activeSwap,
			ActiveColdLoad:  wk.activeColdLoad,
			ActiveStartedAt: activeStartedAt,
			ActiveWaitSec:   activeWaitSec,
			ActiveSeconds:   activeSec,
		})
	}

	eventsCopy := make([]poolEvent, len(p.events))
	copy(eventsCopy, p.events)
	metrics := computeMetrics(eventsCopy, workerNames, 0)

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
		"now_iso":             now.UTC().Format(time.RFC3339Nano),
		"workers":             ws,
		"queue_length":        len(queueItems),
		"queued_models":       queuedModels,
		"queue":               queueItems,
		"events":              eventsCopy,
		"events_version":      p.eventsVersion,
		"metrics":             metrics,
		"recent_origins":      origins,
		"max_sticky_requests": p.cfg.MaxStickyRequests,
		"max_wait_seconds":    p.cfg.MaxWaitSeconds,
	}
}

func (p *Pool) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := p.now().UTC()
	toMs := now.UnixMilli()
	var fromMs int64

	if rawFrom := strings.TrimSpace(q.Get("from")); rawFrom != "" {
		parsedFrom, err := strconv.ParseInt(rawFrom, 10, 64)
		if err != nil {
			http.Error(w, "invalid from timestamp", http.StatusBadRequest)
			return
		}
		fromMs = parsedFrom
		if rawTo := strings.TrimSpace(q.Get("to")); rawTo != "" {
			parsedTo, err := strconv.ParseInt(rawTo, 10, 64)
			if err != nil {
				http.Error(w, "invalid to timestamp", http.StatusBadRequest)
				return
			}
			toMs = parsedTo
		}
	} else {
		dur, ok := parseTelemetryRange(q.Get("range"))
		if !ok {
			http.Error(w, "invalid range (expected 1h, 4h, 12h, 1d, 3d, 1w)", http.StatusBadRequest)
			return
		}
		fromMs = now.Add(-dur).UnixMilli()
	}
	if fromMs > toMs {
		fromMs, toMs = toMs, fromMs
	}

	p.mu.Lock()
	workerNames := make([]string, 0, len(p.workers))
	for _, wk := range p.workers {
		workerNames = append(workerNames, wk.name)
	}
	store := p.store
	memEvents := append([]poolEvent(nil), p.events...)
	p.mu.Unlock()

	var events []poolEvent
	if store != nil {
		var err error
		events, err = store.QueryRange(r.Context(), fromMs, toMs)
		if err != nil {
			log.Printf("pool-proxy: telemetry query error: %v", err)
			http.Error(w, "failed to query telemetry", http.StatusInternalServerError)
			return
		}
	} else {
		events = make([]poolEvent, 0, len(memEvents))
		for _, ev := range memEvents {
			sMs := ev.StartedAtMs
			eMs := ev.EndedAtMs
			if sMs == 0 {
				if t, err := time.Parse(time.RFC3339Nano, ev.StartedAt); err == nil {
					sMs = t.UnixMilli()
				}
			}
			if eMs == 0 {
				if t, err := time.Parse(time.RFC3339Nano, ev.EndedAt); err == nil {
					eMs = t.UnixMilli()
				} else {
					eMs = sMs
				}
			}
			if eMs >= fromMs && sMs <= toMs {
				events = append(events, ev)
			}
		}
	}

	windowSec := float64(toMs-fromMs) / 1000.0
	metrics := computeMetrics(events, workerNames, windowSec)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"now_iso": now.Format(time.RFC3339Nano),
		"from_ms": fromMs,
		"to_ms":   toMs,
		"events":  events,
		"metrics": metrics,
	})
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
	stateEv := workerStateEvent{
		TS:          p.now(),
		Worker:      target.name,
		EventType:   action + "d",
		Healthy:     target.healthy,
		Paused:      target.paused,
		LoadedModel: target.loadedModel,
	}
	if action == "resume" {
		stateEv.EventType = "resumed"
	}
	p.notifyLocked()
	p.mu.Unlock()

	p.recordWorkerStateAsync(stateEv)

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

func extractUsageStats(raw []byte) (promptTok, compTok, totalTok *int, tps *float64) {
	if len(raw) == 0 || !gjson.ValidBytes(raw) {
		return nil, nil, nil, nil
	}
	if r := gjson.GetBytes(raw, "usage.prompt_tokens"); r.Exists() {
		v := int(r.Int())
		promptTok = &v
	}
	if r := gjson.GetBytes(raw, "usage.completion_tokens"); r.Exists() {
		v := int(r.Int())
		compTok = &v
	}
	if r := gjson.GetBytes(raw, "usage.total_tokens"); r.Exists() {
		v := int(r.Int())
		totalTok = &v
	}
	if r := gjson.GetBytes(raw, "timings.predicted_per_second"); r.Exists() && r.Float() > 0 {
		v := round2(r.Float())
		tps = &v
	}
	return promptTok, compTok, totalTok, tps
}

func extractSSEUsageStats(tail []byte) (promptTok, compTok, totalTok *int, tps *float64) {
	lines := bytes.Split(tail, []byte("\n"))
	for i := len(lines) - 1; i >= 0; i-- {
		line := bytes.TrimSpace(lines[i])
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}
		pt, ct, tt, sp := extractUsageStats(payload)
		if pt != nil || ct != nil || tt != nil || sp != nil {
			return pt, ct, tt, sp
		}
	}
	return nil, nil, nil, nil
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
		wk, err := p.acquire(r.Context(), model, origin, acquireMeta{
			attempt:    attempt + 1,
			endpoint:   r.URL.Path,
			httpMethod: r.Method,
			reqBytes:   len(body),
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, err.Error()), http.StatusServiceUnavailable)
			return
		}
		dispatchAt := p.now()

		targetURL := wk.baseURL.String() + r.URL.RequestURI()
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bytes.NewReader(body))
		if err != nil {
			p.release(wk, releaseOutcome{status: "error", errorMsg: err.Error()})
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
				p.release(wk, releaseOutcome{status: "canceled", errorMsg: r.Context().Err().Error()})
				return
			}
			// Transport failure before response headers: mark worker unhealthy and fail over.
			p.release(wk, releaseOutcome{failed: true, status: "failover", errorMsg: err.Error()})
			log.Printf("pool-proxy: worker %s failed (%v), failing over", wk.name, err)
			continue
		}

		ttfb := round2(max(0.0, p.now().Sub(dispatchAt).Seconds()))

		if resp.StatusCode >= http.StatusBadGateway && attempt+1 < len(p.workers) && p.hasOtherEligibleWorker(model, wk) {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			lastErr = fmt.Errorf("worker %s returned HTTP %d", wk.name, resp.StatusCode)
			p.release(wk, releaseOutcome{
				failed:     true,
				status:     "failover",
				httpStatus: resp.StatusCode,
				ttfbSec:    &ttfb,
				errorMsg:   lastErr.Error(),
			})
			log.Printf("pool-proxy: worker %s returned HTTP %d, failing over", wk.name, resp.StatusCode)
			continue
		}

		isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
		if !isSSE {
			respBody, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if readErr != nil {
				lastErr = readErr
				if r.Context().Err() != nil {
					p.release(wk, releaseOutcome{
						status:     "canceled",
						httpStatus: resp.StatusCode,
						ttfbSec:    &ttfb,
						respBytes:  len(respBody),
						errorMsg:   r.Context().Err().Error(),
					})
					return
				}
				p.release(wk, releaseOutcome{
					failed:     true,
					status:     "failover",
					httpStatus: resp.StatusCode,
					ttfbSec:    &ttfb,
					respBytes:  len(respBody),
					errorMsg:   readErr.Error(),
				})
				log.Printf("pool-proxy: worker %s dropped mid-response (%v), failing over", wk.name, readErr)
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
			_, _ = w.Write(respBody)

			pt, ct, tt, tps := extractUsageStats(respBody)
			st := "ok"
			errMsg := ""
			if resp.StatusCode >= 400 {
				st = "error"
				errMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
			}
			p.release(wk, releaseOutcome{
				status:           st,
				httpStatus:       resp.StatusCode,
				ttfbSec:          &ttfb,
				respBytes:        len(respBody),
				errorMsg:         errMsg,
				promptTokens:     pt,
				completionTokens: ct,
				totalTokens:      tt,
				tokensPerSec:     tps,
			})
			return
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

		const maxTailBytes = 8192
		var tailBuf []byte
		totalRespBytes := 0
		var streamErr error
		if flusher, ok := w.(http.Flusher); ok {
			buf := make([]byte, 32*1024)
			for {
				n, readErr := resp.Body.Read(buf)
				if n > 0 {
					chunk := buf[:n]
					totalRespBytes += n
					if n >= maxTailBytes {
						tailBuf = append(tailBuf[:0], chunk[n-maxTailBytes:]...)
					} else {
						tailBuf = append(tailBuf, chunk...)
						if len(tailBuf) > maxTailBytes {
							tailBuf = tailBuf[len(tailBuf)-maxTailBytes:]
						}
					}
					_, _ = w.Write(chunk)
					flusher.Flush()
				}
				if readErr != nil {
					if !errors.Is(readErr, io.EOF) {
						streamErr = readErr
					}
					break
				}
			}
		} else {
			n, cpErr := io.Copy(w, resp.Body)
			totalRespBytes = int(n)
			streamErr = cpErr
		}
		resp.Body.Close()

		pt, ct, tt, tps := extractSSEUsageStats(tailBuf)
		st := "ok"
		errMsg := ""
		if r.Context().Err() != nil {
			st = "canceled"
			errMsg = r.Context().Err().Error()
		} else if streamErr != nil {
			st = "error"
			errMsg = streamErr.Error()
		} else if resp.StatusCode >= 400 {
			st = "error"
			errMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
		p.release(wk, releaseOutcome{
			status:           st,
			httpStatus:       resp.StatusCode,
			isStream:         true,
			ttfbSec:          &ttfb,
			respBytes:        totalRespBytes,
			errorMsg:         errMsg,
			promptTokens:     pt,
			completionTokens: ct,
			totalTokens:      tt,
			tokensPerSec:     tps,
		})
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

	dbPath := strings.TrimSpace(cfg.TelemetryDBPath)
	if dbPath == "" {
		dbPath = filepath.Join(filepath.Dir(*cfgPath), "pool_telemetry.db")
	}
	store, err := openTelemetryStore(dbPath)
	if err != nil {
		log.Printf("pool-proxy: warning: failed to open telemetry sqlite at %s: %v (running in-memory only)", dbPath, err)
	} else {
		defer store.Close()
		pool.store = store
		now := pool.now().UTC()
		if recent, qErr := store.QueryRange(context.Background(), now.Add(-7*24*time.Hour).UnixMilli(), now.UnixMilli()); qErr == nil && len(recent) > 0 {
			if len(recent) > maxHistoryEvents {
				recent = recent[len(recent)-maxHistoryEvents:]
			}
			pool.events = recent
			pool.eventsVersion = uint64(len(recent))
		}
		log.Printf("pool-proxy: telemetry sqlite ready at %s", dbPath)
	}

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
