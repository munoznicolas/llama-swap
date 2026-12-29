package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockWorker struct {
	server *httptest.Server
	mu     sync.Mutex
	models []string
	loaded string
	served []string
	swaps  int
	onReq  func(model string)
}

func newMockWorker(models []string, initialLoaded string, onReq func(model string)) *mockWorker {
	mw := &mockWorker{
		models: models,
		loaded: initialLoaded,
		onReq:  onReq,
	}
	mw.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			mw.mu.Lock()
			data := make([]map[string]any, 0, len(mw.models))
			for _, id := range mw.models {
				st := "unloaded"
				if id == mw.loaded {
					st = "ready"
				}
				data = append(data, map[string]any{
					"id":     id,
					"status": map[string]any{"value": st},
				})
			}
			mw.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
			return
		}

		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if mw.onReq != nil {
			mw.onReq(body.Model)
		}
		mw.mu.Lock()
		if mw.loaded != "" && mw.loaded != body.Model {
			mw.swaps++
		}
		mw.loaded = body.Model
		mw.served = append(mw.served, body.Model)
		mw.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"model": body.Model, "ok": true})
	}))
	return mw
}

func postChat(t *testing.T, baseURL, model string) (int, string) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{"model": model})
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-ID", "test-client")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("X-Pool-Worker")
}

func TestPool_PrefersPrimaryWorkerWhenBothIdle(t *testing.T) {
	w1 := newMockWorker([]string{"a", "b"}, "", nil)
	defer w1.server.Close()
	w2 := newMockWorker([]string{"a", "b"}, "", nil)
	defer w2.server.Close()

	pool, err := NewPool(Config{
		Workers: []WorkerConfig{
			{Name: "qwen-worker", URL: w1.server.URL},
			{Name: "local-pc", URL: w2.server.URL},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	code, who := postChat(t, ts.URL, "a")
	if code != 200 || who != "qwen-worker" {
		t.Fatalf("got code=%d worker=%q want 200, qwen-worker", code, who)
	}
}

func TestPool_DistributesDifferentModelsAcrossBothPCs(t *testing.T) {
	startedA := make(chan struct{})
	releaseA := make(chan struct{})
	w1 := newMockWorker([]string{"a", "b"}, "", func(model string) {
		if model == "a" {
			close(startedA)
			<-releaseA
		}
	})
	defer w1.server.Close()
	w2 := newMockWorker([]string{"a", "b"}, "", nil)
	defer w2.server.Close()

	pool, _ := NewPool(Config{
		Workers: []WorkerConfig{
			{Name: "qwen-worker", URL: w1.server.URL},
			{Name: "local-pc", URL: w2.server.URL},
		},
	})
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	doneA := make(chan string, 1)
	go func() {
		_, who := postChat(t, ts.URL, "a")
		doneA <- who
	}()
	<-startedA

	// While qwen-worker is busy with A, B must run immediately on local-pc in parallel.
	codeB, whoB := postChat(t, ts.URL, "b")
	close(releaseA)
	whoA := <-doneA

	if codeB != 200 || whoA != "qwen-worker" || whoB != "local-pc" {
		t.Fatalf("got A->%q B->%q (code %d) want qwen-worker, local-pc", whoA, whoB, codeB)
	}
}

func TestPool_AffinityDrainsMatchingModelPerWorker(t *testing.T) {
	gate1 := make(chan struct{})
	gate2 := make(chan struct{})
	started1 := make(chan struct{}, 1)
	started2 := make(chan struct{}, 1)

	w1 := newMockWorker([]string{"a", "b"}, "a", func(model string) {
		select {
		case started1 <- struct{}{}:
			<-gate1
		default:
		}
	})
	defer w1.server.Close()
	w2 := newMockWorker([]string{"a", "b"}, "b", func(model string) {
		select {
		case started2 <- struct{}{}:
			<-gate2
		default:
		}
	})
	defer w2.server.Close()

	pool, _ := NewPool(Config{
		Workers: []WorkerConfig{
			{Name: "qwen-worker", URL: w1.server.URL},
			{Name: "local-pc", URL: w2.server.URL},
		},
	})
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	var wg sync.WaitGroup
	// Occupy both workers with their loaded models first.
	wg.Add(2)
	go func() { defer wg.Done(); postChat(t, ts.URL, "a") }()
	go func() { defer wg.Done(); postChat(t, ts.URL, "b") }()
	<-started1
	<-started2

	// Queue mixed B, A, B, A while both workers are busy.
	for _, m := range []string{"b", "a", "b", "a"} {
		wg.Add(1)
		go func(model string) {
			defer wg.Done()
			postChat(t, ts.URL, model)
		}(m)
	}
	time.Sleep(40 * time.Millisecond)

	close(gate1)
	close(gate2)
	wg.Wait()

	if w1.swaps != 0 || w2.swaps != 0 {
		t.Fatalf("expected 0 swaps across both workers, got w1=%d w2=%d (served w1=%v w2=%v)", w1.swaps, w2.swaps, w1.served, w2.served)
	}
}

func TestPool_SameModelBurstUsesBothWorkers(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	handler := func(string) {
		started <- struct{}{}
		<-release
	}
	w1 := newMockWorker([]string{"a"}, "", handler)
	defer w1.server.Close()
	w2 := newMockWorker([]string{"a"}, "", handler)
	defer w2.server.Close()

	pool, _ := NewPool(Config{
		Workers: []WorkerConfig{
			{Name: "qwen-worker", URL: w1.server.URL},
			{Name: "local-pc", URL: w2.server.URL},
		},
	})
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	results := make(chan string, 2)
	go func() { _, who := postChat(t, ts.URL, "a"); results <- who }()
	go func() { _, who := postChat(t, ts.URL, "a"); results <- who }()

	// Both requests must be executing concurrently before release is closed.
	<-started
	<-started
	close(release)

	r1, r2 := <-results, <-results
	if r1 == r2 {
		t.Fatalf("expected burst to use both workers, got %q and %q", r1, r2)
	}
}

func TestPool_FailoverWhenWorkerOfflineOrPaused(t *testing.T) {
	w1 := newMockWorker([]string{"a"}, "", nil)
	w1.server.Close() // offline from the start
	w2 := newMockWorker([]string{"a"}, "", nil)
	defer w2.server.Close()

	pool, _ := NewPool(Config{
		Workers: []WorkerConfig{
			{Name: "qwen-worker", URL: w1.server.URL},
			{Name: "local-pc", URL: w2.server.URL},
		},
	})
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	code, who := postChat(t, ts.URL, "a")
	if code != 200 || who != "local-pc" {
		t.Fatalf("offline failover: got code=%d worker=%q want 200, local-pc", code, who)
	}

	// Pause local-pc -> must return 503.
	resp, err := http.Post(ts.URL+"/pool/workers/local-pc/pause", "", nil)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("pause failed: err=%v status=%v", err, resp)
	}
	resp.Body.Close()

	code, _ = postChat(t, ts.URL, "a")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("when all workers paused: got %d want 503", code)
	}
}

func TestPool_AntiStarvationSingleWorker(t *testing.T) {
	pool, _ := NewPool(Config{
		MaxStickyRequests: 2,
		Workers: []WorkerConfig{
			{Name: "only", URL: "http://127.0.0.1:1"},
		},
	})
	w := pool.workers[0]
	w.healthy = true
	w.loadedModel = "a"

	// Enqueue B first, then A1, A2, A3.
	qB := &queuedReq{model: "b", enqueuedAt: time.Now(), ctx: context.Background(), assign: make(chan *worker, 1)}
	qA1 := &queuedReq{model: "a", enqueuedAt: time.Now(), ctx: context.Background(), assign: make(chan *worker, 1)}
	qA2 := &queuedReq{model: "a", enqueuedAt: time.Now(), ctx: context.Background(), assign: make(chan *worker, 1)}
	qA3 := &queuedReq{model: "a", enqueuedAt: time.Now(), ctx: context.Background(), assign: make(chan *worker, 1)}
	pool.queue = []*queuedReq{qB, qA1, qA2, qA3}

	// Dispatch 1 -> A1 (sticky #1)
	pool.dispatchLocked()
	if len(qA1.assign) != 1 {
		t.Fatalf("expected A1 first")
	}
	w.busy = false

	// Dispatch 2 -> A2 (sticky #2)
	pool.dispatchLocked()
	if len(qA2.assign) != 1 {
		t.Fatalf("expected A2 second")
	}
	w.busy = false

	// Dispatch 3 -> hits MaxStickyRequests=2, must yield to B!
	pool.dispatchLocked()
	if len(qB.assign) != 1 {
		t.Fatalf("expected B third after MaxStickyRequests=2, got A3=%d", len(qA3.assign))
	}
}

func TestPool_StatusReportsOriginsQueueAndUI(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	w1 := newMockWorker([]string{"qwen4"}, "qwen4", func(string) {
		select {
		case started <- struct{}{}:
			<-release
		default:
		}
	})
	defer w1.server.Close()

	pool, err := NewPool(Config{
		Workers: []WorkerConfig{{Name: "qwen-worker", URL: w1.server.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	sendWithOrigin := func(origin, model string) {
		payload, _ := json.Marshal(map[string]any{"model": model})
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-ID", origin)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); sendWithOrigin("cdrama-study", "qwen4") }()
	<-started
	go func() { defer wg.Done(); sendWithOrigin("manga-es-overlay", "qwen4") }()
	time.Sleep(40 * time.Millisecond)

	resp, err := http.Get(ts.URL + "/pool/status")
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("GET /pool/status failed: err=%v resp=%v", err, resp)
	}
	var status struct {
		Workers []struct {
			Name         string `json:"name"`
			ActiveOrigin string `json:"active_origin"`
			ActiveModel  string `json:"active_model"`
		} `json:"workers"`
		Queue []struct {
			Model  string `json:"model"`
			Origin string `json:"origin"`
		} `json:"queue"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&status)
	resp.Body.Close()

	close(release)
	wg.Wait()

	if len(status.Workers) != 1 || status.Workers[0].ActiveOrigin != "cdrama-study" {
		t.Fatalf("expected active_origin=cdrama-study, got %+v", status.Workers)
	}
	if len(status.Queue) != 1 || status.Queue[0].Origin != "manga-es-overlay" {
		t.Fatalf("expected queued origin=manga-es-overlay, got %+v", status.Queue)
	}

	uiResp, err := http.Get(ts.URL + "/pool/ui/")
	if err != nil || uiResp.StatusCode != 200 {
		t.Fatalf("GET /pool/ui/ failed: err=%v status=%v", err, uiResp)
	}
	uiResp.Body.Close()
}

func TestPool_RejectsMissingSessionID(t *testing.T) {
	w1 := newMockWorker([]string{"qwen4"}, "qwen4", nil)
	defer w1.server.Close()

	pool, err := NewPool(Config{
		Workers: []WorkerConfig{{Name: "qwen-worker", URL: w1.server.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.ProbeAll(context.Background())
	ts := httptest.NewServer(pool)
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", bytes.NewReader([]byte(`{"model":"qwen4"}`)))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got status %d want 400", resp.StatusCode)
	}
	var errBody struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&errBody)
	if errBody.Error.Message != "missing required header: X-Session-ID" {
		t.Fatalf("unexpected error message: %q", errBody.Error.Message)
	}
}

func TestPool_UpdateAntiStarvationSettings(t *testing.T) {
	w1 := newMockWorker([]string{"qwen4"}, "qwen4", nil)
	defer w1.server.Close()

	cfgPath := filepath.Join(t.TempDir(), "pool.yaml")
	initialYAML := "# keep this comment\nlisten: \"127.0.0.1:8080\"\nmaxStickyRequests: 5\nmaxWaitSeconds: 120\nworkers: []\n"
	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0644); err != nil {
		t.Fatal(err)
	}

	pool, err := NewPool(Config{
		MaxStickyRequests: 5,
		MaxWaitSeconds:    120,
		Workers:           []WorkerConfig{{Name: "qwen-worker", URL: w1.server.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.cfgPath = cfgPath
	ts := httptest.NewServer(pool)
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/pool/settings", "application/json",
		bytes.NewReader([]byte(`{"max_sticky_requests":-1,"max_wait_seconds":30}`)))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("negative setting got status %d want 400", resp.StatusCode)
	}

	resp, err = http.Post(ts.URL+"/pool/settings", "application/json",
		bytes.NewReader([]byte(`{"max_sticky_requests":2,"max_wait_seconds":45}`)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid setting got status %d want 200", resp.StatusCode)
	}

	var status struct {
		MaxStickyRequests int `json:"max_sticky_requests"`
		MaxWaitSeconds    int `json:"max_wait_seconds"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if status.MaxStickyRequests != 2 || status.MaxWaitSeconds != 45 {
		t.Fatalf("got %+v want {2 45}", status)
	}

	updated, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(updated)
	if !strings.Contains(text, "# keep this comment") {
		t.Fatalf("comment was lost:\n%s", text)
	}
	if !strings.Contains(text, "maxStickyRequests: 2") || !strings.Contains(text, "maxWaitSeconds: 45") {
		t.Fatalf("YAML values not updated:\n%s", text)
	}
}

func TestPool_ServesFaviconAndManifest(t *testing.T) {
	w := newMockWorker([]string{"qwen4"}, "qwen4", nil)
	defer w.server.Close()

	pool, err := NewPool(Config{
		Workers: []WorkerConfig{{Name: "worker-1", URL: w.server.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(pool)
	defer ts.Close()

	for _, tc := range []struct {
		path string
		want string
	}{
		{"/favicon.ico", "image/x-icon"},
		{"/pool/ui/favicon.svg", "image/svg+xml"},
		{"/pool/ui/favicon-96x96.png", "image/png"},
		{"/pool/ui/apple-touch-icon.png", "image/png"},
		{"/pool/ui/web-app-manifest-192x192.png", "image/png"},
		{"/pool/ui/web-app-manifest-512x512.png", "image/png"},
		{"/pool/ui/site.webmanifest", ""},
	} {
		resp, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatalf("%s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s got status %d want 200", tc.path, resp.StatusCode)
		}
		if tc.want != "" && !strings.Contains(resp.Header.Get("Content-Type"), tc.want) {
			t.Fatalf("%s got content-type %q want substring %q", tc.path, resp.Header.Get("Content-Type"), tc.want)
		}
	}
}
