package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestTelemetryStore_RecordAndQueryRange(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "pool_telemetry.db")
	store, err := openTelemetryStore(dbPath)
	if err != nil {
		t.Fatalf("openTelemetryStore: %v", err)
	}
	defer store.Close()

	now := time.Date(2026, 12, 29, 23, 0, 0, 0, time.UTC)
	ttfb1 := 0.42
	pt1, ct1, tt1 := 120, 45, 165
	tps1 := 32.5

	events := []poolEvent{
		{
			ID:                   1,
			Attempt:              1,
			Worker:               "qwen-worker",
			Model:                "qwen4",
			Origin:               "cdrama-study",
			Endpoint:             "/v1/chat/completions",
			HTTPMethod:           "POST",
			ColdLoad:             true,
			QueueDepthAtEnqueue:  0,
			ActiveWorkersAtStart: 1,
			EnqueuedAt:           now.Add(-5 * 24 * time.Hour).Format(time.RFC3339Nano),
			StartedAt:            now.Add(-5 * 24 * time.Hour).Format(time.RFC3339Nano),
			EndedAt:              now.Add(-5*24*time.Hour + 10*time.Second).Format(time.RFC3339Nano),
			StartedAtMs:          now.Add(-5 * 24 * time.Hour).UnixMilli(),
			EndedAtMs:            now.Add(-5*24*time.Hour + 10*time.Second).UnixMilli(),
			WaitSec:              0,
			TTFBSec:              &ttfb1,
			RunSec:               10,
			TotalSec:             10,
			HTTPStatus:           200,
			Status:               "ok",
			ReqBytes:             1024,
			RespBytes:            2048,
			PromptTokens:         &pt1,
			CompletionTokens:     &ct1,
			TotalTokens:          &tt1,
			TokensPerSec:         &tps1,
		},
		{
			ID:                   2,
			Attempt:              1,
			Worker:               "local-pc",
			Model:                "ltx25-msr",
			PrevModel:            "qwen4",
			Origin:               "cdrama-study",
			Endpoint:             "/v1/chat/completions",
			HTTPMethod:           "POST",
			Swap:                 true,
			QueueDepthAtEnqueue:  2,
			ActiveWorkersAtStart: 2,
			EnqueuedAt:           now.Add(-30*time.Minute - 5*time.Second).Format(time.RFC3339Nano),
			StartedAt:            now.Add(-30 * time.Minute).Format(time.RFC3339Nano),
			EndedAt:              now.Add(-30*time.Minute + 20*time.Second).Format(time.RFC3339Nano),
			StartedAtMs:          now.Add(-30 * time.Minute).UnixMilli(),
			EndedAtMs:            now.Add(-30*time.Minute + 20*time.Second).UnixMilli(),
			WaitSec:              5,
			RunSec:               20,
			TotalSec:             25,
			HTTPStatus:           200,
			Status:               "ok",
			ReqBytes:             4096,
			RespBytes:            512,
		},
	}

	ctx := context.Background()
	for _, ev := range events {
		if err := store.RecordRequest(ctx, ev); err != nil {
			t.Fatalf("RecordRequest(%d): %v", ev.ID, err)
		}
	}

	if err := store.RecordWorkerState(ctx, workerStateEvent{
		TS:          now.Add(-10 * time.Minute),
		Worker:      "qwen-worker",
		EventType:   "healthy",
		Healthy:     true,
		LoadedModel: "qwen4",
	}); err != nil {
		t.Fatalf("RecordWorkerState: %v", err)
	}

	got1h, err := store.QueryRange(ctx, now.Add(-time.Hour).UnixMilli(), now.UnixMilli())
	if err != nil {
		t.Fatalf("QueryRange(1h): %v", err)
	}
	if len(got1h) != 1 || got1h[0].ID != 2 || !got1h[0].Swap || got1h[0].QueueDepthAtEnqueue != 2 {
		t.Fatalf("unexpected 1h results: %+v", got1h)
	}

	got1w, err := store.QueryRange(ctx, now.Add(-7*24*time.Hour).UnixMilli(), now.UnixMilli())
	if err != nil {
		t.Fatalf("QueryRange(1w): %v", err)
	}
	if len(got1w) != 2 {
		t.Fatalf("got %d rows for 1w, want 2", len(got1w))
	}
	if got1w[0].PromptTokens == nil || *got1w[0].PromptTokens != 120 || got1w[0].TTFBSec == nil || *got1w[0].TTFBSec != 0.42 {
		t.Fatalf("expected token/TTFB fields preserved, got %+v", got1w[0])
	}
}

func TestPool_TelemetryEndpointAndUsageCapture(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"qwen4","status":{"value":"ready"}}]}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id":"chatcmpl-1",
			"model":"qwen4",
			"usage":{"prompt_tokens":80,"completion_tokens":40,"total_tokens":120},
			"timings":{"predicted_per_second":44.2}
		}`))
	}))
	defer srv.Close()

	store, err := openTelemetryStore(filepath.Join(t.TempDir(), "telemetry.db"))
	if err != nil {
		t.Fatalf("openTelemetryStore: %v", err)
	}
	defer store.Close()

	pool, err := NewPool(Config{
		Workers: []WorkerConfig{{Name: "qwen-worker", URL: srv.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.store = store
	pool.ProbeAll(context.Background())

	ts := httptest.NewServer(pool)
	defer ts.Close()

	payload, _ := json.Marshal(map[string]any{"model": "qwen4"})
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-ID", "analytics-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got HTTP %d, want 200", resp.StatusCode)
	}

	telResp, err := http.Get(ts.URL + "/pool/telemetry?range=1h")
	if err != nil {
		t.Fatalf("GET /pool/telemetry failed: %v", err)
	}
	defer telResp.Body.Close()
	if telResp.StatusCode != http.StatusOK {
		t.Fatalf("telemetry HTTP %d, want 200", telResp.StatusCode)
	}

	var parsed struct {
		FromMs  int64       `json:"from_ms"`
		ToMs    int64       `json:"to_ms"`
		Events  []poolEvent `json:"events"`
		Metrics struct {
			TotalRequests         int `json:"total_requests"`
			WarmHits              int `json:"warm_hits"`
			TotalPromptTokens     int `json:"total_prompt_tokens"`
			TotalCompletionTokens int `json:"total_completion_tokens"`
		} `json:"metrics"`
	}
	if err := json.NewDecoder(telResp.Body).Decode(&parsed); err != nil {
		t.Fatalf("decode telemetry: %v", err)
	}
	if len(parsed.Events) != 1 {
		t.Fatalf("got %d telemetry events, want 1", len(parsed.Events))
	}
	ev := parsed.Events[0]
	if ev.Origin != "analytics-test" || ev.Endpoint != "/v1/chat/completions" || ev.HTTPStatus != 200 {
		t.Fatalf("unexpected event fields: %+v", ev)
	}
	if ev.PromptTokens == nil || *ev.PromptTokens != 80 || ev.CompletionTokens == nil || *ev.CompletionTokens != 40 {
		t.Fatalf("expected captured token usage, got %+v", ev)
	}
	if ev.TokensPerSec == nil || *ev.TokensPerSec != 44.2 {
		t.Fatalf("expected tokens_per_sec=44.2, got %+v", ev.TokensPerSec)
	}
	if parsed.Metrics.TotalRequests != 1 || parsed.Metrics.WarmHits != 1 || parsed.Metrics.TotalPromptTokens != 80 || parsed.Metrics.TotalCompletionTokens != 40 {
		t.Fatalf("unexpected aggregated metrics: %+v", parsed.Metrics)
	}

	badResp, err := http.Get(ts.URL + "/pool/telemetry?range=invalid")
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid range HTTP %d, want 400", badResp.StatusCode)
	}
}
