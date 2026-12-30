package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type telemetryStore struct {
	write *sql.DB
	read  *sql.DB
}

type workerStateEvent struct {
	TS          time.Time
	Worker      string
	EventType   string
	Healthy     bool
	Paused      bool
	LoadedModel string
	Detail      string
}

const telemetrySchemaSQL = `
CREATE TABLE IF NOT EXISTS pool_requests (
	id                      INTEGER PRIMARY KEY AUTOINCREMENT,
	req_id                  INTEGER NOT NULL,
	attempt                 INTEGER NOT NULL DEFAULT 1,
	worker                  TEXT    NOT NULL,
	model                   TEXT    NOT NULL,
	prev_model              TEXT    NOT NULL DEFAULT '',
	origin                  TEXT    NOT NULL DEFAULT '',
	endpoint                TEXT    NOT NULL DEFAULT '',
	http_method             TEXT    NOT NULL DEFAULT '',
	is_stream               INTEGER NOT NULL DEFAULT 0,
	swap                    INTEGER NOT NULL DEFAULT 0,
	cold_load               INTEGER NOT NULL DEFAULT 0,
	warm_hit                INTEGER NOT NULL DEFAULT 0,
	queue_depth_at_enqueue  INTEGER NOT NULL DEFAULT 0,
	active_workers_at_start INTEGER NOT NULL DEFAULT 0,
	enqueued_at             TEXT    NOT NULL,
	started_at              TEXT    NOT NULL,
	ended_at                TEXT    NOT NULL,
	started_at_ms           INTEGER NOT NULL,
	ended_at_ms             INTEGER NOT NULL,
	wait_sec                REAL    NOT NULL DEFAULT 0,
	ttfb_sec                REAL,
	run_sec                 REAL    NOT NULL DEFAULT 0,
	total_sec               REAL    NOT NULL DEFAULT 0,
	http_status             INTEGER NOT NULL DEFAULT 0,
	status                  TEXT    NOT NULL,
	error_msg               TEXT    NOT NULL DEFAULT '',
	req_bytes               INTEGER NOT NULL DEFAULT 0,
	resp_bytes              INTEGER NOT NULL DEFAULT 0,
	prompt_tokens           INTEGER,
	completion_tokens       INTEGER,
	total_tokens            INTEGER,
	tokens_per_sec          REAL
);

CREATE INDEX IF NOT EXISTS idx_pool_requests_started_ms ON pool_requests(started_at_ms);
CREATE INDEX IF NOT EXISTS idx_pool_requests_ended_ms ON pool_requests(ended_at_ms);
CREATE INDEX IF NOT EXISTS idx_pool_requests_worker_started ON pool_requests(worker, started_at_ms);
CREATE INDEX IF NOT EXISTS idx_pool_requests_model_started ON pool_requests(model, started_at_ms);
CREATE INDEX IF NOT EXISTS idx_pool_requests_origin_started ON pool_requests(origin, started_at_ms);

CREATE TABLE IF NOT EXISTS worker_state_events (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	ts           TEXT    NOT NULL,
	ts_ms        INTEGER NOT NULL,
	worker       TEXT    NOT NULL,
	event_type   TEXT    NOT NULL,
	healthy      INTEGER NOT NULL DEFAULT 0,
	paused       INTEGER NOT NULL DEFAULT 0,
	loaded_model TEXT    NOT NULL DEFAULT '',
	detail       TEXT    NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_worker_state_events_ts_ms ON worker_state_events(ts_ms);
CREATE INDEX IF NOT EXISTS idx_worker_state_events_worker_ts ON worker_state_events(worker, ts_ms);
`

func openTelemetryStore(path string) (*telemetryStore, error) {
	dsn := strings.TrimSpace(path)
	diskFile := dsn != "" && dsn != ":memory:"
	if !diskFile {
		dsn = ":memory:"
	} else {
		if dir := filepath.Dir(dsn); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0755); err != nil {
				return nil, fmt.Errorf("create telemetry db dir: %w", err)
			}
		}
	}

	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	baseDSN := dsn + sep + "_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"

	writeDB, err := sql.Open("sqlite", baseDSN)
	if err != nil {
		return nil, fmt.Errorf("open telemetry sqlite: %w", err)
	}
	writeDB.SetMaxOpenConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if diskFile {
		var mode string
		if err := writeDB.QueryRowContext(ctx, `PRAGMA journal_mode = WAL`).Scan(&mode); err != nil {
			writeDB.Close()
			return nil, fmt.Errorf("enable telemetry WAL mode: %w", err)
		}
	}

	if _, err := writeDB.ExecContext(ctx, telemetrySchemaSQL); err != nil {
		writeDB.Close()
		return nil, fmt.Errorf("init telemetry schema: %w", err)
	}

	if !diskFile {
		return &telemetryStore{write: writeDB, read: writeDB}, nil
	}

	readDB, err := sql.Open("sqlite", baseDSN+"&_pragma=query_only(1)")
	if err != nil {
		writeDB.Close()
		return nil, fmt.Errorf("open telemetry sqlite readers: %w", err)
	}
	readDB.SetMaxOpenConns(4)
	readDB.SetMaxIdleConns(4)

	return &telemetryStore{write: writeDB, read: readDB}, nil
}

func (s *telemetryStore) Close() error {
	if s == nil {
		return nil
	}
	if s.read == s.write {
		if s.write == nil {
			return nil
		}
		return s.write.Close()
	}
	return errors.Join(s.read.Close(), s.write.Close())
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullableFloat(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

func nullableInt(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

func (s *telemetryStore) RecordRequest(ctx context.Context, ev poolEvent) error {
	if s == nil || s.write == nil {
		return nil
	}
	const q = `
INSERT INTO pool_requests (
	req_id, attempt, worker, model, prev_model, origin, endpoint, http_method,
	is_stream, swap, cold_load, warm_hit, queue_depth_at_enqueue, active_workers_at_start,
	enqueued_at, started_at, ended_at, started_at_ms, ended_at_ms,
	wait_sec, ttfb_sec, run_sec, total_sec, http_status, status, error_msg,
	req_bytes, resp_bytes, prompt_tokens, completion_tokens, total_tokens, tokens_per_sec
) VALUES (
	?, ?, ?, ?, ?, ?, ?, ?,
	?, ?, ?, ?, ?, ?,
	?, ?, ?, ?, ?,
	?, ?, ?, ?, ?, ?, ?,
	?, ?, ?, ?, ?, ?
)`
	attempt := ev.Attempt
	if attempt <= 0 {
		attempt = 1
	}
	warmHit := !ev.Swap && !ev.ColdLoad
	_, err := s.write.ExecContext(ctx, q,
		ev.ID, attempt, ev.Worker, ev.Model, ev.PrevModel, ev.Origin, ev.Endpoint, ev.HTTPMethod,
		boolToInt(ev.IsStream), boolToInt(ev.Swap), boolToInt(ev.ColdLoad), boolToInt(warmHit),
		ev.QueueDepthAtEnqueue, ev.ActiveWorkersAtStart,
		ev.EnqueuedAt, ev.StartedAt, ev.EndedAt, ev.StartedAtMs, ev.EndedAtMs,
		ev.WaitSec, nullableFloat(ev.TTFBSec), ev.RunSec, ev.TotalSec, ev.HTTPStatus, ev.Status, ev.ErrorMsg,
		ev.ReqBytes, ev.RespBytes,
		nullableInt(ev.PromptTokens), nullableInt(ev.CompletionTokens), nullableInt(ev.TotalTokens),
		nullableFloat(ev.TokensPerSec),
	)
	return err
}

func (s *telemetryStore) RecordWorkerState(ctx context.Context, ev workerStateEvent) error {
	if s == nil || s.write == nil {
		return nil
	}
	ts := ev.TS.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	const q = `
INSERT INTO worker_state_events (
	ts, ts_ms, worker, event_type, healthy, paused, loaded_model, detail
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := s.write.ExecContext(ctx, q,
		ts.Format(time.RFC3339Nano), ts.UnixMilli(),
		ev.Worker, ev.EventType, boolToInt(ev.Healthy), boolToInt(ev.Paused),
		ev.LoadedModel, ev.Detail,
	)
	return err
}

func (s *telemetryStore) QueryRange(ctx context.Context, fromMs, toMs int64) ([]poolEvent, error) {
	if s == nil || s.read == nil {
		return nil, nil
	}
	const q = `
SELECT
	req_id, attempt, worker, model, prev_model, origin, endpoint, http_method,
	is_stream, swap, cold_load, queue_depth_at_enqueue, active_workers_at_start,
	enqueued_at, started_at, ended_at, started_at_ms, ended_at_ms,
	wait_sec, ttfb_sec, run_sec, total_sec, http_status, status, error_msg,
	req_bytes, resp_bytes, prompt_tokens, completion_tokens, total_tokens, tokens_per_sec
FROM pool_requests
WHERE ended_at_ms >= ? AND started_at_ms <= ?
ORDER BY started_at_ms ASC, id ASC`

	rows, err := s.read.QueryContext(ctx, q, fromMs, toMs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]poolEvent, 0, 128)
	for rows.Next() {
		var (
			ev            poolEvent
			isStream      int
			swap          int
			coldLoad      int
			ttfb          sql.NullFloat64
			promptTok     sql.NullInt64
			completionTok sql.NullInt64
			totalTok      sql.NullInt64
			tps           sql.NullFloat64
		)
		if err := rows.Scan(
			&ev.ID, &ev.Attempt, &ev.Worker, &ev.Model, &ev.PrevModel, &ev.Origin, &ev.Endpoint, &ev.HTTPMethod,
			&isStream, &swap, &coldLoad, &ev.QueueDepthAtEnqueue, &ev.ActiveWorkersAtStart,
			&ev.EnqueuedAt, &ev.StartedAt, &ev.EndedAt, &ev.StartedAtMs, &ev.EndedAtMs,
			&ev.WaitSec, &ttfb, &ev.RunSec, &ev.TotalSec, &ev.HTTPStatus, &ev.Status, &ev.ErrorMsg,
			&ev.ReqBytes, &ev.RespBytes, &promptTok, &completionTok, &totalTok, &tps,
		); err != nil {
			return nil, err
		}
		ev.IsStream = isStream != 0
		ev.Swap = swap != 0
		ev.ColdLoad = coldLoad != 0
		if ttfb.Valid {
			v := ttfb.Float64
			ev.TTFBSec = &v
		}
		if promptTok.Valid {
			v := int(promptTok.Int64)
			ev.PromptTokens = &v
		}
		if completionTok.Valid {
			v := int(completionTok.Int64)
			ev.CompletionTokens = &v
		}
		if totalTok.Valid {
			v := int(totalTok.Int64)
			ev.TotalTokens = &v
		}
		if tps.Valid {
			v := tps.Float64
			ev.TokensPerSec = &v
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

type workerMetrics struct {
	Requests       int     `json:"requests"`
	WarmHits       int     `json:"warm_hits"`
	Swaps          int     `json:"swaps"`
	BusySec        float64 `json:"busy_sec"`
	WaitSec        float64 `json:"wait_sec"`
	UtilizationPct float64 `json:"utilization_pct"`
}

func computeMetrics(events []poolEvent, workerNames []string, windowSec float64) map[string]any {
	perWorker := make(map[string]workerMetrics, len(workerNames))
	for _, name := range workerNames {
		perWorker[name] = workerMetrics{}
	}

	var totalWait, maxWait, totalRun, totalTTFB float64
	warmHits, coldLoads, swaps, errCount, ttfbCount := 0, 0, 0, 0, 0
	totalPromptTokens, totalCompletionTokens := 0, 0

	for _, ev := range events {
		totalWait += ev.WaitSec
		totalRun += ev.RunSec
		if ev.WaitSec > maxWait {
			maxWait = ev.WaitSec
		}
		if ev.TTFBSec != nil {
			totalTTFB += *ev.TTFBSec
			ttfbCount++
		}
		if ev.PromptTokens != nil {
			totalPromptTokens += *ev.PromptTokens
		}
		if ev.CompletionTokens != nil {
			totalCompletionTokens += *ev.CompletionTokens
		}
		if ev.Status == "error" || ev.Status == "failover" {
			errCount++
		}
		wm := perWorker[ev.Worker]
		wm.Requests++
		wm.BusySec = round2(wm.BusySec + ev.RunSec)
		wm.WaitSec = round2(wm.WaitSec + ev.WaitSec)
		if ev.Swap {
			swaps++
			wm.Swaps++
		} else if ev.ColdLoad {
			coldLoads++
		} else {
			warmHits++
			wm.WarmHits++
		}
		perWorker[ev.Worker] = wm
	}

	if windowSec > 0 {
		for name, wm := range perWorker {
			pct := (wm.BusySec / windowSec) * 100
			if pct > 100 {
				pct = 100
			}
			wm.UtilizationPct = round2(pct)
			perWorker[name] = wm
		}
	}

	totalReq := len(events)
	avgWait, avgRun, avgTTFB, swapRate := 0.0, 0.0, 0.0, 0.0
	if totalReq > 0 {
		avgWait = round2(totalWait / float64(totalReq))
		avgRun = round2(totalRun / float64(totalReq))
		swapRate = round2((float64(swaps) / float64(totalReq)) * 100)
	}
	if ttfbCount > 0 {
		avgTTFB = round2(totalTTFB / float64(ttfbCount))
	}

	return map[string]any{
		"total_requests":          totalReq,
		"warm_hits":               warmHits,
		"cold_loads":              coldLoads,
		"swaps":                   swaps,
		"errors":                  errCount,
		"avg_wait_sec":            avgWait,
		"max_wait_sec":            round2(maxWait),
		"avg_run_sec":             avgRun,
		"avg_ttfb_sec":            avgTTFB,
		"swap_rate_pct":           swapRate,
		"total_prompt_tokens":     totalPromptTokens,
		"total_completion_tokens": totalCompletionTokens,
		"per_worker":              perWorker,
	}
}

func parseTelemetryRange(raw string) (time.Duration, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "1h":
		return time.Hour, true
	case "4h":
		return 4 * time.Hour, true
	case "12h":
		return 12 * time.Hour, true
	case "1d", "24h":
		return 24 * time.Hour, true
	case "3d":
		return 72 * time.Hour, true
	case "1w", "7d":
		return 7 * 24 * time.Hour, true
	default:
		return 0, false
	}
}
