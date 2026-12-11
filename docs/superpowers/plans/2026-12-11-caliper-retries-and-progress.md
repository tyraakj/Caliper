# Caliper Retries, Extended Timeouts & Live Progress Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add opt-in `--retries` / `--retry-max-backoff` handling with `Retry-After` backoff, separate retry/429 telemetry, and live `stderr` progress visibility across `run` and `compare`.

**Architecture:** Return typed `HTTPError` (with `Retry-After` parsing) from `internal/client` and `internal/provider`, tag interrupted SSE streams as retryable in `internal/streaming`, implement `WithRetries` wrapper and telemetry fields in `internal/benchmark`, aggregate retry stats in `internal/metrics`, surface retry metrics cleanly in `internal/report`, and wire CLI flags plus throttled `stderr` progress logging in `cmd/caliper/main.go`.

**Tech Stack:** Go (`go 1.22` compatibility, Go standard library only).

## Global Constraints

- Design contract: `docs/superpowers/specs/features/09-retries-and-progress.md`.
- Zero external dependencies (Go stdlib only).
- `--retries 0` remains default so v0.1 zero-retry guarantees stay intact unless requested.
- Never fold retry backoff sleeps into streaming `TTFT` or `Latency`; report retry count, `429` count, first-attempt success rate, and backoff separately alongside wall-clock throughput.
- Never log or print API keys.
- All automated tests run offline against local `httptest.Server` / deterministic fake `Requester`s.

---

### Task 1: Typed `HTTPError`, `Retry-After` Parsing & Interrupted Stream Classification

**Files:**
- Modify: `internal/client/cerebras.go`
- Modify: `internal/client/cerebras_test.go`
- Modify: `internal/provider/gemini.go`
- Modify: `internal/provider/provider_test.go`
- Modify: `internal/streaming/sse.go`

**Interfaces:**
- Produces (`internal/client`):
  - `type HTTPError struct { StatusCode int; Message string; RetryAfter time.Duration; RetryAfterSet bool }`
  - `(e *HTTPError) Error() string`, `Retryable() bool`, `RetryDelay() (time.Duration, bool)`, `HTTPStatusCode() int`
  - `func ParseRetryAfter(header string, now time.Time) (time.Duration, bool)`
  - `func NewHTTPError(resp *http.Response) *HTTPError`
- Produces (`internal/streaming`):
  - `var ErrInterruptedStream = errors.New("stream interrupted")` with retryable error wrapper (`Retryable() bool`).

- [ ] **Step 1: Add failing tests for `ParseRetryAfter`, `HTTPError`, and Gemini/Cerebras returning `HTTPError`**
- [ ] **Step 2: Run client and provider tests to verify failure**
- [ ] **Step 3: Implement `HTTPError`, `ParseRetryAfter`, `NewHTTPError` in `internal/client/cerebras.go`, wire into `GeminiProvider.StreamCompletion`, and tag interrupted SSE errors with `ErrInterruptedStream` in `internal/streaming/sse.go` + `internal/provider/gemini.go`**
- [ ] **Step 4: Run `go test -v ./internal/client/... ./internal/provider/... ./internal/streaming/...` to verify pass**

---

### Task 2: Retry Wrapper & Request Telemetry (`internal/benchmark`)

**Files:**
- Create: `internal/benchmark/retry.go`
- Create: `internal/benchmark/retry_test.go`
- Modify: `internal/benchmark/runner.go`
- Modify: `internal/benchmark/openloop.go`

**Interfaces:**
- Modifies `RequestResult` & `ScheduledRequestResult`:
  - `Attempts int`, `RateLimitHits int`, `BackoffDuration time.Duration`, `FirstAttemptSucceeded bool`
- Produces (`internal/benchmark`):
  - `type RetryConfig struct { MaxRetries int; BaseDelay time.Duration; MaxBackoff time.Duration; DisableJitter bool; OnRetry func(attempt int, delay time.Duration, err error) }`
  - `func WithRetries(cfg RetryConfig, reqFn Requester) Requester`
  - `func IsRetryableError(parentCtx context.Context, err error) bool`

- [ ] **Step 1: Write failing tests in `internal/benchmark/retry_test.go` covering 429 recovery, `Retry-After` honoring, `MaxBackoff` cap, non-retryable 400 fast-fail, per-attempt timeout retry, parent context cancellation during backoff, and open-loop forwarding of retry fields**
- [ ] **Step 2: Run `go test -v ./internal/benchmark/...` to verify failure**
- [ ] **Step 3: Implement `internal/benchmark/retry.go` and propagate retry telemetry fields in `openloop.go`**
- [ ] **Step 4: Run `go test -v ./internal/benchmark/...` to verify pass**

---

### Task 3: Metrics Aggregation & Terminal / JSON Comparison Reporting

**Files:**
- Modify: `internal/metrics/metrics.go`
- Modify: `internal/metrics/metrics_test.go`
- Modify: `internal/report/terminal.go`
- Modify: `internal/report/terminal_test.go`
- Modify: `internal/report/compare.go`
- Modify: `internal/report/compare_test.go`

**Interfaces:**
- Extends `metrics.LevelSummary`: `FirstAttemptSuccessful`, `FirstAttemptSuccessRate`, `TotalRetries`, `TotalRateLimitHits`, `TotalBackoffDuration`.
- Extends `report.RunMetadata`: `Retries`, `Timeout`, `Progress` (or keep `Retries` clean on `RunMetadata` and `CompareConfig`).
- Extends `report.CompareConfig`: `Retries int`, `RetryMaxBackoff string`.
- Extends `report.RequestRecord`: `Attempts`, `Retries`, `RateLimitHits`, `BackoffMs`, `FirstAttemptSucceeded`.

- [ ] **Step 1: Write failing tests for retry metrics aggregation and terminal/JSON comparison formatting with and without retries**
- [ ] **Step 2: Run `go test -v ./internal/metrics/... ./internal/report/...` to verify failure**
- [ ] **Step 3: Update `metrics.Summarize`, `report.Render`, and `report.RenderComparison` / `WriteComparisonJSON`**
- [ ] **Step 4: Run `go test -v ./internal/metrics/... ./internal/report/...` to verify pass**

---

### Task 4: CLI Flags (`--retries`, `--retry-max-backoff`), Live Progress & End-to-End Verification

**Files:**
- Modify: `cmd/caliper/main.go`
- Modify: `cmd/caliper/main_test.go`

- [ ] **Step 1: Write failing CLI tests for `--retries`, `--retry-max-backoff`, validation errors, mock `429` retry recovery through `caliper run` and `caliper compare`, and `stderr` progress output**
- [ ] **Step 2: Run `go test -v ./cmd/caliper/...` to verify failure**
- [ ] **Step 3: Implement `--retries`, `--retry-max-backoff`, requester wrapping in `makeRequester`, `CompareConfig` / `RequestRecord` fields, and `stderr` progress tracking wrapper in `cmd/caliper/main.go`**
- [ ] **Step 4: Run `go test -count=1 ./...` and `go vet ./...`, rebuild `caliper.exe`, and execute the live 200-request comparison (`--providers gemini,cerebras --concurrency 1,2 --requests 200 --timeout 2m --retries 6 --warmup 1 --runs 1 --output compare-200-results.json`)**
