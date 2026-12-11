# Spec 09 — Opt-In Retries, `Retry-After` Backoff & Live Progress

**Vertical Slice:** Resilient high-volume comparison & live execution visibility  
**Depends On:** [01-streaming-probe.md](01-streaming-probe.md) – [08-cross-provider-comparison.md](08-cross-provider-comparison.md)  
**Goal:** Support opt-in bounded retries with `Retry-After` / exponential backoff, surface honest throttling and retry telemetry separately from streaming latency, and emit concise live progress during multi-request runs.

---

## 1. Objective

Caliper v0.1 disabled retries (`--retries` did not exist) so errors would never be masked. When running larger live workloads (for example, `200` requests per concurrency phase across Gemini and Cerebras), short-window provider throttling (`HTTP 429`) causes immediate failures even when raising `--timeout`.

This slice adds explicit, opt-in retry handling without compromising measurement integrity:

- Default behavior stays strict zero-retry (`--retries 0`).
- Enabling `--retries N` retries only transient errors (`HTTP 429`, `5xx`, per-attempt timeouts, and transient stream/network drops).
- Streaming `TTFT` and `E2E` continue measuring the final successful attempt, while first-attempt success rate, retry counts, `429` hits, and total backoff wait are reported explicitly alongside wall-clock phase duration and throughput.

---

## 2. CLI Flags

Add to both `caliper run` and `caliper compare`:

- `--retries` (`int`, default `0`): maximum retry attempts after an initial failure (`1 + retries` total attempts max; must be `>= 0`).
- `--retry-max-backoff` (`duration`, default `60s`): upper bound on per-retry sleep delay (must be `> 0`).
- `--timeout` (`duration`, default `60s`): remains the per-attempt timeout (`context.WithTimeout` applied to each individual attempt, not the sum of all retry waits).

---

## 3. Typed Errors & Retry Classification

Add in `internal/client`:

- `HTTPError` holding `StatusCode int`, `Message string`, `RetryAfter time.Duration`, and `RetryAfterSet bool`.
  - `Error() string` formats identically as `"HTTP %d: %s"`.
  - `Retryable() bool` returns `true` for `429` and `500..599`, and `false` for `4xx` client errors (`400`, `401`, `403`, `404`, `422`, etc.).
  - `RetryDelay() (time.Duration, bool)` returns `RetryAfter, RetryAfterSet`.
  - `HTTPStatusCode() int` returns `StatusCode`.
- `ParseRetryAfter(header string, now time.Time) (time.Duration, bool)` supporting non-negative integer delay seconds and HTTP-date (`http.ParseTime`), clamping negative intervals to `0`.
- `NewHTTPError(resp *http.Response) *HTTPError` shared by `CerebrasClient.CompleteStream` and `GeminiProvider.StreamCompletion`.

Add in `internal/streaming`:

- Exported sentinel / wrapper for interrupted SSE streams (`ErrInterruptedStream`) returning `Retryable() bool = true` so truncated SSE responses before `[DONE]` or `finishReason` classify cleanly without changing error text substrings.

Non-retryable errors:

- Parent benchmark `ctx` cancellation (`SIGINT` / `SIGTERM`).
- Non-429 `4xx` HTTP responses.
- Blocked prompt responses or deterministic payload decode errors.

---

## 4. Retry Engine & Backoff

Add `internal/benchmark/retry.go`:

- `RetryConfig{ MaxRetries int, BaseDelay time.Duration, MaxBackoff time.Duration, Jitter bool, OnRetry func(attempt int, delay time.Duration, err error) }`.
- `WithRetries(cfg RetryConfig, reqFn Requester) Requester` wraps any `Requester` cleanly for both closed-loop and open-loop runners.
- Delay between attempt `k` (1-based) and `k+1`:
  - Base exponential wait `BaseDelay << (k - 1)` (default `BaseDelay = 1s`) with bounded positive jitter (e.g., `0–25%`), overridden when server `Retry-After` is larger.
  - Clamped to `MaxBackoff`.
  - Sleep aborts immediately if parent `ctx.Done()` fires.
- Populates telemetry fields on `RequestResult`:
  - `Attempts int`
  - `RateLimitHits int` (total `HTTP 429` responses observed across attempts)
  - `BackoffDuration time.Duration`
  - `FirstAttemptSucceeded bool`

---

## 5. Metrics, Reports & Live Progress

- Extend `metrics.LevelSummary` with:
  - `FirstAttemptSuccessful int`
  - `FirstAttemptSuccessRate float64`
  - `TotalRetries int`
  - `TotalRateLimitHits int`
  - `TotalBackoffDuration time.Duration`
- Backward-compatibility for `RequestResult` values with `Attempts == 0` (direct unit tests): treated as `1` executed attempt with `FirstAttemptSucceeded = (Err == nil)`.
- Extend `report.CompareConfig` (`retries`, `retry_max_backoff`, `timeout`) and `report.RequestRecord` (`attempts`, `retries`, `rate_limit_hits`, `backoff_ms`, `first_attempt_succeeded` with `omitempty` where zero/default or clean bool).
- Terminal reports (`Render`, `RenderComparison`) keep output concise when zero retries are configured and zero retries occurred; when `Retries > 0` or `TotalRetries > 0` or `TotalRateLimitHits > 0`, display:
  - `First-attempt success`
  - `Retries (429 hits)`
  - `Total backoff`
- During live `run` and `compare` CLI runs (`executeClosedLoopRun`, `executeCompare`), emit periodic progress status updates to `stderr` (never `stdout`) reporting provider, phase, completed/total requests, retry count, and `429` count.

---

## 6. Verification & Acceptance Criteria

- Unit tests cover:
  - `ParseRetryAfter` (seconds, HTTP-date, negative clamp, invalid) and `HTTPError` retryability.
  - `WithRetries` retry success on `429`/`5xx`/per-attempt timeout, fast-fail on `400`, parent `ctx` cancellation during sleep, `Retry-After` honoring + cap, and accurate `Attempts`/`RateLimitHits`/`BackoffDuration`/`FirstAttemptSucceeded`.
  - `metrics.Summarize` retry aggregation alongside zero-retry backward compatibility.
  - `report.Render` and `report.RenderComparison` + JSON persistence with retry metadata.
  - End-to-end `runCLI` tests with a mock `httptest.Server` returning initial `429` + `Retry-After` headers before streaming `200 OK`.
- Full test suite `go test -count=1 ./...` and `go vet ./...` pass offline.
- Rebuilt `caliper.exe` runs `compare --providers gemini,cerebras --concurrency 1,2 --requests 200 --timeout 2m --retries 6 --warmup 1 --runs 1 --output compare-200-results.json` live against Cerebras and Gemini.
