# Spec 02 — Controlled Concurrency & Sequential Scaling Runner

**Vertical Slice:** Feature 2 of Caliper v0.1  
**Depends On:** [01-streaming-probe.md](01-streaming-probe.md)  
**Goal:** Execute multiple requests per concurrency level across sequential scaling levels (`1 -> 2 -> 4`) with bounded in-flight concurrency, monotonic wall-clock phase duration, and zero automatic retries.

---

## 1. User-Facing Behavior
Running `caliper run --concurrency 1,2,4 --requests 3 --max-tokens 128` executes each concurrency level one after another (`1`, then `2`, then `4`), running `3` requests per level with at most `c` in-flight requests simultaneously, never retrying failed requests.

---

## 2. Files Owned by This Slice
- `internal/benchmark/runner.go` + `internal/benchmark/runner_test.go`
- `cmd/caliper/main.go` + `cmd/caliper/main_test.go` (adds `--concurrency` and `--requests` flags, phase builder, and `benchmark.Run` wiring; tunes `WithMaxIdleConnsPerHost(max(100, maxConcurrency))`)

---

## 3. Technical Specification

### 3.1 CLI Flags (`cmd/caliper/main.go`)
- `--concurrency` (`string`, default `"1,2,4"`): comma-separated list of positive integers. Empty tokens, empty list, or values `<= 0` fail validation with exit code `1`.
- `--requests` (`int`, default `3`): requests executed per concurrency level (`> 0`).

### 3.2 Benchmark Runner (`internal/benchmark/runner.go`)
- Defines `PhaseSpec{Name string, Concurrency int, Requests int}`, `RequestResult{TTFT time.Duration, Latency time.Duration, CompletionTokens int, HasCompletionTokens bool, Skipped bool, Err error}`, `PhaseResult{Phase PhaseSpec, Duration time.Duration, PeakInFlight int, Results []RequestResult}`, and `Requester func(ctx context.Context) RequestResult`.
- Validates that `phases` is non-empty, `reqFn != nil`, and each phase has non-empty `Name`, `Concurrency > 0`, and `Requests > 0`.
- Runs phases **sequentially** — all requests in phase `k` complete before phase `k+1` begins.
- Inside `runPhase`:
  - Pre-allocates `results := make([]RequestResult, phase.Requests)` so workers write directly to `results[idx]` with zero lock contention.
  - Uses an atomic request index (`nextIdx atomic.Int64`) across `min(phase.Concurrency, phase.Requests)` worker goroutines and tracks `PeakInFlight` atomically (`inFlight` / `peakInFlight`) to record achieved concurrency alongside configured concurrency.
  - **Clean cancellation:** Workers check `ctx.Err()` *before* claiming/dispatching each request. Requests already in flight receive the cancelled `ctx`; unstarted requests are **never dispatched** (`reqFn` is not called) and remaining unstarted slots are explicitly marked `Skipped: true, Err: ctx.Err()` after workers exit so totals never hide or misclassify cancelled work.
  - Captures `phaseStart := time.Now()` immediately before launching workers and records `Duration: time.Since(phaseStart)` after `wg.Wait()` finishes — giving overall wall-clock phase duration (never summed from individual request latencies).
  - Performs **zero automatic retries** on errors.

---

## 4. Verification & Acceptance Criteria
- `go test -v ./internal/benchmark/... ./cmd/caliper/...` passes:
  - Atomic in-flight counter never exceeds `phase.Concurrency` and reaches concurrency `c` when `Requests >= c`.
  - Sequential phase ordering guarantees phase `k` completes before phase `k+1` starts.
  - Wall-clock `PhaseResult.Duration` reflects concurrent execution rather than sum of individual latencies.
  - Failures are recorded once in `RequestResult.Err` with zero retries.
  - `Requests < Concurrency` executes exact `Requests` count.
  - Cancelling `ctx` mid-phase cancels in-flight requests, prevents unstarted requests from invoking `reqFn`, and marks unstarted slots as `Skipped: true` with `ctx.Err()`.
