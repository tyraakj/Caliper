# Spec 03 — Metrics Aggregation, Throughput & Explicit ITL Limitation

**Vertical Slice:** Feature 3 of Caliper v0.1  
**Depends On:** [02-concurrent-scaling.md](02-concurrent-scaling.md)  
**Goal:** Compute honest per-phase statistics from raw `PhaseResult` measurements: success/error counts, success rate, nearest-rank latency percentiles (`Min`, `Avg`, `p50`, `p95`, `Max`), phase-duration throughput, conditional completion token stats, and explicit ITL unavailability.

---

## 1. User-Facing Behavior
For every completed concurrency level or phase, `caliper` computes:
- Request totals (`TotalRequests`, `Attempted`, `Successful`, `Failed`, `Skipped`, `SuccessRate`) and full `Errors` list
- `TTFT` and `EndToEnd` stats (`Min`, `Average`, `p50`, `p95`, `Max`) across **successful requests only**
- **Request throughput:** `Successful / PhaseDuration` (`req/s`)
- **Completion token throughput & average completion tokens per request:** computed strictly from API-returned `usage.completion_tokens` over `PhaseDuration` when present, with explicit usage coverage (`UsageCount / Successful` successful requests) when partial; marked unavailable otherwise
- **ITL:** explicitly marked unavailable because SSE events do not guarantee token-level boundaries

---

## 2. Files Owned by This Slice
- `internal/metrics/metrics.go` + `internal/metrics/metrics_test.go`
- `cmd/caliper/main.go` (wires `metrics.SummarizeAll(phaseResults)`)

---

## 3. Technical Specification

### 3.1 Summary Model (`internal/metrics/metrics.go`)
- `LatencyStats{HasStats bool, SampleCount int, Min, Average, P50, P95, Max time.Duration}`
- `LevelSummary`:
  - `PhaseName`, `Concurrency`, `PeakInFlight`, `Duration` (overall wall-clock phase duration)
  - `TotalRequests`, `Attempted` (`Successful + Failed`), `Successful`, `Failed`, `Skipped`, `SuccessRate` (`float64(Successful) / float64(Attempted)` when `Attempted > 0`)
  - `RequestThroughput`, `HasRequestThroughput` (`float64(Successful) / Duration.Seconds()` when `Duration > 0`)
  - `TTFT`, `EndToEnd` (`LatencyStats`)
  - `ITLAvailable` (always `false` in v0.1)
  - `HasUsage`, `UsageCount`, `TotalCompletionTokens`, `AvgCompletionTokens`, `CompletionTokenThroughput`, `HasCompletionTokenThroughput`
  - `Errors []string` (preserves every failed dispatched request's error message; skipped unstarted requests are counted in `Skipped` rather than inflated as failed server calls)

### 3.2 Aggregation Rules
- **Failure & skip exclusion:** Only requests with `!Skipped && Err == nil` contribute samples to `TTFT` and `EndToEnd` statistics. If `Successful == 0`, `HasStats = false`. Cancelled unstarted requests (`Skipped == true`) increment `Skipped` and are excluded from `Attempted` and `Errors` so cancellation never misreports unstarted slots as backend failures.
- **Nearest-rank percentiles:** Sort ascending; `rank := int(math.Ceil((p / 100.0) * float64(n)))`; `idx := clamp(rank - 1, 0, n-1)`. Reported percentiles always reflect real observed durations.
- **Overall phase duration for throughput:** Both `RequestThroughput` and `CompletionTokenThroughput` divide by `phase.Duration.Seconds()`, never by the sum of request latencies.
- **Token honesty & partial usage coverage:** `HasUsage` is `true` only if `UsageCount > 0`. `AvgCompletionTokens` divides `TotalCompletionTokens` by `UsageCount` (the reporting requests, not all `Successful` requests), and `UsageCount / Successful` coverage is tracked explicitly so partial usage (e.g., 5/8 successful requests) is never implied to cover all successful requests. When `UsageCount == 0`, token metrics and token throughput remain unavailable.
- **ITL honesty:** `ITLAvailable` is explicitly `false`; SSE chunk timing intervals are never labeled as token-level ITL.

---

## 4. Verification & Acceptance Criteria
- `go test -v ./internal/metrics/...` passes:
  - Nearest-rank `Min`, `Average`, `p50`, `p95`, `Max` on unsorted samples.
  - Failed requests excluded from latency statistics and captured in `Failed` + `Errors`.
  - All-failed phase produces `HasStats == false`, `SuccessRate == 0`, `RequestThroughput == 0`.
  - Cancelled phase with skipped slots reports accurate `Attempted`, `Skipped`, and `SuccessRate`.
  - `RequestThroughput` and `CompletionTokenThroughput` verified against overall concurrent `Duration` (not sum of request latencies).
  - Partial usage coverage (e.g., 5/8 successful requests returning usage) preserves `UsageCount = 5`, averages across 5, and computes throughput from reported tokens.
  - Missing `usage` keeps `HasUsage == false` and `HasCompletionTokenThroughput == false`.
  - `ITLAvailable == false` always holds.
