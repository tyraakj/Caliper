# Spec 06 — Open-Loop Traffic Generation & Workload Scheduling

**Vertical Slice:** Feature 6 of Caliper  
**Depends On:** [01-streaming-probe.md](01-streaming-probe.md), [02-concurrent-scaling.md](02-concurrent-scaling.md), [03-metrics-and-throughput.md](03-metrics-and-throughput.md), [04-terminal-reporting.md](04-terminal-reporting.md)  
**Goal:** Introduce open-loop fixed-rate request scheduling so Caliper can generate traffic at a configured arrival rate independently of backend response latency, measure generator health (`scheduler_lag`, `queue_wait`, queue depth, achieved dispatch RPS), and detect generator/queue saturation.

---

## 1. Objective & Core Principle

Closed-loop bounded concurrency couples arrival rate to backend latency: when the inference backend slows down, workers block and new request generation slows down too.

Open-loop scheduling decouples **arrival scheduling** from **request execution**:
- Fixed-rate request arrivals (`interval = 1s / TargetRPS`, computed from a common monotonic `start` timestamp to avoid drift).
- Bounded dispatch queue (`--queue-size`).
- Bounded worker pool (`--max-inflight`, never spawning one goroutine per request).
- Explicit accounting for dropped arrivals (queue full), dispatched requests, cancelled queued requests, and backend execution failures.
- Explicit scheduler-lag, queue-wait, queue-depth, and achieved-dispatch-RPS metrics to separate generator saturation from backend latency.

---

## 2. Scope

### In Scope
- Fixed-rate open-loop scheduler (`--mode open-loop`).
- Bounded FIFO request queue with non-blocking enqueue (drops recorded when full).
- Bounded worker pool (`--max-inflight`).
- Monotonic lifecycle timestamps (`ScheduledAt`, `EnqueuedAt`, `DispatchedAt`, `CompletedAt`).
- Scheduler lag, queue waiting time, max queue depth, achieved dispatch RPS, and generator saturation warning.
- Duration-bounded scheduling & clean shutdown semantics.
- Reusable local OpenAI-compatible streaming mock server (`internal/mockserver`) for deterministic testing without external API keys.
- Full backward compatibility for closed-loop scaling (`--concurrency`) and `--burst` runs.

### Out of Scope
- Poisson arrival scheduling (future feature).
- Distributed load generation or adaptive concurrency.
- Automatic retries.
- Multi-provider adapters or dashboards/GPU telemetry.

---

## 3. CLI Interface & Validation (`cmd/caliper/main.go`)

```bash
caliper run \
  --mode open-loop \
  --target-rps 5 \
  --duration 30s \
  --max-inflight 10 \
  --queue-size 20
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--mode` | string | `closed-loop` | Scheduling mode (`closed-loop` \| `open-loop`) |
| `--target-rps` | float64 | unset | Desired arrival rate in requests/sec (`> 0` required for `open-loop`) |
| `--duration` | duration | unset | Time-boxed scheduling window (`> 0` required for `open-loop`) |
| `--max-inflight` | int | `10` | Maximum concurrent in-flight requests (`> 0`) |
| `--queue-size` | int | `20` | Maximum pending dispatch queue capacity (`>= 0`) |

Validation rules:
- `--mode` only accepts `closed-loop` or `open-loop`.
- In `open-loop` mode: `--target-rps > 0`, `--duration > 0`, `--max-inflight > 0`, `--queue-size >= 0`; rejects closed-loop flags (`--concurrency`, `--burst`, `--requests`) if explicitly passed.
- In `closed-loop` mode: preserves all existing `--concurrency`, `--burst`, `--requests` behavior; rejects open-loop-only flags (`--target-rps`, `--duration`, `--max-inflight`, `--queue-size`) if explicitly passed so scheduling modes never silently convert.

---

## 4. Architecture & Lifecycle

```text
CLI -> Workload Builder -> Open-Loop Scheduler -> Bounded Queue -> Worker Pool -> CerebrasClient -> SSE Parser
                                 |                      |                |
                         ScheduledArrivals         MaxQueueDepth    PeakInFlight
                           (Dropped if full)      (QueueWait)      (SchedulerLag)
                                                        |
                                            Metrics Aggregator -> Terminal Report
```

### Bounded Queue (`queue-size >= 0`) & Non-Blocking Enqueue
- Each arrival `k = 0, 1, ...` has `ScheduledAt = start + k * interval` while `k * interval < duration`.
- Scheduler assigns sequential request `ID`, records `ScheduledAt`, waits until `ScheduledAt` (or immediately proceeds if behind schedule), and attempts non-blocking enqueue (`EnqueuedAt = time.Now()`).
- If `queueSize > 0` and `len(queue) == queueSize`: marks arrival as `Dropped` (never blocks waiting for queue space!).
- If `queueSize == 0`: dispatches directly only if a worker is currently idle and waiting; otherwise marks `Dropped`.
- Tracks exact `MaxQueueDepth` whenever items enter the queue.

### Duration Cutoff & Shutdown Semantics
- Scheduling window runs until `start + duration` (or parent `ctx` cancellation).
- At the end of the scheduling window:
  1. Stop generating new arrivals and close queue admission.
  2. Stop workers from starting *unstarted* queued requests; remaining queued requests are marked `CancelledQueued` (distinct from `Dropped` arrivals and backend `Failed` requests).
  3. Allow already-dispatched in-flight requests to complete within their per-request `--timeout` (or cancel immediately if parent `ctx` e.g. `SIGINT` cancels).
  4. Join all workers before aggregating metrics.
  5. Record both `SchedulingDuration` and total wall-clock `BenchmarkDuration` (`TotalDuration`).

---

## 5. Timing, Metrics & Generator Health

### Per-Request Timing
- `scheduler_lag = DispatchedAt.Sub(ScheduledAt)`
- `queue_wait = DispatchedAt.Sub(EnqueuedAt)`
- `request_latency = CompletedAt.Sub(DispatchedAt)` (TTFT and end-to-end latency retain existing definitions).

### Open-Loop Summary Metrics (`internal/metrics`)
- **Traffic generation:** `TargetRPS`, `ScheduledArrivals`, `Enqueued`, `Dispatched`, `Dropped`, `CancelledQueued`.
- **Execution:** `Completed`, `Successful`, `Failed`, `MaxInFlight` (peak observed in-flight).
- **Scheduler health:**
  - `SchedulerLag` stats (`Average`, `P50`, `P95`, `Max`) across dispatched requests.
  - `AvgQueueWait` across dispatched requests; `MaxQueueDepth`.
  - `AchievedDispatchRPS = float64(Dispatched) / SchedulingDuration.Seconds()`.
  - `GeneratorSaturated = Dropped > 0 || CancelledQueued > 0 || AchievedDispatchRPS < TargetRPS*0.95`.
- **Latency & throughput:** `TTFT` and `EndToEnd` (`Min`, `Average`, `P50`, `P95`, `Max` + `SampleCount`), `RequestThroughput` (`Successful / BenchmarkDuration`), `CompletionTokenThroughput` (when usage returned), and explicit `ITL unavailable`.

---

## 6. Local Streaming Mock Server (`internal/mockserver`)

Configurable `http.Handler` (used with `httptest.Server` in unit/integration tests; never claimed as live model measurements):
- Configurable TTFT delay (`TTFTDelay`)
- Configurable inter-chunk delay (`ChunkDelay`)
- Configurable chunk count / response length (`ChunkCount`, `ChunkText`)
- Configurable fixed response duration (`TotalDuration`)
- Optional `Usage` emission (`IncludeUsage` / `CompletionTokens`)
- Simulated HTTP `429`, HTTP `500`, and abrupt connection close / failure rates (`Rate429`, `Rate500`, `FailureRate`)

---

## 7. Terminal Report (`internal/report`)

When `Workload == "Open-loop"`, renders:
- Header (`Backend`, `Model`, `Protocol`, `Streaming`, `Mode: Open-loop`, `Target RPS`, `Scheduling duration`, `Benchmark duration`, `Max in-flight`, `Queue capacity`)
- `TRAFFIC GENERATION` (`Scheduled arrivals`, `Enqueued`, `Dispatched`, `Dropped`, `Cancelled queued`)
- `EXECUTION` (`Successful`, `Failed`, `Success rate`, `Maximum in-flight`, `Request throughput`, `Completion throughput`)
- `GENERATOR HEALTH` (`Target RPS`, `Achieved dispatch RPS`, `Average scheduler lag`, `p50 scheduler lag`, `p95 scheduler lag`, `Maximum scheduler lag`, `Average queue wait`, `Maximum queue depth`)
- `LATENCY` (`TTFT` & `End-to-end latency` with sample counts, `Min`, `Average`, `p50`, `p95`, `Max`, plus `ITL: unavailable`)
- `Completion token usage` (with coverage) and `Errors` (if any)
- `GENERATOR WARNING: Actual dispatch rate was below the configured target.` when `GeneratorSaturated` is true
- Outcome footer (`Benchmark interrupted.`, `Benchmark completed successfully.`, or `Benchmark completed with errors.`)
