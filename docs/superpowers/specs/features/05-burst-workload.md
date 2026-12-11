# Spec 05 — Burst Spike Workload (`Baseline -> Burst -> Recovery`)

**Vertical Slice:** Feature 5 of Caliper v0.1  
**Depends On:** [04-terminal-reporting.md](04-terminal-reporting.md)  
**Goal:** Add a `--burst` workload mode to demonstrate an observed client-side comparison across baseline, concurrency spike (`4`), and post-burst phases (`1 -> 4 -> 1`).

---

## 1. User-Facing Behavior
Running `caliper run --burst --max-tokens 128` (defaulting `--requests` to `8` in burst mode so concurrency `4` sustains two full waves, or explicit `--requests >= 4`) sequentially executes three labeled phases:
1. `Phase: Baseline (concurrency 1)` (`8` requests by default)
2. `Phase: Burst (concurrency 4)` (`8` requests by default — genuinely reaches 4 simultaneous in-flight requests)
3. `Phase: Recovery (concurrency 1)` (`8` requests by default)

Each phase reports independent TTFT, end-to-end latency, throughput, token counts, and errors as an **observed comparison**, not statistical proof of backend saturation or recovery.

---

## 2. Files Owned by This Slice
- `cmd/caliper/main.go` + `cmd/caliper/main_test.go` (`--burst` flag, default `--requests=8` in burst mode, minimum `--requests >= 4` enforcement for burst, conflict validation with explicit `--concurrency`, 3-phase `buildPhases` mapping)
- `internal/report/terminal_test.go` (verify phase-labeled output for `Baseline`, `Burst`, `Recovery`)
- `README.md` (document `--burst` example, request count requirement, and observed-comparison caveat)

---

## 3. Technical Specification

### 3.1 CLI Flag & Conflict Validation (`cmd/caliper/main.go`)
- Add `--burst` (`bool`, default `false`).
- Use `fs.Visit` to detect whether `--concurrency` or `--requests` were explicitly supplied on the command line.
- Reject `--burst` combined with an explicit `--concurrency` flag (exit code `1` with clear message) so workload intent is unambiguous.
- When `--burst` is enabled:
  - If `--requests` was omitted, default `requests` to `8` (instead of `3`) so Burst concurrency `4` executes two concurrent waves rather than being capped at `min(4, 3) = 3`.
  - If `--requests` was explicitly passed with `< 4`, fail validation with exit code `1` (`--burst requires --requests >= 4 so concurrency 4 reaches full burst depth`).
- `buildPhases` emits:
  ```go
  []benchmark.PhaseSpec{
      {Name: "Baseline", Concurrency: 1, Requests: cfg.requests},
      {Name: "Burst", Concurrency: 4, Requests: cfg.requests},
      {Name: "Recovery", Concurrency: 1, Requests: cfg.requests},
  }
  ```
- Client connection pool size uses `max(100, maxPhaseConcurrency(phases))` (`100` covers Burst `4` cleanly).

### 3.2 Reporting & Framing (`internal/report/terminal.go`, `README.md`)
- Non-scaling phase names (`"Baseline"`, `"Burst"`, `"Recovery"`) format as `Phase: <Name> (concurrency <c>)`, preserving identical latency, throughput, ITL, token, and error sections per phase.
- `README.md` notes explicitly that `--burst` provides a short demonstration comparison across phases and does not constitute proof of backend saturation or recovery.

---

## 4. Verification & Acceptance Criteria
- `go test -v ./cmd/caliper/... ./internal/report/...` passes:
  - `--burst` + explicit `--concurrency` returns exit code `1` with clear error.
  - `--burst --requests 3` returns exit code `1` with clear error (`>= 4` required).
  - `--burst` without `--requests` defaults to `8` requests per phase (`24` total requests across Baseline/Burst/Recovery).
  - Local `httptest.Server` end-to-end CLI test executes `3 * requests` total requests across `Baseline (1)`, `Burst (4)`, and `Recovery (1)` in order, reaches 4 simultaneous in-flight requests during Burst, and renders all three labeled phases.
- Live Cerebras check (when credentials are present): `caliper run --burst --requests 8 --max-tokens 128` (respecting account rate limits).
