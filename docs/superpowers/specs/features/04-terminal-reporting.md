# Spec 04 — Terminal Reporting, Error Surfacing & Documentation

**Vertical Slice:** Feature 4 of Caliper v0.1  
**Depends On:** [03-metrics-and-throughput.md](03-metrics-and-throughput.md)  
**Goal:** Render a clear, honest terminal report for every run, enforce clean CLI exit semantics, and document usage, measurement limitations, and future Generator Health requirements in `README.md`.

---

## 1. User-Facing Behavior
Running `caliper run --concurrency 1,2,4 --requests 3 --max-tokens 128` prints a structured terminal summary showing model/streaming header, per-phase counts (including skipped count if interrupted), success rate, phase duration, request throughput, TTFT (`Min/Avg/p50/p95/Max`), end-to-end latency (`Min/Avg/p50/p95/Max`), explicit ITL limitation, API-reported completion tokens (including usage coverage when partial, or unavailable notice), and any errors encountered — ending with `Benchmark completed successfully.` or `Benchmark completed with errors.`.

---

## 2. Files Owned by This Slice
- `internal/report/terminal.go` + `internal/report/terminal_test.go`
- `cmd/caliper/main.go` + `cmd/caliper/main_test.go` (full `report.Render` output + exit code policy + `SIGINT`/`SIGTERM` context handling)
- `README.md`

---

## 3. Technical Specification

### 3.1 Terminal Format (`internal/report/terminal.go`)
- Header (`RunMetadata`):
  ```text
  CALIPER — INFERENCE BENCHMARK

  Backend: Cerebras
  Model: <model>
  Protocol: OpenAI-compatible Chat Completions
  Streaming: enabled
  Workload: Closed-loop
  ```
- Per phase/concurrency level:
  - Phase title (`Concurrency: <c>` or `Phase: <name> (concurrency <c>)`) wrapped in `========================================` dividers
  - `Configured concurrency`, `Peak in-flight requests`, `Requests`, `Successful`, `Failed` (plus `Skipped` when `Skipped > 0`), `Success rate`, `Phase duration`
  - `Request throughput: <val> req/s` (or `n/a`)
  - `Completion throughput: <val> tok/s` (or `unavailable (usage not returned)`)
  - `TTFT (<N> samples)` and `End-to-end latency (<N> samples)`: `Min`, `Average`, `p50`, `p95`, `Max` (or `n/a` when `HasStats == false`)
  - `ITL: unavailable` + `Reason: No reliable token-level SSE boundaries.`
  - `Completion token usage`: `Coverage` (`<UsageCount>/<Successful> successful requests`), `Total`, `Average` when `HasUsage == true`, or `Completion token usage: unavailable (usage not returned)`
  - `Errors` numbered list whenever `len(Errors) > 0`
- Footer reflects actual run outcome:
  - `Benchmark interrupted.` + `Completed phases: X/Y`, `Completed requests: X/Y`, `Skipped requests: N` when `Interrupted == true`
  - `Benchmark completed successfully.` when `!Interrupted`, at least one request succeeded, and `Failed == 0 && Skipped == 0`
  - `Benchmark completed with errors.` when `!Interrupted` and any request failed or zero requests succeeded

### 3.2 CLI Exit Policy (`cmd/caliper/main.go`)
- Always renders available summaries before exiting, even when some or all requests fail.
- Returns `0` when the benchmark finishes and `totalSuccessful > 0`.
- Returns `1` on config errors, interruption (`SIGINT`/`SIGTERM`), render errors, or when `totalSuccessful == 0`.
- Returns `2` on unknown subcommand or flag parse errors.

### 3.3 Documentation (`README.md`)
- Build and run instructions for Windows PowerShell (`go build`, `CEREBRAS_API_KEY`, `CEREBRAS_MODEL`).
- Flag table, metric definitions, overall-duration throughput definition, explicit ITL limitation, and no-retry error policy.
- Dedicated **Planned Future Work (Not Implemented in v0.1)** section specifying **Generator Health** telemetry (scheduled vs. actual dispatch time, actual dispatch rate, queue depth, client CPU/memory, generator scheduling delay) and why v0.1 reports client-observed performance without claiming backend bottleneck attribution.

---

## 4. Verification & Acceptance Criteria
- `go test -v ./...` and `go build ./cmd/caliper` succeed with zero warnings/errors.
- Report tests confirm output formatting for full success, partial error, all-failed (`n/a` latencies + errors), and missing token usage (`unavailable`).
- End-to-end CLI test against local `httptest.Server` verifies exit code `0` on success and `1` when all requests return HTTP errors (while still rendering the report).
- Live Cerebras check (when credentials are present): `caliper run --concurrency 1,2,4 --requests 3 --max-tokens 128`.
