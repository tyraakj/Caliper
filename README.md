# Caliper — Inference Benchmarking CLI

Caliper is a compact, zero-dependency Go CLI for measuring client-observed streaming LLM inference latency, throughput, and workload-generator health across **Cerebras** and **Google Gemini** using both **closed-loop** and **open-loop** traffic scheduling.

## Prerequisites

- Go `1.22+` (verified on `go1.27.0 windows/amd64`)
- Copy `.env.example` as a guide and export credentials in your shell (never commit `.env` or API keys):
  - **Cerebras:** `CEREBRAS_API_KEY`, `CEREBRAS_MODEL` (comparison default: `gpt-oss-120b`)
  - **Gemini:** `GEMINI_API_KEY`, `GEMINI_MODEL` (comparison default: `gemini-3.8-flash`)

## Build

```powershell
go build -o caliper.exe ./cmd/caliper
```

## Usage

### 1. Closed-Loop Concurrency Scaling

```powershell
.\caliper.exe run --provider cerebras --concurrency 1,2,4 --requests 3 --max-tokens 128
.\caliper.exe run --provider gemini --concurrency 1,2 --requests 3 --max-tokens 128
```

### 2. Burst Spike Comparison (`Baseline 1 -> Burst 4 -> Recovery 1`)

Defaults to `8` requests per phase (requires `--requests >= 4`). Note this is an observed client-side comparison, not proof of backend saturation or recovery:

```powershell
.\caliper.exe run --provider gemini --burst --requests 8 --max-tokens 128
```

### 3. Open-Loop Fixed-Rate Traffic Generation

Schedules requests independently of backend response latency, enforces bounded queuing and bounded in-flight execution, and measures scheduler lag, queue wait, achieved dispatch RPS, and generator saturation:

```powershell
.\caliper.exe run `
  --provider gemini `
  --mode open-loop `
  --target-rps 2 `
  --duration 10s `
  --max-inflight 4 `
  --queue-size 8 `
  --max-tokens 128
```

### 4. Side-by-Side Provider Comparison (`gemini` vs `cerebras`)

Runs shared workloads sequentially per concurrency level, executes excluded warm-ups, alternates provider order across `--runs` repetitions, and optionally writes JSON to `--output`:

```powershell
.\caliper.exe compare `
  --providers gemini,cerebras `
  --concurrency 1,2,4 `
  --requests 3 `
  --max-tokens 128 `
  --warmup 1 `
  --runs 1 `
  --output compare-results.json
```

## Measurement Integrity

- **TTFT:** Monotonic time from dispatch to the first non-empty generated text (`delta.content` or `delta.reasoning` for reasoning models like `gpt-oss-120b`; `candidates[0].content.parts[*].text` on Gemini).
- **End-to-end latency:** Monotonic time from dispatch until stream completion (`[DONE]` on OpenAI/Cerebras; final `finishReason` on Gemini).
- **Percentiles:** Nearest-rank `Min`, `Average`, `p50`, `p95`, `p99`, and `Max` across successful requests only.
- **Throughput:** Computed from overall wall-clock phase/benchmark duration (never summed request latencies).
- **ITL limitation:** Reported as unavailable because SSE chunks do not expose reliable token-level arrival boundaries.
- **Generator vs. backend:** Open-loop mode tracks scheduled vs. dispatched rates (`Achieved dispatch RPS`), `Scheduler lag`, `Queue wait`, `Dropped`, and `Cancelled queued` separately from backend HTTP/stream errors, with zero automatic retries.

## Testing

Run all offline unit and local `httptest.Server` / `internal/mockserver` integration tests (zero external API calls):

```powershell
go test -count=1 -v ./...
```
