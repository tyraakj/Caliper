# Caliper — Cerebras Live Benchmark Prototype (v0.1)

Caliper v0.1 is a compact, zero-dependency Go CLI prototype that executes controlled streaming chat-completion benchmarks against the Cerebras Inference API (`https://api.cerebras.ai/v1/chat/completions`) and reports client-observed performance.

## Prerequisites

- Go `1.22+` (verified on `go1.27.0 windows/amd64`)
- Environment variables (never commit credentials):
  - `CEREBRAS_API_KEY` (required)
  - `CEREBRAS_MODEL` (required unless `--model` is supplied)

## Build

```powershell
go build -o caliper.exe ./cmd/caliper
```

## Usage

Run sequential scaling levels (default concurrency `1,2,4`, `3` requests per level, `128` max completion tokens):

```powershell
$env:CEREBRAS_API_KEY="your_api_key"
$env:CEREBRAS_MODEL="your_available_model"
.\caliper.exe run --concurrency 1,2,4 --requests 3 --max-tokens 128
```

Run the 3-phase spike workload (`Baseline 1 -> Burst 4 -> Recovery 1`; defaults to `8` requests per phase so concurrency `4` runs two full concurrent waves—note this is an observed short-run comparison, not statistical proof of backend saturation or recovery):

```powershell
.\caliper.exe run --burst --requests 8 --max-tokens 128
```

### Flags

| Flag | Default | Description |
|---|---|---|
| `--concurrency` | `1,2,4` | Comma-separated positive concurrency levels |
| `--burst` | `false` | Run sequential `Baseline (1) -> Burst (4) -> Recovery (1)` phases |
| `--requests` | `3` (`8` with `--burst`) | Requests per level (`>= 4` required with `--burst`) |
| `--max-tokens` | `128` | Sent as `max_completion_tokens` |
| `--prompt` | built-in | User prompt text |
| `--model` | `CEREBRAS_MODEL` | Override model ID |
| `--timeout` | `60s` | Per-request timeout |

## Reported Metrics & Measurement Rules

- **TTFT:** Monotonic time from request dispatch to the first non-empty `choices[].delta.content`.
- **End-to-end latency:** Monotonic time from request dispatch until `data: [DONE]`.
- **Latency aggregation:** Min, Average, p50, p95, and Max (nearest-rank percentiles) across successful requests only.
- **Throughput:** Computed from overall wall-clock phase duration (never summed request latencies):
  - **Request throughput:** `successful requests / phase duration`
  - **Completion token throughput:** `total reported completion_tokens / phase duration` (shown only when API returns usage)
  - **Average completion tokens per request:** `total reported completion_tokens / usage-reporting requests` (with explicit usage coverage)
- **ITL limitation:** Reported as unavailable because SSE chunks do not expose reliable token-level arrival boundaries.
- **No automatic retries:** Failed or incomplete requests (non-2xx HTTP responses, premature `EOF`, malformed JSON, or zero `delta.content`) are recorded and surfaced in the error list. Cancelled unstarted requests are recorded as `Skipped` rather than backend errors.

## Testing

Run deterministic unit and local `httptest.Server` tests (never presented as live Cerebras benchmark results):

```powershell
go test -v ./...
```

## Planned Future Work (Not Implemented in v0.1)

- **Generator health telemetry:** Scheduled vs. actual dispatch time, actual request dispatch rate, queue depth, client CPU/memory, and generator scheduling delay—needed before attributing bottlenecks solely to the backend.
- Open-loop traffic scheduling, multi-provider support, persistent benchmark history, and regression detection.
