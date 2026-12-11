# Spec 08 — Gemini vs Cerebras: Cross-Provider Benchmark

**Vertical Slice:** End-to-end multi-provider benchmarking  
**Depends On:** [01-streaming-probe.md](01-streaming-probe.md) – [07-gemini-integration.md](07-gemini-integration.md)  
**Goal:** Run identical workloads against Gemini and Cerebras, normalize their streaming responses, and produce a side-by-side performance comparison (terminal + JSON).

---

## 1. Objective

Caliper must support benchmarking two providers in a single session:
- Gemini Developer API (e.g., `gemini-3.8-flash`)
- Cerebras Inference API (e.g., `gpt-oss-120b`)

Both providers receive the exact same prompt, output-token limit, request count, concurrency levels, and measurement methodology. This is a client-observed performance comparison, not a model-quality evaluation.

---

## 2. Provider Configuration

Credentials come strictly from environment variables (never hardcoded or printed):
- **Gemini:** `GEMINI_API_KEY` (required), `GEMINI_MODEL` (default `gemini-3.8-flash`), header `x-goog-api-key`, endpoint `streamGenerateContent?alt=sse`.
- **Cerebras:** `CEREBRAS_API_KEY` (required), `CEREBRAS_MODEL` (default `gpt-oss-120b`), Bearer auth, endpoint `https://api.cerebras.ai/v1/chat/completions`.

---

## 3. CLI Interface

Individual provider runs:
```bash
caliper run --provider gemini --concurrency 1,2,4 --requests 3
caliper run --provider cerebras --concurrency 1,2,4 --requests 3
```

Side-by-side comparison run:
```bash
caliper compare \
  --providers gemini,cerebras \
  --concurrency 1,2,4 \
  --requests 3 \
  --max-tokens 128
```

Comparison flags:
- `--providers` (default `"gemini,cerebras"`)
- `--concurrency` (default `"1,2,4"`)
- `--requests` (default `3`)
- `--max-tokens` (default `128`)
- `--prompt` (default `"Explain how a bounded worker pool handles backpressure."`)
- `--timeout` (default `60s`)
- `--warmup` (warm-up requests per provider, excluded from reported metrics, default `1`)
- `--runs` (comparison repetitions, alternating provider order across repetitions to reduce ordering bias, default `1`)
- `--output` (optional JSON report file path)

Missing credentials for any selected provider fail validation before starting the workload.

---

## 4. Shared Architecture & Workload Execution

- Reuses the shared `InferenceProvider` interface (`internal/provider`), bounded worker runner (`internal/benchmark`), and metrics collector (`internal/metrics`), with zero duplicated runner or percentile logic.
- Warm-up requests run before measured phases and are excluded from reported metrics.
- For each concurrency level in a repetition:
  1. Run Provider A phase completely.
  2. Run Provider B phase completely.
  3. Record independent `PhaseResult` and `LevelSummary` per provider and phase.
  4. Alternate provider order on subsequent `--runs` repetitions (`A -> B`, then `B -> A`).

---

## 5. Metrics & Measurement Integrity

Extend `LatencyStats` with `P99` alongside `Min`, `Average`, `P50`, `P95`, `Max`.
Per provider and phase:
- TTFT (time to first non-empty text)
- E2E latency (dispatch to completed stream)
- `p50`, `p95`, `p99`
- Request throughput (`Successful / PhaseDuration`)
- Output token throughput (`ReportedCompletionTokens / PhaseDuration`, when usage available)
- Success rate (`Successful / Attempted`), Error count (`Failed`), Usage coverage (`UsageCount / Successful`)

Constraints:
- Do not infer ITL unless reliable token-level arrival boundaries exist.
- Do not mix API-reported token counts with local estimates.
- Do not equate raw token counts across different tokenizers.
- Label measurements explicitly as client-observed latency.

---

## 6. Side-by-Side Comparison Report & JSON Output

Terminal comparison table per concurrency level:
- Header with shared prompt, max output tokens, requests/phase, concurrency levels, warmup, runs, timestamp, and completion/interruption status.
- Side-by-side columns for each provider (`Model`, `Success rate`, `TTFT p50/p95`, `E2E p50/p95`, `Request throughput`, `Output token throughput`, `Usage coverage`, `Successful/Failed`), plus provider-specific error details.
- Never declare a winner when a provider has insufficient successful samples.

JSON persistence (`--output <path>`):
- Persists timestamp, workload config, provider & model identity, phase summaries, request-level measurements (timings, usage, errors, skipped status), and completion/interruption status.

---

## 7. Testing & Safety Constraints

- Unit & failure tests cover Gemini/Cerebras SSE parsing, response/usage/error normalization, cancellation, missing/invalid keys, 429/500, empty stream, interrupted stream, timeout, comparison alternation, and JSON output—using deterministic fake `Requester`s for scheduler/failure tests and `httptest` for HTTP/SSE adapters.
- Live API comparison starts deliberately small (`--warmup 1 --requests 3 --concurrency 1,2,4 --max-tokens 128`) and runs only via explicit user execution.
