# Caliper

**A CLI for benchmarking streaming LLM inference APIs.**

Caliper measures how inference providers respond to controlled workloads, capturing request latency, streaming responsiveness, throughput, concurrency behaviour, generator health, and failures.

It supports provider-specific streaming protocols, so you can benchmark different inference APIs through a consistent measurement pipeline without assuming that every provider exposes streaming in exactly the same way.

## Why Caliper?

A single response-time number doesn't tell you much about an inference backend.

For streaming workloads, you want to understand:

- How long does the first generated content take to arrive?
- How long does the complete response take?
- How does latency change as concurrency increases or under fixed-rate open-loop arrivals?
- How many requests complete successfully?
- What happens when the provider starts rejecting requests?
- How much generated output does the system deliver over time?

Caliper captures these measurements in a repeatable benchmark run and exports structured JSON results for further analysis.

## Supported providers

| Provider | Model used in benchmark | Streaming protocol |
|---|---|---|
| Google Gemini | `gemini-3.5-flash-lite` | Gemini `generateContent` SSE |
| Cerebras | `gpt-oss-120b` | OpenAI-compatible Chat Completions SSE |

Each provider has its own adapter for request construction, authentication, response handling, and stream parsing.

## Quick start

### Prerequisites & build

- Go `1.22+` (verified on `go1.27.0 windows/amd64`, zero external dependencies)
- Copy `.env.example` as a reference and set your credentials in your environment (never commit `.env` or API keys):
  - `GEMINI_API_KEY`, `GEMINI_MODEL`
  - `CEREBRAS_API_KEY`, `CEREBRAS_MODEL`

```powershell
Copy-Item .env.example .env
# Add your API keys to .env, then load them into the current PowerShell session:
Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([^#=]+?)\s*=\s*(.*)$') {
    [Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim().Trim('"').Trim("'"), 'Process')
  }
}

go build -o caliper.exe ./cmd/caliper
```

### Run commands

```powershell
# Closed-loop concurrency scaling
.\caliper.exe run --provider gemini --concurrency 1,2 --requests 3 --max-tokens 128
.\caliper.exe run --provider cerebras --concurrency 1 --requests 1 --max-tokens 128

# Closed-loop burst spike (Baseline 1 -> Burst 4 -> Recovery 1)
.\caliper.exe run --provider gemini --burst --requests 4 --max-tokens 128

# Open-loop fixed-rate scheduling
.\caliper.exe run --provider gemini --mode open-loop --target-rps 1 --duration 10s --max-inflight 3 --queue-size 5 --max-tokens 128

# Side-by-side comparison with JSON export (zero-retry baseline)
.\caliper.exe compare --providers gemini,cerebras --concurrency 1,2 --requests 3 --max-tokens 128 --warmup 1 --runs 1 --output compare-results.json

# High-volume comparison with extended per-attempt timeout and opt-in retries
.\caliper.exe compare --providers gemini,cerebras --concurrency 1,2 --requests 200 --timeout 2m --retries 6 --retry-max-backoff 60s --warmup 1 --runs 1 --output compare-200-results.json
```

## What Caliper measures

| Metric | Description |
|---|---|
| TTFT | Time from request start until the first non-empty generated text (`delta.content` / `delta.reasoning` on Cerebras, `candidates[0].content.parts[*].text` on Gemini). |
| E2E latency | Time from request start until the stream completes (`[DONE]` on Cerebras, `finishReason` on Gemini). |
| Request throughput | Successful requests divided by overall benchmark phase wall-clock duration. |
| Completion throughput | API-reported completion tokens divided by benchmark phase duration. |
| Success rate | Successful requests as a proportion of attempted requests. |
| Peak in-flight requests | Maximum number of requests executing simultaneously. |
| Latency percentiles | Min, average, p50, p95, p99, and maximum latency across successful samples. |
| Token usage | Completion-token usage and usage coverage reported by the provider. |
| Retry & throttling telemetry *(`--retries` > 0)* | First-attempt success rate, retry count, HTTP `429` rate-limit hits, and total backoff wait reported separately from final-attempt streaming TTFT/E2E latency. |
| Generator health *(open-loop)* | Scheduled arrivals, enqueued/dispatched/dropped/cancelled-queued counts, achieved dispatch RPS, scheduler lag, average queue wait, and max queue depth. |

### Understanding latency percentiles

- **Mean (average):** Arithmetic average latency across successful requests.
- **p50:** Median latency; 50% of observed successful requests completed at or below this value.
- **p95:** 95% of observed successful requests completed at or below this value.
- **p99:** 99% of observed successful requests completed at or below this value.

Caliper computes percentiles using nearest-rank over observed successful samples (`ceil(p/100 * N)`). Percentile usefulness depends heavily on sample size—with small sample counts (`N = 3`), p95 and p99 both land on the highest observed sample.

### What about ITL?

Inter-token latency (ITL) requires reliable timing information for individual generated tokens.

SSE event boundaries do not necessarily correspond to individual token boundaries. Caliper therefore does not fabricate ITL measurements when the provider's stream does not expose reliable token-level timing.

## Benchmark execution

Caliper supports both **closed-loop** and **open-loop** execution through a shared measurement pipeline:

- **Closed-loop (`--mode closed-loop`, `--burst`, `compare`):** Bounded worker slots pull the next request only when a previous request finishes, letting you observe scaling across concurrency levels (`1, 2, 4`) or burst phases (`Baseline 1 -> Burst 4 -> Recovery 1`).
- **Open-loop (`--mode open-loop`):** A fixed-rate scheduler dispatches arrivals at `--target-rps` over `--duration` independently of backend response latency, using a bounded `--queue-size` and `--max-inflight` worker pool while reporting scheduler lag, queue wait, and generator saturation warnings.

The benchmark report captures:

- Provider and model information
- Streaming protocol and workload mode
- Request count, concurrency levels, or open-loop arrival targets
- Warmup configuration (for `compare`)
- Phase-level aggregate metrics and generator-health telemetry
- Individual request results (in JSON output)
- Provider errors, dropped arrivals, skipped/cancelled requests, and interruption state

Comparison results can be exported as JSON for inspection and further analysis.

## Benchmark results

The following side-by-side results come from a real live benchmark run on **December 11, 2026** (raw data: [compare-results.json](compare-results.json)).

### Configuration

| Parameter | Value |
|---|---|
| Timestamp (UTC) | `2026-12-11T11:30:06Z` |
| Gemini target | `gemini-3.5-flash-lite` (`Gemini generateContent SSE`) |
| Cerebras target | `gpt-oss-120b` (`OpenAI-compatible Chat Completions`) |
| Requests per concurrency level | 3 |
| Concurrency levels | 1, 2 |
| Maximum completion tokens | 128 |
| Request timeout | 60 seconds (`1m0s`) |
| Warmup requests | 1 per provider (excluded from metrics) |
| Benchmark repetitions (`runs`) | 1 |
| Workload | Closed-loop |
| Interrupted | `false` |
| Prompt | `Explain how a bounded worker pool handles backpressure.` |

### Measured results — Concurrency = 1

| Metric | Gemini | Cerebras |
|---|---:|---:|
| Attempted / Successful / Failed | 3 / 3 / 0 | 3 / 3 / 0 |
| Success rate | 100.0% | 100.0% |
| Peak in-flight requests | 1 | 1 |
| Phase duration | 3,438.83 ms | 1,511.03 ms |
| Request throughput | 0.87 req/s | 1.99 req/s |
| Completion token throughput | 108.18 tok/s | 254.13 tok/s |
| Completion tokens (total / avg) | 372 / 124.0 | 384 / 128.0 |
| Usage coverage | 3/3 | 3/3 |
| ITL | unavailable *(no token-level SSE boundaries)* | unavailable *(no token-level SSE boundaries)* |

| Provider / metric (ms) | Samples | Min | Avg | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Gemini TTFT | 3 | 729.72 | 829.07 | 764.81 | 992.68 | 992.68 | 992.68 |
| Gemini E2E | 3 | 1,028.86 | 1,146.28 | 1,048.64 | 1,361.34 | 1,361.34 | 1,361.34 |
| Cerebras TTFT | 3 | 432.56 | 484.03 | 493.91 | 525.61 | 525.61 | 525.61 |
| Cerebras E2E | 3 | 491.50 | 503.68 | 493.91 | 525.61 | 525.61 | 525.61 |

### Measured results — Concurrency = 2

| Metric | Gemini | Cerebras |
|---|---:|---:|
| Attempted / Successful / Failed | 3 / 3 / 0 | 3 / 1 / 2 |
| Success rate | 100.0% | 33.3% |
| Peak in-flight requests | 2 | 2 |
| Phase duration | 2,916.59 ms | 756.33 ms |
| Request throughput | 1.03 req/s | 1.32 req/s |
| Completion token throughput | 127.55 tok/s | 169.24 tok/s |
| Completion tokens (total / avg) | 372 / 124.0 | 128 / 128.0 |
| Usage coverage | 3/3 | 1/1 |
| ITL | unavailable *(no token-level SSE boundaries)* | unavailable *(no token-level SSE boundaries)* |

| Provider / metric (ms) | Samples | Min | Avg | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Gemini TTFT | 3 | 933.92 | 1,364.70 | 1,210.48 | 1,949.69 | 1,949.69 | 1,949.69 |
| Gemini E2E | 3 | 1,219.18 | 1,757.44 | 1,697.42 | 2,355.72 | 2,355.72 | 2,355.72 |
| Cerebras TTFT | 1 | 446.97 | 446.97 | 446.97 | 446.97 | 446.97 | 446.97 |
| Cerebras E2E | 1 | 514.13 | 514.13 | 514.13 | 514.13 | 514.13 | 514.13 |

> **Sample-size caveat:** This is an initial validation run with three measured requests per provider at each concurrency level (and only **1 successful sample** for Cerebras at concurrency 2 due to HTTP 429 rate limits). The reported p95 and p99 values are included for completeness, but should not be interpreted as statistically stable tail-latency estimates. Larger runs are needed for meaningful percentile comparisons.

Cerebras returned HTTP 429 errors for two requests at concurrency 2:

```text
HTTP 429: Requests per minute limit exceeded - too many requests sent.
```

These failures are included in the benchmark results rather than being silently discarded.

<details>
<summary>Individual request-level observations (from <code>compare-results.json</code>)</summary>

| Provider | Concurrency | Request | TTFT (ms) | E2E (ms) | Completion tokens | Status / Error |
|---|---:|---:|---:|---:|---:|---|
| Gemini | 1 | 1 | 764.81 | 1,028.86 | 124 | OK |
| Gemini | 1 | 2 | 992.68 | 1,361.34 | 124 | OK |
| Gemini | 1 | 3 | 729.72 | 1,048.64 | 124 | OK |
| Gemini | 2 | 1 | 933.92 | 1,219.18 | 124 | OK |
| Gemini | 2 | 2 | 1,949.69 | 2,355.72 | 124 | OK |
| Gemini | 2 | 3 | 1,210.48 | 1,697.42 | 124 | OK |
| Cerebras | 1 | 1 | 493.91 | 493.91 | 128 | OK |
| Cerebras | 1 | 2 | 432.56 | 491.50 | 128 | OK |
| Cerebras | 1 | 3 | 525.61 | 525.61 | 128 | OK |
| Cerebras | 2 | 1 | — | — | — | `HTTP 429: Requests per minute limit exceeded - too many requests sent.` |
| Cerebras | 2 | 2 | 446.97 | 514.13 | 128 | OK |
| Cerebras | 2 | 3 | — | — | — | `HTTP 429: Requests per minute limit exceeded - too many requests sent.` |

</details>

<details>
<summary>Additional live Gemini validation runs (open-loop 1 RPS and burst 1 → 4 → 1)</summary>

#### Gemini open-loop run (`1 RPS`, `10s`)

```powershell
.\caliper.exe run --provider gemini --mode open-loop --target-rps 1 --duration 10s --max-inflight 3 --queue-size 5 --max-tokens 128
```

- **Model & protocol:** `gemini-3.5-flash-lite` (`Gemini generateContent SSE`)
- **Duration:** Scheduling `10000.20 ms` | Benchmark `10000.20 ms`
- **Limits:** Max in-flight `3` | Queue capacity `5`
- **Traffic generation:** Scheduled `10` | Enqueued `10` | Dispatched `10` | Dropped `0` | Cancelled queued `0`
- **Execution:** `10/10` successful (`100.0%`), `0` failed, peak in-flight `3`
- **Throughput:** Request `1.00 req/s` | Completion `124.00 tok/s` (`1240` total, `124.0` avg, `10/10` usage coverage)
- **Generator health:** Achieved dispatch `1.00 RPS` | Avg scheduler lag `15.88 ms` (`p50`: `0.67 ms`, `p95`: `114.76 ms`, `Max`: `114.76 ms`) | Avg queue wait `12.16 ms` | Max queue depth `1`
- **TTFT (`10` samples):** Min `681.16 ms` | Avg `1790.11 ms` | p50 `1601.54 ms` | p95 `3649.83 ms` | Max `3649.83 ms`
- **E2E (`10` samples):** Min `930.59 ms` | Avg `2119.45 ms` | p50 `1938.07 ms` | p95 `4058.23 ms` | Max `4058.23 ms`

#### Gemini burst run (`Baseline 1 -> Burst 4 -> Recovery 1`, `4` requests/phase)

```powershell
.\caliper.exe run --provider gemini --model gemini-3.5-flash-lite --burst --requests 4 --max-tokens 128
```

| Phase (Concurrency) | Success | Peak in-flight | Duration (ms) | Req throughput | Completion throughput | TTFT Min / Avg / p50 / p95 / Max (ms) | E2E Min / Avg / p50 / p95 / Max (ms) | Tokens Total / Avg (Coverage) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Baseline (`1`) | `4/4` (`100.0%`) | `1` | `4403.14` | `0.91 req/s` | `112.65 tok/s` | `482.82 / 748.72 / 688.34 / 919.84 / 919.84` | `852.52 / 1100.78 / 1070.23 / 1240.45 / 1240.45` | `496 / 124.0` (`4/4`) |
| Burst (`4`) | `4/4` (`100.0%`) | `4` | `2821.27` | `1.42 req/s` | `175.81 tok/s` | `1055.74 / 1557.35 / 1197.92 / 2439.77 / 2439.77` | `1364.99 / 1946.88 / 1655.72 / 2821.27 / 2821.27` | `496 / 124.0` (`4/4`) |
| Recovery (`1`) | `4/4` (`100.0%`) | `1` | `8379.35` | `0.48 req/s` | `59.19 tok/s` | `481.73 / 1762.24 / 680.61 / 2951.34 / 2951.34` | `872.68 / 2094.84 / 1095.68 / 3228.76 / 3228.76` | `496 / 124.0` (`4/4`) |

</details>

### Scaled 200-request comparison (with retries & 2m timeout)

To measure larger sample sizes across provider rate limits without failing on initial `HTTP 429` bursts, we added opt-in retries (`--retries`) with `Retry-After` / exponential backoff and ran `200` requests per concurrency phase across both providers (raw data: [compare-200-results.json](compare-200-results.json)).

```powershell
.\caliper.exe compare --providers gemini,cerebras --concurrency 1,2 --requests 200 --timeout 2m --retries 6 --retry-max-backoff 60s --warmup 1 --runs 1 --output compare-200-results.json
```

#### Configuration (`200`-request run)

| Parameter | Value |
|---|---|
| Timestamp (UTC) | `2026-12-11T17:39:02Z` |
| Total elapsed runtime | `2h 16m 41s` |
| Gemini target | `gemini-3.5-flash-lite` (`Gemini generateContent SSE`) |
| Cerebras target | `gpt-oss-120b` (`OpenAI-compatible Chat Completions`) |
| Requests per concurrency level | `200` (`400` measured per provider / `800` total) |
| Concurrency levels | `1, 2` |
| Per-attempt timeout / retries | `2m0s` timeout, `--retries 6`, `--retry-max-backoff 1m0s` |
| Warmup / repetitions / interrupted | `1` per provider / `1` run / `false` |

#### Concurrency = 1 (`200` requests per provider)

| Metric | Gemini | Cerebras |
|---|---:|---:|
| Attempted / Successful / Failed | 200 / 186 / 14 | 200 / 200 / 0 |
| Final success rate | 93.0% | 100.0% |
| First-attempt success rate | 89.0% (`178/200`) | 80.5% (`161/200`) |
| Retries (`429` hits) | 13 (`11`) | 39 (`39`) |
| Total backoff wait | 24,625.73 ms | 2,474,787.75 ms |
| Peak in-flight requests | 1 | 1 |
| Phase duration | 829,977.73 ms (`13m 50s`) | 2,612,171.88 ms (`43m 32s`) |
| Wall-clock request throughput | 0.22 req/s | 0.08 req/s |
| Completion token throughput | 28.40 tok/s | 9.80 tok/s |
| Completion tokens (total / avg) | 23,568 / 126.7 | 25,600 / 128.0 |
| Usage coverage | 186/186 | 200/200 |

| Provider / metric (ms, successful attempts) | Samples | Min | Avg | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Gemini TTFT | 186 | 511.81 | 2,804.95 | 1,241.04 | 9,463.62 | 14,969.10 | 26,957.94 |
| Gemini E2E | 186 | 893.25 | 3,994.77 | 2,295.18 | 11,521.66 | 15,517.65 | 27,398.14 |
| Cerebras TTFT | 200 | 393.58 | 541.63 | 521.96 | 709.63 | 1,041.90 | 1,698.04 |
| Cerebras E2E | 200 | 449.02 | 604.36 | 577.05 | 825.89 | 1,239.27 | 1,698.04 |

Gemini concurrency-1 failures (`14`):

```text
stream error: This model is currently experiencing high demand. Spikes in demand are usually temporary. Please try again later. (x14)
```

#### Concurrency = 2 (`200` requests per provider)

| Metric | Gemini | Cerebras |
|---|---:|---:|
| Attempted / Successful / Failed | 200 / 182 / 18 | 200 / 200 / 0 |
| Final success rate | 91.0% | 100.0% |
| First-attempt success rate | 75.0% (`150/200`) | 37.5% (`75/200`) |
| Retries (`429` hits) | 107 (`105`) | 135 (`132`) |
| Total backoff wait | 510,104.17 ms | 7,849,669.96 ms |
| Peak in-flight requests | 2 | 2 |
| Phase duration | 677,995.85 ms (`11m 18s`) | 4,075,781.49 ms (`67m 56s`) |
| Wall-clock request throughput | 0.27 req/s | 0.05 req/s |
| Completion token throughput | 33.94 tok/s | 6.28 tok/s |
| Completion tokens (total / avg) | 23,011 / 126.4 | 25,600 / 128.0 |
| Usage coverage | 182/182 | 200/200 |

| Provider / metric (ms, successful attempts) | Samples | Min | Avg | p50 | p95 | p99 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Gemini TTFT | 182 | 409.23 | 3,028.11 | 1,181.29 | 10,177.44 | 13,154.34 | 14,277.86 |
| Gemini E2E | 182 | 853.72 | 4,071.12 | 2,073.16 | 11,080.66 | 14,521.92 | 16,779.61 |
| Cerebras TTFT | 200 | 400.93 | 752.24 | 531.44 | 1,148.44 | 7,228.70 | 11,348.13 |
| Cerebras E2E | 200 | 452.48 | 817.77 | 599.15 | 1,268.09 | 7,229.46 | 11,480.31 |

Gemini concurrency-2 failures (`18`):

```text
stream error: This model is currently experiencing high demand. Spikes in demand are usually temporary. Please try again later. (x18)
```

### Interpretation

Across both runs (`3`-request zero-retry baseline and `200`-request retry-enabled comparison):

- **Streaming responsiveness (`200`-sample distributions):** On successful attempts, Cerebras (`gpt-oss-120b`) maintained ~`2.3x` faster median TTFT (`521.96 ms` at c=1, `531.44 ms` at c=2) and `3.5x–4.0x` faster median E2E (`577.05 ms` / `599.15 ms`) than Gemini (`p50 TTFT 1,241.04 ms / 1,181.29 ms`, `p50 E2E 2,295.18 ms / 2,073.16 ms`), with tight `p95` E2E (`825.89 ms` at c=1, `1,268.09 ms` at c=2).
- **Rate-limit throttling vs model capacity:** Cerebras hit `5`-RPM (`Retry-After: 56–59s`) and hourly (`Requests per hour limit exceeded`) `HTTP 429` caps (`First-attempt success: 80.5%` at c=1, `37.5%` at c=2, recovering `100%` of requests via `--retries 6`). Because Caliper reports wall-clock phase throughput and backoff separately from streaming latency, Cerebras's high per-request streaming speed is clearly visible alongside its lower quota-limited wall-clock throughput (`0.08` and `0.05 req/s`).
- **Gemini free-tier throttling & mid-stream demand errors:** Gemini hit its `15` RPM free-tier limit (`11` `429`s at c=1, `105` `429`s at c=2) plus non-retryable mid-stream high-demand errors (`14` at c=1, `18` at c=2), yielding `93.0%` and `91.0%` final success rates.
- **Same-window `TTFT == E2E` behavior on `gpt-oss-120b`:** Some Cerebras requests (e.g., baseline concurrency-1 requests `1` and `3` at `493.91 ms` and `525.61 ms`) show identical TTFT and E2E because `gpt-oss-120b` consumes reasoning tokens within `max_completion_tokens=128` (`delta.reasoning` counts toward the token budget) and delivered its generated output and stream completion together within the same read window.

These results reflect the tested free/sandbox account rate limits rather than uncapped production tiers; benchmarking higher-concurrency scaling requires matching tier rate-limit headroom.

## Example JSON report

`caliper compare --output <file>` exports structured benchmark data containing the timestamp, workload configuration, interruption status, provider metadata, phase summaries, request-level measurements, and errors.

A simplified view of the top-level structure:

```json
{
  "timestamp": "2026-12-11T11:30:06.1560527Z",
  "workload": {
    "providers": ["gemini", "cerebras"],
    "prompt": "Explain how a bounded worker pool handles backpressure.",
    "max_tokens": 128,
    "requests": 3,
    "concurrency": [1, 2],
    "timeout": "1m0s",
    "warmup": 1,
    "runs": 1
  },
  "interrupted": false,
  "runs": [
    {
      "run": 1,
      "provider": "Gemini",
      "model": "gemini-3.5-flash-lite",
      "protocol": "Gemini generateContent SSE",
      "summaries": ["..."],
      "results": ["..."]
    }
  ]
}
```

The complete report retains individual request observations and provider errors, allowing results to be examined beyond the aggregate terminal summary.

## Design considerations

A few measurement choices are intentional:

- **Provider-specific adapters:** Native streaming protocols are handled independently instead of forcing every provider through an assumed identical response format.
- **Real stream measurements:** TTFT and E2E are measured monotonically from request dispatch and received stream data, with zero retries by default (`--retries 0`). When `--retries > 0` is opted in, transient `429`/`5xx`/stream errors back off via `Retry-After` / exponential wait while streaming latencies still measure the final successful attempt and first-attempt success, retries, `429` counts, and total backoff stay explicitly reported.
- **Explicit failures:** HTTP errors, incomplete streams, dropped arrivals, and cancelled requests remain visible in the report.
- **Honest metrics:** ITL is marked unavailable when token-level timing cannot be established reliably, and token counts are never mixed across providers' tokenizers.
- **Structured output:** JSON reports preserve request-level data for repeatable analysis.

## Testing

Offline unit and local streaming mock-server tests run with zero external API calls:

```powershell
go test -count=1 -v ./...
```

## Current scope

Caliper currently supports streaming inference benchmarks using Gemini and Cerebras adapters, closed-loop concurrency scaling, burst spike phases, fixed-rate open-loop traffic generation with generator-health telemetry, side-by-side provider comparison, and JSON reporting.

It is designed to make inference behaviour observable under controlled workloads, not to claim that a small benchmark predicts production performance.

## Future directions

Potential extensions include:

- Poisson and variable arrival patterns for open-loop traffic
- More inference provider adapters
- Persistent benchmark history and automated regression detection
- Longer-running and repeated benchmark sessions
- More detailed streaming and token-level measurements where supported
- Workload profiles for RAG and multi-step AI applications

## Contributing

Contributions, provider adapters, benchmark scenarios, and measurement improvements are welcome.

If you're working on inference infrastructure or have ideas for better ways to measure streaming performance, feel free to open an issue or start a discussion.

---

**Caliper — measure the behaviour behind the response.**
