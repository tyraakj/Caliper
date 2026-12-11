# Spec 07 — Gemini Integration & End-to-End Benchmark Validation

**Vertical Slice:** Feature 7 of Caliper  
**Depends On:** Specs 01–06  
**Goal:** Integrate Google's Gemini API as a real streaming inference backend and validate the complete Caliper execution pipeline using live inference requests. The same benchmark engine must subsequently be validated against Cerebras.

---

## 1. Objective

Caliper must be validated against a real inference backend, not just through isolated unit tests.

Gemini will be the first live end-to-end validation target.

The benchmark must exercise:

1. CLI configuration.
2. Provider selection.
3. Workload construction.
4. Closed-loop and open-loop scheduling.
5. Bounded worker execution.
6. HTTP request construction.
7. Streaming response processing.
8. TTFT and end-to-end latency measurement.
9. Metrics aggregation.
10. Terminal reporting.

The same execution pipeline must support both Gemini and Cerebras.

**Core principle:** Gemini is a real inference backend, not a special testing implementation. It must use the same workload scheduler, worker pool, metrics aggregator and reporting pipeline as every other provider.

## 2. Scope

### In scope

- Gemini API authentication.
- Gemini streaming API integration.
- Gemini-specific request and response translation.
- Shared provider interface.
- Provider selection through CLI.
- Closed-loop end-to-end validation.
- Open-loop end-to-end validation.
- Concurrency and burst validation.
- Streaming metrics validation.
- Failure and cancellation handling.
- Live Gemini benchmark execution.
- Subsequent Cerebras validation using the same test scenarios.

### Out of scope

- Model quality evaluation.
- Distributed load generation.
- Dashboard implementation.
- Automatic retries.
- Automatic provider fallback.
- Provider ranking.
- Cost benchmarking.
- Gemini-specific workload scheduling.

## 3. Gemini API Configuration

Use the Gemini Developer API through Google AI Studio.

Environment variables:

```powershell
$env:GEMINI_API_KEY="your-api-key"
$env:GEMINI_MODEL="your-available-model-id"
```

The model identifier must remain configurable.

Use Google's native streaming endpoint:

```text
https://generativelanguage.googleapis.com/v1beta/models/{MODEL_ID}:streamGenerateContent?alt=sse
```

Authentication:

```text
x-goog-api-key: YOUR_API_KEY
```

Do not place the API key in terminal output, benchmark reports or persisted results.

Before executing a benchmark:

- Validate that the API key is present.
- Validate the selected model configuration.
- Return a clear error for invalid credentials or unavailable models.
- Do not start the workload when configuration validation fails.

## 4. Provider Abstraction

Use a shared provider interface:

```go
type InferenceProvider interface {
    Name() string

    StreamCompletion(
        ctx context.Context,
        req CompletionRequest,
    ) (CompletionResult, error)
}
```

Structure:

```text
internal/
  provider/
    provider.go
    cerebras.go
    gemini.go
```

Gemini adapter responsibilities:

- Construct Gemini-compatible request payloads.
- Attach API authentication.
- Call the native Gemini streaming endpoint.
- Parse Gemini SSE events.
- Extract generated text.
- Extract token usage where available.
- Normalize errors into Caliper's common error representation.
- Respect context cancellation and request timeouts.

Do not put Gemini-specific response parsing inside the benchmark runner.

## 5. Gemini Request Translation

Gemini uses a different request structure from OpenAI-compatible Chat Completions APIs.

The adapter must translate Caliper's common request into Gemini's native format:

```json
{
  "contents": [
    {
      "role": "user",
      "parts": [
        {
          "text": "Explain how a bounded worker pool works."
        }
      ]
    }
  ],
  "generationConfig": {
    "maxOutputTokens": 128
  }
}
```

Requirements:

- Use the configured model.
- Use the existing prompt.
- Respect the configured output-token limit.
- Enable streaming through the native streaming endpoint (`?alt=sse`).
- Avoid unsupported OpenAI-specific fields.
- Keep provider-specific translation inside the adapter.

The request timeout must cover connection establishment, response headers and stream consumption.

## 6. Gemini Streaming and SSE Parsing

Gemini streams `GenerateContentResponse` objects through Server-Sent Events (terminating on stream `io.EOF` after final chunk/finishReason rather than `[DONE]`).

The adapter must extract text from:

```text
candidates[0].content.parts[*].text
```

Requirements:

- Support incremental SSE reads.
- Support events split across network reads.
- Support multiple content parts (including reasoning/thought text parts for TTFT across reasoning models).
- Handle empty or metadata-only events.
- Handle finish reasons (`STOP`, `MAX_TOKENS`, safety/block reasons).
- Handle API error responses (HTTP non-2xx and mid-stream `error` objects).
- Handle stream interruption (premature `EOF` without valid `finishReason` or text).
- Handle context cancellation.
- Detect streams that terminate without a valid completion.

The existing generic SSE framing parser (`streaming.ReadSSEEvents`) is reused; provider-specific JSON decoding remains separate.

### TTFT
Measure TTFT from the request dispatch timestamp to the first non-empty generated text (`part.Text != ""`, including reasoning/thought parts on reasoning models). Do not use empty or metadata-only events as TTFT.

### End-to-end latency
Measure from request dispatch to the end of the completed streaming response.

### Token usage
Extract available `usageMetadata`:
- `promptTokenCount`
- `candidatesTokenCount` (completion tokens)
- `totalTokenCount`

If usage is missing, mark it unavailable rather than estimating it from response length.

### ITL
Do not report true ITL unless reliable token-level timing exists. SSE event arrival intervals must not be treated as token-generation intervals.

## 7. CLI Integration

Add Gemini to provider selection:

```bash
caliper run --provider gemini
```

Supported providers:
- `cerebras` (default, preserving existing behavior; reads `CEREBRAS_API_KEY` and `CEREBRAS_MODEL`)
- `gemini` (reads `GEMINI_API_KEY` and `GEMINI_MODEL`)

All common workload flags work identically across providers (`--mode`, `--concurrency`, `--requests`, `--target-rps`, `--duration`, `--max-inflight`, `--queue-size`, `--burst`, `--max-tokens`, `--prompt`, `--model`, `--timeout`).

## 8. Validation Scenarios & Quota Protection

- Live API tests remain opt-in and separate from `go test ./...` (unit & integration tests use deterministic local `httptest` servers).
- Start live validation with small smoke tests (`--concurrency 1 --requests 1 --max-tokens 128`, then small closed-loop, open-loop 1 RPS for 10s, and burst), followed by Cerebras parity runs when Cerebras credentials are configured.
- Do not automatically retry failed requests.

## 9. Terminal Reporting

Report header displays the selected provider (`Cerebras` or `Gemini`), model, protocol (`OpenAI-compatible Chat Completions` vs `Gemini generateContent SSE`), and workload mode (`Closed-loop` vs `Open-loop`), keeping identical traffic, execution, generator-health, latency, throughput, and error sections across providers.
