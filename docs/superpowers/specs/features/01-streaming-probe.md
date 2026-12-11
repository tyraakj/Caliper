# Spec 01 — Single Streaming Probe & SSE TTFT Measurement

**Vertical Slice:** Feature 1 of Caliper v0.1  
**Goal:** Connect `caliper` to Cerebras (`https://api.cerebras.ai/v1/chat/completions`), send one streaming chat-completion request, parse SSE events incrementally, measure strict content TTFT and end-to-end latency, capture completion token usage if returned, and surface HTTP/SSE errors cleanly.

---

## 1. User-Facing Behavior
Running `caliper run --max-tokens 128` (with `CEREBRAS_API_KEY` and `CEREBRAS_MODEL` set, or `--model`) dispatches one streaming request to Cerebras and outputs either:
- Measured TTFT, end-to-end latency, and API-reported completion tokens (or `unavailable` if not returned), or
- A non-zero exit status with the explicit HTTP, timeout, or SSE error reason.

---

## 2. Files Owned by This Slice
- `.gitignore` (ignore compiled `*.exe` artifacts)
- `go.mod` (`module caliper`, `go 1.22`, zero external dependencies; verified on `go1.27.0 windows/amd64`)
- `internal/streaming/sse.go` + `internal/streaming/sse_test.go`
- `internal/client/cerebras.go` + `internal/client/cerebras_test.go`
- `cmd/caliper/main.go` + `cmd/caliper/main_test.go` (initial single-request `run` command with `--max-tokens`, `--prompt`, `--model`, `--timeout`)

---

## 3. Technical Specification

### 3.1 Configuration & Env Validation (`cmd/caliper/main.go`)
- Flags supported in this slice:
  - `--max-tokens` (`int`, default `128`, must be `> 0`)
  - `--prompt` (`string`, default fixed deterministic prompt designed to elicit up to `--max-tokens` output, must be non-blank)
  - `--model` (`string`, optional; falls back to `CEREBRAS_MODEL`)
  - `--timeout` (`duration`, default `60s`, must be `> 0`)
- `CEREBRAS_API_KEY` is required via environment variable (never logged, printed, or committed).
- Flag parse errors / unknown subcommands exit `2`; missing env vars or invalid config values exit `1`.

### 3.2 Cerebras HTTP Client (`internal/client/cerebras.go`)
- `CerebrasClient` owns a single shared `*http.Client` with a tuned `http.Transport` (`DialContext` 10s, `TLSHandshakeTimeout` 10s, `IdleConnTimeout` 90s, `MaxIdleConns` >= 100, `MaxIdleConnsPerHost` configurable via `WithMaxIdleConnsPerHost`).
- Base URL defaults to `https://api.cerebras.ai/v1`, overridable via `WithBaseURL` for local `httptest.Server` tests.
- Dispatches `POST <baseURL>/chat/completions` with:
  - `Authorization: Bearer <CEREBRAS_API_KEY>`
  - `Content-Type: application/json`
  - `Accept: text/event-stream`
- JSON payload:
  ```json
  {
    "model": "<model>",
    "messages": [{"role": "user", "content": "<prompt>"}],
    "max_completion_tokens": 128,
    "stream": true,
    "stream_options": {"include_usage": true}
  }
  ```
- Wraps each request with `context.WithTimeout(ctx, timeout)` covering connection, headers, and full SSE body reading.
- Records `start := time.Now()` (monotonic clock) immediately prior to `httpClient.Do(req)`.
- Zero automatic retries (`POST` is never auto-retried by `net/http`).
- Always closes `resp.Body`; on non-2xx status, reads up to 8 KiB, extracts JSON `error.message` / `message` or raw snippet, and returns `HTTP <status>: <detail>`.

### 3.3 Streaming SSE Parser (`internal/streaming/sse.go`)
- Reads `resp.Body` incrementally via `bufio.Reader` (`ReadString('\n')`) to handle partial TCP reads, multi-event packets, `\r\n` and `\n` endings, and lines > 64 KiB safely.
- Ignores comment lines (`:`) and non-data fields (`event:`, `id:`, `retry:`); accumulates `data:` lines per event and flushes on blank line (and at `io.EOF`).
- Terminates cleanly on `data: [DONE]`.
- Decodes JSON chunks (`choices[].delta.content`, `choices[].delta.reasoning`, `usage.completion_tokens` as `*int`, `error.message`).
- **TTFT:** Captured on the first non-empty `choices[i].delta.content` OR `choices[i].delta.reasoning` as `time.Since(start)` so reasoning models like `gpt-oss-120b` measure time to first generated output cleanly.
- **Completion tokens:** Captured only when `usage != nil && usage.CompletionTokens != nil`.
- **Failure cases:**
  - `io.EOF` before `[DONE]` -> error (`unexpected EOF before [DONE]`)
  - Malformed JSON or inline `"error"` object -> error
  - `[DONE]` reached with zero non-empty `delta.content` or `delta.reasoning` chunks -> error (`stream completed with no non-empty generated delta`)

---

## 4. Verification & Acceptance Criteria
- `go test -v ./internal/streaming/... ./internal/client/... ./cmd/caliper/...` passes:
  - 1-byte split-read SSE stream, CRLF/multiline `data:`, `: ping` comments, `[DONE]`, trailing `usage.completion_tokens`, missing usage, reasoning-delta TTFT capture, EOF before `[DONE]`, malformed JSON, inline stream error, context cancellation.
  - Client request headers/payload check, non-2xx JSON and plain-text error parsing, timeout enforcement, single-attempt (no retry on `429`/`5xx`).
- Live smoke check (when `CEREBRAS_API_KEY` & `CEREBRAS_MODEL` are set): `caliper run --max-tokens 128` streams one real response and prints valid TTFT and latency.
