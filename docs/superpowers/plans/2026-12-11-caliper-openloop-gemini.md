# Caliper Open-Loop Scheduling & Gemini Integration Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement fixed-rate open-loop traffic generation with bounded queuing, bounded execution, and generator-health metrics (Spec 06), plus the shared `InferenceProvider` abstraction and native Google Gemini streaming adapter with `--provider` CLI selection (Spec 07).

**Architecture:** Extract shared SSE event framing in `internal/streaming`, introduce `internal/provider` (`InferenceProvider`, `CerebrasProvider`, `GeminiProvider`) preserving existing `internal/client` behavior, add `internal/mockserver` for deterministic local streaming tests, add `RunOpenLoop` with bounded FIFO queue + worker pool in `internal/benchmark`, extend `internal/metrics` and `internal/report` with generator-health/open-loop views, and integrate `--mode`, `--provider`, and open-loop flags in `cmd/caliper/main.go`.

**Tech Stack:** Go (`go1.27.0 windows/amd64` verified; `go.mod` targets `go 1.22`), Go standard library only.

## Global Constraints

- Design contracts: `docs/superpowers/specs/features/06-open-loop-workload.md` and `docs/superpowers/specs/features/07-gemini-integration.md`.
- Zero external dependencies (Go stdlib only).
- Zero automatic retries on any HTTP or SSE failure.
- Monotonic timestamps via `time.Now()` / `time.Since` / `time.Sub`.
- Strict no-API-key-in-logs/reports invariant; never execute live Cerebras or Gemini calls inside `go test ./...`.
- Existing closed-loop scaling (`--concurrency`) and `--burst` behavior must remain backward-compatible.
- Do not report true ITL from SSE chunk arrival timings.

---

### Task 1: Shared SSE Event Framer (`internal/streaming`)

**Files:**
- Modify: `internal/streaming/sse.go`
- Modify: `internal/streaming/sse_test.go`

**Interfaces:**
- Produces (`internal/streaming`):
  - `func ReadSSEEvents(ctx context.Context, body io.Reader, onEvent func(payload []byte) (stop bool, err error)) error`
  - Existing `ParseSSE(ctx context.Context, body io.Reader, start time.Time) (Result, error)` preserved identically using `ReadSSEEvents`.

- [ ] **Step 1: Add failing unit tests for `ReadSSEEvents` in `internal/streaming/sse_test.go`**

Append to `internal/streaming/sse_test.go`:

```go
func TestReadSSEEventsStreamsFramesAndStopsCleanlyOnEOF(t *testing.T) {
	payload := ": comment\n\n" +
		"data: {\"n\":1}\n\n" +
		"data: {\"n\":\r\n" +
		"data: 2}\r\n\r\n"

	var got []string
	err := ReadSSEEvents(context.Background(), &oneByteReader{r: strings.NewReader(payload)}, func(p []byte) (bool, error) {
		got = append(got, string(p))
		return false, nil
	})
	if err != nil {
		t.Fatalf("ReadSSEEvents: %v", err)
	}
	if len(got) != 2 || got[0] != `{"n":1}` || got[1] != "{\"n\":\n2}" {
		t.Fatalf("events = %#v", got)
	}
}

func TestReadSSEEventsStopsEarlyWhenCallbackReturnsStop(t *testing.T) {
	payload := "data: first\n\ndata: second\n\n"
	var count int
	err := ReadSSEEvents(context.Background(), strings.NewReader(payload), func(p []byte) (bool, error) {
		count++
		return true, nil
	})
	if err != nil {
		t.Fatalf("ReadSSEEvents: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}
}
```

- [ ] **Step 2: Run SSE tests to confirm RED**

Run: `go test -v ./internal/streaming/...`
Expected: FAIL (`undefined: ReadSSEEvents`).

- [ ] **Step 3: Implement `ReadSSEEvents` and refactor `ParseSSE` onto it in `internal/streaming/sse.go`**

Update `internal/streaming/sse.go`:

```go
package streaming

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// Result holds measurements from a completed streaming chat completion.
type Result struct {
	TTFT                time.Duration
	Latency             time.Duration
	CompletionTokens    int
	HasCompletionTokens bool
}

type sseChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		CompletionTokens *int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// ReadSSEEvents reads SSE data events incrementally from body until io.EOF or onEvent returns stop=true.
func ReadSSEEvents(ctx context.Context, body io.Reader, onEvent func(payload []byte) (stop bool, err error)) error {
	if onEvent == nil {
		return errors.New("onEvent callback must not be nil")
	}

	reader := bufio.NewReader(body)
	var dataLines []string

	flush := func() (bool, error) {
		if len(dataLines) == 0 {
			return false, nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		return onEvent([]byte(payload))
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case trimmed == "":
				stop, ferr := flush()
				if ferr != nil {
					return ferr
				}
				if stop {
					return nil
				}
			case strings.HasPrefix(trimmed, ":"):
				// SSE comment / keepalive; ignore.
			case strings.HasPrefix(trimmed, "data:"):
				val := strings.TrimPrefix(trimmed, "data:")
				val = strings.TrimPrefix(val, " ")
				dataLines = append(dataLines, val)
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				_, ferr := flush()
				return ferr
			}
			return fmt.Errorf("read SSE stream: %w", err)
		}
	}
}

// ParseSSE incrementally parses an OpenAI-compatible SSE stream until data: [DONE],
// capturing TTFT on the first non-empty delta.content and end-to-end latency on completion.
func ParseSSE(ctx context.Context, body io.Reader, start time.Time) (Result, error) {
	var result Result
	var gotContent bool
	var sawDone bool

	err := ReadSSEEvents(ctx, body, func(payload []byte) (bool, error) {
		if strings.TrimSpace(string(payload)) == "[DONE]" {
			sawDone = true
			return true, nil
		}

		var chunk sseChunk
		if err := json.Unmarshal(payload, &chunk); err != nil {
			return false, fmt.Errorf("decode SSE chunk: %w", err)
		}
		if chunk.Error != nil {
			msg := strings.TrimSpace(chunk.Error.Message)
			if msg == "" {
				msg = "unknown stream error"
			}
			return false, fmt.Errorf("stream error: %s", msg)
		}

		for _, ch := range chunk.Choices {
			if ch.Delta.Content != "" && !gotContent {
				result.TTFT = time.Since(start)
				gotContent = true
				break
			}
		}

		if chunk.Usage != nil && chunk.Usage.CompletionTokens != nil {
			result.CompletionTokens = *chunk.Usage.CompletionTokens
			result.HasCompletionTokens = true
		}
		return false, nil
	})
	if err != nil {
		return Result{}, err
	}

	if !sawDone {
		return Result{}, errors.New("unexpected EOF before [DONE]")
	}
	if !gotContent {
		return Result{}, errors.New("stream completed with no non-empty content delta")
	}

	result.Latency = time.Since(start)
	return result, nil
}
```

- [ ] **Step 4: Run SSE tests to confirm GREEN**

Run: `go test -count=1 -v ./internal/streaming/...`
Expected: PASS across all tests in `internal/streaming`.

---

### Task 2: Local Streaming Mock Server (`internal/mockserver`)

**Files:**
- Create: `internal/mockserver/server.go`
- Test: `internal/mockserver/server_test.go`

**Interfaces:**
- Produces (`internal/mockserver`):
  - `type Config struct { TTFTDelay, ChunkDelay, TotalDuration time.Duration; ChunkCount int; ChunkText string; IncludeUsage bool; CompletionTokens int; Rate429, Rate500, FailureRate float64; Seed int64 }`
  - `func NewHandler(cfg Config) http.Handler`

- [ ] **Step 1: Write failing tests in `internal/mockserver/server_test.go`**
  - Verify streaming SSE chunks, TTFT delay, chunk count, `usage.completion_tokens`, `[DONE]`.
  - Verify `Rate429 = 1.0` returns HTTP 429 JSON error.
  - Verify `Rate500 = 1.0` returns HTTP 500 JSON error.
  - Verify `FailureRate = 1.0` closes connection abruptly / fails before `[DONE]` when parsed by `streaming.ParseSSE`.
- [ ] **Step 2: Run `go test -v ./internal/mockserver/...` (verify RED)**
- [ ] **Step 3: Implement `internal/mockserver/server.go`**
  - Deterministic/thread-safe `sync.Mutex` + `*rand.Rand` (seeded via `cfg.Seed`, defaulting to `1` if zero) for `Rate429` / `Rate500` / `FailureRate`.
  - Respects `r.Context().Done()` during `TTFTDelay`, `ChunkDelay`, and `TotalDuration` sleeps so timeouts/cancellations return immediately without hanging `httptest.Server.Close()`.
  - Uses `http.Hijacker` or truncates stream before `[DONE]` when `FailureRate` triggers mid-stream connection failure.
- [ ] **Step 4: Run `go test -count=1 -v ./internal/mockserver/...` (verify GREEN)**

---

### Task 3: Open-Loop Scheduler, Bounded Queue & Worker Pool (`internal/benchmark/openloop.go`)

**Files:**
- Create: `internal/benchmark/openloop.go`
- Test: `internal/benchmark/openloop_test.go`

**Interfaces:**
- Produces (`internal/benchmark`):
  - `type OpenLoopConfig struct { TargetRPS float64; Duration time.Duration; MaxInFlight int; QueueSize int }`
  - `type ScheduledRequestResult struct { ID int; ScheduledAt, EnqueuedAt, DispatchedAt, CompletedAt time.Time; TTFT, Latency time.Duration; CompletionTokens int; HasCompletionTokens bool; Dropped bool; CancelledQueued bool; Err error }`
  - `type OpenLoopResult struct { Config OpenLoopConfig; SchedulingDuration, TotalDuration time.Duration; MaxInFlight, MaxQueueDepth int; Results []ScheduledRequestResult }`
  - `func RunOpenLoop(ctx context.Context, cfg OpenLoopConfig, reqFn Requester) (OpenLoopResult, error)`

- [ ] **Step 1: Write failing tests in `internal/benchmark/openloop_test.go`**
  - Config validation (zero/negative RPS, duration, max-inflight, negative queue-size, nil `reqFn`).
  - Fixed-rate arrival timestamps computed from common `start` (`ScheduledAt` spacing matches `1/TargetRPS` even when backend takes longer than interval — proving non-completion-dependent scheduling).
  - Bounded queue drops arrivals cleanly when full (`Dropped == true`, scheduler never blocks waiting on full queue, `MaxQueueDepth <= QueueSize`).
  - `QueueSize == 0` accepts only when an idle worker is available and drops otherwise.
  - Bounded worker pool never exceeds `MaxInFlight` concurrently and uses fixed worker goroutines (never 1 goroutine per arrival).
  - Duration expiration stops scheduling/dispatching unstarted queued jobs (`CancelledQueued == true`), allows already-dispatched requests to finish, and joins all workers before returning.
  - Parent `ctx` cancellation stops scheduling, passes cancelled `ctx` to active workers, and counts unstarted queued jobs as `CancelledQueued`.
- [ ] **Step 2: Run `go test -v ./internal/benchmark/...` (verify RED)**
- [ ] **Step 3: Implement `internal/benchmark/openloop.go`**
  - Wait for all `MaxInFlight` worker goroutines to enter ready state before capturing `start := time.Now()`.
  - Scheduler computes `scheduledAt := start.Add(time.Duration(float64(k) * float64(time.Second) / cfg.TargetRPS))` for `k = 0, 1, ...` while `scheduledAt.Sub(start) < cfg.Duration`.
  - Mutex + `sync.Cond` bounded queue with `maxDepth`, `idleWorkers` direct-handoff guard for `queueSize == 0`, non-blocking `tryEnqueue`, and `closeAndDrain()` on scheduling window close or `ctx` cancel.
  - Tracks `inFlight` & `peakInFlight` atomically.
  - Combines `dropped`, `dispatched`, and `cancelledQueued` into `Results` sorted by `ID`.
- [ ] **Step 4: Run `go test -count=1 -v ./internal/benchmark/...` (verify GREEN)**

---

### Task 4: Open-Loop Metrics & Terminal Reporting (`internal/metrics`, `internal/report`)

**Files:**
- Create: `internal/metrics/openloop.go`
- Test: `internal/metrics/openloop_test.go`
- Modify: `internal/report/terminal.go`
- Modify: `internal/report/terminal_test.go`

**Interfaces:**
- Consumes (`internal/metrics`): `benchmark.OpenLoopResult`, `benchmark.ScheduledRequestResult`, existing `computeLatencyStats`
- Produces (`internal/metrics`):
  - `type OpenLoopSummary struct { ... }` (TargetRPS, SchedulingDuration, BenchmarkDuration, ScheduledArrivals, Enqueued, Dispatched, Dropped, CancelledQueued, Completed, Successful, Failed, SuccessRate, MaxInFlight, MaxQueueDepth, AchievedDispatchRPS, SchedulerLag LatencyStats, AvgQueueWait time.Duration, GeneratorSaturated bool, RequestThroughput float64, HasRequestThroughput bool, TTFT LatencyStats, EndToEnd LatencyStats, ITLAvailable bool, HasUsage bool, UsageCount int, TotalCompletionTokens int, AvgCompletionTokens float64, CompletionTokenThroughput float64, HasCompletionTokenThroughput bool, Errors []string }`
  - `func SummarizeOpenLoop(res benchmark.OpenLoopResult) OpenLoopSummary`
- Produces (`internal/report`):
  - `func RenderOpenLoop(w io.Writer, meta RunMetadata, summary metrics.OpenLoopSummary) error`

- [ ] **Step 1: Write failing metrics & reporter tests**
  - `internal/metrics/openloop_test.go`: scheduled/enqueued/dispatched/dropped/cancelled counts, scheduler lag (`Avg/P50/P95/Max`), avg queue wait, `MaxQueueDepth`, `AchievedDispatchRPS` (`Dispatched / SchedulingDuration`), `RequestThroughput` (`Successful / BenchmarkDuration`), `GeneratorSaturated` true when `Dropped > 0`, `CancelledQueued > 0`, or `AchievedDispatchRPS < TargetRPS * 0.95`, and false when healthy.
  - `internal/report/terminal_test.go`: `RenderOpenLoop` checks all sections (`TRAFFIC GENERATION`, `EXECUTION`, `GENERATOR HEALTH`, `LATENCY`, `Completion token usage`, `GENERATOR WARNING`, `Errors`, outcome footer).
- [ ] **Step 2: Run `go test -v ./internal/metrics/... ./internal/report/...` (verify RED)**
- [ ] **Step 3: Implement `internal/metrics/openloop.go` and `RenderOpenLoop` in `internal/report/terminal.go`**
- [ ] **Step 4: Run `go test -count=1 -v ./internal/metrics/... ./internal/report/...` (verify GREEN)**

---

### Task 5: Provider Abstraction & Native Gemini Adapter (`internal/provider`)

**Files:**
- Create: `internal/provider/provider.go`
- Create: `internal/provider/cerebras.go`
- Create: `internal/provider/gemini.go`
- Test: `internal/provider/provider_test.go`

**Interfaces:**
- Consumes: `caliper/internal/client`, `caliper/internal/streaming`
- Produces (`internal/provider`):
  - `type CompletionRequest struct { Model, Prompt string; MaxCompletionTokens int }`
  - `type CompletionResult struct { TTFT, Latency time.Duration; PromptTokens, CompletionTokens, TotalTokens int; HasCompletionTokens bool; FinishReason string }`
  - `type InferenceProvider interface { Name() string; Protocol() string; StreamCompletion(ctx context.Context, req CompletionRequest) (CompletionResult, error) }`
  - `func NewCerebrasProvider(apiKey string, timeout time.Duration, opts ...client.ClientOption) (*CerebrasProvider, error)`
  - `func NewGeminiProvider(apiKey string, timeout time.Duration, opts ...GeminiOption) (*GeminiProvider, error)`
  - `func WithGeminiBaseURL(baseURL string) GeminiOption`
  - `func WithGeminiMaxIdleConnsPerHost(n int) GeminiOption`

- [ ] **Step 1: Write failing provider tests in `internal/provider/provider_test.go`**
  - `CerebrasProvider` delegates cleanly and exposes `Name() == "Cerebras"`.
  - `GeminiProvider` validation (empty API key, non-positive timeout, empty model, non-positive max tokens).
  - `GeminiProvider` sends `POST /models/<model>:streamGenerateContent?alt=sse`, header `x-goog-api-key`, Gemini JSON payload (`contents[0].parts[0].text`, `generationConfig.maxOutputTokens`), without OpenAI-specific fields (`stream_options`, `max_completion_tokens`).
  - `GeminiProvider` SSE parsing across split-byte reads: skips empty/metadata/thought-only chunks, triggers TTFT on first non-empty visible `candidates[0].content.parts[*].text`, handles multiple parts per event, extracts `usageMetadata` (`promptTokenCount`, `candidatesTokenCount`, `totalTokenCount`), handles missing usage (`HasCompletionTokens == false`), extracts `finishReason`.
  - `GeminiProvider` error handling: HTTP 401/429/500 JSON error parsing without retries, mid-stream SSE `"error"` object, interrupted stream with no `finishReason`, empty completion (no generated text), timeout/context cancellation.
- [ ] **Step 2: Run `go test -v ./internal/provider/...` (verify RED)**
- [ ] **Step 3: Implement `provider.go`, `cerebras.go`, and `gemini.go`**
- [ ] **Step 4: Run `go test -count=1 -v ./internal/provider/...` (verify GREEN)**

---

### Task 6: CLI Integration (`cmd/caliper/main.go`) + End-to-End Mock Tests + README

**Files:**
- Modify: `cmd/caliper/main.go`
- Modify: `cmd/caliper/main_test.go`
- Modify: `README.md`

**Interfaces:**
- Flags added on `caliper run`:
  - `--provider` (`"cerebras"` | `"gemini"`, default `"cerebras"`)
  - `--mode` (`"closed-loop"` | `"open-loop"`, default `"closed-loop"`)
  - `--target-rps` (`float64`)
  - `--duration` (`time.Duration`)
  - `--max-inflight` (`int`, default `10`)
  - `--queue-size` (`int`, default `20`)

- [ ] **Step 1: Write failing CLI & end-to-end integration tests in `cmd/caliper/main_test.go`**
  - Provider validation: unknown `--provider`, missing `GEMINI_API_KEY` / `GEMINI_MODEL` when `--provider gemini`, `--model` overrides `GEMINI_MODEL`.
  - Mode validation: unknown `--mode`, `--mode open-loop` missing `--target-rps` / `--duration`, non-positive `--max-inflight`, negative `--queue-size`, conflicting flags (`--mode open-loop` + `--concurrency` / `--burst` / `--requests`; `--mode closed-loop` + `--target-rps` / `--duration`).
  - Open-loop integration tests against `internal/mockserver` at 1 RPS, 5 RPS, and 10 RPS with slow mock backend verifying independent arrival scheduling, queue drops/saturation warning, bounded in-flight `<= max-inflight`, and complete `RenderOpenLoop` report.
  - Gemini closed-loop, burst, open-loop, and cancellation tests against mock Gemini `:streamGenerateContent?alt=sse` server verifying `Provider: Gemini` (reported as `Backend: Gemini`), `Protocol: Gemini generateContent SSE`, and parity with Cerebras.
  - Existing closed-loop & burst Cerebras tests stay green.
- [ ] **Step 2: Run `go test -v ./cmd/caliper/...` (verify RED)**
- [ ] **Step 3: Implement `--provider` and `--mode open-loop` in `cmd/caliper/main.go` and update `README.md`**
- [ ] **Step 4: Run full uncached test suite, `go vet ./...`, and `go build -o caliper.exe ./cmd/caliper`**

Run: `go test -count=1 -v ./...; go vet ./...; go build -o caliper.exe ./cmd/caliper`
Expected: PASS across all 8 packages (`cmd/caliper`, `internal/benchmark`, `internal/client`, `internal/metrics`, `internal/mockserver`, `internal/provider`, `internal/report`, `internal/streaming`), exit 0.
