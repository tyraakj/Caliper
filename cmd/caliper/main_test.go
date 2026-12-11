package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"caliper/internal/mockserver"
	"caliper/internal/report"
)

func envMap(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestRunCLISlice1ValidationErrors(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		env      map[string]string
		wantCode int
		wantErr  string
	}{
		{
			name:     "missing subcommand",
			args:     nil,
			env:      map[string]string{},
			wantCode: 2,
			wantErr:  "Usage:",
		},
		{
			name:     "missing api key",
			args:     []string{"run"},
			env:      map[string]string{"CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "CEREBRAS_API_KEY",
		},
		{
			name:     "missing model",
			args:     []string{"run"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key"},
			wantCode: 1,
			wantErr:  "CEREBRAS_MODEL",
		},
		{
			name:     "invalid concurrency",
			args:     []string{"run", "--concurrency", "1,0,4"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "positive integer",
		},
		{
			name:     "invalid requests",
			args:     []string{"run", "--requests", "0"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "--requests",
		},
		{
			name:     "burst conflicts with explicit concurrency",
			args:     []string{"run", "--burst", "--concurrency", "1,2"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "--burst",
		},
		{
			name:     "burst rejects requests below 4",
			args:     []string{"run", "--burst", "--requests", "3"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "at least 4",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := runCLI(context.Background(), tc.args, envMap(tc.env), "", &out, &errBuf)
			if code != tc.wantCode {
				t.Fatalf("code = %d, want %d (stderr=%q)", code, tc.wantCode, errBuf.String())
			}
			if !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("stderr = %q, want substring %q", errBuf.String(), tc.wantErr)
			}
		})
	}
}

func TestRunCLIScalingMultipleLevels(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":4}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "llama3.1-8b",
	})

	var out, errBuf bytes.Buffer
	code := runCLI(context.Background(), []string{"run", "--concurrency", "1,2", "--requests", "2", "--max-tokens", "128"}, env, srv.URL, &out, &errBuf)
	if code != 0 {
		t.Fatalf("code = %d, stderr=%q", code, errBuf.String())
	}
	if requests.Load() != 4 {
		t.Fatalf("total requests = %d, want 4", requests.Load())
	}
	if !strings.Contains(out.String(), "CALIPER — INFERENCE BENCHMARK") || !strings.Contains(out.String(), "Workload: Closed-loop") || !strings.Contains(out.String(), "Peak in-flight requests:") || !strings.Contains(out.String(), "Concurrency: 1") || !strings.Contains(out.String(), "Concurrency: 2") || !strings.Contains(out.String(), "Benchmark completed successfully.") {
		t.Fatalf("unexpected scaling report output:\n%s", out.String())
	}

	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"message":"invalid api key"}}`)
	}))
	defer errSrv.Close()

	out.Reset()
	errBuf.Reset()
	code = runCLI(context.Background(), []string{"run", "--concurrency", "1", "--requests", "1"}, env, errSrv.URL, &out, &errBuf)
	if code != 1 {
		t.Fatalf("error run code = %d, want 1", code)
	}
	if !strings.Contains(out.String(), "invalid api key") || !strings.Contains(out.String(), "Benchmark completed with errors.") {
		t.Fatalf("expected invalid api key and error footer in output, got out=%q err=%q", out.String(), errBuf.String())
	}
}

func TestRunCLIBurstDefaultsAndSpikeConcurrency(t *testing.T) {
	var requests atomic.Int32
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}

		requests.Add(1)
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "llama3.1-8b",
	})

	var out, errBuf bytes.Buffer
	code := runCLI(context.Background(), []string{"run", "--burst", "--max-tokens", "64"}, env, srv.URL, &out, &errBuf)
	if code != 0 {
		t.Fatalf("burst code = %d, stderr=%q", code, errBuf.String())
	}
	// Default burst requests = 8 per phase * 3 phases = 24 requests.
	if requests.Load() != 24 {
		t.Fatalf("burst total requests = %d, want 24 (8 per phase)", requests.Load())
	}
	if maxInFlight.Load() != 4 {
		t.Fatalf("maxInFlight = %d, want 4 during Burst phase", maxInFlight.Load())
	}
	for _, want := range []string{
		"Phase: Baseline (concurrency 1)",
		"Phase: Burst (concurrency 4)",
		"Phase: Recovery (concurrency 1)",
		"Peak in-flight requests:  4",
		"Benchmark completed successfully.",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("burst output missing %q:\n%s", want, out.String())
		}
	}
}

func TestRunCLIInterruptedRunReportsProgress(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if n == 2 {
			cancel()
		}
	}))
	defer srv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "llama3.1-8b",
	})

	var out, errBuf bytes.Buffer
	code := runCLI(ctx, []string{"run", "--concurrency", "1,2", "--requests", "2"}, env, srv.URL, &out, &errBuf)
	if code != 1 {
		t.Fatalf("interrupted code = %d, want 1", code)
	}
	for _, want := range []string{
		"Benchmark interrupted.",
		"Completed phases:         1/2",
		"Completed requests:       2/4",
		"Skipped requests:         2",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("interrupted output missing %q:\n%s", want, out.String())
		}
	}
}

func TestRunCLIProviderAndModeValidation(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		env      map[string]string
		wantCode int
		wantErr  string
	}{
		{
			name:     "unknown provider",
			args:     []string{"run", "--provider", "other"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "unsupported provider",
		},
		{
			name:     "gemini missing key",
			args:     []string{"run", "--provider", "gemini"},
			env:      map[string]string{"GEMINI_MODEL": "gemini-3.8-flash"},
			wantCode: 1,
			wantErr:  "GEMINI_API_KEY",
		},
		{
			name:     "gemini missing model",
			args:     []string{"run", "--provider", "gemini"},
			env:      map[string]string{"GEMINI_API_KEY": "g-key"},
			wantCode: 1,
			wantErr:  "GEMINI_MODEL",
		},
		{
			name:     "unknown mode",
			args:     []string{"run", "--mode", "poisson"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "unsupported mode",
		},
		{
			name:     "open-loop missing target rps",
			args:     []string{"run", "--mode", "open-loop", "--duration", "1s"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "--target-rps",
		},
		{
			name:     "open-loop missing duration",
			args:     []string{"run", "--mode", "open-loop", "--target-rps", "5"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "--duration",
		},
		{
			name:     "open-loop negative queue size",
			args:     []string{"run", "--mode", "open-loop", "--target-rps", "5", "--duration", "1s", "--queue-size", "-1"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "--queue-size",
		},
		{
			name:     "open-loop rejects closed-loop concurrency",
			args:     []string{"run", "--mode", "open-loop", "--target-rps", "5", "--duration", "1s", "--concurrency", "1,2"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "--concurrency",
		},
		{
			name:     "closed-loop rejects open-loop target-rps",
			args:     []string{"run", "--target-rps", "5"},
			env:      map[string]string{"CEREBRAS_API_KEY": "k", "CEREBRAS_MODEL": "m"},
			wantCode: 1,
			wantErr:  "--target-rps",
		},
		{
			name:     "compare missing gemini key before start",
			args:     []string{"compare", "--providers", "gemini,cerebras"},
			env:      map[string]string{"CEREBRAS_API_KEY": "c-key"},
			wantCode: 1,
			wantErr:  "GEMINI_API_KEY",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := runCLI(context.Background(), tc.args, envMap(tc.env), "", &out, &errBuf)
			if code != tc.wantCode {
				t.Fatalf("code = %d, want %d (stderr=%q)", code, tc.wantCode, errBuf.String())
			}
			if !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("stderr = %q, want substring %q", errBuf.String(), tc.wantErr)
			}
		})
	}
}

func TestRunCLIOpenLoopAgainstMockServerRates(t *testing.T) {
	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "gpt-oss-120b",
	})

	t.Run("1 RPS healthy", func(t *testing.T) {
		srv := httptest.NewServer(mockserver.NewHandler(mockserver.Config{
			TTFTDelay:    5 * time.Millisecond,
			ChunkCount:   2,
			IncludeUsage: true,
		}))
		defer srv.Close()

		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{
			"run", "--mode", "open-loop", "--target-rps", "1", "--duration", "100ms", "--max-inflight", "2", "--queue-size", "4",
		}, env, srv.URL, &out, &errBuf)
		if code != 0 {
			t.Fatalf("code = %d, stderr=%q", code, errBuf.String())
		}
		if !strings.Contains(out.String(), "CALIPER — OPEN-LOOP BENCHMARK") || !strings.Contains(out.String(), "Scheduled arrivals:") {
			t.Fatalf("unexpected open-loop output:\n%s", out.String())
		}
	})

	t.Run("5 RPS slow backend independent scheduling", func(t *testing.T) {
		srv := httptest.NewServer(mockserver.NewHandler(mockserver.Config{
			TTFTDelay:    80 * time.Millisecond,
			ChunkCount:   2,
			IncludeUsage: true,
		}))
		defer srv.Close()

		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{
			"run", "--mode", "open-loop", "--target-rps", "5", "--duration", "250ms", "--max-inflight", "4", "--queue-size", "6",
		}, env, srv.URL, &out, &errBuf)
		if code != 0 {
			t.Fatalf("code = %d, stderr=%q", code, errBuf.String())
		}
		if !strings.Contains(out.String(), "Scheduled arrivals:") || !strings.Contains(out.String(), "GENERATOR HEALTH") {
			t.Fatalf("unexpected 5 RPS output:\n%s", out.String())
		}
	})

	t.Run("10 RPS saturated queue shows warning", func(t *testing.T) {
		srv := httptest.NewServer(mockserver.NewHandler(mockserver.Config{
			TTFTDelay:  250 * time.Millisecond,
			ChunkCount: 2,
		}))
		defer srv.Close()

		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{
			"run", "--mode", "open-loop", "--target-rps", "10", "--duration", "350ms", "--max-inflight", "1", "--queue-size", "1",
		}, env, srv.URL, &out, &errBuf)
		if code != 0 {
			t.Fatalf("code = %d, stderr=%q, out=%q", code, errBuf.String(), out.String())
		}
		if !strings.Contains(out.String(), "GENERATOR WARNING:") {
			t.Fatalf("expected generator warning under saturation:\n%s", out.String())
		}
	})
}

func TestRunCLIGeminiAndCrossProviderCompare(t *testing.T) {
	var orderMu sync.Mutex
	var callOrder []string
	var geminiCalls atomic.Int32
	var cerebrasCalls atomic.Int32

	geminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := geminiCalls.Add(1)
		orderMu.Lock()
		callOrder = append(callOrder, "gemini")
		orderMu.Unlock()
		_ = n

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello\"}]}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":8,\"totalTokenCount\":13}}\n\n")
	}))
	defer geminiSrv.Close()

	cerebrasSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cerebrasCalls.Add(1)
		orderMu.Lock()
		callOrder = append(callOrder, "cerebras")
		orderMu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":6}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer cerebrasSrv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "c-key",
		"GEMINI_API_KEY":   "g-key",
	})

	// 1. Single provider Gemini closed-loop run requires model
	var out, errBuf bytes.Buffer
	envWithModel := envMap(map[string]string{
		"CEREBRAS_API_KEY": "c-key",
		"GEMINI_API_KEY":   "g-key",
		"GEMINI_MODEL":     "gemini-3.8-flash",
	})
	code := runCLIWithOverrides(context.Background(), []string{"run", "--provider", "gemini", "--concurrency", "1", "--requests", "1"}, envWithModel, map[string]string{"gemini": geminiSrv.URL}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("gemini run code = %d, stderr=%q", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "Backend: Gemini") || !strings.Contains(out.String(), "gemini-3.8-flash") {
		t.Fatalf("unexpected gemini run output:\n%s", out.String())
	}

	// 2. Compare command with warmup=1, runs=2, concurrency=1, requests=2, JSON export
	geminiCalls.Store(0)
	cerebrasCalls.Store(0)
	orderMu.Lock()
	callOrder = nil
	orderMu.Unlock()
	out.Reset()
	errBuf.Reset()

	jsonPath := filepath.Join(t.TempDir(), "compare-report.json")
	code = runCLIWithOverrides(context.Background(), []string{
		"compare",
		"--providers", "gemini,cerebras",
		"--concurrency", "1",
		"--requests", "2",
		"--max-tokens", "128",
		"--warmup", "1",
		"--runs", "2",
		"--output", jsonPath,
	}, env, map[string]string{
		"gemini":   geminiSrv.URL,
		"cerebras": cerebrasSrv.URL,
	}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("compare code = %d, stderr=%q", code, errBuf.String())
	}

	// Warmup=1 + 2 runs * 2 requests = 5 calls per provider.
	if geminiCalls.Load() != 5 || cerebrasCalls.Load() != 5 {
		t.Fatalf("calls = (gemini=%d, cerebras=%d), want (5, 5)", geminiCalls.Load(), cerebrasCalls.Load())
	}

	// After 2 warmup calls (indices 0..1), Run 1 starts with gemini (indices 2,3 -> cerebras 4,5),
	// Run 2 alternates starting with cerebras (indices 6,7 -> gemini 8,9).
	orderMu.Lock()
	gotOrder := append([]string(nil), callOrder...)
	orderMu.Unlock()
	if len(gotOrder) != 10 || gotOrder[2] != "gemini" || gotOrder[4] != "cerebras" || gotOrder[6] != "cerebras" || gotOrder[8] != "gemini" {
		t.Fatalf("expected alternating order across repetitions after warmup, got %v", gotOrder)
	}

	for _, want := range []string{
		"CALIPER — PROVIDER COMPARISON",
		"gemini-3.8-flash",
		"gpt-oss-120b",
		"Run 1 — Concurrency: 1",
		"Run 2 — Concurrency: 1",
		"Comparison completed successfully.",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("compare output missing %q:\n%s", want, out.String())
		}
	}

	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read JSON output: %v", err)
	}
	var parsed report.CompareReport
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		t.Fatalf("unmarshal JSON output: %v", err)
	}
	if len(parsed.Runs) != 4 || parsed.Runs[0].Summaries[0].Successful != 2 {
		t.Fatalf("JSON runs mismatch (warmup must be excluded from measured counts): %+v", parsed.Runs)
	}
}

func TestRunCLIAndCompareWithRetriesRecoverFrom429AndLogProgress(t *testing.T) {
	var cerebrasCalls atomic.Int32
	cerebrasSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := cerebrasCalls.Add(1)
		if n == 2 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"message":"rate limit hit"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":5}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer cerebrasSrv.Close()

	geminiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":5,\"totalTokenCount\":9}}\n\n")
	}))
	defer geminiSrv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "c-key",
		"GEMINI_API_KEY":   "g-key",
	})

	// Negative retries rejected on validation.
	var badOut, badErr bytes.Buffer
	if code := runCLIWithOverrides(context.Background(), []string{"run", "--retries", "-1"}, env, nil, &badOut, &badErr); code != 1 {
		t.Fatalf("expected validation error for negative --retries, got code %d", code)
	}
	if code := runCLIWithOverrides(context.Background(), []string{"compare", "--retry-max-backoff", "0s"}, env, nil, &badOut, &badErr); code != 1 {
		t.Fatalf("expected validation error for zero --retry-max-backoff, got code %d", code)
	}

	var out, errBuf bytes.Buffer
	jsonPath := filepath.Join(t.TempDir(), "compare-retries.json")
	code := runCLIWithOverrides(context.Background(), []string{
		"compare",
		"--providers", "gemini,cerebras",
		"--concurrency", "1",
		"--requests", "2",
		"--warmup", "1",
		"--timeout", "5s",
		"--retries", "2",
		"--retry-max-backoff", "2s",
		"--output", jsonPath,
	}, env, map[string]string{
		"gemini":   geminiSrv.URL,
		"cerebras": cerebrasSrv.URL,
	}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("compare with retries failed code=%d, stderr=%q, out=%q", code, errBuf.String(), out.String())
	}

	// Warmup (call 1) + Request 1 hits 429 (call 2) and recovers (call 3) + Request 2 (call 4).
	if cerebrasCalls.Load() != 4 {
		t.Fatalf("cerebrasCalls = %d, want 4", cerebrasCalls.Load())
	}

	for _, want := range []string{
		"Retries: 2 (max backoff 2s)",
		"First-attempt success",
		"50.0%",
		"Retries (429 hits)",
		"1 (1)",
		"Comparison completed successfully.",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("compare output missing %q:\n%s", want, out.String())
		}
	}
	if !strings.Contains(errBuf.String(), "[caliper]") || !strings.Contains(errBuf.String(), "Cerebras") {
		t.Fatalf("expected live progress updates on stderr, got %q", errBuf.String())
	}

	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var parsed report.CompareReport
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if parsed.Workload.Retries != 2 || parsed.Workload.RetryMaxBackoff != "2s" {
		t.Fatalf("workload retry fields mismatch: %+v", parsed.Workload)
	}
	var retriedRecordFound bool
	for _, r := range parsed.Runs[1].Results {
		if r.Retries == 1 && r.RateLimitHits == 1 && r.Attempts == 2 && !r.FirstAttemptSucceeded {
			retriedRecordFound = true
		}
	}
	if !retriedRecordFound {
		t.Fatalf("expected retried Cerebras request record in JSON, got %+v", parsed.Runs[1].Results)
	}
}
