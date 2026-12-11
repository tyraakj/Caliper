package report

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"caliper/internal/metrics"
)

func TestRenderComparisonAndJSONExport(t *testing.T) {
	rep := CompareReport{
		Timestamp: time.Date(2026, 12, 11, 16, 30, 0, 0, time.UTC),
		Workload: CompareConfig{
			Providers:   []string{"gemini", "cerebras"},
			Prompt:      "Explain how a bounded worker pool handles backpressure.",
			MaxTokens:   128,
			Requests:    3,
			Concurrency: []int{1},
			Timeout:     "60s",
			Warmup:      1,
			Runs:        1,
		},
		Runs: []ProviderRunReport{
			{
				RunIndex: 1,
				Provider: "Gemini",
				Model:    "gemini-3.8-flash",
				Protocol: "Gemini generateContent SSE",
				Summaries: []metrics.LevelSummary{
					{
						PhaseName:                    "Concurrency: 1",
						Concurrency:                  1,
						Duration:                     600 * time.Millisecond,
						TotalRequests:                3,
						Attempted:                    3,
						Successful:                   3,
						SuccessRate:                  1.0,
						RequestThroughput:            5.0,
						HasRequestThroughput:         true,
						TTFT:                         metrics.LatencyStats{HasStats: true, SampleCount: 3, P50: 40 * time.Millisecond, P95: 50 * time.Millisecond, P99: 50 * time.Millisecond},
						EndToEnd:                     metrics.LatencyStats{HasStats: true, SampleCount: 3, P50: 190 * time.Millisecond, P95: 210 * time.Millisecond, P99: 210 * time.Millisecond},
						HasUsage:                     true,
						UsageCount:                   3,
						TotalCompletionTokens:        90,
						CompletionTokenThroughput:    150.0,
						HasCompletionTokenThroughput: true,
					},
				},
			},
			{
				RunIndex: 1,
				Provider: "Cerebras",
				Model:    "gpt-oss-120b",
				Protocol: "OpenAI-compatible Chat Completions",
				Summaries: []metrics.LevelSummary{
					{
						PhaseName:                    "Concurrency: 1",
						Concurrency:                  1,
						Duration:                     300 * time.Millisecond,
						TotalRequests:                3,
						Attempted:                    3,
						Successful:                   2,
						Failed:                       1,
						SuccessRate:                  2.0 / 3.0,
						RequestThroughput:            2.0 / 0.3,
						HasRequestThroughput:         true,
						TTFT:                         metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 20 * time.Millisecond, P95: 25 * time.Millisecond, P99: 25 * time.Millisecond},
						EndToEnd:                     metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 90 * time.Millisecond, P95: 100 * time.Millisecond, P99: 100 * time.Millisecond},
						HasUsage:                     true,
						UsageCount:                   2,
						TotalCompletionTokens:        100,
						CompletionTokenThroughput:    100.0 / 0.3,
						HasCompletionTokenThroughput: true,
						Errors:                       []string{"HTTP 429: rate limit"},
					},
				},
			},
		},
	}

	var buf bytes.Buffer
	if err := RenderComparison(&buf, rep); err != nil {
		t.Fatalf("RenderComparison: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"CALIPER — PROVIDER COMPARISON",
		"Max output tokens: 128",
		"Concurrency: 1",
		"GEMINI",
		"CEREBRAS",
		"gemini-3.8-flash",
		"gpt-oss-120b",
		"TTFT p50",
		"TTFT p95",
		"TTFT p99",
		"E2E p50",
		"E2E p95",
		"E2E p99",
		"Request throughput",
		"Output token throughput",
		"Usage coverage",
		"3/3",
		"2/2",
		"HTTP 429: rate limit",
		"Client-observed latency",
		"Comparison completed with errors.",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("comparison report missing %q:\n%s", want, out)
		}
	}

	outPath := filepath.Join(t.TempDir(), "compare.json")
	if err := WriteComparisonJSON(outPath, rep); err != nil {
		t.Fatalf("WriteComparisonJSON: %v", err)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var decoded CompareReport
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal JSON: %v", err)
	}
	if len(decoded.Runs) != 2 || decoded.Runs[0].Provider != "Gemini" || decoded.Runs[1].Model != "gpt-oss-120b" {
		t.Fatalf("decoded JSON mismatch: %+v", decoded)
	}
}

func TestRenderComparisonAndJSONExportWithRetries(t *testing.T) {
	rep := CompareReport{
		Timestamp: time.Date(2026, 12, 11, 16, 30, 0, 0, time.UTC),
		Workload: CompareConfig{
			Providers:       []string{"gemini", "cerebras"},
			Prompt:          "Explain backpressure.",
			MaxTokens:       128,
			Requests:        2,
			Concurrency:     []int{1},
			Timeout:         "2m0s",
			Retries:         6,
			RetryMaxBackoff: "1m0s",
			Warmup:          1,
			Runs:            1,
		},
		Runs: []ProviderRunReport{
			{
				RunIndex: 1,
				Provider: "Gemini",
				Model:    "gemini-3.5-flash-lite",
				Protocol: "Gemini generateContent SSE",
				Summaries: []metrics.LevelSummary{
					{
						PhaseName:               "Concurrency: 1",
						Concurrency:             1,
						Duration:                500 * time.Millisecond,
						TotalRequests:           2,
						Attempted:               2,
						Successful:              2,
						SuccessRate:             1.0,
						FirstAttemptSuccessful:  2,
						FirstAttemptSuccessRate: 1.0,
						RequestThroughput:       4.0,
						HasRequestThroughput:    true,
						TTFT:                    metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 40 * time.Millisecond, P95: 50 * time.Millisecond, P99: 50 * time.Millisecond},
						EndToEnd:                metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 100 * time.Millisecond, P95: 110 * time.Millisecond, P99: 110 * time.Millisecond},
					},
				},
			},
			{
				RunIndex: 1,
				Provider: "Cerebras",
				Model:    "gpt-oss-120b",
				Protocol: "OpenAI-compatible Chat Completions",
				Summaries: []metrics.LevelSummary{
					{
						PhaseName:               "Concurrency: 1",
						Concurrency:             1,
						Duration:                2200 * time.Millisecond,
						TotalRequests:           2,
						Attempted:               2,
						Successful:              2,
						SuccessRate:             1.0,
						FirstAttemptSuccessful:  1,
						FirstAttemptSuccessRate: 0.5,
						TotalRetries:            1,
						TotalRateLimitHits:      1,
						TotalBackoffDuration:    1000 * time.Millisecond,
						RequestThroughput:       2.0 / 2.2,
						HasRequestThroughput:    true,
						TTFT:                    metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 25 * time.Millisecond, P95: 30 * time.Millisecond, P99: 30 * time.Millisecond},
						EndToEnd:                metrics.LatencyStats{HasStats: true, SampleCount: 2, P50: 60 * time.Millisecond, P95: 70 * time.Millisecond, P99: 70 * time.Millisecond},
					},
				},
				Results: []RequestRecord{
					{
						Phase:                 "Concurrency: 1",
						Concurrency:           1,
						TTFTMs:                25,
						LatencyMs:             60,
						Attempts:              2,
						Retries:               1,
						RateLimitHits:         1,
						BackoffMs:             1000,
						FirstAttemptSucceeded: false,
					},
				},
			},
		},
	}

	var buf bytes.Buffer
	if err := RenderComparison(&buf, rep); err != nil {
		t.Fatalf("RenderComparison: %v", err)
	}
	out := buf.String()
	for _, want := range []string{
		"Timeout: 2m0s",
		"Retries: 6 (max backoff 1m0s)",
		"First-attempt success",
		"50.0%",
		"Retries (429 hits)",
		"1 (1)",
		"Total backoff",
		"1000.00 ms",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("comparison report missing %q:\n%s", want, out)
		}
	}

	outPath := filepath.Join(t.TempDir(), "compare-retries.json")
	if err := WriteComparisonJSON(outPath, rep); err != nil {
		t.Fatalf("WriteComparisonJSON: %v", err)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var decoded CompareReport
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal JSON: %v", err)
	}
	if decoded.Workload.Retries != 6 || decoded.Workload.RetryMaxBackoff != "1m0s" {
		t.Fatalf("decoded workload retry metadata mismatch: %+v", decoded.Workload)
	}
	if len(decoded.Runs[1].Results) != 1 || decoded.Runs[1].Results[0].RateLimitHits != 1 || decoded.Runs[1].Results[0].Retries != 1 {
		t.Fatalf("decoded request retry metadata mismatch: %+v", decoded.Runs[1].Results)
	}
}
