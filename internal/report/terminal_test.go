package report

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"caliper/internal/metrics"
)

func TestRenderFormatsCompleteSuccessReport(t *testing.T) {
	var buf bytes.Buffer
	summaries := []metrics.LevelSummary{
		{
			PhaseName:            "Concurrency: 1",
			Concurrency:          1,
			Duration:             300 * time.Millisecond,
			TotalRequests:        3,
			Attempted:            3,
			Successful:           3,
			Failed:               0,
			SuccessRate:          1.0,
			RequestThroughput:    10.0,
			HasRequestThroughput: true,
			TTFT: metrics.LatencyStats{
				HasStats: true,
				Min:      15 * time.Millisecond,
				Average:  20 * time.Millisecond,
				P50:      20 * time.Millisecond,
				P95:      25 * time.Millisecond,
				Max:      25 * time.Millisecond,
			},
			EndToEnd: metrics.LatencyStats{
				HasStats: true,
				Min:      80 * time.Millisecond,
				Average:  100 * time.Millisecond,
				P50:      100 * time.Millisecond,
				P95:      120 * time.Millisecond,
				Max:      120 * time.Millisecond,
			},
			ITLAvailable:                 false,
			HasUsage:                     true,
			UsageCount:                   3,
			TotalCompletionTokens:        150,
			AvgCompletionTokens:          50.0,
			CompletionTokenThroughput:    500.0,
			HasCompletionTokenThroughput: true,
		},
	}

	if err := Render(&buf, "llama3.1-8b", summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	required := []string{
		"CALIPER — CEREBRAS BENCHMARK",
		"Model: llama3.1-8b",
		"Streaming: enabled",
		"Concurrency: 1",
		"Success rate: 100.0%",
		"Request throughput: 10.00 req/s",
		"TTFT",
		"End-to-end latency",
		"ITL:          unavailable (no token-level SSE boundaries)",
		"Completion tokens",
		"Usage coverage: 3/3 successful requests",
		"Total:          150",
		"Avg/req:        50.0",
		"Throughput:     500.00 tok/s",
		"Benchmark completed successfully.",
	}
	for _, want := range required {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "Skipped:") {
		t.Fatalf("unexpected Skipped line when Skipped == 0:\n%s", out)
	}
}

func TestRenderFormatsPartialUsageCoverageAndSkippedRequests(t *testing.T) {
	var buf bytes.Buffer
	summaries := []metrics.LevelSummary{
		{
			PhaseName:                    "Concurrency: 4",
			Concurrency:                  4,
			Duration:                     500 * time.Millisecond,
			TotalRequests:                10,
			Attempted:                    8,
			Successful:                   8,
			Failed:                       0,
			Skipped:                      2,
			SuccessRate:                  1.0,
			RequestThroughput:            16.0,
			HasRequestThroughput:         true,
			TTFT:                         metrics.LatencyStats{HasStats: true, Min: time.Millisecond, Average: time.Millisecond, P50: time.Millisecond, P95: time.Millisecond, Max: time.Millisecond},
			EndToEnd:                     metrics.LatencyStats{HasStats: true, Min: 2 * time.Millisecond, Average: 2 * time.Millisecond, P50: 2 * time.Millisecond, P95: 2 * time.Millisecond, Max: 2 * time.Millisecond},
			HasUsage:                     true,
			UsageCount:                   5,
			TotalCompletionTokens:        100,
			AvgCompletionTokens:          20.0,
			CompletionTokenThroughput:    200.0,
			HasCompletionTokenThroughput: true,
		},
	}

	if err := Render(&buf, "llama3.1-8b", summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"Skipped:      2",
		"Usage coverage: 5/8 successful requests",
		"Total:          100",
		"Avg/req:        20.0",
		"Throughput:     200.00 tok/s",
		"Benchmark completed with errors.",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
}

func TestRenderFormatsAllFailedAndUnavailableUsage(t *testing.T) {
	var buf bytes.Buffer
	summaries := []metrics.LevelSummary{
		{
			PhaseName:            "Burst",
			Concurrency:          4,
			Duration:             100 * time.Millisecond,
			TotalRequests:        2,
			Attempted:            2,
			Successful:           0,
			Failed:               2,
			SuccessRate:          0,
			RequestThroughput:    0,
			HasRequestThroughput: true,
			ITLAvailable:         false,
			HasUsage:             false,
			Errors:               []string{"HTTP 429: rate limit"},
		},
	}

	if err := Render(&buf, "llama3.1-8b", summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"Phase: Burst (concurrency 4)",
		"Failed:       2",
		"Average:    n/a",
		"Completion tokens: unavailable (usage not returned)",
		"HTTP 429: rate limit",
		"Benchmark completed with errors.",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "Benchmark completed successfully.") {
		t.Fatalf("failed run must not print 'Benchmark completed successfully.':\n%s", out)
	}
}
