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
	meta := RunMetadata{
		Backend:         "Cerebras",
		Model:           "llama3.1-8b",
		Protocol:        "OpenAI-compatible Chat Completions",
		Workload:        "Closed-loop",
		PlannedPhases:   1,
		PlannedRequests: 3,
	}
	summaries := []metrics.LevelSummary{
		{
			PhaseName:            "Concurrency: 1",
			Concurrency:          1,
			PeakInFlight:         1,
			Duration:             300 * time.Millisecond,
			TotalRequests:        3,
			Attempted:            3,
			Successful:           3,
			Failed:               0,
			SuccessRate:          1.0,
			RequestThroughput:    10.0,
			HasRequestThroughput: true,
			TTFT: metrics.LatencyStats{
				HasStats:    true,
				SampleCount: 3,
				Min:         15 * time.Millisecond,
				Average:     20 * time.Millisecond,
				P50:         20 * time.Millisecond,
				P95:         25 * time.Millisecond,
				Max:         25 * time.Millisecond,
			},
			EndToEnd: metrics.LatencyStats{
				HasStats:    true,
				SampleCount: 3,
				Min:         80 * time.Millisecond,
				Average:     100 * time.Millisecond,
				P50:         100 * time.Millisecond,
				P95:         120 * time.Millisecond,
				Max:         120 * time.Millisecond,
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

	if err := Render(&buf, meta, summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	required := []string{
		"CALIPER — INFERENCE BENCHMARK",
		"Backend: Cerebras",
		"Model: llama3.1-8b",
		"Protocol: OpenAI-compatible Chat Completions",
		"Streaming: enabled",
		"Workload: Closed-loop",
		"Concurrency: 1",
		"Configured concurrency:   1",
		"Peak in-flight requests:  1",
		"Success rate:             100.0%",
		"Request throughput:       10.00 req/s",
		"Completion throughput:    500.00 tok/s",
		"TTFT (3 samples)",
		"End-to-end latency (3 samples)",
		"ITL: unavailable",
		"Reason: No reliable token-level SSE boundaries.",
		"Completion token usage",
		"Coverage:                 3/3 successful requests",
		"Total:                    150",
		"Average:                  50.0",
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

func TestRenderFormatsInterruptedRunAndPartialUsage(t *testing.T) {
	var buf bytes.Buffer
	meta := RunMetadata{
		Backend:         "Cerebras",
		Model:           "llama3.1-8b",
		Protocol:        "OpenAI-compatible Chat Completions",
		Workload:        "Closed-loop",
		PlannedPhases:   3,
		PlannedRequests: 24,
		Interrupted:     true,
	}
	summaries := []metrics.LevelSummary{
		{
			PhaseName:            "Concurrency: 1",
			Concurrency:          1,
			PeakInFlight:         1,
			Duration:             200 * time.Millisecond,
			TotalRequests:        8,
			Attempted:            8,
			Successful:           8,
			SuccessRate:          1.0,
			RequestThroughput:    40.0,
			HasRequestThroughput: true,
			TTFT:                 metrics.LatencyStats{HasStats: true, SampleCount: 8, Min: time.Millisecond, Average: time.Millisecond, P50: time.Millisecond, P95: time.Millisecond, Max: time.Millisecond},
			EndToEnd:             metrics.LatencyStats{HasStats: true, SampleCount: 8, Min: 2 * time.Millisecond, Average: 2 * time.Millisecond, P50: 2 * time.Millisecond, P95: 2 * time.Millisecond, Max: 2 * time.Millisecond},
		},
		{
			PhaseName:                    "Concurrency: 2",
			Concurrency:                  2,
			PeakInFlight:                 2,
			Duration:                     500 * time.Millisecond,
			TotalRequests:                8,
			Attempted:                    5,
			Successful:                   5,
			Skipped:                      3,
			SuccessRate:                  1.0,
			RequestThroughput:            10.0,
			HasRequestThroughput:         true,
			TTFT:                         metrics.LatencyStats{HasStats: true, SampleCount: 5, Min: time.Millisecond, Average: time.Millisecond, P50: time.Millisecond, P95: time.Millisecond, Max: time.Millisecond},
			EndToEnd:                     metrics.LatencyStats{HasStats: true, SampleCount: 5, Min: 2 * time.Millisecond, Average: 2 * time.Millisecond, P50: 2 * time.Millisecond, P95: 2 * time.Millisecond, Max: 2 * time.Millisecond},
			HasUsage:                     true,
			UsageCount:                   3,
			TotalCompletionTokens:        90,
			AvgCompletionTokens:          30.0,
			CompletionTokenThroughput:    180.0,
			HasCompletionTokenThroughput: true,
		},
	}

	if err := Render(&buf, meta, summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"Coverage:                 3/5 successful requests",
		"Benchmark interrupted.",
		"Completed phases:         1/3",
		"Completed requests:       13/24",
		"Skipped requests:         11",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "Benchmark completed successfully.") {
		t.Fatalf("interrupted run must not print 'Benchmark completed successfully.':\n%s", out)
	}
}

func TestRenderFormatsAllFailedAndUnavailableUsage(t *testing.T) {
	var buf bytes.Buffer
	meta := RunMetadata{
		Backend:         "Cerebras",
		Model:           "llama3.1-8b",
		Protocol:        "OpenAI-compatible Chat Completions",
		Workload:        "Closed-loop",
		PlannedPhases:   1,
		PlannedRequests: 2,
	}
	summaries := []metrics.LevelSummary{
		{
			PhaseName:            "Burst",
			Concurrency:          4,
			PeakInFlight:         2,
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

	if err := Render(&buf, meta, summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"Phase: Burst (concurrency 4)",
		"Peak in-flight requests:  2",
		"Failed:                   2",
		"TTFT (0 samples)",
		"  Average:                n/a",
		"Completion throughput:    unavailable (usage not returned)",
		"Completion token usage:   unavailable (usage not returned)",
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

func TestRenderOpenLoopIncludesTrafficGeneratorHealthAndWarning(t *testing.T) {
	var buf bytes.Buffer
	meta := RunMetadata{
		Backend:  "Local Mock",
		Model:    "mock-model",
		Protocol: "OpenAI-compatible Chat Completions",
		Workload: "Open-loop",
	}
	summary := metrics.OpenLoopSummary{
		Config: metrics.OpenLoopConfigView{
			TargetRPS:   10,
			Duration:    30 * time.Second,
			MaxInFlight: 10,
			QueueSize:   20,
		},
		SchedulingDuration:  30 * time.Second,
		BenchmarkDuration:   31 * time.Second,
		ScheduledArrivals:   300,
		Enqueued:            280,
		Dispatched:          275,
		Dropped:             20,
		CancelledQueued:     5,
		Completed:           275,
		Successful:          270,
		Failed:              5,
		SuccessRate:         270.0 / 275.0,
		MaxInFlight:         10,
		MaxQueueDepth:       20,
		AchievedDispatchRPS: 275.0 / 30.0,
		SchedulerLag: metrics.LatencyStats{
			HasStats:    true,
			SampleCount: 275,
			Min:         1 * time.Millisecond,
			Average:     12 * time.Millisecond,
			P50:         10 * time.Millisecond,
			P95:         35 * time.Millisecond,
			P99:         45 * time.Millisecond,
			Max:         50 * time.Millisecond,
		},
		AvgQueueWait:                 8 * time.Millisecond,
		GeneratorSaturated:           true,
		RequestThroughput:            270.0 / 31.0,
		HasRequestThroughput:         true,
		TTFT:                         metrics.LatencyStats{HasStats: true, SampleCount: 270, Min: 20 * time.Millisecond, Average: 30 * time.Millisecond, P50: 25 * time.Millisecond, P95: 45 * time.Millisecond, P99: 55 * time.Millisecond, Max: 60 * time.Millisecond},
		EndToEnd:                     metrics.LatencyStats{HasStats: true, SampleCount: 270, Min: 100 * time.Millisecond, Average: 150 * time.Millisecond, P50: 140 * time.Millisecond, P95: 220 * time.Millisecond, P99: 250 * time.Millisecond, Max: 280 * time.Millisecond},
		HasUsage:                     true,
		UsageCount:                   270,
		TotalCompletionTokens:        2700,
		AvgCompletionTokens:          10.0,
		CompletionTokenThroughput:    2700.0 / 31.0,
		HasCompletionTokenThroughput: true,
		Errors:                       []string{"HTTP 429: rate limit"},
	}

	if err := RenderOpenLoop(&buf, meta, summary); err != nil {
		t.Fatalf("RenderOpenLoop: %v", err)
	}
	out := buf.String()

	for _, want := range []string{
		"CALIPER — OPEN-LOOP BENCHMARK",
		"Provider: Local Mock",
		"Mode: Open-loop",
		"Target RPS: 10.00",
		"TRAFFIC GENERATION",
		"Scheduled arrivals:       300",
		"Enqueued:                 280",
		"Dispatched:               275",
		"Dropped:                  20",
		"Cancelled queued:         5",
		"EXECUTION",
		"Maximum in-flight:        10",
		"GENERATOR HEALTH",
		"Achieved dispatch RPS:    9.17",
		"Average scheduler lag:",
		"p95 scheduler lag:",
		"Maximum queue depth:      20",
		"LATENCY",
		"GENERATOR WARNING:",
		"Benchmark completed with errors.",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("open-loop report missing %q:\n%s", want, out)
		}
	}
}

func TestRenderIncludesRetryTelemetryWhenConfiguredOrTriggered(t *testing.T) {
	var buf bytes.Buffer
	meta := RunMetadata{
		Backend:         "Cerebras",
		Model:           "gpt-oss-120b",
		Protocol:        "OpenAI-compatible Chat Completions",
		Workload:        "Closed-loop",
		Retries:         3,
		PlannedPhases:   1,
		PlannedRequests: 2,
	}
	summaries := []metrics.LevelSummary{
		{
			PhaseName:               "Concurrency: 2",
			Concurrency:             2,
			PeakInFlight:            2,
			Duration:                1500 * time.Millisecond,
			TotalRequests:           2,
			Attempted:               2,
			Successful:              2,
			SuccessRate:             1.0,
			FirstAttemptSuccessful:  1,
			FirstAttemptSuccessRate: 0.5,
			TotalRetries:            2,
			TotalRateLimitHits:      2,
			TotalBackoffDuration:    1200 * time.Millisecond,
			RequestThroughput:       2.0 / 1.5,
			HasRequestThroughput:    true,
			TTFT:                    metrics.LatencyStats{HasStats: true, SampleCount: 2, Min: 20 * time.Millisecond, Average: 25 * time.Millisecond, P50: 25 * time.Millisecond, P95: 30 * time.Millisecond, Max: 30 * time.Millisecond},
			EndToEnd:                metrics.LatencyStats{HasStats: true, SampleCount: 2, Min: 50 * time.Millisecond, Average: 60 * time.Millisecond, P50: 60 * time.Millisecond, P95: 70 * time.Millisecond, Max: 70 * time.Millisecond},
		},
	}

	if err := Render(&buf, meta, summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()
	for _, want := range []string{
		"Max retries: 3",
		"First-attempt success:    50.0%",
		"Retries / HTTP 429 hits:  2 (2 rate-limited)",
		"Total retry backoff:      1200.00 ms",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("report missing retry telemetry %q:\n%s", want, out)
		}
	}
}

func TestRenderDeduplicatesRepeatedErrorsWithCounts(t *testing.T) {
	var buf bytes.Buffer
	meta := RunMetadata{
		Backend:         "Cerebras",
		Model:           "gpt-oss-120b",
		Protocol:        "OpenAI-compatible Chat Completions",
		Workload:        "Closed-loop",
		PlannedPhases:   1,
		PlannedRequests: 4,
	}
	summaries := []metrics.LevelSummary{
		{
			PhaseName:     "Concurrency: 2",
			Concurrency:   2,
			TotalRequests: 4,
			Attempted:     4,
			Failed:        4,
			Errors: []string{
				"HTTP 429: limit",
				"HTTP 429: limit",
				"HTTP 502: gateway",
				"HTTP 429: limit",
			},
		},
	}

	if err := Render(&buf, meta, summaries); err != nil {
		t.Fatalf("Render: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "  1. HTTP 429: limit (x3)") || !strings.Contains(out, "  2. HTTP 502: gateway\n") {
		t.Fatalf("expected deduplicated errors with count, got:\n%s", out)
	}
}
