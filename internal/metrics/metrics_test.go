package metrics

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"caliper/internal/benchmark"
)

func TestSummarizeAllSuccessWithUsageAndThroughput(t *testing.T) {
	phase := benchmark.PhaseResult{
		Phase:        benchmark.PhaseSpec{Name: "Concurrency: 4", Concurrency: 4, Requests: 4},
		Duration:     200 * time.Millisecond, // Concurrent phase duration, NOT sum of latencies (400ms)
		PeakInFlight: 4,
		Results: []benchmark.RequestResult{
			{TTFT: 10 * time.Millisecond, Latency: 80 * time.Millisecond, CompletionTokens: 20, HasCompletionTokens: true},
			{TTFT: 30 * time.Millisecond, Latency: 120 * time.Millisecond, CompletionTokens: 40, HasCompletionTokens: true},
			{TTFT: 20 * time.Millisecond, Latency: 100 * time.Millisecond, CompletionTokens: 30, HasCompletionTokens: true},
			{TTFT: 40 * time.Millisecond, Latency: 100 * time.Millisecond, CompletionTokens: 30, HasCompletionTokens: true},
		},
	}

	s := Summarize(phase)
	if s.TotalRequests != 4 || s.Attempted != 4 || s.Successful != 4 || s.Failed != 0 || s.Skipped != 0 || s.PeakInFlight != 4 {
		t.Fatalf("counts/peak mismatch: %+v", s)
	}
	if s.SuccessRate != 1.0 {
		t.Fatalf("SuccessRate = %v, want 1.0", s.SuccessRate)
	}
	if s.ITLAvailable {
		t.Fatal("ITLAvailable = true, want false")
	}

	// Sorted TTFT: [10, 20, 30, 40]ms -> Min=10, Avg=25, P50=20, P95=40, P99=40, Max=40
	if !s.TTFT.HasStats || s.TTFT.SampleCount != 4 || s.TTFT.Min != 10*time.Millisecond || s.TTFT.Average != 25*time.Millisecond || s.TTFT.P50 != 20*time.Millisecond || s.TTFT.P95 != 40*time.Millisecond || s.TTFT.P99 != 40*time.Millisecond || s.TTFT.Max != 40*time.Millisecond {
		t.Fatalf("TTFT stats mismatch: %+v", s.TTFT)
	}

	// Request throughput = 4 / 0.2s = 20.0 req/s (not 4 / 0.4s = 10.0)
	if !s.HasRequestThroughput || math.Abs(s.RequestThroughput-20.0) > 1e-6 {
		t.Fatalf("RequestThroughput = (%v, %v), want (20.0, true)", s.RequestThroughput, s.HasRequestThroughput)
	}

	// Completion tokens: total 120, avg 30.0, throughput 120 / 0.2s = 600.0 tok/s
	if !s.HasUsage || s.UsageCount != 4 || s.TotalCompletionTokens != 120 {
		t.Fatalf("usage summary mismatch: %+v", s)
	}
	if math.Abs(s.AvgCompletionTokens-30.0) > 1e-6 {
		t.Fatalf("AvgCompletionTokens = %v, want 30.0", s.AvgCompletionTokens)
	}
	if !s.HasCompletionTokenThroughput || math.Abs(s.CompletionTokenThroughput-600.0) > 1e-6 {
		t.Fatalf("CompletionTokenThroughput = (%v, %v), want (600.0, true)", s.CompletionTokenThroughput, s.HasCompletionTokenThroughput)
	}
}

func TestSummarizePartialTokenUsageCoverage(t *testing.T) {
	// 8 successful requests, only 5 report usage -> average divides by 5, not 8.
	results := make([]benchmark.RequestResult, 0, 8)
	for i := 0; i < 5; i++ {
		results = append(results, benchmark.RequestResult{
			TTFT:                10 * time.Millisecond,
			Latency:             50 * time.Millisecond,
			CompletionTokens:    10,
			HasCompletionTokens: true,
		})
	}
	for i := 0; i < 3; i++ {
		results = append(results, benchmark.RequestResult{
			TTFT:    10 * time.Millisecond,
			Latency: 50 * time.Millisecond,
		})
	}

	s := Summarize(benchmark.PhaseResult{
		Phase:    benchmark.PhaseSpec{Name: "Concurrency: 4", Concurrency: 4, Requests: 8},
		Duration: 250 * time.Millisecond,
		Results:  results,
	})
	if s.Successful != 8 || s.UsageCount != 5 || s.TotalCompletionTokens != 50 {
		t.Fatalf("unexpected counts: Successful=%d UsageCount=%d Total=%d", s.Successful, s.UsageCount, s.TotalCompletionTokens)
	}
	if math.Abs(s.AvgCompletionTokens-10.0) > 1e-6 {
		t.Fatalf("AvgCompletionTokens = %v, want 10.0 (across 5 reporting requests)", s.AvgCompletionTokens)
	}
	if !s.HasCompletionTokenThroughput || math.Abs(s.CompletionTokenThroughput-200.0) > 1e-6 {
		t.Fatalf("CompletionTokenThroughput = (%v, %v), want (200.0, true)", s.CompletionTokenThroughput, s.HasCompletionTokenThroughput)
	}
}

func TestSummarizeExcludesFailuresAndSkippedFromLatencyAndErrors(t *testing.T) {
	phase := benchmark.PhaseResult{
		Phase:    benchmark.PhaseSpec{Name: "Concurrency: 2", Concurrency: 2, Requests: 5},
		Duration: 500 * time.Millisecond,
		Results: []benchmark.RequestResult{
			{TTFT: 15 * time.Millisecond, Latency: 100 * time.Millisecond},
			{Err: errors.New("HTTP 500: boom")},
			{TTFT: 25 * time.Millisecond, Latency: 200 * time.Millisecond},
			{Skipped: true, Err: context.Canceled},
			{Skipped: true, Err: context.Canceled},
		},
	}

	s := Summarize(phase)
	if s.TotalRequests != 5 || s.Attempted != 3 || s.Successful != 2 || s.Failed != 1 || s.Skipped != 2 {
		t.Fatalf("counts mismatch: %+v", s)
	}
	if math.Abs(s.SuccessRate-(2.0/3.0)) > 1e-6 {
		t.Fatalf("SuccessRate = %v, want 2/3 (excluding skipped)", s.SuccessRate)
	}
	if len(s.Errors) != 1 || s.Errors[0] != "HTTP 500: boom" {
		t.Fatalf("Errors = %v, want [HTTP 500: boom] (skipped must not inflate backend errors)", s.Errors)
	}
	if !s.TTFT.HasStats || s.TTFT.Min != 15*time.Millisecond || s.TTFT.Max != 25*time.Millisecond {
		t.Fatalf("TTFT stats = %+v", s.TTFT)
	}
	if s.HasUsage || s.HasCompletionTokenThroughput {
		t.Fatal("expected usage and token throughput unavailable when API omitted usage")
	}
	if !s.HasRequestThroughput || math.Abs(s.RequestThroughput-4.0) > 1e-6 {
		t.Fatalf("RequestThroughput = %v, want 4.0 req/s", s.RequestThroughput)
	}
}

func TestSummarizeAllFailed(t *testing.T) {
	phase := benchmark.PhaseResult{
		Phase:    benchmark.PhaseSpec{Name: "Concurrency: 1", Concurrency: 1, Requests: 2},
		Duration: 100 * time.Millisecond,
		Results: []benchmark.RequestResult{
			{Err: errors.New("err1")},
			{Err: errors.New("err2")},
		},
	}

	s := Summarize(phase)
	if s.TTFT.HasStats || s.EndToEnd.HasStats {
		t.Fatal("expected HasStats == false when Successful == 0")
	}
	if !s.HasRequestThroughput || s.RequestThroughput != 0 {
		t.Fatalf("RequestThroughput = (%v, %v), want (0, true)", s.RequestThroughput, s.HasRequestThroughput)
	}
}

func TestSummarizeRetryAndRateLimitMetrics(t *testing.T) {
	phase := benchmark.PhaseResult{
		Phase:    benchmark.PhaseSpec{Name: "Concurrency: 2", Concurrency: 2, Requests: 3},
		Duration: 2 * time.Second,
		Results: []benchmark.RequestResult{
			{
				TTFT:                  10 * time.Millisecond,
				Latency:               50 * time.Millisecond,
				Attempts:              1,
				FirstAttemptSucceeded: true,
			},
			{
				TTFT:                  15 * time.Millisecond,
				Latency:               60 * time.Millisecond,
				Attempts:              3,
				RateLimitHits:         2,
				BackoffDuration:       400 * time.Millisecond,
				FirstAttemptSucceeded: false,
			},
			{
				Attempts:              2,
				RateLimitHits:         2,
				BackoffDuration:       200 * time.Millisecond,
				FirstAttemptSucceeded: false,
				Err:                   errors.New("HTTP 429: limit"),
			},
		},
	}

	s := Summarize(phase)
	if s.FirstAttemptSuccessful != 1 {
		t.Fatalf("FirstAttemptSuccessful = %d, want 1", s.FirstAttemptSuccessful)
	}
	if math.Abs(s.FirstAttemptSuccessRate-(1.0/3.0)) > 1e-6 {
		t.Fatalf("FirstAttemptSuccessRate = %v, want 1/3", s.FirstAttemptSuccessRate)
	}
	if s.TotalRetries != 3 {
		t.Fatalf("TotalRetries = %d, want 3", s.TotalRetries)
	}
	if s.TotalRateLimitHits != 4 {
		t.Fatalf("TotalRateLimitHits = %d, want 4", s.TotalRateLimitHits)
	}
	if s.TotalBackoffDuration != 600*time.Millisecond {
		t.Fatalf("TotalBackoffDuration = %v, want 600ms", s.TotalBackoffDuration)
	}
}
