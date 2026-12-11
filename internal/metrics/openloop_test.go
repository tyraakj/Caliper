package metrics

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"caliper/internal/benchmark"
)

func TestSummarizeOpenLoopHealthyRun(t *testing.T) {
	base := time.Now()
	res := benchmark.OpenLoopResult{
		Config: benchmark.OpenLoopConfig{
			TargetRPS:   10,
			Duration:    500 * time.Millisecond,
			MaxInFlight: 5,
			QueueSize:   10,
		},
		SchedulingDuration: 500 * time.Millisecond,
		TotalDuration:      550 * time.Millisecond,
		MaxInFlight:        2,
		MaxQueueDepth:      1,
		Results: []benchmark.ScheduledRequestResult{
			{
				ID: 0, ScheduledAt: base, EnqueuedAt: base.Add(1 * time.Millisecond), DispatchedAt: base.Add(2 * time.Millisecond), CompletedAt: base.Add(42 * time.Millisecond),
				TTFT: 10 * time.Millisecond, Latency: 40 * time.Millisecond, CompletionTokens: 10, HasCompletionTokens: true,
			},
			{
				ID: 1, ScheduledAt: base.Add(100 * time.Millisecond), EnqueuedAt: base.Add(101 * time.Millisecond), DispatchedAt: base.Add(103 * time.Millisecond), CompletedAt: base.Add(153 * time.Millisecond),
				TTFT: 20 * time.Millisecond, Latency: 50 * time.Millisecond, CompletionTokens: 20, HasCompletionTokens: true,
			},
			{
				ID: 2, ScheduledAt: base.Add(200 * time.Millisecond), EnqueuedAt: base.Add(200 * time.Millisecond), DispatchedAt: base.Add(204 * time.Millisecond), CompletedAt: base.Add(264 * time.Millisecond),
				TTFT: 30 * time.Millisecond, Latency: 60 * time.Millisecond, CompletionTokens: 30, HasCompletionTokens: true,
			},
			{
				ID: 3, ScheduledAt: base.Add(300 * time.Millisecond), EnqueuedAt: base.Add(301 * time.Millisecond), DispatchedAt: base.Add(305 * time.Millisecond), CompletedAt: base.Add(365 * time.Millisecond),
				TTFT: 20 * time.Millisecond, Latency: 60 * time.Millisecond, CompletionTokens: 20, HasCompletionTokens: true,
			},
			{
				ID: 4, ScheduledAt: base.Add(400 * time.Millisecond), EnqueuedAt: base.Add(401 * time.Millisecond), DispatchedAt: base.Add(403 * time.Millisecond), CompletedAt: base.Add(443 * time.Millisecond),
				TTFT: 15 * time.Millisecond, Latency: 40 * time.Millisecond, CompletionTokens: 20, HasCompletionTokens: true,
			},
		},
	}

	s := SummarizeOpenLoop(res)
	if s.ScheduledArrivals != 5 || s.Enqueued != 5 || s.Dispatched != 5 || s.Dropped != 0 || s.CancelledQueued != 0 {
		t.Fatalf("traffic counts mismatch: %+v", s)
	}
	if s.Completed != 5 || s.Successful != 5 || s.Failed != 0 || s.SuccessRate != 1.0 {
		t.Fatalf("execution counts mismatch: %+v", s)
	}
	if math.Abs(s.AchievedDispatchRPS-10.0) > 1e-6 {
		t.Fatalf("AchievedDispatchRPS = %v, want 10.0", s.AchievedDispatchRPS)
	}
	if s.GeneratorSaturated {
		t.Fatal("GeneratorSaturated = true, want false for healthy 10.0/10.0 RPS run")
	}
	// SchedulerLag samples: [2, 3, 4, 5, 3]ms -> avg=3.4ms, max=5ms
	if !s.SchedulerLag.HasStats || s.SchedulerLag.Max != 5*time.Millisecond {
		t.Fatalf("SchedulerLag mismatch: %+v", s.SchedulerLag)
	}
	// QueueWait samples: [1, 2, 4, 4, 2]ms -> total=13ms, avg=2.6ms
	if s.AvgQueueWait != 2600*time.Microsecond {
		t.Fatalf("AvgQueueWait = %v, want 2.6ms", s.AvgQueueWait)
	}
	// Request throughput uses BenchmarkDuration (0.55s)
	wantReqThroughput := 5.0 / 0.55
	if !s.HasRequestThroughput || math.Abs(s.RequestThroughput-wantReqThroughput) > 1e-6 {
		t.Fatalf("RequestThroughput = %v, want %v", s.RequestThroughput, wantReqThroughput)
	}
	wantTokThroughput := 100.0 / 0.55
	if !s.HasCompletionTokenThroughput || math.Abs(s.CompletionTokenThroughput-wantTokThroughput) > 1e-6 {
		t.Fatalf("CompletionTokenThroughput = %v, want %v", s.CompletionTokenThroughput, wantTokThroughput)
	}
}

func TestSummarizeOpenLoopDetectsSaturationDropsCancelledAndFailures(t *testing.T) {
	base := time.Now()
	res := benchmark.OpenLoopResult{
		Config: benchmark.OpenLoopConfig{
			TargetRPS:   10,
			Duration:    1 * time.Second,
			MaxInFlight: 2,
			QueueSize:   2,
		},
		SchedulingDuration: 1 * time.Second,
		TotalDuration:      1200 * time.Millisecond,
		MaxInFlight:        2,
		MaxQueueDepth:      2,
		Results: []benchmark.ScheduledRequestResult{
			{ID: 0, ScheduledAt: base, EnqueuedAt: base, DispatchedAt: base, CompletedAt: base.Add(100 * time.Millisecond), TTFT: 20 * time.Millisecond, Latency: 100 * time.Millisecond},
			{ID: 1, ScheduledAt: base.Add(100 * time.Millisecond), EnqueuedAt: base.Add(100 * time.Millisecond), DispatchedAt: base.Add(110 * time.Millisecond), CompletedAt: base.Add(210 * time.Millisecond), Err: errors.New("HTTP 429: limit")},
			{ID: 2, ScheduledAt: base.Add(200 * time.Millisecond), EnqueuedAt: base.Add(200 * time.Millisecond), Dropped: true},
			{ID: 3, ScheduledAt: base.Add(300 * time.Millisecond), EnqueuedAt: base.Add(300 * time.Millisecond), CancelledQueued: true, Err: context.DeadlineExceeded},
		},
	}

	s := SummarizeOpenLoop(res)
	if s.ScheduledArrivals != 4 || s.Enqueued != 3 || s.Dispatched != 2 || s.Dropped != 1 || s.CancelledQueued != 1 {
		t.Fatalf("counts mismatch: %+v", s)
	}
	if s.Successful != 1 || s.Failed != 1 || math.Abs(s.SuccessRate-0.5) > 1e-6 {
		t.Fatalf("execution mismatch: %+v", s)
	}
	if len(s.Errors) != 1 || s.Errors[0] != "HTTP 429: limit" {
		t.Fatalf("Errors = %v, want [HTTP 429: limit]", s.Errors)
	}
	if !s.GeneratorSaturated {
		t.Fatal("expected GeneratorSaturated = true when dropped > 0 / below target RPS")
	}
}
