package benchmark

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunOpenLoopValidation(t *testing.T) {
	noop := func(ctx context.Context) RequestResult { return RequestResult{} }
	cases := []struct {
		name string
		cfg  OpenLoopConfig
		fn   Requester
	}{
		{"zero rps", OpenLoopConfig{TargetRPS: 0, Duration: 50 * time.Millisecond, MaxInFlight: 1, QueueSize: 1}, noop},
		{"zero duration", OpenLoopConfig{TargetRPS: 10, Duration: 0, MaxInFlight: 1, QueueSize: 1}, noop},
		{"zero max inflight", OpenLoopConfig{TargetRPS: 10, Duration: 50 * time.Millisecond, MaxInFlight: 0, QueueSize: 1}, noop},
		{"negative queue size", OpenLoopConfig{TargetRPS: 10, Duration: 50 * time.Millisecond, MaxInFlight: 1, QueueSize: -1}, noop},
		{"nil requester", OpenLoopConfig{TargetRPS: 10, Duration: 50 * time.Millisecond, MaxInFlight: 1, QueueSize: 1}, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := RunOpenLoop(context.Background(), tc.cfg, tc.fn); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestRunOpenLoopSchedulesIndependentlyOfBackendLatency(t *testing.T) {
	// Target: 50 RPS (20ms interval) for 105ms -> 5-6 arrivals spaced ~20ms apart,
	// while each request takes 60ms (3x longer than arrival interval).
	var active atomic.Int32
	cfg := OpenLoopConfig{
		TargetRPS:   50,
		Duration:    105 * time.Millisecond,
		MaxInFlight: 4,
		QueueSize:   10,
	}

	res, err := RunOpenLoop(context.Background(), cfg, func(ctx context.Context) RequestResult {
		active.Add(1)
		defer active.Add(-1)
		time.Sleep(60 * time.Millisecond)
		return RequestResult{TTFT: 15 * time.Millisecond, Latency: 60 * time.Millisecond}
	})
	if err != nil {
		t.Fatalf("RunOpenLoop: %v", err)
	}
	if len(res.Results) < 5 {
		t.Fatalf("scheduled arrivals = %d, want >= 5", len(res.Results))
	}
	for i := 1; i < len(res.Results); i++ {
		delta := res.Results[i].ScheduledAt.Sub(res.Results[i-1].ScheduledAt)
		if delta < 18*time.Millisecond || delta > 22*time.Millisecond {
			t.Fatalf("arrival %d interval = %v, want ~20ms regardless of 60ms backend latency", i, delta)
		}
	}
	if res.MaxInFlight > cfg.MaxInFlight {
		t.Fatalf("MaxInFlight = %d, want <= %d", res.MaxInFlight, cfg.MaxInFlight)
	}
	if res.MaxInFlight < 2 {
		t.Fatalf("expected concurrent execution (MaxInFlight >= 2), got %d", res.MaxInFlight)
	}
}

func TestRunOpenLoopBoundedQueueDropsAndDoesNotBlockScheduler(t *testing.T) {
	// 100 RPS (10ms interval) over 90ms (~9 arrivals), 1 worker blocked for 120ms, queue capacity 2.
	// Worker takes 1 job, queue holds 2 jobs, rest MUST drop without blocking scheduler!
	release := make(chan struct{})
	cfg := OpenLoopConfig{
		TargetRPS:   100,
		Duration:    85 * time.Millisecond,
		MaxInFlight: 1,
		QueueSize:   2,
	}

	doneCh := make(chan OpenLoopResult, 1)
	go func() {
		res, err := RunOpenLoop(context.Background(), cfg, func(ctx context.Context) RequestResult {
			select {
			case <-release:
			case <-ctx.Done():
				return RequestResult{Err: ctx.Err()}
			}
			return RequestResult{TTFT: time.Millisecond, Latency: 10 * time.Millisecond}
		})
		if err != nil {
			t.Errorf("RunOpenLoop: %v", err)
		}
		doneCh <- res
	}()

	time.Sleep(110 * time.Millisecond)
	close(release)
	res := <-doneCh

	if res.SchedulingDuration > 150*time.Millisecond {
		t.Fatalf("scheduler appears blocked on queue: SchedulingDuration = %v", res.SchedulingDuration)
	}
	if res.MaxQueueDepth > cfg.QueueSize {
		t.Fatalf("MaxQueueDepth = %d, exceeds QueueSize %d", res.MaxQueueDepth, cfg.QueueSize)
	}

	var dropped, cancelledQueued, dispatched int
	for _, r := range res.Results {
		switch {
		case r.Dropped:
			dropped++
		case r.CancelledQueued:
			cancelledQueued++
		default:
			dispatched++
		}
	}
	if dropped == 0 {
		t.Fatalf("expected dropped arrivals on saturated bounded queue, got results=%+v", res.Results)
	}
	if cancelledQueued == 0 {
		t.Fatalf("expected unstarted queued items marked CancelledQueued at duration end, got results=%+v", res.Results)
	}
	if dispatched == 0 {
		t.Fatalf("expected at least 1 dispatched request, got 0")
	}
}

func TestRunOpenLoopZeroQueueSizeDirectHandoffOrDrop(t *testing.T) {
	gate := make(chan struct{})
	cfg := OpenLoopConfig{
		TargetRPS:   50,
		Duration:    70 * time.Millisecond,
		MaxInFlight: 1,
		QueueSize:   0,
	}

	go func() {
		time.Sleep(100 * time.Millisecond)
		close(gate)
	}()

	res, err := RunOpenLoop(context.Background(), cfg, func(ctx context.Context) RequestResult {
		<-gate
		return RequestResult{TTFT: time.Millisecond, Latency: 10 * time.Millisecond}
	})
	if err != nil {
		t.Fatalf("RunOpenLoop: %v", err)
	}
	if res.MaxQueueDepth != 0 {
		t.Fatalf("MaxQueueDepth = %d, want 0 for QueueSize=0", res.MaxQueueDepth)
	}

	var dispatched, dropped int
	for _, r := range res.Results {
		if r.Dropped {
			dropped++
		} else if !r.CancelledQueued {
			dispatched++
		}
	}
	if dispatched != 1 || dropped < 2 {
		t.Fatalf("Zero queue size: dispatched=%d dropped=%d, want dispatched=1 dropped>=2", dispatched, dropped)
	}
}

func TestRunOpenLoopContextCancellationStopsSchedulerAndCancelsActive(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var started atomic.Int32
	cfg := OpenLoopConfig{
		TargetRPS:   20,
		Duration:    2 * time.Second,
		MaxInFlight: 1,
		QueueSize:   5,
	}

	go func() {
		time.Sleep(120 * time.Millisecond)
		cancel()
	}()

	res, err := RunOpenLoop(ctx, cfg, func(reqCtx context.Context) RequestResult {
		started.Add(1)
		<-reqCtx.Done()
		return RequestResult{Err: reqCtx.Err()}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if res.SchedulingDuration >= 500*time.Millisecond {
		t.Fatalf("SchedulingDuration = %v, expected early stop on cancel", res.SchedulingDuration)
	}
	if started.Load() != 1 {
		t.Fatalf("started = %d, want 1 (queued jobs must not start after cancel)", started.Load())
	}
}
