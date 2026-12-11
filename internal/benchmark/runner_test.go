package benchmark

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunRespectsConcurrencyBoundsAndSequentialPhases(t *testing.T) {
	var inFlight atomic.Int32
	var maxObserved sync.Map // map[string]int32
	var phaseOrder []string
	var mu sync.Mutex

	phases := []PhaseSpec{
		{Name: "Concurrency: 1", Concurrency: 1, Requests: 2},
		{Name: "Concurrency: 4", Concurrency: 4, Requests: 6},
		{Name: "Concurrency: 2", Concurrency: 2, Requests: 2},
	}

	var totalCalls atomic.Int32
	out, err := Run(context.Background(), phases, func(ctx context.Context) RequestResult {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)

		callIdx := totalCalls.Add(1)
		phaseLabel := "Concurrency: 1"
		if callIdx > 2 && callIdx <= 8 {
			phaseLabel = "Concurrency: 4"
		} else if callIdx > 8 {
			phaseLabel = "Concurrency: 2"
		}

		mu.Lock()
		if len(phaseOrder) == 0 || phaseOrder[len(phaseOrder)-1] != phaseLabel {
			phaseOrder = append(phaseOrder, phaseLabel)
		}
		mu.Unlock()

		for {
			prevAny, _ := maxObserved.LoadOrStore(phaseLabel, cur)
			prev := prevAny.(int32)
			if cur <= prev || maxObserved.CompareAndSwap(phaseLabel, prev, cur) {
				break
			}
		}

		time.Sleep(25 * time.Millisecond)
		return RequestResult{
			TTFT:    10 * time.Millisecond,
			Latency: 25 * time.Millisecond,
		}
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("len(out) = %d, want 3", len(out))
	}

	checkMax := func(name string, wantExact int32) {
		v, ok := maxObserved.Load(name)
		if !ok {
			t.Fatalf("missing phase %q observation", name)
		}
		if v.(int32) != wantExact {
			t.Fatalf("%s max in-flight = %d, want %d", name, v.(int32), wantExact)
		}
	}
	checkMax("Concurrency: 1", 1)
	checkMax("Concurrency: 4", 4)
	checkMax("Concurrency: 2", 2)

	if out[0].PeakInFlight != 1 || out[1].PeakInFlight != 4 || out[2].PeakInFlight != 2 {
		t.Fatalf("PeakInFlight = (%d, %d, %d), want (1, 4, 2)", out[0].PeakInFlight, out[1].PeakInFlight, out[2].PeakInFlight)
	}

	// Concurrency 4 with 6 requests * 25ms takes ~50ms (2 waves), well below serial 150ms.
	if out[1].Duration >= 120*time.Millisecond {
		t.Fatalf("Concurrency 4 duration = %v, expected concurrent execution < 120ms", out[1].Duration)
	}
	if len(phaseOrder) != 3 || phaseOrder[0] != "Concurrency: 1" || phaseOrder[1] != "Concurrency: 4" || phaseOrder[2] != "Concurrency: 2" {
		t.Fatalf("phaseOrder = %v, want [Concurrency: 1 Concurrency: 4 Concurrency: 2]", phaseOrder)
	}
}

func TestRunRequestsLessThanConcurrency(t *testing.T) {
	var calls atomic.Int32
	out, err := Run(context.Background(), []PhaseSpec{{Name: "Concurrency: 5", Concurrency: 5, Requests: 2}}, func(ctx context.Context) RequestResult {
		calls.Add(1)
		return RequestResult{TTFT: time.Millisecond, Latency: 2 * time.Millisecond}
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if calls.Load() != 2 || len(out[0].Results) != 2 {
		t.Fatalf("calls=%d len(Results)=%d, want 2", calls.Load(), len(out[0].Results))
	}
}

func TestRunRecordsFailuresWithoutRetries(t *testing.T) {
	var calls atomic.Int32
	phases := []PhaseSpec{{Name: "Concurrency: 2", Concurrency: 2, Requests: 3}}

	out, err := Run(context.Background(), phases, func(ctx context.Context) RequestResult {
		n := calls.Add(1)
		if n == 2 {
			return RequestResult{Err: errors.New("HTTP 429: rate limited")}
		}
		return RequestResult{TTFT: 5 * time.Millisecond, Latency: 10 * time.Millisecond}
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("calls = %d, want 3 (no retries)", calls.Load())
	}
	var errCount int
	for _, r := range out[0].Results {
		if r.Err != nil && !r.Skipped {
			errCount++
		}
	}
	if errCount != 1 {
		t.Fatalf("errCount = %d, want 1", errCount)
	}
}

func TestRunCancellationStopsDispatchAndMarksUnstartedSkipped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var dispatched atomic.Int32

	phases := []PhaseSpec{{Name: "Concurrency: 1", Concurrency: 1, Requests: 5}}
	out, err := Run(ctx, phases, func(reqCtx context.Context) RequestResult {
		n := dispatched.Add(1)
		if n == 1 {
			return RequestResult{TTFT: 2 * time.Millisecond, Latency: 5 * time.Millisecond}
		}
		// Cancel during request 2 while it is in flight.
		cancel()
		<-reqCtx.Done()
		return RequestResult{Err: reqCtx.Err()}
	})

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run err = %v, want context.Canceled", err)
	}
	if dispatched.Load() != 2 {
		t.Fatalf("dispatched = %d, want 2 (unstarted requests must not be dispatched)", dispatched.Load())
	}
	if len(out) != 1 || len(out[0].Results) != 5 {
		t.Fatalf("expected 1 phase with 5 result slots, got %+v", out)
	}

	var succeeded, failed, skipped int
	for _, r := range out[0].Results {
		switch {
		case r.Skipped:
			skipped++
			if !errors.Is(r.Err, context.Canceled) {
				t.Fatalf("skipped slot Err = %v, want context.Canceled", r.Err)
			}
		case r.Err != nil:
			failed++
		default:
			succeeded++
		}
	}
	if succeeded != 1 || failed != 1 || skipped != 3 {
		t.Fatalf("counts = (succ=%d, fail=%d, skip=%d), want (1, 1, 3)", succeeded, failed, skipped)
	}
}

func TestRunValidationAndPreCanceledContext(t *testing.T) {
	noop := func(ctx context.Context) RequestResult { return RequestResult{} }
	if _, err := Run(context.Background(), nil, noop); err == nil {
		t.Fatal("expected error for empty phases")
	}
	if _, err := Run(context.Background(), []PhaseSpec{{Name: "bad", Concurrency: 1, Requests: 1}}, nil); err == nil {
		t.Fatal("expected error for nil requester")
	}
	if _, err := Run(context.Background(), []PhaseSpec{{Name: "", Concurrency: 1, Requests: 1}}, noop); err == nil {
		t.Fatal("expected error for empty phase name")
	}
	if _, err := Run(context.Background(), []PhaseSpec{{Name: "bad", Concurrency: 0, Requests: 1}}, noop); err == nil {
		t.Fatal("expected error for zero concurrency")
	}
	if _, err := Run(context.Background(), []PhaseSpec{{Name: "bad", Concurrency: 1, Requests: 0}}, noop); err == nil {
		t.Fatal("expected error for zero requests")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32
	out, err := Run(ctx, []PhaseSpec{{Name: "canceled", Concurrency: 1, Requests: 3}}, func(ctx context.Context) RequestResult {
		calls.Add(1)
		return RequestResult{}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v (out=%+v)", err, out)
	}
	if calls.Load() != 0 {
		t.Fatalf("calls = %d, want 0 for pre-canceled context", calls.Load())
	}
}
