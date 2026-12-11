package benchmark

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PhaseSpec configures one sequential benchmark phase.
type PhaseSpec struct {
	Name        string
	Concurrency int
	Requests    int
}

// RequestResult holds the outcome and measurements for a single request.
type RequestResult struct {
	TTFT                  time.Duration
	Latency               time.Duration
	CompletionTokens      int
	HasCompletionTokens   bool
	Attempts              int
	RateLimitHits         int
	BackoffDuration       time.Duration
	FirstAttemptSucceeded bool
	Skipped               bool
	Err                   error
}

// PhaseResult holds the overall wall-clock duration, peak achieved concurrency, and per-request results for a phase.
type PhaseResult struct {
	Phase        PhaseSpec
	Duration     time.Duration
	PeakInFlight int
	Results      []RequestResult
}

// Requester executes one benchmark request and returns its result without retrying.
type Requester func(ctx context.Context) RequestResult

// Run executes each phase sequentially with bounded worker concurrency.
func Run(ctx context.Context, phases []PhaseSpec, reqFn Requester) ([]PhaseResult, error) {
	if len(phases) == 0 {
		return nil, errors.New("at least one benchmark phase is required")
	}
	if reqFn == nil {
		return nil, errors.New("requester function must not be nil")
	}
	for i, p := range phases {
		if strings.TrimSpace(p.Name) == "" {
			return nil, fmt.Errorf("phase %d must have a non-empty name", i)
		}
		if p.Concurrency <= 0 {
			return nil, fmt.Errorf("phase %q concurrency must be > 0", p.Name)
		}
		if p.Requests <= 0 {
			return nil, fmt.Errorf("phase %q requests must be > 0", p.Name)
		}
	}

	out := make([]PhaseResult, 0, len(phases))
	for _, phase := range phases {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		res, err := runPhase(ctx, phase, reqFn)
		out = append(out, res)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}

func runPhase(ctx context.Context, phase PhaseSpec, reqFn Requester) (PhaseResult, error) {
	results := make([]RequestResult, phase.Requests)
	var nextIdx atomic.Int64
	var inFlight atomic.Int64
	var peakInFlight atomic.Int64

	workerCount := min(phase.Concurrency, phase.Requests)
	var wg sync.WaitGroup
	wg.Add(workerCount)

	phaseStart := time.Now()
	for w := 0; w < workerCount; w++ {
		go func() {
			defer wg.Done()
			for {
				if err := ctx.Err(); err != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= phase.Requests {
					return
				}
				if err := ctx.Err(); err != nil {
					results[idx] = RequestResult{Skipped: true, Err: err}
					return
				}
				results[idx] = invokeWithInFlight(ctx, reqFn, &inFlight, &peakInFlight)
			}
		}()
	}
	wg.Wait()
	phaseDuration := time.Since(phaseStart)

	if err := ctx.Err(); err != nil {
		claimed := min(int(nextIdx.Load()), phase.Requests)
		for i := claimed; i < phase.Requests; i++ {
			results[i] = RequestResult{Skipped: true, Err: err}
		}
	}

	return PhaseResult{
		Phase:        phase,
		Duration:     phaseDuration,
		PeakInFlight: int(peakInFlight.Load()),
		Results:      results,
	}, ctx.Err()
}

func invokeWithInFlight(ctx context.Context, reqFn Requester, inFlight, peakInFlight *atomic.Int64) RequestResult {
	cur := inFlight.Add(1)
	defer inFlight.Add(-1)
	for {
		prev := peakInFlight.Load()
		if cur <= prev || peakInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	return reqFn(ctx)
}
