package benchmark

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// OpenLoopConfig configures fixed-rate open-loop traffic generation.
type OpenLoopConfig struct {
	TargetRPS   float64
	Duration    time.Duration
	MaxInFlight int
	QueueSize   int
}

// ScheduledRequestResult holds full lifecycle timestamps and outcomes for one scheduled arrival.
type ScheduledRequestResult struct {
	ID                    int
	ScheduledAt           time.Time
	EnqueuedAt            time.Time
	DispatchedAt          time.Time
	CompletedAt           time.Time
	TTFT                  time.Duration
	Latency               time.Duration
	CompletionTokens      int
	HasCompletionTokens   bool
	Attempts              int
	RateLimitHits         int
	BackoffDuration       time.Duration
	FirstAttemptSucceeded bool
	Dropped               bool
	CancelledQueued       bool
	Err                   error
}

// OpenLoopResult captures scheduling and execution totals from an open-loop benchmark run.
type OpenLoopResult struct {
	Config             OpenLoopConfig
	SchedulingDuration time.Duration
	TotalDuration      time.Duration
	MaxInFlight        int
	MaxQueueDepth      int
	Results            []ScheduledRequestResult
}

type scheduledJob struct {
	id          int
	scheduledAt time.Time
	enqueuedAt  time.Time
}

type dispatchQueue struct {
	mu          sync.Mutex
	cond        *sync.Cond
	capacity    int
	items       []scheduledJob
	closed      bool
	maxDepth    int
	idleWorkers int
}

func newDispatchQueue(capacity int) *dispatchQueue {
	q := &dispatchQueue{
		capacity: capacity,
		items:    make([]scheduledJob, 0, min(capacity, 256)),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *dispatchQueue) tryEnqueue(job scheduledJob) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return false
	}
	if q.capacity == 0 {
		unclaimedIdle := q.idleWorkers - len(q.items)
		if unclaimedIdle <= 0 {
			return false
		}
		q.items = append(q.items, job)
		q.cond.Signal()
		return true
	}
	if len(q.items) >= q.capacity {
		return false
	}
	q.items = append(q.items, job)
	if len(q.items) > q.maxDepth {
		q.maxDepth = len(q.items)
	}
	q.cond.Signal()
	return true
}

func (q *dispatchQueue) pop(onFirstReady func()) (scheduledJob, bool) {
	q.mu.Lock()
	q.idleWorkers++
	if onFirstReady != nil {
		onFirstReady()
	}
	for !q.closed && len(q.items) == 0 {
		q.cond.Wait()
	}
	q.idleWorkers--
	if q.closed {
		q.mu.Unlock()
		return scheduledJob{}, false
	}
	job := q.items[0]
	q.items[0] = scheduledJob{}
	q.items = q.items[1:]
	q.mu.Unlock()
	return job, true
}

func (q *dispatchQueue) closeAndDrain() ([]scheduledJob, int) {
	q.mu.Lock()
	q.closed = true
	rem := make([]scheduledJob, len(q.items))
	copy(rem, q.items)
	q.items = nil
	maxDepth := q.maxDepth
	q.cond.Broadcast()
	q.mu.Unlock()
	return rem, maxDepth
}

// RunOpenLoop schedules fixed-rate arrivals independently of backend latency while
// bounding both pending queue depth and active in-flight workers.
func RunOpenLoop(ctx context.Context, cfg OpenLoopConfig, reqFn Requester) (OpenLoopResult, error) {
	if cfg.TargetRPS <= 0 {
		return OpenLoopResult{}, errors.New("target RPS must be greater than 0")
	}
	if cfg.Duration <= 0 {
		return OpenLoopResult{}, errors.New("duration must be greater than 0")
	}
	if cfg.MaxInFlight <= 0 {
		return OpenLoopResult{}, errors.New("max in-flight must be greater than 0")
	}
	if cfg.QueueSize < 0 {
		return OpenLoopResult{}, errors.New("queue size must be non-negative")
	}
	if reqFn == nil {
		return OpenLoopResult{}, errors.New("requester function must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return OpenLoopResult{Config: cfg}, err
	}

	q := newDispatchQueue(cfg.QueueSize)
	var readyWg sync.WaitGroup
	readyWg.Add(cfg.MaxInFlight)

	var workersWg sync.WaitGroup
	workersWg.Add(cfg.MaxInFlight)

	var inFlight atomic.Int64
	var peakInFlight atomic.Int64
	var resMu sync.Mutex
	var dispatchedResults []ScheduledRequestResult

	for w := 0; w < cfg.MaxInFlight; w++ {
		go func() {
			defer workersWg.Done()
			var once sync.Once
			for {
				job, ok := q.pop(func() { once.Do(readyWg.Done) })
				if !ok {
					return
				}
				if err := ctx.Err(); err != nil {
					resMu.Lock()
					dispatchedResults = append(dispatchedResults, ScheduledRequestResult{
						ID:              job.id,
						ScheduledAt:     job.scheduledAt,
						EnqueuedAt:      job.enqueuedAt,
						CancelledQueued: true,
						Err:             err,
					})
					resMu.Unlock()
					continue
				}

				dispatchedAt := time.Now()
				reqRes := invokeWithInFlight(ctx, reqFn, &inFlight, &peakInFlight)
				completedAt := time.Now()

				resMu.Lock()
				dispatchedResults = append(dispatchedResults, ScheduledRequestResult{
					ID:                    job.id,
					ScheduledAt:           job.scheduledAt,
					EnqueuedAt:            job.enqueuedAt,
					DispatchedAt:          dispatchedAt,
					CompletedAt:           completedAt,
					TTFT:                  reqRes.TTFT,
					Latency:               reqRes.Latency,
					CompletionTokens:      reqRes.CompletionTokens,
					HasCompletionTokens:   reqRes.HasCompletionTokens,
					Attempts:              reqRes.Attempts,
					RateLimitHits:         reqRes.RateLimitHits,
					BackoffDuration:       reqRes.BackoffDuration,
					FirstAttemptSucceeded: reqRes.FirstAttemptSucceeded,
					Err:                   reqRes.Err,
				})
				resMu.Unlock()
			}
		}()
	}

	readyWg.Wait()

	start := time.Now()
	deadline := start.Add(cfg.Duration)
	var droppedResults []ScheduledRequestResult

	for k := 0; ; k++ {
		offset := time.Duration(math.Round(float64(k) * float64(time.Second) / cfg.TargetRPS))
		scheduledAt := start.Add(offset)
		if !scheduledAt.Before(deadline) {
			waitSleep(ctx, time.Until(deadline))
			break
		}
		if !waitSleep(ctx, time.Until(scheduledAt)) {
			break
		}
		if ctx.Err() != nil {
			break
		}

		enqueuedAt := time.Now()
		job := scheduledJob{
			id:          k,
			scheduledAt: scheduledAt,
			enqueuedAt:  enqueuedAt,
		}
		if !q.tryEnqueue(job) {
			droppedResults = append(droppedResults, ScheduledRequestResult{
				ID:          k,
				ScheduledAt: scheduledAt,
				EnqueuedAt:  enqueuedAt,
				Dropped:     true,
			})
		}
	}

	schedulingDuration := time.Since(start)
	cancelledJobs, maxQueueDepth := q.closeAndDrain()
	workersWg.Wait()
	totalDuration := time.Since(start)

	all := make([]ScheduledRequestResult, 0, len(dispatchedResults)+len(droppedResults)+len(cancelledJobs))
	all = append(all, dispatchedResults...)
	all = append(all, droppedResults...)
	for _, job := range cancelledJobs {
		all = append(all, ScheduledRequestResult{
			ID:              job.id,
			ScheduledAt:     job.scheduledAt,
			EnqueuedAt:      job.enqueuedAt,
			CancelledQueued: true,
			Err:             ctx.Err(),
		})
	}
	slices.SortFunc(all, func(a, b ScheduledRequestResult) int {
		return a.ID - b.ID
	})

	return OpenLoopResult{
		Config:             cfg,
		SchedulingDuration: schedulingDuration,
		TotalDuration:      totalDuration,
		MaxInFlight:        int(peakInFlight.Load()),
		MaxQueueDepth:      maxQueueDepth,
		Results:            all,
	}, ctx.Err()
}

func waitSleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
