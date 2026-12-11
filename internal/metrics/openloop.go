package metrics

import (
	"time"

	"caliper/internal/benchmark"
)

// OpenLoopConfigView mirrors benchmark.OpenLoopConfig for reporting without coupling report to benchmark.
type OpenLoopConfigView struct {
	TargetRPS   float64
	Duration    time.Duration
	MaxInFlight int
	QueueSize   int
}

// OpenLoopSummary holds aggregated traffic, execution, generator-health, latency, and error metrics.
type OpenLoopSummary struct {
	Config                       OpenLoopConfigView
	SchedulingDuration           time.Duration
	BenchmarkDuration            time.Duration
	ScheduledArrivals            int
	Enqueued                     int
	Dispatched                   int
	Dropped                      int
	CancelledQueued              int
	Completed                    int
	Successful                   int
	Failed                       int
	SuccessRate                  float64
	FirstAttemptSuccessful       int
	FirstAttemptSuccessRate      float64
	TotalRetries                 int
	TotalRateLimitHits           int
	TotalBackoffDuration         time.Duration
	MaxInFlight                  int
	MaxQueueDepth                int
	AchievedDispatchRPS          float64
	SchedulerLag                 LatencyStats
	AvgQueueWait                 time.Duration
	GeneratorSaturated           bool
	RequestThroughput            float64
	HasRequestThroughput         bool
	TTFT                         LatencyStats
	EndToEnd                     LatencyStats
	ITLAvailable                 bool
	HasUsage                     bool
	UsageCount                   int
	TotalCompletionTokens        int
	AvgCompletionTokens          float64
	CompletionTokenThroughput    float64
	HasCompletionTokenThroughput bool
	Errors                       []string
}

// SummarizeOpenLoop computes traffic generation, generator-health, and execution metrics.
func SummarizeOpenLoop(res benchmark.OpenLoopResult) OpenLoopSummary {
	summary := OpenLoopSummary{
		Config: OpenLoopConfigView{
			TargetRPS:   res.Config.TargetRPS,
			Duration:    res.Config.Duration,
			MaxInFlight: res.Config.MaxInFlight,
			QueueSize:   res.Config.QueueSize,
		},
		SchedulingDuration: res.SchedulingDuration,
		BenchmarkDuration:  res.TotalDuration,
		ScheduledArrivals:  len(res.Results),
		MaxInFlight:        res.MaxInFlight,
		MaxQueueDepth:      res.MaxQueueDepth,
		ITLAvailable:       false,
	}

	schedulerLags := make([]time.Duration, 0, len(res.Results))
	ttfts := make([]time.Duration, 0, len(res.Results))
	latencies := make([]time.Duration, 0, len(res.Results))
	var totalQueueWait time.Duration

	for _, r := range res.Results {
		if r.Dropped {
			summary.Dropped++
			continue
		}
		summary.Enqueued++
		if r.CancelledQueued {
			summary.CancelledQueued++
			continue
		}

		summary.Dispatched++
		summary.Completed++
		if r.Attempts > 1 {
			summary.TotalRetries += r.Attempts - 1
		}
		summary.TotalRateLimitHits += r.RateLimitHits
		summary.TotalBackoffDuration += r.BackoffDuration
		if (r.Attempts == 0 && r.Err == nil) || r.FirstAttemptSucceeded {
			summary.FirstAttemptSuccessful++
		}

		lag := r.DispatchedAt.Sub(r.ScheduledAt)
		if lag < 0 {
			lag = 0
		}
		schedulerLags = append(schedulerLags, lag)

		qWait := r.DispatchedAt.Sub(r.EnqueuedAt)
		if qWait < 0 {
			qWait = 0
		}
		totalQueueWait += qWait

		if r.Err != nil {
			summary.Failed++
			summary.Errors = append(summary.Errors, r.Err.Error())
			continue
		}

		summary.Successful++
		ttfts = append(ttfts, r.TTFT)
		latencies = append(latencies, r.Latency)

		if r.HasCompletionTokens {
			summary.HasUsage = true
			summary.UsageCount++
			summary.TotalCompletionTokens += r.CompletionTokens
		}
	}

	if summary.Dispatched > 0 {
		summary.SuccessRate = float64(summary.Successful) / float64(summary.Dispatched)
		summary.FirstAttemptSuccessRate = float64(summary.FirstAttemptSuccessful) / float64(summary.Dispatched)
		summary.AvgQueueWait = totalQueueWait / time.Duration(summary.Dispatched)
	}
	if summary.SchedulingDuration > 0 {
		summary.AchievedDispatchRPS = float64(summary.Dispatched) / summary.SchedulingDuration.Seconds()
	}

	summary.SchedulerLag = computeLatencyStats(schedulerLags)
	summary.TTFT = computeLatencyStats(ttfts)
	summary.EndToEnd = computeLatencyStats(latencies)

	if summary.BenchmarkDuration > 0 {
		secs := summary.BenchmarkDuration.Seconds()
		summary.RequestThroughput = float64(summary.Successful) / secs
		summary.HasRequestThroughput = true

		if summary.UsageCount > 0 {
			summary.CompletionTokenThroughput = float64(summary.TotalCompletionTokens) / secs
			summary.HasCompletionTokenThroughput = true
		}
	}

	if summary.UsageCount > 0 {
		summary.AvgCompletionTokens = float64(summary.TotalCompletionTokens) / float64(summary.UsageCount)
	}

	summary.GeneratorSaturated = summary.Dropped > 0 ||
		summary.CancelledQueued > 0 ||
		(summary.SchedulingDuration > 0 && summary.Config.TargetRPS > 0 && summary.AchievedDispatchRPS < summary.Config.TargetRPS*0.95)

	return summary
}
