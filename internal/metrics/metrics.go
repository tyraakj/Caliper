package metrics

import (
	"math"
	"slices"
	"time"

	"caliper/internal/benchmark"
)

// LatencyStats aggregates latency measurements using nearest-rank percentiles.
type LatencyStats struct {
	HasStats    bool
	SampleCount int
	Min         time.Duration
	Average     time.Duration
	P50         time.Duration
	P95         time.Duration
	P99         time.Duration
	Max         time.Duration
}

// LevelSummary holds all aggregated measurements for a single concurrency phase.
type LevelSummary struct {
	PhaseName                    string
	Concurrency                  int
	PeakInFlight                 int
	Duration                     time.Duration
	TotalRequests                int
	Attempted                    int
	Successful                   int
	Failed                       int
	Skipped                      int
	SuccessRate                  float64
	FirstAttemptSuccessful       int
	FirstAttemptSuccessRate      float64
	TotalRetries                 int
	TotalRateLimitHits           int
	TotalBackoffDuration         time.Duration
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

// SummarizeAll computes summaries for all phases in order.
func SummarizeAll(phases []benchmark.PhaseResult) []LevelSummary {
	out := make([]LevelSummary, 0, len(phases))
	for _, p := range phases {
		out = append(out, Summarize(p))
	}
	return out
}

// Summarize computes latency, throughput, usage, and error statistics for one phase.
func Summarize(phase benchmark.PhaseResult) LevelSummary {
	summary := LevelSummary{
		PhaseName:     phase.Phase.Name,
		Concurrency:   phase.Phase.Concurrency,
		PeakInFlight:  phase.PeakInFlight,
		Duration:      phase.Duration,
		TotalRequests: len(phase.Results),
		ITLAvailable:  false,
	}

	ttfts := make([]time.Duration, 0, len(phase.Results))
	latencies := make([]time.Duration, 0, len(phase.Results))

	for _, r := range phase.Results {
		if r.Skipped {
			summary.Skipped++
			continue
		}
		summary.Attempted++
		if r.Attempts > 1 {
			summary.TotalRetries += r.Attempts - 1
		}
		summary.TotalRateLimitHits += r.RateLimitHits
		summary.TotalBackoffDuration += r.BackoffDuration
		if (r.Attempts == 0 && r.Err == nil) || r.FirstAttemptSucceeded {
			summary.FirstAttemptSuccessful++
		}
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

	if summary.Attempted > 0 {
		summary.SuccessRate = float64(summary.Successful) / float64(summary.Attempted)
		summary.FirstAttemptSuccessRate = float64(summary.FirstAttemptSuccessful) / float64(summary.Attempted)
	}

	summary.TTFT = computeLatencyStats(ttfts)
	summary.EndToEnd = computeLatencyStats(latencies)

	if phase.Duration > 0 {
		secs := phase.Duration.Seconds()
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

	return summary
}

func computeLatencyStats(samples []time.Duration) LatencyStats {
	if len(samples) == 0 {
		return LatencyStats{HasStats: false}
	}

	sorted := slices.Clone(samples)
	slices.Sort(sorted)

	var total time.Duration
	for _, d := range sorted {
		total += d
	}

	return LatencyStats{
		HasStats:    true,
		SampleCount: len(sorted),
		Min:         sorted[0],
		Average:     total / time.Duration(len(sorted)),
		P50:         nearestRankPercentile(sorted, 50),
		P95:         nearestRankPercentile(sorted, 95),
		P99:         nearestRankPercentile(sorted, 99),
		Max:         sorted[len(sorted)-1],
	}
}

func nearestRankPercentile(sorted []time.Duration, p float64) time.Duration {
	n := len(sorted)
	rank := int(math.Ceil((p / 100.0) * float64(n)))
	idx := rank - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}
