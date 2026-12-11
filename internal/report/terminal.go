package report

import (
	"fmt"
	"io"
	"strings"
	"time"

	"caliper/internal/metrics"
)

const divider = "========================================"

// RunMetadata describes the benchmark configuration and completion status for reporting.
type RunMetadata struct {
	Backend         string
	Model           string
	Protocol        string
	Workload        string
	Retries         int
	PlannedPhases   int
	PlannedRequests int
	Interrupted     bool
}

// Render prints a formatted benchmark summary to w.
func Render(w io.Writer, meta RunMetadata, summaries []metrics.LevelSummary) error {
	backend := fallbackString(meta.Backend, "Cerebras")
	protocol := fallbackString(meta.Protocol, "OpenAI-compatible Chat Completions")
	workload := fallbackString(meta.Workload, "Closed-loop")

	if _, err := fmt.Fprintf(
		w,
		"CALIPER — INFERENCE BENCHMARK\n\nBackend: %s\nModel: %s\nProtocol: %s\nStreaming: enabled\nWorkload: %s\n",
		backend,
		meta.Model,
		protocol,
		workload,
	); err != nil {
		return err
	}
	if meta.Retries > 0 {
		if _, err := fmt.Fprintf(w, "Max retries: %d\n", meta.Retries); err != nil {
			return err
		}
	}

	var totalSuccessful, totalFailed, totalSkipped, completedPhases, completedRequests int
	for _, s := range summaries {
		totalSuccessful += s.Successful
		totalFailed += s.Failed
		totalSkipped += s.Skipped
		completedRequests += s.Attempted
		if s.Skipped == 0 {
			completedPhases++
		}
		if err := renderLevel(w, meta.Retries, s); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintf(w, "\n%s\n", divider); err != nil {
		return err
	}

	if meta.Interrupted {
		plannedPhases := meta.PlannedPhases
		if plannedPhases <= 0 {
			plannedPhases = len(summaries)
		}
		plannedRequests := meta.PlannedRequests
		if plannedRequests <= 0 {
			for _, s := range summaries {
				plannedRequests += s.TotalRequests
			}
		}
		skippedRequests := max(0, plannedRequests-completedRequests)

		_, err := fmt.Fprintf(
			w,
			"Benchmark interrupted.\nCompleted phases:         %d/%d\nCompleted requests:       %d/%d\nSkipped requests:         %d\n",
			completedPhases,
			plannedPhases,
			completedRequests,
			plannedRequests,
			skippedRequests,
		)
		return err
	}

	footer := "Benchmark completed with errors."
	if totalSuccessful > 0 && totalFailed == 0 && totalSkipped == 0 {
		footer = "Benchmark completed successfully."
	}
	_, err := fmt.Fprintln(w, footer)
	return err
}

func renderLevel(w io.Writer, configuredRetries int, s metrics.LevelSummary) error {
	header := s.PhaseName
	if !strings.HasPrefix(header, "Concurrency:") {
		header = fmt.Sprintf("Phase: %s (concurrency %d)", s.PhaseName, s.Concurrency)
	}

	if _, err := fmt.Fprintf(
		w,
		"\n%s\n%s\n%s\n\nConfigured concurrency:   %d\nPeak in-flight requests:  %d\nRequests:                 %d\nSuccessful:               %d\nFailed:                   %d\n",
		divider,
		header,
		divider,
		s.Concurrency,
		s.PeakInFlight,
		s.TotalRequests,
		s.Successful,
		s.Failed,
	); err != nil {
		return err
	}

	if s.Skipped > 0 {
		if _, err := fmt.Fprintf(w, "Skipped:                  %d (not dispatched due to cancellation)\n", s.Skipped); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintf(
		w,
		"Success rate:             %.1f%%\n",
		s.SuccessRate*100.0,
	); err != nil {
		return err
	}
	if configuredRetries > 0 || s.TotalRetries > 0 || s.TotalRateLimitHits > 0 {
		if _, err := fmt.Fprintf(
			w,
			"First-attempt success:    %.1f%%\nRetries / HTTP 429 hits:  %d (%d rate-limited)\nTotal retry backoff:      %s\n",
			s.FirstAttemptSuccessRate*100.0,
			s.TotalRetries,
			s.TotalRateLimitHits,
			formatDuration(s.TotalBackoffDuration),
		); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(
		w,
		"Phase duration:           %s\n",
		formatDuration(s.Duration),
	); err != nil {
		return err
	}

	if s.HasRequestThroughput {
		if _, err := fmt.Fprintf(w, "Request throughput:       %.2f req/s\n", s.RequestThroughput); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "Request throughput:       n/a"); err != nil {
			return err
		}
	}

	if s.HasCompletionTokenThroughput {
		if _, err := fmt.Fprintf(w, "Completion throughput:    %.2f tok/s\n", s.CompletionTokenThroughput); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "Completion throughput:    unavailable (usage not returned)"); err != nil {
			return err
		}
	}

	if err := renderLatencyBlock(w, "TTFT", s.TTFT); err != nil {
		return err
	}
	if err := renderLatencyBlock(w, "End-to-end latency", s.EndToEnd); err != nil {
		return err
	}

	if _, err := fmt.Fprintln(w, "\nITL: unavailable\nReason: No reliable token-level SSE boundaries."); err != nil {
		return err
	}

	if err := renderTokens(w, s); err != nil {
		return err
	}

	return renderErrorList(w, "\nErrors", s.Errors)
}

func renderLatencyBlock(w io.Writer, title string, stats metrics.LatencyStats) error {
	heading := fmt.Sprintf("%s (%s)", title, sampleCountLabel(stats.SampleCount))
	if !stats.HasStats {
		_, err := fmt.Fprintf(
			w,
			"\n%s\n  Min:                    n/a\n  Average:                n/a\n  p50:                    n/a\n  p95:                    n/a\n  Max:                    n/a\n",
			heading,
		)
		return err
	}

	_, err := fmt.Fprintf(
		w,
		"\n%s\n  Min:                    %s\n  Average:                %s\n  p50:                    %s\n  p95:                    %s\n  Max:                    %s\n",
		heading,
		formatDuration(stats.Min),
		formatDuration(stats.Average),
		formatDuration(stats.P50),
		formatDuration(stats.P95),
		formatDuration(stats.Max),
	)
	return err
}

func renderTokens(w io.Writer, s metrics.LevelSummary) error {
	if !s.HasUsage {
		_, err := fmt.Fprintln(w, "\nCompletion token usage:   unavailable (usage not returned)")
		return err
	}

	_, err := fmt.Fprintf(
		w,
		"\nCompletion token usage\n  Coverage:                 %d/%d successful requests\n  Total:                    %d\n  Average:                  %.1f\n",
		s.UsageCount,
		s.Successful,
		s.TotalCompletionTokens,
		s.AvgCompletionTokens,
	)
	return err
}

func sampleCountLabel(n int) string {
	if n == 1 {
		return "1 sample"
	}
	return fmt.Sprintf("%d samples", n)
}

func fallbackString(val, fallback string) string {
	if strings.TrimSpace(val) == "" {
		return fallback
	}
	return val
}

func formatDuration(d time.Duration) string {
	ms := float64(d) / float64(time.Millisecond)
	return fmt.Sprintf("%.2f ms", ms)
}

// RenderOpenLoop prints an open-loop traffic generation and generator-health summary to w.
func RenderOpenLoop(w io.Writer, meta RunMetadata, s metrics.OpenLoopSummary) error {
	provider := fallbackString(meta.Backend, "Cerebras")
	protocol := fallbackString(meta.Protocol, "OpenAI-compatible Chat Completions")

	if _, err := fmt.Fprintf(
		w,
		"CALIPER — OPEN-LOOP BENCHMARK\n\nProvider: %s\nModel: %s\nProtocol: %s\nStreaming: enabled\nMode: Open-loop\nTarget RPS: %.2f\nScheduling duration: %s\nBenchmark duration: %s\nMax in-flight: %d\nQueue capacity: %d\n",
		provider,
		meta.Model,
		protocol,
		s.Config.TargetRPS,
		formatDuration(s.SchedulingDuration),
		formatDuration(s.BenchmarkDuration),
		s.Config.MaxInFlight,
		s.Config.QueueSize,
	); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(
		w,
		"\n%s\nTRAFFIC GENERATION\n%s\nScheduled arrivals:       %d\nEnqueued:                 %d\nDispatched:               %d\nDropped:                  %d\nCancelled queued:         %d\n",
		divider,
		divider,
		s.ScheduledArrivals,
		s.Enqueued,
		s.Dispatched,
		s.Dropped,
		s.CancelledQueued,
	); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(
		w,
		"\nEXECUTION\nSuccessful:               %d\nFailed:                   %d\nSuccess rate:             %.1f%%\nMaximum in-flight:        %d\n",
		s.Successful,
		s.Failed,
		s.SuccessRate*100.0,
		s.MaxInFlight,
	); err != nil {
		return err
	}
	if meta.Retries > 0 || s.TotalRetries > 0 || s.TotalRateLimitHits > 0 {
		if _, err := fmt.Fprintf(
			w,
			"First-attempt success:    %.1f%%\nRetries / HTTP 429 hits:  %d (%d rate-limited)\nTotal retry backoff:      %s\n",
			s.FirstAttemptSuccessRate*100.0,
			s.TotalRetries,
			s.TotalRateLimitHits,
			formatDuration(s.TotalBackoffDuration),
		); err != nil {
			return err
		}
	}

	if s.HasRequestThroughput {
		if _, err := fmt.Fprintf(w, "Request throughput:       %.2f req/s\n", s.RequestThroughput); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "Request throughput:       n/a"); err != nil {
			return err
		}
	}

	if s.HasCompletionTokenThroughput {
		if _, err := fmt.Fprintf(w, "Completion throughput:    %.2f tok/s\n", s.CompletionTokenThroughput); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "Completion throughput:    unavailable (usage not returned)"); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintf(
		w,
		"\nGENERATOR HEALTH\nTarget RPS:               %.2f\nAchieved dispatch RPS:    %.2f\nAverage scheduler lag:    %s\np50 scheduler lag:        %s\np95 scheduler lag:        %s\nMaximum scheduler lag:    %s\nAverage queue wait:       %s\nMaximum queue depth:      %d\n",
		s.Config.TargetRPS,
		s.AchievedDispatchRPS,
		formatStatDuration(s.SchedulerLag, s.SchedulerLag.Average),
		formatStatDuration(s.SchedulerLag, s.SchedulerLag.P50),
		formatStatDuration(s.SchedulerLag, s.SchedulerLag.P95),
		formatStatDuration(s.SchedulerLag, s.SchedulerLag.Max),
		formatDuration(s.AvgQueueWait),
		s.MaxQueueDepth,
	); err != nil {
		return err
	}

	if _, err := fmt.Fprintln(w, "\nLATENCY"); err != nil {
		return err
	}
	if err := renderLatencyBlock(w, "TTFT", s.TTFT); err != nil {
		return err
	}
	if err := renderLatencyBlock(w, "End-to-end latency", s.EndToEnd); err != nil {
		return err
	}

	if _, err := fmt.Fprintln(w, "\nITL: unavailable\nReason: No reliable token-level SSE boundaries."); err != nil {
		return err
	}

	if !s.HasUsage {
		if _, err := fmt.Fprintln(w, "\nCompletion token usage:   unavailable (usage not returned)"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(
			w,
			"\nCompletion token usage\n  Coverage:                 %d/%d successful requests\n  Total:                    %d\n  Average:                  %.1f\n",
			s.UsageCount,
			s.Successful,
			s.TotalCompletionTokens,
			s.AvgCompletionTokens,
		); err != nil {
			return err
		}
	}

	if s.GeneratorSaturated {
		if _, err := fmt.Fprintln(w, "\nGENERATOR WARNING:\nActual dispatch rate was below the configured target."); err != nil {
			return err
		}
	}

	if err := renderErrorList(w, "\nErrors", s.Errors); err != nil {
		return err
	}

	if _, err := fmt.Fprintf(w, "\n%s\n", divider); err != nil {
		return err
	}

	if meta.Interrupted {
		_, err := fmt.Fprintf(
			w,
			"Benchmark interrupted.\nCompleted requests:       %d/%d\nCancelled queued:         %d\n",
			s.Dispatched,
			s.ScheduledArrivals,
			s.CancelledQueued,
		)
		return err
	}

	footer := "Benchmark completed with errors."
	if s.Successful > 0 && s.Failed == 0 && s.Dropped == 0 && s.CancelledQueued == 0 {
		footer = "Benchmark completed successfully."
	}
	_, err := fmt.Fprintln(w, footer)
	return err
}

func formatStatDuration(stats metrics.LatencyStats, d time.Duration) string {
	if !stats.HasStats {
		return "n/a"
	}
	return formatDuration(d)
}

func renderErrorList(w io.Writer, heading string, errs []string) error {
	if len(errs) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, heading); err != nil {
		return err
	}
	order := make([]string, 0, len(errs))
	counts := make(map[string]int, len(errs))
	for _, msg := range errs {
		if counts[msg] == 0 {
			order = append(order, msg)
		}
		counts[msg]++
	}
	for i, msg := range order {
		if counts[msg] > 1 {
			if _, err := fmt.Fprintf(w, "  %d. %s (x%d)\n", i+1, msg, counts[msg]); err != nil {
				return err
			}
		} else {
			if _, err := fmt.Fprintf(w, "  %d. %s\n", i+1, msg); err != nil {
				return err
			}
		}
	}
	return nil
}
