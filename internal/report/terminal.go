package report

import (
	"fmt"
	"io"
	"strings"
	"time"

	"caliper/internal/metrics"
)

// Render prints a formatted benchmark summary to w.
func Render(w io.Writer, model string, summaries []metrics.LevelSummary) error {
	if _, err := fmt.Fprintf(w, "CALIPER — CEREBRAS BENCHMARK\n\nModel: %s\nStreaming: enabled\n", model); err != nil {
		return err
	}

	var totalSuccessful, totalFailed, totalSkipped int
	for _, s := range summaries {
		totalSuccessful += s.Successful
		totalFailed += s.Failed
		totalSkipped += s.Skipped
		if err := renderLevel(w, s); err != nil {
			return err
		}
	}

	footer := "Benchmark completed with errors."
	if totalSuccessful > 0 && totalFailed == 0 && totalSkipped == 0 {
		footer = "Benchmark completed successfully."
	}
	_, err := fmt.Fprintf(w, "\n%s\n", footer)
	return err
}

func renderLevel(w io.Writer, s metrics.LevelSummary) error {
	header := s.PhaseName
	if !strings.HasPrefix(header, "Concurrency:") {
		header = fmt.Sprintf("Phase: %s (concurrency %d)", s.PhaseName, s.Concurrency)
	}

	if _, err := fmt.Fprintf(
		w,
		"\n%s\nRequests:     %d\nSuccessful:   %d\nFailed:       %d\n",
		header,
		s.TotalRequests,
		s.Successful,
		s.Failed,
	); err != nil {
		return err
	}

	if s.Skipped > 0 {
		if _, err := fmt.Fprintf(w, "Skipped:      %d (not dispatched due to cancellation)\n", s.Skipped); err != nil {
			return err
		}
	}

	if _, err := fmt.Fprintf(w, "Success rate: %.1f%%\nDuration:     %s\n", s.SuccessRate*100.0, formatDuration(s.Duration)); err != nil {
		return err
	}

	if s.HasRequestThroughput {
		if _, err := fmt.Fprintf(w, "Request throughput: %.2f req/s\n", s.RequestThroughput); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "Request throughput: n/a"); err != nil {
			return err
		}
	}

	if err := renderLatencyBlock(w, "TTFT", s.TTFT); err != nil {
		return err
	}
	if err := renderLatencyBlock(w, "End-to-end latency", s.EndToEnd); err != nil {
		return err
	}

	if _, err := fmt.Fprintln(w, "\nITL:          unavailable (no token-level SSE boundaries)"); err != nil {
		return err
	}

	if err := renderTokens(w, s); err != nil {
		return err
	}

	if len(s.Errors) > 0 {
		if _, err := fmt.Fprintln(w, "\nErrors"); err != nil {
			return err
		}
		for i, errMsg := range s.Errors {
			if _, err := fmt.Fprintf(w, "  %d. %s\n", i+1, errMsg); err != nil {
				return err
			}
		}
	}
	return nil
}

func renderLatencyBlock(w io.Writer, title string, stats metrics.LatencyStats) error {
	if !stats.HasStats {
		_, err := fmt.Fprintf(
			w,
			"\n%s\n  Min:        n/a\n  Average:    n/a\n  p50:        n/a\n  p95:        n/a\n  Max:        n/a\n",
			title,
		)
		return err
	}

	_, err := fmt.Fprintf(
		w,
		"\n%s\n  Min:        %s\n  Average:    %s\n  p50:        %s\n  p95:        %s\n  Max:        %s\n",
		title,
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
		_, err := fmt.Fprintln(w, "Completion tokens: unavailable (usage not returned)")
		return err
	}

	throughputStr := "unavailable"
	if s.HasCompletionTokenThroughput {
		throughputStr = fmt.Sprintf("%.2f tok/s", s.CompletionTokenThroughput)
	}

	_, err := fmt.Fprintf(
		w,
		"Completion tokens\n  Usage coverage: %d/%d successful requests\n  Total:          %d\n  Avg/req:        %.1f\n  Throughput:     %s\n",
		s.UsageCount,
		s.Successful,
		s.TotalCompletionTokens,
		s.AvgCompletionTokens,
		throughputStr,
	)
	return err
}

func formatDuration(d time.Duration) string {
	ms := float64(d) / float64(time.Millisecond)
	return fmt.Sprintf("%.2f ms", ms)
}
