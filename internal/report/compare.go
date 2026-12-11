package report

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"caliper/internal/metrics"
)

// CompareConfig captures shared workload parameters for a cross-provider comparison.
type CompareConfig struct {
	Providers       []string `json:"providers"`
	Prompt          string   `json:"prompt"`
	MaxTokens       int      `json:"max_tokens"`
	Requests        int      `json:"requests"`
	Concurrency     []int    `json:"concurrency"`
	Timeout         string   `json:"timeout"`
	Retries         int      `json:"retries,omitempty"`
	RetryMaxBackoff string   `json:"retry_max_backoff,omitempty"`
	Warmup          int      `json:"warmup"`
	Runs            int      `json:"runs"`
}

// RequestRecord stores one request-level observation in the JSON report.
type RequestRecord struct {
	Phase                 string  `json:"phase"`
	Concurrency           int     `json:"concurrency"`
	TTFTMs                float64 `json:"ttft_ms,omitempty"`
	LatencyMs             float64 `json:"latency_ms,omitempty"`
	CompletionTokens      int     `json:"completion_tokens,omitempty"`
	HasCompletionTokens   bool    `json:"has_completion_tokens"`
	Attempts              int     `json:"attempts,omitempty"`
	Retries               int     `json:"retries,omitempty"`
	RateLimitHits         int     `json:"rate_limit_hits,omitempty"`
	BackoffMs             float64 `json:"backoff_ms,omitempty"`
	FirstAttemptSucceeded bool    `json:"first_attempt_succeeded,omitempty"`
	Skipped               bool    `json:"skipped,omitempty"`
	Error                 string  `json:"error,omitempty"`
}

// ProviderRunReport holds aggregated and request-level results for one provider in one repetition.
type ProviderRunReport struct {
	RunIndex  int                    `json:"run"`
	Provider  string                 `json:"provider"`
	Model     string                 `json:"model"`
	Protocol  string                 `json:"protocol"`
	Summaries []metrics.LevelSummary `json:"summaries"`
	Results   []RequestRecord        `json:"results"`
}

// CompareReport is the top-level comparison payload for terminal and JSON output.
type CompareReport struct {
	Timestamp   time.Time           `json:"timestamp"`
	Workload    CompareConfig       `json:"workload"`
	Interrupted bool                `json:"interrupted"`
	Runs        []ProviderRunReport `json:"runs"`
}

// WriteComparisonJSON persists rep as indented JSON to path.
func WriteComparisonJSON(path string, rep CompareReport) error {
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal comparison JSON: %w", err)
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create output directory: %w", err)
		}
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write comparison JSON: %w", err)
	}
	return nil
}

// RenderComparison prints a side-by-side provider comparison table per concurrency level.
func RenderComparison(w io.Writer, rep CompareReport) error {
	concLabels := make([]string, 0, len(rep.Workload.Concurrency))
	for _, c := range rep.Workload.Concurrency {
		concLabels = append(concLabels, fmt.Sprintf("%d", c))
	}

	if _, err := fmt.Fprintf(
		w,
		"CALIPER — PROVIDER COMPARISON\n\nWorkload\n  Prompt: Shared (%d chars)\n  Max output tokens: %d\n  Requests per phase: %d\n  Concurrency: %s\n  Timeout: %s\n  Warmup per provider: %d\n  Runs: %d\n  Timestamp: %s\n",
		len(rep.Workload.Prompt),
		rep.Workload.MaxTokens,
		rep.Workload.Requests,
		strings.Join(concLabels, ", "),
		fallbackString(rep.Workload.Timeout, "60s"),
		rep.Workload.Warmup,
		rep.Workload.Runs,
		rep.Timestamp.Format(time.RFC3339),
	); err != nil {
		return err
	}
	if rep.Workload.Retries > 0 {
		if _, err := fmt.Fprintf(w, "  Retries: %d (max backoff %s)\n", rep.Workload.Retries, fallbackString(rep.Workload.RetryMaxBackoff, "1m0s")); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(w, "  Note: Client-observed latency (not model-only inference latency); token counts are not directly comparable across tokenizers."); err != nil {
		return err
	}

	var totalSuccessful, totalFailed, totalSkipped int
	runsByIndex := make(map[int][]ProviderRunReport)
	var runIndices []int
	for _, r := range rep.Runs {
		if _, ok := runsByIndex[r.RunIndex]; !ok {
			runIndices = append(runIndices, r.RunIndex)
		}
		runsByIndex[r.RunIndex] = append(runsByIndex[r.RunIndex], r)
		for _, s := range r.Summaries {
			totalSuccessful += s.Successful
			totalFailed += s.Failed
			totalSkipped += s.Skipped
		}
	}

	const tableDivider = "========================================================================"
	for _, runIdx := range runIndices {
		runProviders := orderRunsForDisplay(runsByIndex[runIdx], rep.Workload.Providers)
		for _, conc := range rep.Workload.Concurrency {
			phaseTitle := fmt.Sprintf("Concurrency: %d", conc)
			if rep.Workload.Runs > 1 {
				phaseTitle = fmt.Sprintf("Run %d — Concurrency: %d", runIdx, conc)
			}
			if _, err := fmt.Fprintf(w, "\n%s\n%s\n", tableDivider, phaseTitle); err != nil {
				return err
			}

			header := fmt.Sprintf("%-26s", "METRIC")
			for _, pr := range runProviders {
				header += fmt.Sprintf(" %-21s", strings.ToUpper(pr.Provider))
			}
			if _, err := fmt.Fprintf(w, "%s\n%s\n", strings.TrimRight(header, " "), tableDivider); err != nil {
				return err
			}

			summariesForConc := make([]*metrics.LevelSummary, len(runProviders))
			for i, pr := range runProviders {
				summariesForConc[i] = findConcSummary(pr.Summaries, conc)
			}

			includeRetries := rep.Workload.Retries > 0 || hasRetryMetrics(summariesForConc)
			rows := buildComparisonRows(includeRetries, runProviders, summariesForConc)
			for _, row := range rows {
				line := fmt.Sprintf("%-26s", row.label)
				for _, val := range row.values {
					line += fmt.Sprintf(" %-21s", val)
				}
				if _, err := fmt.Fprintln(w, strings.TrimRight(line, " ")); err != nil {
					return err
				}
			}
			if _, err := fmt.Fprintln(w, tableDivider); err != nil {
				return err
			}

			for i, pr := range runProviders {
				s := summariesForConc[i]
				if s != nil && len(s.Errors) > 0 {
					if _, err := fmt.Fprintf(w, "Errors (%s):\n", pr.Provider); err != nil {
						return err
					}
					for idx, e := range s.Errors {
						if _, err := fmt.Fprintf(w, "  %d. %s\n", idx+1, e); err != nil {
							return err
						}
					}
				}
			}
		}
	}

	footer := "Comparison completed with errors."
	if rep.Interrupted {
		footer = "Comparison interrupted."
	} else if totalSuccessful > 0 && totalFailed == 0 && totalSkipped == 0 {
		footer = "Comparison completed successfully."
	}
	_, err := fmt.Fprintf(w, "\n%s\n", footer)
	return err
}

type comparisonRow struct {
	label  string
	values []string
}

func hasRetryMetrics(summaries []*metrics.LevelSummary) bool {
	for _, s := range summaries {
		if s != nil && (s.TotalRetries > 0 || s.TotalRateLimitHits > 0) {
			return true
		}
	}
	return false
}

func buildComparisonRows(includeRetries bool, providers []ProviderRunReport, summaries []*metrics.LevelSummary) []comparisonRow {
	rows := []comparisonRow{
		{label: "Model"},
		{label: "Successful / Failed"},
		{label: "Success rate"},
	}
	if includeRetries {
		rows = append(rows,
			comparisonRow{label: "First-attempt success"},
			comparisonRow{label: "Retries (429 hits)"},
			comparisonRow{label: "Total backoff"},
		)
	}
	rows = append(rows,
		comparisonRow{label: "TTFT p50"},
		comparisonRow{label: "TTFT p95"},
		comparisonRow{label: "TTFT p99"},
		comparisonRow{label: "E2E p50"},
		comparisonRow{label: "E2E p95"},
		comparisonRow{label: "E2E p99"},
		comparisonRow{label: "Request throughput"},
		comparisonRow{label: "Output token throughput"},
		comparisonRow{label: "Usage coverage"},
		comparisonRow{label: "ITL"},
	)

	for i, pr := range providers {
		s := summaries[i]
		idx := 0
		rows[idx].values = append(rows[idx].values, pr.Model)
		idx++

		if s == nil {
			for r := 1; r < len(rows); r++ {
				rows[r].values = append(rows[r].values, "n/a")
			}
			continue
		}
		rows[idx].values = append(rows[idx].values, fmt.Sprintf("%d / %d", s.Successful, s.Failed))
		idx++
		rows[idx].values = append(rows[idx].values, fmt.Sprintf("%.1f%%", s.SuccessRate*100.0))
		idx++

		if includeRetries {
			rows[idx].values = append(rows[idx].values, fmt.Sprintf("%.1f%%", s.FirstAttemptSuccessRate*100.0))
			idx++
			rows[idx].values = append(rows[idx].values, fmt.Sprintf("%d (%d)", s.TotalRetries, s.TotalRateLimitHits))
			idx++
			rows[idx].values = append(rows[idx].values, formatDuration(s.TotalBackoffDuration))
			idx++
		}

		rows[idx].values = append(rows[idx].values, formatStatDuration(s.TTFT, s.TTFT.P50))
		idx++
		rows[idx].values = append(rows[idx].values, formatStatDuration(s.TTFT, s.TTFT.P95))
		idx++
		rows[idx].values = append(rows[idx].values, formatStatDuration(s.TTFT, s.TTFT.P99))
		idx++
		rows[idx].values = append(rows[idx].values, formatStatDuration(s.EndToEnd, s.EndToEnd.P50))
		idx++
		rows[idx].values = append(rows[idx].values, formatStatDuration(s.EndToEnd, s.EndToEnd.P95))
		idx++
		rows[idx].values = append(rows[idx].values, formatStatDuration(s.EndToEnd, s.EndToEnd.P99))
		idx++

		reqTp := "n/a"
		if s.HasRequestThroughput {
			reqTp = fmt.Sprintf("%.2f req/s", s.RequestThroughput)
		}
		rows[idx].values = append(rows[idx].values, reqTp)
		idx++

		tokTp := "unavailable"
		if s.HasCompletionTokenThroughput {
			tokTp = fmt.Sprintf("%.2f tok/s", s.CompletionTokenThroughput)
		}
		rows[idx].values = append(rows[idx].values, tokTp)
		idx++

		usageCov := "unavailable"
		if s.HasUsage {
			usageCov = fmt.Sprintf("%d/%d", s.UsageCount, s.Successful)
		}
		rows[idx].values = append(rows[idx].values, usageCov)
		idx++
		rows[idx].values = append(rows[idx].values, "unavailable")
	}

	return rows
}

func orderRunsForDisplay(runs []ProviderRunReport, desiredOrder []string) []ProviderRunReport {
	if len(desiredOrder) == 0 {
		return runs
	}
	ordered := make([]ProviderRunReport, 0, len(runs))
	used := make([]bool, len(runs))
	for _, want := range desiredOrder {
		for i, r := range runs {
			if !used[i] && strings.EqualFold(r.Provider, want) {
				ordered = append(ordered, r)
				used[i] = true
			}
		}
	}
	for i, r := range runs {
		if !used[i] {
			ordered = append(ordered, r)
		}
	}
	return ordered
}

func findConcSummary(summaries []metrics.LevelSummary, conc int) *metrics.LevelSummary {
	for i := range summaries {
		if summaries[i].Concurrency == conc {
			return &summaries[i]
		}
	}
	return nil
}
