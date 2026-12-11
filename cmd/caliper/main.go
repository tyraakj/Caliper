package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"caliper/internal/benchmark"
	"caliper/internal/client"
	"caliper/internal/metrics"
	"caliper/internal/report"
)

const defaultPrompt = "Explain how HTTP Server-Sent Events work and why streaming reduces perceived latency in LLM inference. Be concise and technical."

type runConfig struct {
	concurrency []int
	burst       bool
	requests    int
	maxTokens   int
	prompt      string
	model       string
	timeout     time.Duration
	apiKey      string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(runCLI(ctx, os.Args[1:], os.LookupEnv, "", os.Stdout, os.Stderr))
}

func runCLI(ctx context.Context, args []string, lookupEnv func(string) (string, bool), baseURLOverride string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printRootUsage(stderr)
		return 2
	}

	switch args[0] {
	case "-h", "--help", "help":
		printRootUsage(stdout)
		return 0
	case "run":
		cfg, code, err := parseRunConfig(args[1:], lookupEnv, stderr)
		if err != nil {
			if code == 1 {
				fmt.Fprintf(stderr, "Error: %v\n", err)
			}
			return code
		}
		if code == 0 && cfg == nil {
			return 0
		}

		phases := buildPhases(cfg)
		maxConc := maxPhaseConcurrency(phases)

		opts := []client.ClientOption{
			client.WithMaxIdleConnsPerHost(max(100, maxConc)),
		}
		if baseURLOverride != "" {
			opts = append(opts, client.WithBaseURL(baseURLOverride))
		}

		cerebrasClient, err := client.NewCerebrasClient(cfg.apiKey, cfg.timeout, opts...)
		if err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", err)
			return 1
		}

		reqPayload := client.ChatRequest{
			Model:               cfg.model,
			Prompt:              cfg.prompt,
			MaxCompletionTokens: cfg.maxTokens,
		}

		phaseResults, runErr := benchmark.Run(ctx, phases, func(reqCtx context.Context) benchmark.RequestResult {
			res, err := cerebrasClient.CompleteStream(reqCtx, reqPayload)
			if err != nil {
				return benchmark.RequestResult{Err: err}
			}
			return benchmark.RequestResult{
				TTFT:                res.TTFT,
				Latency:             res.Latency,
				CompletionTokens:    res.CompletionTokens,
				HasCompletionTokens: res.HasCompletionTokens,
			}
		})

		summaries := metrics.SummarizeAll(phaseResults)
		if len(summaries) > 0 {
			if err := report.Render(stdout, cfg.model, summaries); err != nil {
				fmt.Fprintf(stderr, "Error rendering report: %v\n", err)
				return 1
			}
		}

		var totalSuccessful int
		for _, s := range summaries {
			totalSuccessful += s.Successful
		}

		if runErr != nil {
			fmt.Fprintf(stderr, "Error: benchmark interrupted: %v\n", runErr)
			return 1
		}
		if totalSuccessful == 0 {
			return 1
		}
		return 0
	default:
		fmt.Fprintf(stderr, "Unknown command: %s\n\n", args[0])
		printRootUsage(stderr)
		return 2
	}
}

func parseRunConfig(args []string, lookupEnv func(string) (string, bool), stderr io.Writer) (*runConfig, int, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	concFlag := fs.String("concurrency", "1,2,4", "comma-separated concurrency levels")
	burstFlag := fs.Bool("burst", false, "run Baseline (1) -> Burst (4) -> Recovery (1) spike workload")
	requestsFlag := fs.Int("requests", 3, "requests per concurrency level (defaults to 8 with --burst)")
	maxTokensFlag := fs.Int("max-tokens", 128, "maximum completion tokens per request")
	promptFlag := fs.String("prompt", defaultPrompt, "user prompt text")
	modelFlag := fs.String("model", "", "Cerebras model ID (defaults to CEREBRAS_MODEL)")
	timeoutFlag := fs.Duration("timeout", 60*time.Second, "per-request timeout")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, 0, nil
		}
		return nil, 2, err
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "Unexpected positional arguments: %s\n", strings.Join(fs.Args(), " "))
		fs.Usage()
		return nil, 2, errors.New("unexpected arguments")
	}

	concurrencySet := false
	requestsSet := false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "concurrency":
			concurrencySet = true
		case "requests":
			requestsSet = true
		}
	})
	if *burstFlag && concurrencySet {
		return nil, 1, errors.New("--burst cannot be combined with an explicit --concurrency flag")
	}

	concLevels, err := parseConcurrencyList(*concFlag)
	if err != nil {
		return nil, 1, err
	}

	requests := *requestsFlag
	if *burstFlag {
		if !requestsSet {
			requests = 8
		} else if requests < 4 {
			return nil, 1, errors.New("--burst requires --requests to be at least 4 so concurrency 4 reaches full burst depth")
		}
	} else if requests <= 0 {
		return nil, 1, errors.New("--requests must be greater than 0")
	}
	if *maxTokensFlag <= 0 {
		return nil, 1, errors.New("--max-tokens must be greater than 0")
	}
	if *timeoutFlag <= 0 {
		return nil, 1, errors.New("--timeout must be greater than 0")
	}
	if strings.TrimSpace(*promptFlag) == "" {
		return nil, 1, errors.New("--prompt must not be empty")
	}

	apiKey, _ := lookupEnv("CEREBRAS_API_KEY")
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		return nil, 1, errors.New("CEREBRAS_API_KEY environment variable is required")
	}

	model := strings.TrimSpace(*modelFlag)
	if model == "" {
		envModel, _ := lookupEnv("CEREBRAS_MODEL")
		model = strings.TrimSpace(envModel)
	}
	if model == "" {
		return nil, 1, errors.New("model is required via --model or CEREBRAS_MODEL environment variable")
	}

	return &runConfig{
		concurrency: concLevels,
		burst:       *burstFlag,
		requests:    requests,
		maxTokens:   *maxTokensFlag,
		prompt:      *promptFlag,
		model:       model,
		timeout:     *timeoutFlag,
		apiKey:      apiKey,
	}, 0, nil
}

func parseConcurrencyList(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	levels := make([]int, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return nil, errors.New("--concurrency must contain comma-separated positive integers")
		}
		v, err := strconv.Atoi(trimmed)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("--concurrency value %q must be a positive integer", trimmed)
		}
		levels = append(levels, v)
	}
	if len(levels) == 0 {
		return nil, errors.New("--concurrency must specify at least one positive integer")
	}
	return levels, nil
}

func buildPhases(cfg *runConfig) []benchmark.PhaseSpec {
	if cfg.burst {
		return []benchmark.PhaseSpec{
			{Name: "Baseline", Concurrency: 1, Requests: cfg.requests},
			{Name: "Burst", Concurrency: 4, Requests: cfg.requests},
			{Name: "Recovery", Concurrency: 1, Requests: cfg.requests},
		}
	}

	phases := make([]benchmark.PhaseSpec, 0, len(cfg.concurrency))
	for _, c := range cfg.concurrency {
		phases = append(phases, benchmark.PhaseSpec{
			Name:        fmt.Sprintf("Concurrency: %d", c),
			Concurrency: c,
			Requests:    cfg.requests,
		})
	}
	return phases
}

func maxPhaseConcurrency(phases []benchmark.PhaseSpec) int {
	maxC := 1
	for _, p := range phases {
		if p.Concurrency > maxC {
			maxC = p.Concurrency
		}
	}
	return maxC
}

func printRootUsage(w io.Writer) {
	fmt.Fprint(w, "Usage:\n  caliper run [flags]\n\nFlags for 'run':\n  --concurrency string   Comma-separated concurrency levels (default \"1,2,4\")\n  --burst                Run Baseline (1) -> Burst (4) -> Recovery (1) spike workload\n  --requests int         Requests per level (default 3; defaults to 8 with --burst)\n  --max-tokens int       Max completion tokens per request (default 128)\n  --prompt string        Prompt text (optional default built-in prompt)\n  --model string         Cerebras model ID (defaults to CEREBRAS_MODEL)\n  --timeout duration     Per-request timeout (default 60s)\n")
}
