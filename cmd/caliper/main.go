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
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"caliper/internal/benchmark"
	"caliper/internal/client"
	"caliper/internal/metrics"
	"caliper/internal/provider"
	"caliper/internal/report"
)

const (
	defaultPrompt        = "Explain how HTTP Server-Sent Events work and why streaming reduces perceived latency in LLM inference. Be concise and technical."
	defaultComparePrompt = "Explain how a bounded worker pool handles backpressure."
)

type runConfig struct {
	providerName string
	mode         string
	concurrency  []int
	burst        bool
	requests     int
	targetRPS    float64
	duration     time.Duration
	maxInFlight  int
	queueSize    int
	maxTokens    int
	prompt          string
	model           string
	timeout         time.Duration
	retries         int
	retryMaxBackoff time.Duration
}

type compareConfig struct {
	providers       []string
	concurrency     []int
	requests        int
	maxTokens       int
	prompt          string
	timeout         time.Duration
	retries         int
	retryMaxBackoff time.Duration
	warmup          int
	runs            int
	outputPath      string
}

type providerTarget struct {
	key      string
	instance provider.InferenceProvider
	model    string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(runCLI(ctx, os.Args[1:], os.LookupEnv, "", os.Stdout, os.Stderr))
}

func runCLI(ctx context.Context, args []string, lookupEnv func(string) (string, bool), baseURLOverride string, stdout, stderr io.Writer) int {
	var overrides map[string]string
	if strings.TrimSpace(baseURLOverride) != "" {
		overrides = map[string]string{
			"cerebras": baseURLOverride,
			"gemini":   baseURLOverride,
		}
	}
	return runCLIWithOverrides(ctx, args, lookupEnv, overrides, stdout, stderr)
}

func runCLIWithOverrides(ctx context.Context, args []string, lookupEnv func(string) (string, bool), baseURLOverrides map[string]string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printRootUsage(stderr)
		return 2
	}

	switch args[0] {
	case "-h", "--help", "help":
		printRootUsage(stdout)
		return 0
	case "run":
		return executeRun(ctx, args[1:], lookupEnv, baseURLOverrides, stdout, stderr)
	case "compare":
		return executeCompare(ctx, args[1:], lookupEnv, baseURLOverrides, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "Unknown command: %s\n\n", args[0])
		printRootUsage(stderr)
		return 2
	}
}

func executeRun(ctx context.Context, args []string, lookupEnv func(string) (string, bool), baseURLOverrides map[string]string, stdout, stderr io.Writer) int {
	cfg, code, err := parseRunConfig(args, stderr)
	if err != nil {
		if code == 1 {
			fmt.Fprintf(stderr, "Error: %v\n", err)
		}
		return code
	}
	if code == 0 && cfg == nil {
		return 0
	}

	maxConns := 100
	if cfg.mode == "open-loop" {
		maxConns = max(100, cfg.maxInFlight)
	} else {
		maxConns = max(100, maxPhaseConcurrency(buildPhases(cfg)))
	}

	target, err := buildProviderTarget(cfg.providerName, cfg.model, "", cfg.timeout, maxConns, lookupEnv, baseURLOverrides)
	if err != nil {
		fmt.Fprintf(stderr, "Error: %v\n", err)
		return 1
	}

	if cfg.mode == "open-loop" {
		planned := int(cfg.targetRPS * cfg.duration.Seconds())
		tracker := newProgressTracker(stderr, fmt.Sprintf("%s | Open-loop", target.instance.Name()), planned)
		tracker.logStart(cfg.timeout, cfg.retryMaxBackoff, cfg.retries)
		reqFn := makeRequesterWithRetries(target.instance, target.model, cfg.prompt, cfg.maxTokens, cfg.retries, cfg.retryMaxBackoff, tracker)
		return executeOpenLoopRun(ctx, cfg, target, reqFn, stdout, stderr)
	}
	phases := buildPhases(cfg)
	tracker := newProgressTracker(stderr, fmt.Sprintf("%s | Closed-loop", target.instance.Name()), totalPlannedRequests(phases))
	tracker.logStart(cfg.timeout, cfg.retryMaxBackoff, cfg.retries)
	reqFn := makeRequesterWithRetries(target.instance, target.model, cfg.prompt, cfg.maxTokens, cfg.retries, cfg.retryMaxBackoff, tracker)
	return executeClosedLoopRun(ctx, cfg, target, phases, reqFn, stdout, stderr)
}

func executeClosedLoopRun(ctx context.Context, cfg *runConfig, target providerTarget, phases []benchmark.PhaseSpec, reqFn benchmark.Requester, stdout, stderr io.Writer) int {
	phaseResults, runErr := benchmark.Run(ctx, phases, reqFn)
	summaries := metrics.SummarizeAll(phaseResults)

	interrupted := runErr != nil
	if len(summaries) > 0 || interrupted {
		meta := report.RunMetadata{
			Backend:         target.instance.Name(),
			Model:           target.model,
			Protocol:        target.instance.Protocol(),
			Workload:        "Closed-loop",
			Retries:         cfg.retries,
			PlannedPhases:   len(phases),
			PlannedRequests: totalPlannedRequests(phases),
			Interrupted:     interrupted,
		}
		if err := report.Render(stdout, meta, summaries); err != nil {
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
}

func executeOpenLoopRun(ctx context.Context, cfg *runConfig, target providerTarget, reqFn benchmark.Requester, stdout, stderr io.Writer) int {
	olCfg := benchmark.OpenLoopConfig{
		TargetRPS:   cfg.targetRPS,
		Duration:    cfg.duration,
		MaxInFlight: cfg.maxInFlight,
		QueueSize:   cfg.queueSize,
	}

	olResult, runErr := benchmark.RunOpenLoop(ctx, olCfg, reqFn)
	summary := metrics.SummarizeOpenLoop(olResult)

	meta := report.RunMetadata{
		Backend:     target.instance.Name(),
		Model:       target.model,
		Protocol:    target.instance.Protocol(),
		Workload:    "Open-loop",
		Retries:     cfg.retries,
		Interrupted: runErr != nil,
	}
	if err := report.RenderOpenLoop(stdout, meta, summary); err != nil {
		fmt.Fprintf(stderr, "Error rendering report: %v\n", err)
		return 1
	}
	if runErr != nil {
		fmt.Fprintf(stderr, "Error: benchmark interrupted: %v\n", runErr)
		return 1
	}
	if summary.Successful == 0 {
		return 1
	}
	return 0
}

func executeCompare(ctx context.Context, args []string, lookupEnv func(string) (string, bool), baseURLOverrides map[string]string, stdout, stderr io.Writer) int {
	cfg, code, err := parseCompareConfig(args, stderr)
	if err != nil {
		if code == 1 {
			fmt.Fprintf(stderr, "Error: %v\n", err)
		}
		return code
	}
	if code == 0 && cfg == nil {
		return 0
	}

	maxConc := 1
	for _, c := range cfg.concurrency {
		if c > maxConc {
			maxConc = c
		}
	}

	targets := make(map[string]providerTarget, len(cfg.providers))
	for _, pName := range cfg.providers {
		t, err := buildProviderTarget(pName, "", defaultCompareModel(pName), cfg.timeout, max(100, maxConc), lookupEnv, baseURLOverrides)
		if err != nil {
			fmt.Fprintf(stderr, "Error: %v\n", err)
			return 1
		}
		targets[pName] = t
	}

	if cfg.warmup > 0 {
		fmt.Fprintf(stderr, "[caliper] compare: running warmup (%d req/provider, timeout=%s, retries=%d)...\n", cfg.warmup, cfg.timeout, cfg.retries)
		for _, pName := range cfg.providers {
			t := targets[pName]
			warmupTracker := newProgressTracker(stderr, fmt.Sprintf("Warmup | %s", t.instance.Name()), cfg.warmup)
			reqFn := makeRequesterWithRetries(t.instance, t.model, cfg.prompt, cfg.maxTokens, cfg.retries, cfg.retryMaxBackoff, warmupTracker)
			for i := 0; i < cfg.warmup; i++ {
				if ctx.Err() != nil {
					break
				}
				_ = reqFn(ctx)
			}
		}
	}

	var runErr error
	var runReports []report.ProviderRunReport

	for repIdx := 0; repIdx < cfg.runs; repIdx++ {
		if ctx.Err() != nil {
			runErr = ctx.Err()
			break
		}

		order := make([]string, len(cfg.providers))
		copy(order, cfg.providers)
		if repIdx%2 == 1 && len(order) > 1 {
			reverseStrings(order)
		}

		resultsByProvider := make(map[string][]benchmark.PhaseResult, len(order))
		for _, conc := range cfg.concurrency {
			for _, pName := range order {
				if ctx.Err() != nil {
					runErr = ctx.Err()
					break
				}
				t := targets[pName]
				phase := benchmark.PhaseSpec{
					Name:        fmt.Sprintf("Concurrency: %d", conc),
					Concurrency: conc,
					Requests:    cfg.requests,
				}
				label := fmt.Sprintf("Run %d/%d | %s (%s) | concurrency=%d", repIdx+1, cfg.runs, t.instance.Name(), t.model, conc)
				tracker := newProgressTracker(stderr, label, phase.Requests)
				tracker.logStart(cfg.timeout, cfg.retryMaxBackoff, cfg.retries)
				reqFn := makeRequesterWithRetries(t.instance, t.model, cfg.prompt, cfg.maxTokens, cfg.retries, cfg.retryMaxBackoff, tracker)
				pr, err := benchmark.Run(ctx, []benchmark.PhaseSpec{phase}, reqFn)
				if len(pr) > 0 {
					resultsByProvider[pName] = append(resultsByProvider[pName], pr...)
				}
				if err != nil {
					runErr = err
					break
				}
			}
			if runErr != nil {
				break
			}
		}

		for _, pName := range order {
			t := targets[pName]
			phases := resultsByProvider[pName]
			runReports = append(runReports, report.ProviderRunReport{
				RunIndex:  repIdx + 1,
				Provider:  t.instance.Name(),
				Model:     t.model,
				Protocol:  t.instance.Protocol(),
				Summaries: metrics.SummarizeAll(phases),
				Results:   toRequestRecords(phases),
			})
		}
		if runErr != nil {
			break
		}
	}

	rep := report.CompareReport{
		Timestamp: time.Now().UTC(),
		Workload: report.CompareConfig{
			Providers:       cfg.providers,
			Prompt:          cfg.prompt,
			MaxTokens:       cfg.maxTokens,
			Requests:        cfg.requests,
			Concurrency:     cfg.concurrency,
			Timeout:         cfg.timeout.String(),
			Retries:         cfg.retries,
			RetryMaxBackoff: cfg.retryMaxBackoff.String(),
			Warmup:          cfg.warmup,
			Runs:            cfg.runs,
		},
		Interrupted: runErr != nil,
		Runs:        runReports,
	}

	if err := report.RenderComparison(stdout, rep); err != nil {
		fmt.Fprintf(stderr, "Error rendering comparison report: %v\n", err)
		return 1
	}

	if cfg.outputPath != "" {
		if err := report.WriteComparisonJSON(cfg.outputPath, rep); err != nil {
			fmt.Fprintf(stderr, "Error writing JSON report: %v\n", err)
			return 1
		}
	}

	if runErr != nil {
		fmt.Fprintf(stderr, "Error: comparison interrupted: %v\n", runErr)
		return 1
	}

	var totalSuccessful int
	for _, r := range runReports {
		for _, s := range r.Summaries {
			totalSuccessful += s.Successful
		}
	}
	if totalSuccessful == 0 {
		return 1
	}
	return 0
}

func parseRunConfig(args []string, stderr io.Writer) (*runConfig, int, error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)

	providerFlag := fs.String("provider", "cerebras", "inference provider (cerebras|gemini)")
	modeFlag := fs.String("mode", "closed-loop", "scheduling mode (closed-loop|open-loop)")
	concFlag := fs.String("concurrency", "1,2,4", "comma-separated concurrency levels")
	burstFlag := fs.Bool("burst", false, "run Baseline (1) -> Burst (4) -> Recovery (1) spike workload")
	requestsFlag := fs.Int("requests", 3, "requests per concurrency level (defaults to 8 with --burst)")
	targetRPSFlag := fs.Float64("target-rps", 0, "target requests per second in open-loop mode")
	durationFlag := fs.Duration("duration", 0, "scheduling duration in open-loop mode")
	maxInFlightFlag := fs.Int("max-inflight", 10, "maximum concurrent requests in open-loop mode")
	queueSizeFlag := fs.Int("queue-size", 20, "bounded dispatch queue capacity in open-loop mode")
	maxTokensFlag := fs.Int("max-tokens", 128, "maximum completion tokens per request")
	promptFlag := fs.String("prompt", defaultPrompt, "user prompt text")
	modelFlag := fs.String("model", "", "model ID (defaults to provider env var)")
	timeoutFlag := fs.Duration("timeout", 60*time.Second, "per-attempt request timeout")
	retriesFlag := fs.Int("retries", 0, "maximum retry attempts on transient errors (429/5xx/stream interruptions)")
	retryMaxBackoffFlag := fs.Duration("retry-max-backoff", 60*time.Second, "maximum wait between retries")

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

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	prov := strings.ToLower(strings.TrimSpace(*providerFlag))
	if prov != "cerebras" && prov != "gemini" {
		return nil, 1, fmt.Errorf("unsupported provider %q (must be cerebras or gemini)", *providerFlag)
	}

	mode := strings.ToLower(strings.TrimSpace(*modeFlag))
	if mode != "closed-loop" && mode != "open-loop" {
		return nil, 1, fmt.Errorf("unsupported mode %q (must be closed-loop or open-loop)", *modeFlag)
	}

	if *maxTokensFlag <= 0 {
		return nil, 1, errors.New("--max-tokens must be greater than 0")
	}
	if *timeoutFlag <= 0 {
		return nil, 1, errors.New("--timeout must be greater than 0")
	}
	if *retriesFlag < 0 {
		return nil, 1, errors.New("--retries must be non-negative")
	}
	if *retryMaxBackoffFlag <= 0 {
		return nil, 1, errors.New("--retry-max-backoff must be greater than 0")
	}
	if strings.TrimSpace(*promptFlag) == "" {
		return nil, 1, errors.New("--prompt must not be empty")
	}

	cfg := &runConfig{
		providerName:    prov,
		mode:            mode,
		maxTokens:       *maxTokensFlag,
		prompt:          *promptFlag,
		model:           strings.TrimSpace(*modelFlag),
		timeout:         *timeoutFlag,
		retries:         *retriesFlag,
		retryMaxBackoff: *retryMaxBackoffFlag,
	}

	if mode == "open-loop" {
		for _, conflict := range []string{"concurrency", "burst", "requests"} {
			if visited[conflict] {
				return nil, 1, fmt.Errorf("--%s cannot be used in open-loop mode", conflict)
			}
		}
		if *targetRPSFlag <= 0 {
			return nil, 1, errors.New("--target-rps must be greater than 0 in open-loop mode")
		}
		if *durationFlag <= 0 {
			return nil, 1, errors.New("--duration must be greater than 0 in open-loop mode")
		}
		if *maxInFlightFlag <= 0 {
			return nil, 1, errors.New("--max-inflight must be greater than 0")
		}
		if *queueSizeFlag < 0 {
			return nil, 1, errors.New("--queue-size must be non-negative")
		}
		cfg.targetRPS = *targetRPSFlag
		cfg.duration = *durationFlag
		cfg.maxInFlight = *maxInFlightFlag
		cfg.queueSize = *queueSizeFlag
		return cfg, 0, nil
	}

	for _, conflict := range []string{"target-rps", "duration", "max-inflight", "queue-size"} {
		if visited[conflict] {
			return nil, 1, fmt.Errorf("--%s is only supported with --mode open-loop", conflict)
		}
	}
	if *burstFlag && visited["concurrency"] {
		return nil, 1, errors.New("--burst cannot be combined with an explicit --concurrency flag")
	}

	concLevels, err := parseConcurrencyList(*concFlag)
	if err != nil {
		return nil, 1, err
	}

	requests := *requestsFlag
	if *burstFlag {
		if !visited["requests"] {
			requests = 8
		} else if requests < 4 {
			return nil, 1, errors.New("--burst requires --requests to be at least 4 so concurrency 4 reaches full burst depth")
		}
	} else if requests <= 0 {
		return nil, 1, errors.New("--requests must be greater than 0")
	}

	cfg.concurrency = concLevels
	cfg.burst = *burstFlag
	cfg.requests = requests
	return cfg, 0, nil
}

func parseCompareConfig(args []string, stderr io.Writer) (*compareConfig, int, error) {
	fs := flag.NewFlagSet("compare", flag.ContinueOnError)
	fs.SetOutput(stderr)

	providersFlag := fs.String("providers", "gemini,cerebras", "comma-separated providers to compare")
	concFlag := fs.String("concurrency", "1,2,4", "comma-separated concurrency levels")
	requestsFlag := fs.Int("requests", 3, "requests per concurrency phase")
	maxTokensFlag := fs.Int("max-tokens", 128, "maximum output tokens per request")
	promptFlag := fs.String("prompt", defaultComparePrompt, "shared benchmark prompt")
	timeoutFlag := fs.Duration("timeout", 60*time.Second, "per-attempt request timeout")
	retriesFlag := fs.Int("retries", 0, "maximum retry attempts on transient errors (429/5xx/stream interruptions)")
	retryMaxBackoffFlag := fs.Duration("retry-max-backoff", 60*time.Second, "maximum wait between retries")
	warmupFlag := fs.Int("warmup", 1, "warm-up requests per provider (excluded from metrics)")
	runsFlag := fs.Int("runs", 1, "number of comparison repetitions")
	outputFlag := fs.String("output", "", "optional JSON report path")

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

	providers, err := parseProviderList(*providersFlag)
	if err != nil {
		return nil, 1, err
	}
	concLevels, err := parseConcurrencyList(*concFlag)
	if err != nil {
		return nil, 1, err
	}
	if *requestsFlag <= 0 {
		return nil, 1, errors.New("--requests must be greater than 0")
	}
	if *maxTokensFlag <= 0 {
		return nil, 1, errors.New("--max-tokens must be greater than 0")
	}
	if *timeoutFlag <= 0 {
		return nil, 1, errors.New("--timeout must be greater than 0")
	}
	if *retriesFlag < 0 {
		return nil, 1, errors.New("--retries must be non-negative")
	}
	if *retryMaxBackoffFlag <= 0 {
		return nil, 1, errors.New("--retry-max-backoff must be greater than 0")
	}
	if *warmupFlag < 0 {
		return nil, 1, errors.New("--warmup must be non-negative")
	}
	if *runsFlag <= 0 {
		return nil, 1, errors.New("--runs must be greater than 0")
	}
	if strings.TrimSpace(*promptFlag) == "" {
		return nil, 1, errors.New("--prompt must not be empty")
	}

	return &compareConfig{
		providers:       providers,
		concurrency:     concLevels,
		requests:        *requestsFlag,
		maxTokens:       *maxTokensFlag,
		prompt:          *promptFlag,
		timeout:         *timeoutFlag,
		retries:         *retriesFlag,
		retryMaxBackoff: *retryMaxBackoffFlag,
		warmup:          *warmupFlag,
		runs:            *runsFlag,
		outputPath:      strings.TrimSpace(*outputFlag),
	}, 0, nil
}

func buildProviderTarget(name, modelFlag, defaultModel string, timeout time.Duration, maxConns int, lookupEnv func(string) (string, bool), baseURLOverrides map[string]string) (providerTarget, error) {
	switch name {
	case "cerebras":
		apiKey, _ := lookupEnv("CEREBRAS_API_KEY")
		apiKey = strings.TrimSpace(apiKey)
		if apiKey == "" {
			return providerTarget{}, errors.New("CEREBRAS_API_KEY environment variable is required")
		}
		model := strings.TrimSpace(modelFlag)
		if model == "" {
			envModel, _ := lookupEnv("CEREBRAS_MODEL")
			model = strings.TrimSpace(envModel)
		}
		if model == "" {
			model = defaultModel
		}
		if model == "" {
			return providerTarget{}, errors.New("model is required via --model or CEREBRAS_MODEL environment variable")
		}
		opts := []client.ClientOption{client.WithMaxIdleConnsPerHost(maxConns)}
		if u := strings.TrimSpace(baseURLOverrides["cerebras"]); u != "" {
			opts = append(opts, client.WithBaseURL(u))
		}
		inst, err := provider.NewCerebrasProvider(apiKey, timeout, opts...)
		if err != nil {
			return providerTarget{}, err
		}
		return providerTarget{key: name, instance: inst, model: model}, nil

	case "gemini":
		apiKey, _ := lookupEnv("GEMINI_API_KEY")
		apiKey = strings.TrimSpace(apiKey)
		if apiKey == "" {
			return providerTarget{}, errors.New("GEMINI_API_KEY environment variable is required")
		}
		model := strings.TrimSpace(modelFlag)
		if model == "" {
			envModel, _ := lookupEnv("GEMINI_MODEL")
			model = strings.TrimSpace(envModel)
		}
		if model == "" {
			model = defaultModel
		}
		if model == "" {
			return providerTarget{}, errors.New("model is required via --model or GEMINI_MODEL environment variable")
		}
		opts := []provider.GeminiOption{provider.WithGeminiMaxIdleConnsPerHost(maxConns)}
		if u := strings.TrimSpace(baseURLOverrides["gemini"]); u != "" {
			opts = append(opts, provider.WithGeminiBaseURL(u))
		}
		inst, err := provider.NewGeminiProvider(apiKey, timeout, opts...)
		if err != nil {
			return providerTarget{}, err
		}
		return providerTarget{key: name, instance: inst, model: model}, nil

	default:
		return providerTarget{}, fmt.Errorf("unsupported provider %q", name)
	}
}

func defaultCompareModel(name string) string {
	switch name {
	case "gemini":
		return "gemini-3.8-flash"
	case "cerebras":
		return "gpt-oss-120b"
	default:
		return ""
	}
}

func makeRequester(p provider.InferenceProvider, model, prompt string, maxTokens int) benchmark.Requester {
	return makeRequesterWithRetries(p, model, prompt, maxTokens, 0, 60*time.Second, nil)
}

func makeRequesterWithRetries(p provider.InferenceProvider, model, prompt string, maxTokens, retries int, maxBackoff time.Duration, tracker *progressTracker) benchmark.Requester {
	req := provider.CompletionRequest{
		Model:               model,
		Prompt:              prompt,
		MaxCompletionTokens: maxTokens,
	}
	baseFn := func(reqCtx context.Context) benchmark.RequestResult {
		res, err := p.StreamCompletion(reqCtx, req)
		if err != nil {
			return benchmark.RequestResult{Err: err}
		}
		return benchmark.RequestResult{
			TTFT:                res.TTFT,
			Latency:             res.Latency,
			CompletionTokens:    res.CompletionTokens,
			HasCompletionTokens: res.HasCompletionTokens,
		}
	}

	var onRetry func(attempt int, delay time.Duration, err error)
	if tracker != nil {
		onRetry = tracker.onRetry
	}
	wrapped := benchmark.WithRetries(benchmark.RetryConfig{
		MaxRetries: retries,
		MaxBackoff: maxBackoff,
		OnRetry:    onRetry,
	}, baseFn)

	return func(reqCtx context.Context) benchmark.RequestResult {
		res := wrapped(reqCtx)
		if tracker != nil {
			tracker.recordResult(res)
		}
		return res
	}
}

type progressTracker struct {
	w          io.Writer
	label      string
	total      int
	completed  atomic.Int64
	failed     atomic.Int64
	retries    atomic.Int64
	rateLimits atomic.Int64
	mu         sync.Mutex
	lastLog    time.Time
	lastRetry  time.Time
}

func newProgressTracker(w io.Writer, label string, total int) *progressTracker {
	return &progressTracker{
		w:     w,
		label: label,
		total: total,
	}
}

func (p *progressTracker) logStart(timeout, maxBackoff time.Duration, retries int) {
	if p == nil || p.w == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if retries > 0 {
		fmt.Fprintf(p.w, "[caliper] %s: starting %d requests (timeout=%s, retries=%d, max-backoff=%s)...\n",
			p.label, p.total, timeout, retries, maxBackoff)
	} else {
		fmt.Fprintf(p.w, "[caliper] %s: starting %d requests (timeout=%s)...\n", p.label, p.total, timeout)
	}
	p.lastLog = time.Now()
}

func (p *progressTracker) onRetry(attempt int, delay time.Duration, err error) {
	if p == nil {
		return
	}
	p.retries.Add(1)
	var statusErr interface {
		HTTPStatusCode() int
	}
	if errors.As(err, &statusErr) && statusErr.HTTPStatusCode() == 429 {
		p.rateLimits.Add(1)
	}
	if p.w == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if !p.lastRetry.IsZero() && now.Sub(p.lastRetry) < 2*time.Second {
		return
	}
	p.lastRetry = now
	fmt.Fprintf(p.w, "[caliper] %s: retrying (attempt %d, waiting %s) after %v\n",
		p.label, attempt+1, delay.Round(time.Millisecond), err)
}

func (p *progressTracker) recordResult(res benchmark.RequestResult) {
	if p == nil || p.w == nil || res.Skipped {
		return
	}
	done := p.completed.Add(1)
	if res.Err != nil {
		p.failed.Add(1)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	final := p.total > 0 && int(done) >= p.total
	if !final && now.Sub(p.lastLog) < 3*time.Second && done%25 != 0 {
		return
	}
	p.lastLog = now
	okCount := done - p.failed.Load()
	fmt.Fprintf(p.w, "[caliper] %s: %d/%d completed (ok=%d, fail=%d, retries=%d, 429=%d)\n",
		p.label, done, p.total, okCount, p.failed.Load(), p.retries.Load(), p.rateLimits.Load())
}

func parseProviderList(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		name := strings.ToLower(strings.TrimSpace(p))
		if name == "" {
			return nil, errors.New("--providers must contain comma-separated provider names")
		}
		if name != "cerebras" && name != "gemini" {
			return nil, fmt.Errorf("unsupported provider %q in --providers (must be cerebras or gemini)", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate provider %q in --providers", name)
		}
		seen[name] = true
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, errors.New("--providers must specify at least one provider")
	}
	return out, nil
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

func totalPlannedRequests(phases []benchmark.PhaseSpec) int {
	total := 0
	for _, p := range phases {
		total += p.Requests
	}
	return total
}

func reverseStrings(s []string) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

func toRequestRecords(phases []benchmark.PhaseResult) []report.RequestRecord {
	var records []report.RequestRecord
	for _, pr := range phases {
		for _, r := range pr.Results {
			retries := 0
			if r.Attempts > 1 {
				retries = r.Attempts - 1
			}
			rec := report.RequestRecord{
				Phase:                 pr.Phase.Name,
				Concurrency:           pr.Phase.Concurrency,
				TTFTMs:                float64(r.TTFT) / float64(time.Millisecond),
				LatencyMs:             float64(r.Latency) / float64(time.Millisecond),
				CompletionTokens:      r.CompletionTokens,
				HasCompletionTokens:   r.HasCompletionTokens,
				Attempts:              r.Attempts,
				Retries:               retries,
				RateLimitHits:         r.RateLimitHits,
				BackoffMs:             float64(r.BackoffDuration) / float64(time.Millisecond),
				FirstAttemptSucceeded: r.FirstAttemptSucceeded,
				Skipped:               r.Skipped,
			}
			if r.Err != nil {
				rec.Error = r.Err.Error()
			}
			records = append(records, rec)
		}
	}
	return records
}

func printRootUsage(w io.Writer) {
	fmt.Fprint(w, "Usage:\n  caliper run [flags]\n  caliper compare [flags]\n\nFlags for 'run':\n  --provider string            Inference provider: cerebras or gemini (default \"cerebras\")\n  --mode string                Scheduling mode: closed-loop or open-loop (default \"closed-loop\")\n  --concurrency string         Comma-separated concurrency levels (default \"1,2,4\")\n  --burst                      Run Baseline (1) -> Burst (4) -> Recovery (1) spike workload\n  --requests int               Requests per level (default 3; defaults to 8 with --burst)\n  --target-rps float           Target arrival rate in req/s for open-loop mode\n  --duration duration          Scheduling duration for open-loop mode\n  --max-inflight int           Max active requests in open-loop mode (default 10)\n  --queue-size int             Bounded dispatch queue size in open-loop mode (default 20)\n  --max-tokens int             Max completion tokens per request (default 128)\n  --prompt string              Prompt text (optional default built-in prompt)\n  --model string               Model ID (defaults to provider env var)\n  --timeout duration           Per-attempt request timeout (default 60s)\n  --retries int                Maximum retries on transient failures (default 0)\n  --retry-max-backoff duration Maximum wait between retries (default 60s)\n\nFlags for 'compare':\n  --providers string           Comma-separated providers (default \"gemini,cerebras\")\n  --concurrency string         Comma-separated concurrency levels (default \"1,2,4\")\n  --requests int               Requests per concurrency phase (default 3)\n  --max-tokens int             Max completion tokens per request (default 128)\n  --prompt string              Shared benchmark prompt\n  --timeout duration           Per-attempt request timeout (default 60s)\n  --retries int                Maximum retries on transient failures (default 0)\n  --retry-max-backoff duration Maximum wait between retries (default 60s)\n  --warmup int                 Warm-up requests per provider (default 1)\n  --runs int                   Comparison repetitions (default 1)\n  --output string              Optional JSON report path\n")
}
