package provider

import (
	"context"
	"time"
)

// CompletionRequest holds normalized parameters for any inference backend.
type CompletionRequest struct {
	Model               string
	Prompt              string
	MaxCompletionTokens int
}

// CompletionResult holds normalized timing and token usage returned by a provider.
type CompletionResult struct {
	TTFT                time.Duration
	Latency             time.Duration
	PromptTokens        int
	CompletionTokens    int
	TotalTokens         int
	HasPromptTokens     bool
	HasCompletionTokens bool
	HasTotalTokens      bool
	FinishReason        string
}

// InferenceProvider executes a single streaming completion against a backend.
type InferenceProvider interface {
	Name() string
	Protocol() string
	StreamCompletion(ctx context.Context, req CompletionRequest) (CompletionResult, error)
}
