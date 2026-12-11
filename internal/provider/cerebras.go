package provider

import (
	"context"
	"time"

	"caliper/internal/client"
)

// CerebrasProvider adapts client.CerebrasClient to InferenceProvider.
type CerebrasProvider struct {
	client *client.CerebrasClient
}

// NewCerebrasProvider creates a Cerebras InferenceProvider.
func NewCerebrasProvider(apiKey string, timeout time.Duration, opts ...client.ClientOption) (*CerebrasProvider, error) {
	c, err := client.NewCerebrasClient(apiKey, timeout, opts...)
	if err != nil {
		return nil, err
	}
	return &CerebrasProvider{client: c}, nil
}

// Name returns the display name of the provider.
func (p *CerebrasProvider) Name() string {
	return "Cerebras"
}

// Protocol returns the wire protocol label.
func (p *CerebrasProvider) Protocol() string {
	return "OpenAI-compatible Chat Completions"
}

// StreamCompletion runs one streaming request against Cerebras.
func (p *CerebrasProvider) StreamCompletion(ctx context.Context, req CompletionRequest) (CompletionResult, error) {
	res, err := p.client.CompleteStream(ctx, client.ChatRequest{
		Model:               req.Model,
		Prompt:              req.Prompt,
		MaxCompletionTokens: req.MaxCompletionTokens,
	})
	if err != nil {
		return CompletionResult{}, err
	}
	return CompletionResult{
		TTFT:                res.TTFT,
		Latency:             res.Latency,
		CompletionTokens:    res.CompletionTokens,
		HasCompletionTokens: res.HasCompletionTokens,
	}, nil
}
