package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"caliper/internal/client"
	"caliper/internal/streaming"
)

const defaultGeminiBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// GeminiOption configures optional GeminiProvider behavior.
type GeminiOption func(*GeminiProvider)

// WithGeminiBaseURL overrides the Gemini API base URL (used in local tests).
func WithGeminiBaseURL(baseURL string) GeminiOption {
	return func(p *GeminiProvider) {
		p.baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	}
}

// WithGeminiMaxIdleConnsPerHost configures pooled idle connections per host.
func WithGeminiMaxIdleConnsPerHost(n int) GeminiOption {
	return func(p *GeminiProvider) {
		if n > 0 {
			p.maxIdleConnsPerHost = n
		}
	}
}

// GeminiProvider calls the native Gemini Developer API :streamGenerateContent?alt=sse endpoint.
type GeminiProvider struct {
	apiKey              string
	baseURL             string
	timeout             time.Duration
	maxIdleConnsPerHost int
	httpClient          *http.Client
}

// NewGeminiProvider constructs a Gemini InferenceProvider with a pooled http.Client.
func NewGeminiProvider(apiKey string, timeout time.Duration, opts ...GeminiOption) (*GeminiProvider, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("gemini API key must not be empty")
	}
	if timeout <= 0 {
		return nil, errors.New("request timeout must be positive")
	}

	p := &GeminiProvider{
		apiKey:              apiKey,
		baseURL:             defaultGeminiBaseURL,
		timeout:             timeout,
		maxIdleConnsPerHost: 100,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.baseURL == "" {
		return nil, errors.New("base URL must not be empty")
	}

	p.httpClient = client.NewPooledHTTPClient(p.maxIdleConnsPerHost)
	return p, nil
}

// Name returns the display name of the provider.
func (p *GeminiProvider) Name() string {
	return "Gemini"
}

// Protocol returns the wire protocol label.
func (p *GeminiProvider) Protocol() string {
	return "Gemini generateContent SSE"
}

type geminiRequestPayload struct {
	Contents         []geminiContent        `json:"contents"`
	GenerationConfig geminiGenerationConfig `json:"generationConfig"`
}

type geminiContent struct {
	Role  string       `json:"role"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text string `json:"text"`
}

type geminiGenerationConfig struct {
	MaxOutputTokens int `json:"maxOutputTokens"`
}

type geminiStreamChunk struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				Text    string `json:"text"`
				Thought bool   `json:"thought"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	PromptFeedback *struct {
		BlockReason string `json:"blockReason"`
	} `json:"promptFeedback"`
	UsageMetadata *struct {
		PromptTokenCount     *int `json:"promptTokenCount"`
		CandidatesTokenCount *int `json:"candidatesTokenCount"`
		TotalTokenCount      *int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// StreamCompletion sends a native streaming generateContent request to Gemini and parses SSE events.
func (p *GeminiProvider) StreamCompletion(ctx context.Context, req CompletionRequest) (CompletionResult, error) {
	if strings.TrimSpace(req.Model) == "" {
		return CompletionResult{}, errors.New("model must not be empty")
	}
	if req.MaxCompletionTokens <= 0 {
		return CompletionResult{}, errors.New("max completion tokens must be positive")
	}

	payload := geminiRequestPayload{
		Contents: []geminiContent{
			{
				Role:  "user",
				Parts: []geminiPart{{Text: req.Prompt}},
			},
		},
		GenerationConfig: geminiGenerationConfig{
			MaxOutputTokens: req.MaxCompletionTokens,
		},
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return CompletionResult{}, fmt.Errorf("marshal Gemini request: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	endpoint := fmt.Sprintf("%s/models/%s:streamGenerateContent?alt=sse", p.baseURL, url.PathEscape(req.Model))
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return CompletionResult{}, fmt.Errorf("build HTTP request: %w", err)
	}
	httpReq.Header.Set("x-goog-api-key", p.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")

	start := time.Now()
	resp, err := p.httpClient.Do(httpReq)
	if err != nil {
		return CompletionResult{}, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return CompletionResult{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, client.ReadAPIError(resp.Body))
	}

	var result CompletionResult
	var gotText bool
	var blockReason string

	err = streaming.ReadSSEEvents(reqCtx, resp.Body, func(data []byte) (bool, error) {
		trimmed := strings.TrimSpace(string(data))
		if trimmed == "" || trimmed == "[DONE]" {
			return false, nil
		}

		var chunk geminiStreamChunk
		if err := json.Unmarshal(data, &chunk); err != nil {
			return false, fmt.Errorf("decode Gemini SSE chunk: %w", err)
		}
		if chunk.Error != nil {
			msg := strings.TrimSpace(chunk.Error.Message)
			if msg == "" {
				msg = "unknown Gemini stream error"
			}
			return false, fmt.Errorf("stream error: %s", msg)
		}
		if chunk.PromptFeedback != nil && strings.TrimSpace(chunk.PromptFeedback.BlockReason) != "" {
			blockReason = strings.TrimSpace(chunk.PromptFeedback.BlockReason)
		}

		if len(chunk.Candidates) > 0 {
			cand := chunk.Candidates[0]
			for _, part := range cand.Content.Parts {
				if part.Text != "" && !gotText {
					result.TTFT = time.Since(start)
					gotText = true
					break
				}
			}
			if strings.TrimSpace(cand.FinishReason) != "" {
				result.FinishReason = strings.TrimSpace(cand.FinishReason)
			}
		}

		if chunk.UsageMetadata != nil {
			if chunk.UsageMetadata.PromptTokenCount != nil {
				result.PromptTokens = *chunk.UsageMetadata.PromptTokenCount
				result.HasPromptTokens = true
			}
			if chunk.UsageMetadata.CandidatesTokenCount != nil {
				result.CompletionTokens = *chunk.UsageMetadata.CandidatesTokenCount
				result.HasCompletionTokens = true
			}
			if chunk.UsageMetadata.TotalTokenCount != nil {
				result.TotalTokens = *chunk.UsageMetadata.TotalTokenCount
				result.HasTotalTokens = true
			}
		}
		return false, nil
	})
	if err != nil {
		return CompletionResult{}, err
	}

	if !gotText {
		if blockReason != "" {
			return CompletionResult{}, fmt.Errorf("response blocked: %s", blockReason)
		}
		if result.FinishReason != "" {
			return CompletionResult{}, fmt.Errorf("stream completed with no generated text (finishReason: %s)", result.FinishReason)
		}
		return CompletionResult{}, errors.New("stream completed with no generated text")
	}
	if result.FinishReason == "" {
		return CompletionResult{}, errors.New("stream interrupted before finishReason")
	}

	result.Latency = time.Since(start)
	return result, nil
}
