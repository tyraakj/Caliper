package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"caliper/internal/streaming"
)

const (
	defaultBaseURL       = "https://api.cerebras.ai/v1"
	maxErrorResponseSize = 8192
)

// ChatRequest describes one streaming chat completion request.
type ChatRequest struct {
	Model               string
	Prompt              string
	MaxCompletionTokens int
}

// ClientOption configures optional CerebrasClient behavior.
type ClientOption func(*CerebrasClient)

// WithBaseURL overrides the Cerebras API base URL (used in local tests).
func WithBaseURL(baseURL string) ClientOption {
	return func(c *CerebrasClient) {
		c.baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	}
}

// WithMaxIdleConnsPerHost configures the connection pool size per host.
func WithMaxIdleConnsPerHost(n int) ClientOption {
	return func(c *CerebrasClient) {
		if n > 0 {
			c.maxIdleConnsPerHost = n
		}
	}
}

// CerebrasClient sends streaming chat completion requests using a shared http.Client.
type CerebrasClient struct {
	apiKey              string
	baseURL             string
	timeout             time.Duration
	maxIdleConnsPerHost int
	httpClient          *http.Client
}

// NewCerebrasClient constructs a CerebrasClient with a shared pooled http.Client.
func NewCerebrasClient(apiKey string, timeout time.Duration, opts ...ClientOption) (*CerebrasClient, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("cerebras API key must not be empty")
	}
	if timeout <= 0 {
		return nil, errors.New("request timeout must be positive")
	}

	c := &CerebrasClient{
		apiKey:              apiKey,
		baseURL:             defaultBaseURL,
		timeout:             timeout,
		maxIdleConnsPerHost: 100,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.baseURL == "" {
		return nil, errors.New("base URL must not be empty")
	}

	c.httpClient = NewPooledHTTPClient(c.maxIdleConnsPerHost)
	return c, nil
}

// NewPooledHTTPClient constructs an http.Client with tuned dial, TLS, and host pooling settings.
func NewPooledHTTPClient(maxIdleConnsPerHost int) *http.Client {
	if maxIdleConnsPerHost <= 0 {
		maxIdleConnsPerHost = 100
	}
	return &http.Client{
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout: 10 * time.Second,
			IdleConnTimeout:     90 * time.Second,
			MaxIdleConns:        max(100, maxIdleConnsPerHost),
			MaxIdleConnsPerHost: maxIdleConnsPerHost,
		},
	}
}

type chatCompletionPayload struct {
	Model               string        `json:"model"`
	Messages            []chatMessage `json:"messages"`
	MaxCompletionTokens int           `json:"max_completion_tokens"`
	Stream              bool          `json:"stream"`
	StreamOptions       streamOptions `json:"stream_options"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// CompleteStream executes a streaming chat completion request and parses its SSE metrics.
func (c *CerebrasClient) CompleteStream(ctx context.Context, req ChatRequest) (streaming.Result, error) {
	if strings.TrimSpace(req.Model) == "" {
		return streaming.Result{}, errors.New("model must not be empty")
	}
	if req.MaxCompletionTokens <= 0 {
		return streaming.Result{}, errors.New("max completion tokens must be positive")
	}

	payload := chatCompletionPayload{
		Model: req.Model,
		Messages: []chatMessage{
			{Role: "user", Content: req.Prompt},
		},
		MaxCompletionTokens: req.MaxCompletionTokens,
		Stream:              true,
		StreamOptions:       streamOptions{IncludeUsage: true},
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return streaming.Result{}, fmt.Errorf("marshal request payload: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+"/chat/completions", bytes.NewReader(bodyBytes))
	if err != nil {
		return streaming.Result{}, fmt.Errorf("build HTTP request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")

	start := time.Now()
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return streaming.Result{}, fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return streaming.Result{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, ReadAPIError(resp.Body))
	}

	return streaming.ParseSSE(reqCtx, resp.Body, start)
}

type apiErrorBody struct {
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
	Message string `json:"message"`
}

// ReadAPIError reads up to 8 KiB from an HTTP error body and extracts a concise error message.
func ReadAPIError(body io.Reader) string {
	raw, err := io.ReadAll(io.LimitReader(body, maxErrorResponseSize))
	if err != nil {
		return fmt.Sprintf("failed reading error body: %v", err)
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return "empty error response"
	}

	var parsed apiErrorBody
	if err := json.Unmarshal(raw, &parsed); err == nil {
		if parsed.Error != nil && strings.TrimSpace(parsed.Error.Message) != "" {
			return strings.TrimSpace(parsed.Error.Message)
		}
		if strings.TrimSpace(parsed.Message) != "" {
			return strings.TrimSpace(parsed.Message)
		}
	}
	return trimmed
}
