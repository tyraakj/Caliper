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
	"strconv"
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
		return streaming.Result{}, NewHTTPError(resp)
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

// HTTPError represents a non-2xx HTTP response with retryability metadata and optional Retry-After hint.
type HTTPError struct {
	StatusCode    int
	Message       string
	RetryAfter    time.Duration
	RetryAfterSet bool
}

// Error returns the formatted HTTP status and provider error message.
func (e *HTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// HTTPStatusCode returns the response's HTTP status code.
func (e *HTTPError) HTTPStatusCode() int {
	return e.StatusCode
}

// Retryable reports whether the HTTP status code represents a transient condition (429 or 5xx).
func (e *HTTPError) Retryable() bool {
	return e.StatusCode == http.StatusTooManyRequests || (e.StatusCode >= http.StatusInternalServerError && e.StatusCode <= 599)
}

// RetryDelay returns the parsed Retry-After duration if present on the response.
func (e *HTTPError) RetryDelay() (time.Duration, bool) {
	return e.RetryAfter, e.RetryAfterSet
}

// NewHTTPError constructs a structured HTTPError from a non-2xx HTTP response.
func NewHTTPError(resp *http.Response) *HTTPError {
	retryAfter, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
	return &HTTPError{
		StatusCode:    resp.StatusCode,
		Message:       ReadAPIError(resp.Body),
		RetryAfter:    retryAfter,
		RetryAfterSet: ok,
	}
}

// ParseRetryAfter parses an HTTP Retry-After header (non-negative seconds or HTTP-date).
func ParseRetryAfter(header string, now time.Time) (time.Duration, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return 0, false
	}

	if isAllDigits(trimmed) {
		secs, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return 0, false
		}
		return time.Duration(secs) * time.Second, true
	}

	if t, err := http.ParseTime(trimmed); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
