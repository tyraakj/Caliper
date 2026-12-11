package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewCerebrasClientValidation(t *testing.T) {
	if _, err := NewCerebrasClient("", 60*time.Second); err == nil {
		t.Fatal("expected error for empty API key, got nil")
	}
	if _, err := NewCerebrasClient("test-key", 0); err == nil {
		t.Fatal("expected error for non-positive timeout, got nil")
	}
}

func TestCompleteStreamSendsExpectedRequestAndParsesSSE(t *testing.T) {
	var gotAuth string
	var gotContentType string
	var gotAccept string
	var gotMethod string
	var gotPath string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotContentType = r.Header.Get("Content-Type")
		gotAccept = r.Header.Get("Accept")

		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if err := json.Unmarshal(raw, &gotBody); err != nil {
			t.Fatalf("unmarshal request body: %v", err)
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)

		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Fast\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)

		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":5}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	c, err := NewCerebrasClient("secret-key", 5*time.Second, WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasClient: %v", err)
	}

	res, err := c.CompleteStream(context.Background(), ChatRequest{
		Model:               "llama3.1-8b",
		Prompt:              "hello",
		MaxCompletionTokens: 128,
	})
	if err != nil {
		t.Fatalf("CompleteStream: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Fatalf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/chat/completions" {
		t.Fatalf("path = %q, want /chat/completions", gotPath)
	}
	if gotAuth != "Bearer secret-key" {
		t.Fatalf("Authorization = %q, want Bearer secret-key", gotAuth)
	}
	if gotContentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotAccept != "text/event-stream" {
		t.Fatalf("Accept = %q, want text/event-stream", gotAccept)
	}
	if gotBody["model"] != "llama3.1-8b" {
		t.Fatalf("body.model = %v, want llama3.1-8b", gotBody["model"])
	}
	if gotBody["stream"] != true {
		t.Fatalf("body.stream = %v, want true", gotBody["stream"])
	}
	if gotBody["max_completion_tokens"] != float64(128) {
		t.Fatalf("body.max_completion_tokens = %v, want 128", gotBody["max_completion_tokens"])
	}
	streamOpts, ok := gotBody["stream_options"].(map[string]any)
	if !ok || streamOpts["include_usage"] != true {
		t.Fatalf("body.stream_options = %v, want {include_usage: true}", gotBody["stream_options"])
	}

	if res.TTFT < 10*time.Millisecond {
		t.Fatalf("TTFT = %v, want >= 10ms", res.TTFT)
	}
	if res.Latency <= res.TTFT {
		t.Fatalf("Latency (%v) should exceed TTFT (%v)", res.Latency, res.TTFT)
	}
	if !res.HasCompletionTokens || res.CompletionTokens != 5 {
		t.Fatalf("CompletionTokens = (%d, %v), want (5, true)", res.CompletionTokens, res.HasCompletionTokens)
	}
}

func TestCompleteStreamNon2xxParsesJSONAndDoesNotRetry(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"message":"rate limit exceeded"}}`)
	}))
	defer srv.Close()

	c, err := NewCerebrasClient("secret-key", 5*time.Second, WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasClient: %v", err)
	}

	_, err = c.CompleteStream(context.Background(), ChatRequest{
		Model:               "llama3.1-8b",
		Prompt:              "hello",
		MaxCompletionTokens: 128,
	})
	if err == nil {
		t.Fatal("expected error for 429 response, got nil")
	}
	if !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "rate limit exceeded") {
		t.Fatalf("unexpected error string: %v", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1 (no retries)", got)
	}
}

func TestCompleteStreamNon2xxPlainTextFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream gateway error")
	}))
	defer srv.Close()

	c, err := NewCerebrasClient("secret-key", 5*time.Second, WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasClient: %v", err)
	}

	_, err = c.CompleteStream(context.Background(), ChatRequest{
		Model:               "llama3.1-8b",
		Prompt:              "hello",
		MaxCompletionTokens: 128,
	})
	if err == nil || !strings.Contains(err.Error(), "502") || !strings.Contains(err.Error(), "upstream gateway error") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCompleteStreamEnforcesTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(300 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	c, err := NewCerebrasClient("secret-key", 50*time.Millisecond, WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasClient: %v", err)
	}

	_, err = c.CompleteStream(context.Background(), ChatRequest{
		Model:               "llama3.1-8b",
		Prompt:              "hello",
		MaxCompletionTokens: 128,
	})
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
}
