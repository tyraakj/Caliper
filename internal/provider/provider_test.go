package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"caliper/internal/client"
	"caliper/internal/streaming"
)

func TestCerebrasProviderImplementsInterface(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":7}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	p, err := NewCerebrasProvider("c-key", 5*time.Second, client.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasProvider: %v", err)
	}
	var iface InferenceProvider = p
	if iface.Name() != "Cerebras" || iface.Protocol() != "OpenAI-compatible Chat Completions" {
		t.Fatalf("unexpected provider identity: %s / %s", iface.Name(), iface.Protocol())
	}

	res, err := iface.StreamCompletion(context.Background(), CompletionRequest{
		Model:               "gpt-oss-120b",
		Prompt:              "hi",
		MaxCompletionTokens: 128,
	})
	if err != nil {
		t.Fatalf("StreamCompletion: %v", err)
	}
	if !res.HasCompletionTokens || res.CompletionTokens != 7 {
		t.Fatalf("CompletionTokens = (%d, %v), want (7, true)", res.CompletionTokens, res.HasCompletionTokens)
	}
}

func TestGeminiProviderValidation(t *testing.T) {
	if _, err := NewGeminiProvider("", 5*time.Second); err == nil {
		t.Fatal("expected error for empty API key")
	}
	if _, err := NewGeminiProvider("g-key", 0); err == nil {
		t.Fatal("expected error for non-positive timeout")
	}
	p, err := NewGeminiProvider("g-key", 5*time.Second)
	if err != nil {
		t.Fatalf("NewGeminiProvider: %v", err)
	}
	if _, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "", Prompt: "hi", MaxCompletionTokens: 16}); err == nil {
		t.Fatal("expected error for empty model")
	}
	if _, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 0}); err == nil {
		t.Fatal("expected error for non-positive max tokens")
	}
}

func TestGeminiProviderStreamCompletionRequestAndUsage(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotAPIKey, gotAccept string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAPIKey = r.Header.Get("x-goog-api-key")
		gotAccept = r.Header.Get("Accept")

		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)

		// Metadata-only chunk first (must NOT set TTFT)
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"\"}],\"role\":\"model\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)

		// First non-empty text across multiple parts
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"},{\"text\":\" world\"}]}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)

		// Final chunk with finishReason and usageMetadata
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":6,\"candidatesTokenCount\":11,\"totalTokenCount\":17}}\n\n")
	}))
	defer srv.Close()

	p, err := NewGeminiProvider("gemini-secret", 5*time.Second, WithGeminiBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewGeminiProvider: %v", err)
	}
	if p.Name() != "Gemini" || p.Protocol() != "Gemini generateContent SSE" {
		t.Fatalf("unexpected identity: %s / %s", p.Name(), p.Protocol())
	}

	res, err := p.StreamCompletion(context.Background(), CompletionRequest{
		Model:               "gemini-3.8-flash",
		Prompt:              "Explain worker pools.",
		MaxCompletionTokens: 128,
	})
	if err != nil {
		t.Fatalf("StreamCompletion: %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Fatalf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/models/gemini-3.8-flash:streamGenerateContent" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotQuery != "alt=sse" {
		t.Fatalf("query = %q, want alt=sse", gotQuery)
	}
	if gotAPIKey != "gemini-secret" {
		t.Fatalf("x-goog-api-key = %q", gotAPIKey)
	}
	if gotAccept != "text/event-stream" {
		t.Fatalf("Accept = %q", gotAccept)
	}
	if _, hasOpenAISteamOpts := gotBody["stream_options"]; hasOpenAISteamOpts {
		t.Fatalf("Gemini payload must not include OpenAI stream_options: %+v", gotBody)
	}
	genCfg, ok := gotBody["generationConfig"].(map[string]any)
	if !ok || genCfg["maxOutputTokens"] != float64(128) {
		t.Fatalf("generationConfig = %v, want maxOutputTokens=128", gotBody["generationConfig"])
	}

	if res.TTFT < 10*time.Millisecond {
		t.Fatalf("TTFT = %v, want >= 10ms (ignoring empty chunk)", res.TTFT)
	}
	if res.Latency <= res.TTFT {
		t.Fatalf("Latency (%v) should exceed TTFT (%v)", res.Latency, res.TTFT)
	}
	if res.FinishReason != "STOP" {
		t.Fatalf("FinishReason = %q, want STOP", res.FinishReason)
	}
	if !res.HasCompletionTokens || res.CompletionTokens != 11 || !res.HasPromptTokens || res.PromptTokens != 6 || !res.HasTotalTokens || res.TotalTokens != 17 {
		t.Fatalf("usage mismatch: %+v", res)
	}
}

func TestGeminiProviderMissingUsageAndThoughtPartTTFT(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"thinking\",\"thought\":true}]}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"MAX_TOKENS\"}]}\n\n")
	}))
	defer srv.Close()

	p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
	res, err := p.StreamCompletion(context.Background(), CompletionRequest{
		Model:               "gemini-3.8-flash",
		Prompt:              "hi",
		MaxCompletionTokens: 128,
	})
	if err != nil {
		t.Fatalf("StreamCompletion: %v", err)
	}
	if res.HasCompletionTokens {
		t.Fatal("expected HasCompletionTokens == false when usageMetadata absent")
	}
	if res.FinishReason != "MAX_TOKENS" {
		t.Fatalf("FinishReason = %q, want MAX_TOKENS", res.FinishReason)
	}
}

func TestGeminiProviderErrorsAndNoRetries(t *testing.T) {
	t.Run("HTTP 429 no retries", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"code":429,"message":"quota exceeded"}}`)
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "quota exceeded") {
			t.Fatalf("unexpected error: %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("attempts = %d, want 1 (no retries)", attempts.Load())
		}
	})

	t.Run("HTTP 429 exposes HTTPError and Retry-After", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"code":429,"message":"quota exceeded"}}`)
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		var httpErr *client.HTTPError
		if !errors.As(err, &httpErr) {
			t.Fatalf("expected *client.HTTPError, got %T (%v)", err, err)
		}
		if !httpErr.Retryable() || httpErr.HTTPStatusCode() != http.StatusTooManyRequests {
			t.Fatalf("httpErr = %+v, want retryable 429", httpErr)
		}
		if d, ok := httpErr.RetryDelay(); !ok || d != 7*time.Second {
			t.Fatalf("RetryDelay = (%v, %v), want (7s, true)", d, ok)
		}
	})

	t.Run("mid-stream SSE error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"error\":{\"message\":\"backend failure\"}}\n\n")
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "backend failure") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("interrupted stream missing finishReason", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]}}]}\n\n")
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "finishReason") {
			t.Fatalf("expected missing finishReason error, got %v", err)
		}
		if !errors.Is(err, streaming.ErrInterruptedStream) {
			t.Fatalf("expected ErrInterruptedStream wrapping, got %v", err)
		}
	})

	t.Run("blocked with no text", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"promptFeedback\":{\"blockReason\":\"SAFETY\"}}\n\n")
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 5*time.Second, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "SAFETY") {
			t.Fatalf("expected SAFETY block error, got %v", err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-time.After(250 * time.Millisecond):
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()

		p, _ := NewGeminiProvider("g-key", 50*time.Millisecond, WithGeminiBaseURL(srv.URL))
		_, err := p.StreamCompletion(context.Background(), CompletionRequest{Model: "gemini-3.8-flash", Prompt: "hi", MaxCompletionTokens: 16})
		if err == nil {
			t.Fatal("expected timeout error, got nil")
		}
	})
}
