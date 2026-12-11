package mockserver

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"caliper/internal/client"
)

func TestMockServerStreamingTTFTChunkDelayAndUsage(t *testing.T) {
	srv := httptest.NewServer(NewHandler(Config{
		TTFTDelay:        30 * time.Millisecond,
		ChunkDelay:       10 * time.Millisecond,
		ChunkCount:       3,
		ChunkText:        "tok",
		IncludeUsage:     true,
		CompletionTokens: 9,
	}))
	defer srv.Close()

	c, err := client.NewCerebrasClient("mock-key", 5*time.Second, client.WithBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewCerebrasClient: %v", err)
	}

	res, err := c.CompleteStream(context.Background(), client.ChatRequest{
		Model:               "mock-model",
		Prompt:              "hi",
		MaxCompletionTokens: 64,
	})
	if err != nil {
		t.Fatalf("CompleteStream: %v", err)
	}
	if res.TTFT < 20*time.Millisecond {
		t.Fatalf("TTFT = %v, want >= 20ms", res.TTFT)
	}
	if res.Latency < 40*time.Millisecond {
		t.Fatalf("Latency = %v, want >= 40ms", res.Latency)
	}
	if !res.HasCompletionTokens || res.CompletionTokens != 9 {
		t.Fatalf("CompletionTokens = (%d, %v), want (9, true)", res.CompletionTokens, res.HasCompletionTokens)
	}
}

func TestMockServerSimulatedTotalDurationAndErrors(t *testing.T) {
	t.Run("total duration", func(t *testing.T) {
		srv := httptest.NewServer(NewHandler(Config{
			TotalDuration: 50 * time.Millisecond,
			ChunkCount:    2,
		}))
		defer srv.Close()

		c, _ := client.NewCerebrasClient("mock-key", 5*time.Second, client.WithBaseURL(srv.URL))
		res, err := c.CompleteStream(context.Background(), client.ChatRequest{Model: "m", Prompt: "p", MaxCompletionTokens: 16})
		if err != nil {
			t.Fatalf("CompleteStream: %v", err)
		}
		if res.Latency < 40*time.Millisecond {
			t.Fatalf("Latency = %v, want >= 40ms", res.Latency)
		}
	})

	t.Run("rate 429", func(t *testing.T) {
		srv := httptest.NewServer(NewHandler(Config{Rate429: 1.0}))
		defer srv.Close()

		c, _ := client.NewCerebrasClient("mock-key", 5*time.Second, client.WithBaseURL(srv.URL))
		_, err := c.CompleteStream(context.Background(), client.ChatRequest{Model: "m", Prompt: "p", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "429") {
			t.Fatalf("expected 429 error, got %v", err)
		}
	})

	t.Run("rate 500", func(t *testing.T) {
		srv := httptest.NewServer(NewHandler(Config{Rate500: 1.0}))
		defer srv.Close()

		c, _ := client.NewCerebrasClient("mock-key", 5*time.Second, client.WithBaseURL(srv.URL))
		_, err := c.CompleteStream(context.Background(), client.ChatRequest{Model: "m", Prompt: "p", MaxCompletionTokens: 16})
		if err == nil || !strings.Contains(err.Error(), "500") {
			t.Fatalf("expected 500 error, got %v", err)
		}
	})

	t.Run("abrupt failure before DONE", func(t *testing.T) {
		srv := httptest.NewServer(NewHandler(Config{
			ChunkCount:  2,
			FailureRate: 1.0,
		}))
		defer srv.Close()

		c, _ := client.NewCerebrasClient("mock-key", 5*time.Second, client.WithBaseURL(srv.URL))
		_, err := c.CompleteStream(context.Background(), client.ChatRequest{Model: "m", Prompt: "p", MaxCompletionTokens: 16})
		if err == nil {
			t.Fatal("expected stream interruption error, got nil")
		}
	})
}
