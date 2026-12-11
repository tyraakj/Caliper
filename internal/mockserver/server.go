package mockserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

// Config parameterizes a local OpenAI-compatible streaming mock server.
type Config struct {
	TTFTDelay        time.Duration
	ChunkDelay       time.Duration
	TotalDuration    time.Duration
	ChunkCount       int
	ChunkText        string
	IncludeUsage     bool
	CompletionTokens int
	Rate429          float64
	Rate500          float64
	FailureRate      float64
	Seed             int64
}

// NewHandler builds an http.Handler simulating OpenAI-compatible SSE streaming and error rates.
func NewHandler(cfg Config) http.Handler {
	seed := cfg.Seed
	if seed == 0 {
		seed = 1
	}
	var mu sync.Mutex
	rng := rand.New(rand.NewSource(seed))

	nextRoll := func() float64 {
		mu.Lock()
		defer mu.Unlock()
		return rng.Float64()
	}

	chunkCount := cfg.ChunkCount
	if chunkCount <= 0 {
		chunkCount = 1
	}
	chunkText := cfg.ChunkText
	if chunkText == "" {
		chunkText = "chunk "
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)

		roll := nextRoll()
		if cfg.Rate429 > 0 && roll < cfg.Rate429 {
			writeJSONError(w, http.StatusTooManyRequests, "simulated rate limit exceeded")
			return
		}
		if cfg.Rate500 > 0 && roll < cfg.Rate429+cfg.Rate500 {
			writeJSONError(w, http.StatusInternalServerError, "simulated internal server error")
			return
		}

		failStream := cfg.FailureRate > 0 && nextRoll() < cfg.FailureRate
		start := time.Now()

		if !sleepCtx(r.Context(), cfg.TTFTDelay) {
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		for i := 0; i < chunkCount; i++ {
			if failStream && i == chunkCount/2 {
				// Simulate abrupt mid-stream termination without [DONE].
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
				return
			}

			chunk := map[string]any{
				"choices": []map[string]any{
					{
						"delta": map[string]any{
							"content": fmt.Sprintf("%s%d ", chunkText, i+1),
						},
					},
				},
			}
			raw, _ := json.Marshal(chunk)
			if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			if i < chunkCount-1 && !sleepCtx(r.Context(), cfg.ChunkDelay) {
				return
			}
		}

		if failStream {
			return
		}

		if cfg.TotalDuration > 0 {
			if rem := cfg.TotalDuration - time.Since(start); rem > 0 {
				if !sleepCtx(r.Context(), rem) {
					return
				}
			}
		}

		if cfg.IncludeUsage {
			tokens := cfg.CompletionTokens
			if tokens <= 0 {
				tokens = chunkCount
			}
			_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":%d}}\n\n", tokens)
		}
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	})
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg},
	})
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
