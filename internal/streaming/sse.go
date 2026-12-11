package streaming

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// Result holds measurements from a completed streaming chat completion.
type Result struct {
	TTFT                time.Duration
	Latency             time.Duration
	CompletionTokens    int
	HasCompletionTokens bool
}

type sseChunk struct {
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		CompletionTokens *int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// ParseSSE incrementally parses an OpenAI-compatible SSE stream until data: [DONE],
// capturing TTFT on the first non-empty delta.content and end-to-end latency on completion.
func ParseSSE(ctx context.Context, body io.Reader, start time.Time) (Result, error) {
	reader := bufio.NewReader(body)
	var dataLines []string
	var result Result
	var gotContent bool
	var sawDone bool

	flushEvent := func() (bool, error) {
		if len(dataLines) == 0 {
			return false, nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]

		if strings.TrimSpace(payload) == "[DONE]" {
			sawDone = true
			return true, nil
		}

		var chunk sseChunk
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			return false, fmt.Errorf("decode SSE chunk: %w", err)
		}
		if chunk.Error != nil {
			msg := strings.TrimSpace(chunk.Error.Message)
			if msg == "" {
				msg = "unknown stream error"
			}
			return false, fmt.Errorf("stream error: %s", msg)
		}

		for _, ch := range chunk.Choices {
			if ch.Delta.Content != "" && !gotContent {
				result.TTFT = time.Since(start)
				gotContent = true
				break
			}
		}

		if chunk.Usage != nil && chunk.Usage.CompletionTokens != nil {
			result.CompletionTokens = *chunk.Usage.CompletionTokens
			result.HasCompletionTokens = true
		}
		return false, nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}

		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case trimmed == "":
				if _, ferr := flushEvent(); ferr != nil {
					return Result{}, ferr
				}
			case strings.HasPrefix(trimmed, ":"):
				// SSE comment / keepalive; ignore.
			case strings.HasPrefix(trimmed, "data:"):
				val := strings.TrimPrefix(trimmed, "data:")
				val = strings.TrimPrefix(val, " ")
				dataLines = append(dataLines, val)
			}
		}

		if sawDone {
			break
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				done, ferr := flushEvent()
				if ferr != nil {
					return Result{}, ferr
				}
				if done {
					break
				}
				return Result{}, errors.New("unexpected EOF before [DONE]")
			}
			return Result{}, fmt.Errorf("read SSE stream: %w", err)
		}
	}

	if !gotContent {
		return Result{}, errors.New("stream completed with no non-empty content delta")
	}

	result.Latency = time.Since(start)
	return result, nil
}
