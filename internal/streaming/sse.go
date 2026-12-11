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

// ErrInterruptedStream indicates an SSE stream terminated before its completion marker.
var ErrInterruptedStream = errors.New("stream interrupted")

type interruptedStreamError struct {
	msg   string
	cause error
}

func (e interruptedStreamError) Error() string {
	return e.msg
}

func (e interruptedStreamError) Unwrap() []error {
	if e.cause != nil {
		return []error{ErrInterruptedStream, e.cause}
	}
	return []error{ErrInterruptedStream}
}

func (e interruptedStreamError) Retryable() bool {
	return true
}

// WrapInterruptedStream tags a truncated or dropped SSE stream error as retryable.
func WrapInterruptedStream(msg string, cause error) error {
	return interruptedStreamError{msg: msg, cause: cause}
}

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
			Content   string `json:"content"`
			Reasoning string `json:"reasoning"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		CompletionTokens *int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// ReadSSEEvents reads SSE data events incrementally from body until io.EOF or onEvent returns stop=true.
func ReadSSEEvents(ctx context.Context, body io.Reader, onEvent func(payload []byte) (stop bool, err error)) error {
	if onEvent == nil {
		return errors.New("onEvent callback must not be nil")
	}

	reader := bufio.NewReader(body)
	var dataLines []string

	flush := func() (bool, error) {
		if len(dataLines) == 0 {
			return false, nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		return onEvent([]byte(payload))
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case trimmed == "":
				stop, ferr := flush()
				if ferr != nil {
					return ferr
				}
				if stop {
					return nil
				}
			case strings.HasPrefix(trimmed, ":"):
				// SSE comment / keepalive; ignore.
			case strings.HasPrefix(trimmed, "data:"):
				val := strings.TrimPrefix(trimmed, "data:")
				val = strings.TrimPrefix(val, " ")
				dataLines = append(dataLines, val)
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				_, ferr := flush()
				return ferr
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return fmt.Errorf("read SSE stream: %w", err)
			}
			return WrapInterruptedStream(fmt.Sprintf("read SSE stream: %v", err), err)
		}
	}
}

// ParseSSE incrementally parses an OpenAI-compatible SSE stream until data: [DONE],
// capturing TTFT on the first non-empty delta.content or delta.reasoning and end-to-end latency on completion.
func ParseSSE(ctx context.Context, body io.Reader, start time.Time) (Result, error) {
	var result Result
	var gotOutput bool
	var sawDone bool

	err := ReadSSEEvents(ctx, body, func(payload []byte) (bool, error) {
		if strings.TrimSpace(string(payload)) == "[DONE]" {
			sawDone = true
			return true, nil
		}

		var chunk sseChunk
		if err := json.Unmarshal(payload, &chunk); err != nil {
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
			if (ch.Delta.Content != "" || ch.Delta.Reasoning != "") && !gotOutput {
				result.TTFT = time.Since(start)
				gotOutput = true
				break
			}
		}

		if chunk.Usage != nil && chunk.Usage.CompletionTokens != nil {
			result.CompletionTokens = *chunk.Usage.CompletionTokens
			result.HasCompletionTokens = true
		}
		return false, nil
	})
	if err != nil {
		return Result{}, err
	}

	if !sawDone {
		return Result{}, WrapInterruptedStream("unexpected EOF before [DONE]", nil)
	}
	if !gotOutput {
		return Result{}, errors.New("stream completed with no non-empty generated delta")
	}

	result.Latency = time.Since(start)
	return result, nil
}
