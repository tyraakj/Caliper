package streaming

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// oneByteReader splits reads into single bytes to test partial network reads.
type oneByteReader struct {
	r io.Reader
}

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestParseSSEPartialReadsAndUsage(t *testing.T) {
	payload := strings.Join([]string{
		": keep-alive comment",
		"",
		"event: message",
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}",
		"",
		"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}",
		"",
		"data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}",
		"",
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}",
		"",
		"data: [DONE]",
		"",
	}, "\n")

	start := time.Now().Add(-15 * time.Millisecond)
	res, err := ParseSSE(context.Background(), &oneByteReader{r: strings.NewReader(payload)}, start)
	if err != nil {
		t.Fatalf("ParseSSE: %v", err)
	}
	if res.TTFT <= 0 {
		t.Fatalf("TTFT = %v, want > 0", res.TTFT)
	}
	if res.Latency < res.TTFT {
		t.Fatalf("Latency (%v) < TTFT (%v)", res.Latency, res.TTFT)
	}
	if !res.HasCompletionTokens || res.CompletionTokens != 2 {
		t.Fatalf("CompletionTokens = (%d, %v), want (2, true)", res.CompletionTokens, res.HasCompletionTokens)
	}
}

func TestParseSSECRLFAndMultilineData(t *testing.T) {
	payload := "data: {\"choices\":[{\"delta\":\r\n" +
		"data: {\"content\":\"ok\"}}]}\r\n" +
		"\r\n" +
		"data: [DONE]\r\n"

	res, err := ParseSSE(context.Background(), strings.NewReader(payload), time.Now().Add(-5*time.Millisecond))
	if err != nil {
		t.Fatalf("ParseSSE: %v", err)
	}
	if res.HasCompletionTokens {
		t.Fatal("expected HasCompletionTokens == false when usage absent")
	}
	if res.TTFT <= 0 || res.Latency < res.TTFT {
		t.Fatalf("unexpected timings: TTFT=%v Latency=%v", res.TTFT, res.Latency)
	}
}

func TestParseSSEMultipleEventsInSingleReadAndLongLine(t *testing.T) {
	// Line > 64 KiB verifies bufio.Reader handles payloads exceeding bufio.Scanner default token cap.
	longText := strings.Repeat("x", 80*1024)
	payload := "data: {\"choices\":[{\"delta\":{\"content\":\"" + longText + "\"}}]}\n\n" +
		"data: [DONE]\n\n"

	res, err := ParseSSE(context.Background(), strings.NewReader(payload), time.Now().Add(-5*time.Millisecond))
	if err != nil {
		t.Fatalf("ParseSSE long line: %v", err)
	}
	if res.TTFT <= 0 {
		t.Fatalf("TTFT = %v, want > 0", res.TTFT)
	}
}

func TestParseSSEMeasuresTTFTOnReasoningDelta(t *testing.T) {
	payload := "data: {\"choices\":[{\"delta\":{\"reasoning\":\"thinking\"}}]}\n\n" +
		"data: [DONE]\n\n"

	start := time.Now().Add(-10 * time.Millisecond)
	res, err := ParseSSE(context.Background(), strings.NewReader(payload), start)
	if err != nil {
		t.Fatalf("ParseSSE reasoning delta: %v", err)
	}
	if res.TTFT <= 0 || res.Latency < res.TTFT {
		t.Fatalf("unexpected timings on reasoning delta: TTFT=%v Latency=%v", res.TTFT, res.Latency)
	}
}

func TestParseSSEErrors(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		wantErr string
	}{
		{
			name:    "unexpected EOF before DONE",
			payload: "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
			wantErr: "before [DONE]",
		},
		{
			name:    "malformed JSON",
			payload: "data: {not-json}\n\n",
			wantErr: "decode SSE chunk",
		},
		{
			name:    "mid-stream API error object",
			payload: "data: {\"error\":{\"message\":\"overloaded\"}}\n\n",
			wantErr: "overloaded",
		},
		{
			name:    "DONE with empty content only",
			payload: "data: {\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n\ndata: [DONE]\n\n",
			wantErr: "no non-empty",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseSSE(context.Background(), strings.NewReader(tc.payload), time.Now())
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestReadSSEEventsStreamsFramesAndStopsEarly(t *testing.T) {
	payload := ": comment\n\n" +
		"data: {\"n\":1}\n\n" +
		"data: {\"n\":\r\n" +
		"data: 2}\r\n\r\n"

	var got []string
	err := ReadSSEEvents(context.Background(), &oneByteReader{r: strings.NewReader(payload)}, func(p []byte) (bool, error) {
		got = append(got, string(p))
		return false, nil
	})
	if err != nil {
		t.Fatalf("ReadSSEEvents: %v", err)
	}
	if len(got) != 2 || got[0] != `{"n":1}` || got[1] != "{\"n\":\n2}" {
		t.Fatalf("events = %#v", got)
	}

	var count int
	err = ReadSSEEvents(context.Background(), strings.NewReader("data: first\n\ndata: second\n\n"), func(p []byte) (bool, error) {
		count++
		return true, nil
	})
	if err != nil {
		t.Fatalf("ReadSSEEvents early stop: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}
}

func TestParseSSERespectsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := ParseSSE(ctx, strings.NewReader("data: [DONE]\n\n"), time.Now())
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
}

func TestParseSSEInterruptedStreamIsRetryable(t *testing.T) {
	_, err := ParseSSE(context.Background(), strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"), time.Now())
	if !errors.Is(err, ErrInterruptedStream) {
		t.Fatalf("expected ErrInterruptedStream, got %v", err)
	}
	var retryable interface{ Retryable() bool }
	if !errors.As(err, &retryable) || !retryable.Retryable() {
		t.Fatalf("expected interrupted stream error to be retryable, got %v", err)
	}
}
