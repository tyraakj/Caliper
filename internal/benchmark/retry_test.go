package benchmark

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

type fakeRetryError struct {
	msg        string
	statusCode int
	retryable  bool
	retryAfter time.Duration
	hasDelay   bool
}

func (e fakeRetryError) Error() string              { return e.msg }
func (e fakeRetryError) HTTPStatusCode() int        { return e.statusCode }
func (e fakeRetryError) Retryable() bool            { return e.retryable }
func (e fakeRetryError) RetryDelay() (time.Duration, bool) {
	return e.retryAfter, e.hasDelay
}

func TestWithRetriesZeroRetriesPassesThroughWithAttemptTelemetry(t *testing.T) {
	var calls atomic.Int32
	wrapped := WithRetries(RetryConfig{MaxRetries: 0}, func(ctx context.Context) RequestResult {
		calls.Add(1)
		return RequestResult{
			Err: fakeRetryError{
				msg:        "HTTP 429: too many requests",
				statusCode: http.StatusTooManyRequests,
				retryable:  true,
			},
		}
	})

	res := wrapped(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}
	if res.Attempts != 1 || res.RateLimitHits != 1 || res.FirstAttemptSucceeded {
		t.Fatalf("unexpected retry telemetry: %+v", res)
	}
}

func TestWithRetriesRecoversOn429WithRetryAfterWithoutPollutingLatency(t *testing.T) {
	var calls atomic.Int32
	var hookAttempts []int
	wrapped := WithRetries(RetryConfig{
		MaxRetries:    2,
		BaseDelay:     5 * time.Millisecond,
		MaxBackoff:    100 * time.Millisecond,
		DisableJitter: true,
		OnRetry: func(attempt int, delay time.Duration, err error) {
			hookAttempts = append(hookAttempts, attempt)
		},
	}, func(ctx context.Context) RequestResult {
		n := calls.Add(1)
		if n == 1 {
			return RequestResult{
				Err: fakeRetryError{
					msg:        "HTTP 429: rate limit",
					statusCode: http.StatusTooManyRequests,
					retryable:  true,
					retryAfter: 25 * time.Millisecond,
					hasDelay:   true,
				},
			}
		}
		return RequestResult{
			TTFT:                12 * time.Millisecond,
			Latency:             30 * time.Millisecond,
			CompletionTokens:    16,
			HasCompletionTokens: true,
		}
	})

	res := wrapped(context.Background())
	if res.Err != nil {
		t.Fatalf("unexpected error: %v", res.Err)
	}
	if calls.Load() != 2 || len(hookAttempts) != 1 || hookAttempts[0] != 1 {
		t.Fatalf("calls=%d hookAttempts=%v, want calls=2 hook=[1]", calls.Load(), hookAttempts)
	}
	if res.Attempts != 2 || res.RateLimitHits != 1 || res.FirstAttemptSucceeded {
		t.Fatalf("unexpected telemetry: %+v", res)
	}
	if res.BackoffDuration < 20*time.Millisecond {
		t.Fatalf("BackoffDuration = %v, want >= 20ms", res.BackoffDuration)
	}
	if res.TTFT != 12*time.Millisecond || res.Latency != 30*time.Millisecond || res.CompletionTokens != 16 {
		t.Fatalf("streaming latency/tokens corrupted by backoff: %+v", res)
	}
}

func TestWithRetriesCapsBackoffAtMaxBackoff(t *testing.T) {
	var calls atomic.Int32
	wrapped := WithRetries(RetryConfig{
		MaxRetries:    1,
		BaseDelay:     5 * time.Millisecond,
		MaxBackoff:    20 * time.Millisecond,
		DisableJitter: true,
	}, func(ctx context.Context) RequestResult {
		if calls.Add(1) == 1 {
			return RequestResult{
				Err: fakeRetryError{
					msg:        "HTTP 429: slow down",
					statusCode: http.StatusTooManyRequests,
					retryable:  true,
					retryAfter: 5 * time.Second,
					hasDelay:   true,
				},
			}
		}
		return RequestResult{TTFT: 5 * time.Millisecond, Latency: 10 * time.Millisecond}
	})

	start := time.Now()
	res := wrapped(context.Background())
	elapsed := time.Since(start)
	if res.Err != nil {
		t.Fatalf("unexpected error: %v", res.Err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("backoff exceeded MaxBackoff cap drastically: elapsed=%v", elapsed)
	}
}

func TestWithRetriesFailsFastOnNonRetryableHTTP400(t *testing.T) {
	var calls atomic.Int32
	wrapped := WithRetries(RetryConfig{
		MaxRetries:    3,
		BaseDelay:     5 * time.Millisecond,
		MaxBackoff:    50 * time.Millisecond,
		DisableJitter: true,
	}, func(ctx context.Context) RequestResult {
		calls.Add(1)
		return RequestResult{
			Err: fakeRetryError{
				msg:        "HTTP 400: invalid prompt",
				statusCode: http.StatusBadRequest,
				retryable:  false,
			},
		}
	})

	res := wrapped(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 (non-retryable 400)", calls.Load())
	}
	if res.Err == nil || res.Attempts != 1 || res.RateLimitHits != 0 || res.FirstAttemptSucceeded {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestWithRetriesFailsFastOnPermanentDNSError(t *testing.T) {
	var calls atomic.Int32
	wrapped := WithRetries(RetryConfig{
		MaxRetries:    3,
		BaseDelay:     5 * time.Millisecond,
		MaxBackoff:    50 * time.Millisecond,
		DisableJitter: true,
	}, func(ctx context.Context) RequestResult {
		calls.Add(1)
		return RequestResult{
			Err: &net.DNSError{
				Err:        "no such host",
				Name:       "api.cerebras.ai",
				IsNotFound: true,
			},
		}
	})

	res := wrapped(context.Background())
	if calls.Load() != 1 || res.Err == nil || res.Attempts != 1 {
		t.Fatalf("expected permanent DNS error to fail fast on 1st attempt, got calls=%d res=%+v", calls.Load(), res)
	}
}

func TestWithRetriesPerAttemptTimeoutRetriesAndCancelsDuringSleep(t *testing.T) {
	t.Run("retries per-attempt deadline exceeded", func(t *testing.T) {
		var calls atomic.Int32
		wrapped := WithRetries(RetryConfig{
			MaxRetries:    1,
			BaseDelay:     5 * time.Millisecond,
			MaxBackoff:    50 * time.Millisecond,
			DisableJitter: true,
		}, func(ctx context.Context) RequestResult {
			if calls.Add(1) == 1 {
				return RequestResult{Err: context.DeadlineExceeded}
			}
			return RequestResult{TTFT: 5 * time.Millisecond, Latency: 10 * time.Millisecond}
		})

		res := wrapped(context.Background())
		if res.Err != nil || res.Attempts != 2 || calls.Load() != 2 {
			t.Fatalf("expected timeout retry recovery, got %+v", res)
		}
	})

	t.Run("aborts backoff immediately on parent cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var calls atomic.Int32
		wrapped := WithRetries(RetryConfig{
			MaxRetries:    2,
			BaseDelay:     2 * time.Second,
			MaxBackoff:    2 * time.Second,
			DisableJitter: true,
		}, func(ctx context.Context) RequestResult {
			calls.Add(1)
			go func() {
				time.Sleep(15 * time.Millisecond)
				cancel()
			}()
			return RequestResult{Err: io.ErrUnexpectedEOF}
		})

		res := wrapped(ctx)
		if !errors.Is(res.Err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", res.Err)
		}
		if calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1 after cancel during backoff", calls.Load())
		}
	})
}

func TestRunOpenLoopForwardsRetryTelemetry(t *testing.T) {
	var calls atomic.Int32
	reqFn := WithRetries(RetryConfig{
		MaxRetries:    1,
		BaseDelay:     5 * time.Millisecond,
		MaxBackoff:    20 * time.Millisecond,
		DisableJitter: true,
	}, func(ctx context.Context) RequestResult {
		if calls.Add(1) == 1 {
			return RequestResult{
				Err: fakeRetryError{
					msg:        "HTTP 429: limit",
					statusCode: http.StatusTooManyRequests,
					retryable:  true,
				},
			}
		}
		return RequestResult{TTFT: 5 * time.Millisecond, Latency: 10 * time.Millisecond}
	})

	out, err := RunOpenLoop(context.Background(), OpenLoopConfig{
		TargetRPS:   10,
		Duration:    120 * time.Millisecond,
		MaxInFlight: 2,
		QueueSize:   4,
	}, reqFn)
	if err != nil {
		t.Fatalf("RunOpenLoop: %v", err)
	}
	if len(out.Results) == 0 {
		t.Fatal("expected at least 1 scheduled result")
	}
	first := out.Results[0]
	if first.Attempts != 2 || first.RateLimitHits != 1 || first.FirstAttemptSucceeded {
		t.Fatalf("expected retry telemetry forwarded to open-loop result, got %+v", first)
	}
}
