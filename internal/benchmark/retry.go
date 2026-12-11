package benchmark

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"time"
)

const (
	defaultRetryBaseDelay  = 1 * time.Second
	defaultRetryMaxBackoff = 60 * time.Second
)

// RetryConfig configures opt-in bounded retries with exponential backoff and Retry-After support.
type RetryConfig struct {
	MaxRetries    int
	BaseDelay     time.Duration
	MaxBackoff    time.Duration
	DisableJitter bool
	OnRetry       func(attempt int, delay time.Duration, err error)
}

// WithRetries wraps reqFn with bounded transient-error retries and records attempt/429/backoff telemetry.
// Streaming TTFT, Latency, and CompletionTokens always reflect the final successful attempt.
func WithRetries(cfg RetryConfig, reqFn Requester) Requester {
	if reqFn == nil {
		return nil
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = defaultRetryBaseDelay
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultRetryMaxBackoff
	}

	return func(ctx context.Context) RequestResult {
		var rateLimitHits int
		var totalBackoff time.Duration
		var firstOK bool

		for attempt := 1; attempt <= cfg.MaxRetries+1; attempt++ {
			if err := ctx.Err(); err != nil {
				if attempt == 1 {
					return RequestResult{Skipped: true, Err: err}
				}
				return RequestResult{
					Attempts:              attempt - 1,
					RateLimitHits:         rateLimitHits,
					BackoffDuration:       totalBackoff,
					FirstAttemptSucceeded: firstOK,
					Err:                   err,
				}
			}

			res := reqFn(ctx)
			if res.Skipped {
				return res
			}
			if isRateLimitError(res.Err) {
				rateLimitHits++
			}
			if attempt == 1 && res.Err == nil {
				firstOK = true
			}
			if res.Err == nil || attempt > cfg.MaxRetries || !IsRetryableError(ctx, res.Err) {
				res.Attempts = attempt
				res.RateLimitHits = rateLimitHits
				res.BackoffDuration = totalBackoff
				res.FirstAttemptSucceeded = firstOK
				return res
			}

			delay := computeBackoffDelay(cfg, attempt, res.Err)
			if cfg.OnRetry != nil {
				cfg.OnRetry(attempt, delay, res.Err)
			}
			if delay > 0 {
				waitStart := time.Now()
				ok := waitSleep(ctx, delay)
				totalBackoff += time.Since(waitStart)
				if !ok {
					return RequestResult{
						Attempts:              attempt,
						RateLimitHits:         rateLimitHits,
						BackoffDuration:       totalBackoff,
						FirstAttemptSucceeded: firstOK,
						Err:                   ctx.Err(),
					}
				}
			}
		}

		return RequestResult{}
	}
}

// IsRetryableError reports whether err is safe to retry given that parentCtx has not been cancelled.
func IsRetryableError(parentCtx context.Context, err error) bool {
	if err == nil || parentCtx.Err() != nil {
		return false
	}

	var retryErr interface {
		Retryable() bool
	}
	if errors.As(err, &retryErr) {
		return retryErr.Retryable()
	}

	// Per-attempt timeout expired while overall benchmark context stays active.
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return true
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && !dnsErr.Temporary() {
		return false
	}

	var netErr net.Error
	return errors.As(err, &netErr)
}

func isRateLimitError(err error) bool {
	if err == nil {
		return false
	}
	var statusErr interface {
		HTTPStatusCode() int
	}
	return errors.As(err, &statusErr) && statusErr.HTTPStatusCode() == http.StatusTooManyRequests
}

func computeBackoffDelay(cfg RetryConfig, retryNum int, err error) time.Duration {
	delay := cfg.BaseDelay
	for i := 1; i < retryNum && delay < cfg.MaxBackoff; i++ {
		if delay > cfg.MaxBackoff/2 {
			delay = cfg.MaxBackoff
			break
		}
		delay *= 2
	}

	if !cfg.DisableJitter && delay > 0 {
		jitterMax := delay / 4
		if jitterMax > 0 {
			delay += time.Duration(rand.Int64N(int64(jitterMax) + 1))
		}
	}

	var delayErr interface {
		RetryDelay() (time.Duration, bool)
	}
	if errors.As(err, &delayErr) {
		if retryAfter, ok := delayErr.RetryDelay(); ok {
			delay = retryAfter
		}
	}

	if delay > cfg.MaxBackoff {
		delay = cfg.MaxBackoff
	}
	if delay < 0 {
		delay = 0
	}
	return delay
}
