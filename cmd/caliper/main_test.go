package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func envMap(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestRunCLISlice1ValidationErrors(t *testing.T) {
	cases := []struct {
		name     string
		args     []string
		env      map[string]string
		wantCode int
		wantErr  string
	}{
		{
			name:     "missing subcommand",
			args:     nil,
			env:      map[string]string{},
			wantCode: 2,
			wantErr:  "Usage:",
		},
		{
			name:     "missing api key",
			args:     []string{"run"},
			env:      map[string]string{"CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "CEREBRAS_API_KEY",
		},
		{
			name:     "missing model",
			args:     []string{"run"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key"},
			wantCode: 1,
			wantErr:  "CEREBRAS_MODEL",
		},
		{
			name:     "invalid concurrency",
			args:     []string{"run", "--concurrency", "1,0,4"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "positive integer",
		},
		{
			name:     "invalid requests",
			args:     []string{"run", "--requests", "0"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "--requests",
		},
		{
			name:     "burst conflicts with explicit concurrency",
			args:     []string{"run", "--burst", "--concurrency", "1,2"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "--burst",
		},
		{
			name:     "burst rejects requests below 4",
			args:     []string{"run", "--burst", "--requests", "3"},
			env:      map[string]string{"CEREBRAS_API_KEY": "key", "CEREBRAS_MODEL": "llama3.1-8b"},
			wantCode: 1,
			wantErr:  "at least 4",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := runCLI(context.Background(), tc.args, envMap(tc.env), "", &out, &errBuf)
			if code != tc.wantCode {
				t.Fatalf("code = %d, want %d (stderr=%q)", code, tc.wantCode, errBuf.String())
			}
			if !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("stderr = %q, want substring %q", errBuf.String(), tc.wantErr)
			}
		})
	}
}

func TestRunCLIScalingMultipleLevels(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"completion_tokens\":4}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "llama3.1-8b",
	})

	var out, errBuf bytes.Buffer
	code := runCLI(context.Background(), []string{"run", "--concurrency", "1,2", "--requests", "2", "--max-tokens", "128"}, env, srv.URL, &out, &errBuf)
	if code != 0 {
		t.Fatalf("code = %d, stderr=%q", code, errBuf.String())
	}
	if requests.Load() != 4 {
		t.Fatalf("total requests = %d, want 4", requests.Load())
	}
	if !strings.Contains(out.String(), "CALIPER — CEREBRAS BENCHMARK") || !strings.Contains(out.String(), "Concurrency: 1") || !strings.Contains(out.String(), "Concurrency: 2") || !strings.Contains(out.String(), "Benchmark completed successfully.") {
		t.Fatalf("unexpected scaling report output:\n%s", out.String())
	}

	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"message":"invalid api key"}}`)
	}))
	defer errSrv.Close()

	out.Reset()
	errBuf.Reset()
	code = runCLI(context.Background(), []string{"run", "--concurrency", "1", "--requests", "1"}, env, errSrv.URL, &out, &errBuf)
	if code != 1 {
		t.Fatalf("error run code = %d, want 1", code)
	}
	if !strings.Contains(out.String(), "invalid api key") || !strings.Contains(out.String(), "Benchmark completed with errors.") {
		t.Fatalf("expected invalid api key and error footer in output, got out=%q err=%q", out.String(), errBuf.String())
	}
}

func TestRunCLIBurstDefaultsAndSpikeConcurrency(t *testing.T) {
	var requests atomic.Int32
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}

		requests.Add(1)
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	env := envMap(map[string]string{
		"CEREBRAS_API_KEY": "test-key",
		"CEREBRAS_MODEL":   "llama3.1-8b",
	})

	var out, errBuf bytes.Buffer
	code := runCLI(context.Background(), []string{"run", "--burst", "--max-tokens", "64"}, env, srv.URL, &out, &errBuf)
	if code != 0 {
		t.Fatalf("burst code = %d, stderr=%q", code, errBuf.String())
	}
	// Default burst requests = 8 per phase * 3 phases = 24 requests.
	if requests.Load() != 24 {
		t.Fatalf("burst total requests = %d, want 24 (8 per phase)", requests.Load())
	}
	if maxInFlight.Load() != 4 {
		t.Fatalf("maxInFlight = %d, want 4 during Burst phase", maxInFlight.Load())
	}
	for _, want := range []string{
		"Phase: Baseline (concurrency 1)",
		"Phase: Burst (concurrency 4)",
		"Phase: Recovery (concurrency 1)",
		"Benchmark completed successfully.",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("burst output missing %q:\n%s", want, out.String())
		}
	}
}
