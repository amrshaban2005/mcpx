package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rohitgollarahalli/mcpx/internal/config"
)

type inFlightLifecycleResult struct {
	status     int
	body       string
	retryAfter string
	err        error
}

type inFlightLifecycleRequest struct {
	phase          string
	entered        chan struct{}
	finish         chan struct{}
	backendDone    chan struct{}
	gatewayDone    chan struct{}
	clientDone     chan struct{}
	cancel         context.CancelFunc
	reachedBackend atomic.Bool
	result         inFlightLifecycleResult // read only after clientDone closes
}

type inFlightLifecycleGateway struct {
	ctx      context.Context
	front    *httptest.Server
	metrics  http.Handler
	requests sync.Map
	clients  sync.WaitGroup
	nextID   int
}

func newInFlightLifecycleGateway(t *testing.T, capacity int, timeout time.Duration) *inFlightLifecycleGateway {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rig := &inFlightLifecycleGateway{ctx: ctx}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value, ok := rig.requests.Load(r.URL.Query().Get("test_id"))
		if !ok {
			http.Error(w, "unknown test request", http.StatusBadRequest)
			return
		}
		state := value.(*inFlightLifecycleRequest)
		state.reachedBackend.Store(true)
		defer close(state.backendDone)
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if state.phase == "body" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
		}
		close(state.entered)
		if state.phase != "" {
			select {
			case <-state.finish:
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			}
		}
		io.WriteString(w, `{"jsonrpc":"2.0","id":7,"result":{}}`)
	}))
	h, mc := testHandler(t, &config.Config{
		Listen: "127.0.0.1:8080",
		Servers: []config.ServerConfig{
			{Name: "a", Transport: "http", URL: backend.URL, RequestTimeout: config.Duration(timeout)},
			{Name: "b", Transport: "http", URL: backend.URL, RequestTimeout: config.Duration(timeout)},
		},
		RateLimit: &config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: capacity},
	})
	rig.metrics = mc.Handler()
	rig.front = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value, ok := rig.requests.Load(r.URL.Query().Get("test_id"))
		if !ok {
			http.Error(w, "unknown test request", http.StatusBadRequest)
			return
		}
		state := value.(*inFlightLifecycleRequest)
		defer close(state.gatewayDone)
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		cancel()
		rig.front.CloseClientConnections()
		rig.front.Close()
		backend.CloseClientConnections()
		backend.Close()
		rig.clients.Wait()
	})
	return rig
}

func (rig *inFlightLifecycleGateway) start(t *testing.T, server, phase string) *inFlightLifecycleRequest {
	t.Helper()
	ctx, cancel := context.WithTimeout(rig.ctx, 10*time.Second)
	t.Cleanup(cancel)
	state := &inFlightLifecycleRequest{
		phase: phase, entered: make(chan struct{}), finish: make(chan struct{}), backendDone: make(chan struct{}), gatewayDone: make(chan struct{}), clientDone: make(chan struct{}), cancel: cancel,
	}
	rig.nextID++
	id := strconv.Itoa(rig.nextID)
	rig.requests.Store(id, state)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rig.front.URL+"/mcp/"+server+"?test_id="+id, strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"slow","arguments":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	rig.clients.Add(1)
	go func() {
		defer rig.clients.Done()
		defer close(state.clientDone)
		resp, err := rig.front.Client().Do(req)
		if err != nil {
			state.result.err = err
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		state.result = inFlightLifecycleResult{status: resp.StatusCode, body: string(body), retryAfter: resp.Header.Get("Retry-After"), err: err}
	}()
	return state
}

func awaitInFlightLifecycle(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("request lifecycle did not make progress")
	}
}

func (state *inFlightLifecycleRequest) response(t *testing.T) inFlightLifecycleResult {
	t.Helper()
	awaitInFlightLifecycle(t, state.clientDone)
	awaitInFlightLifecycle(t, state.gatewayDone) // includes the deferred slot release
	return state.result
}

func assertInFlightLifecycleOK(t *testing.T, state *inFlightLifecycleRequest) {
	t.Helper()
	result := state.response(t)
	if result.err != nil || result.status != http.StatusOK || !strings.Contains(result.body, `"result":{}`) {
		t.Fatalf("want successful POST, got %+v", result)
	}
	awaitInFlightLifecycle(t, state.backendDone)
}

func (rig *inFlightLifecycleGateway) assertFull(t *testing.T) {
	t.Helper()
	state := rig.start(t, "b", "")
	result := state.response(t)
	if result.err != nil || result.status != http.StatusTooManyRequests || result.retryAfter != "1" || !strings.Contains(result.body, `"code":"rate_limited"`) || !strings.Contains(result.body, `"message":"rate limit exceeded"`) {
		t.Fatalf("want standard rate-limit response, got %+v", result)
	}
	if state.reachedBackend.Load() {
		t.Fatal("rejected POST reached the backend")
	}
}

func (rig *inFlightLifecycleGateway) assertHits(t *testing.T, want int) {
	t.Helper()
	w := httptest.NewRecorder()
	rig.metrics.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, line := range strings.Split(w.Body.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "mcpx_rate_limit_hits_total" {
			if fields[1] != strconv.Itoa(want) {
				t.Fatalf("rate-limit hits = %s, want %d", fields[1], want)
			}
			return
		}
	}
	t.Fatal("rate-limit metric missing")
}

func TestMaxInFlightPlainCapacityAndMetrics(t *testing.T) {
	rig := newInFlightLifecycleGateway(t, 2, 5*time.Second)
	first := rig.start(t, "a", "headers")
	second := rig.start(t, "b", "headers")
	awaitInFlightLifecycle(t, first.entered)
	awaitInFlightLifecycle(t, second.entered)
	rig.assertHits(t, 0)
	rig.assertFull(t)
	rig.assertHits(t, 1)

	close(first.finish)
	assertInFlightLifecycleOK(t, first)
	replacement := rig.start(t, "a", "headers")
	awaitInFlightLifecycle(t, replacement.entered)
	rig.assertFull(t)
	rig.assertHits(t, 2)
	close(second.finish)
	close(replacement.finish)
	assertInFlightLifecycleOK(t, second)
	assertInFlightLifecycleOK(t, replacement)
	rig.assertHits(t, 2) // successful completions do not add rejection metrics
}

func TestMaxInFlightPlainCancellation(t *testing.T) {
	rig := newInFlightLifecycleGateway(t, 1, 5*time.Second)
	first := rig.start(t, "a", "headers")
	awaitInFlightLifecycle(t, first.entered)
	rig.assertFull(t)
	first.cancel()
	result := first.response(t)
	if !errors.Is(result.err, context.Canceled) {
		t.Fatalf("want client cancellation, got %+v", result)
	}
	awaitInFlightLifecycle(t, first.backendDone)

	replacement := rig.start(t, "b", "headers")
	awaitInFlightLifecycle(t, replacement.entered)
	rig.assertFull(t) // capacity must be reusable without a double release
	close(replacement.finish)
	assertInFlightLifecycleOK(t, replacement)
}

func TestMaxInFlightPlainTimeout(t *testing.T) {
	for _, phase := range []string{"headers", "body"} {
		t.Run(phase, func(t *testing.T) {
			rig := newInFlightLifecycleGateway(t, 1, 500*time.Millisecond)
			first := rig.start(t, "a", phase)
			awaitInFlightLifecycle(t, first.entered)
			result := first.response(t)
			if result.err != nil || result.status != http.StatusBadGateway || !strings.Contains(result.body, "request_timeout") {
				t.Fatalf("want existing gateway timeout response, got %+v", result)
			}
			awaitInFlightLifecycle(t, first.backendDone)
			assertInFlightLifecycleOK(t, rig.start(t, "b", ""))

			// The replacement holds its slot until explicitly completed, while a
			// further request is rejected; timeout must have released exactly once.
			replacement := rig.start(t, "b", "headers")
			awaitInFlightLifecycle(t, replacement.entered)
			rig.assertFull(t)
			close(replacement.finish)
			assertInFlightLifecycleOK(t, replacement)
		})
	}
}
