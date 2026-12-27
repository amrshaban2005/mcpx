package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rohitgollarahalli/mcpx/internal/config"
)

// Each request has separate completion signals so a rejected request cannot
// be mistaken for the stream whose deferred slot release we are waiting for.
type inFlightSSERequest struct {
	finish         chan struct{}
	nextEvent      chan struct{}
	backendDone    chan struct{}
	gatewayDone    chan struct{}
	reachedBackend atomic.Bool
}

type inFlightSSEGateway struct {
	ctx      context.Context
	front    *httptest.Server
	requests sync.Map
	nextID   int
}

func newInFlightSSEGateway(t *testing.T) *inFlightSSEGateway {
	t.Helper()
	return newInFlightSSEGatewayWithHandler(t, func(cfg *config.Config) http.Handler {
		h, _ := testHandler(t, cfg)
		return h
	})
}

func newInFlightSSEGatewayWithHandler(t *testing.T, build func(*config.Config) http.Handler) *inFlightSSEGateway {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rig := &inFlightSSEGateway{ctx: ctx}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value, ok := rig.requests.Load(r.URL.Query().Get("test_id"))
		if !ok {
			http.Error(w, "unknown test request", http.StatusBadRequest)
			return
		}
		state := value.(*inFlightSSERequest)
		state.reachedBackend.Store(true)
		defer close(state.backendDone)
		io.Copy(io.Discard, r.Body)
		if r.URL.Query().Get("stream") != "true" {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"jsonrpc":"2.0","id":7,"result":{}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n\n")
		w.(http.Flusher).Flush()
		for {
			select {
			case <-state.nextEvent:
				io.WriteString(w, "data: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n\n")
				w.(http.Flusher).Flush()
			case <-state.finish:
				return
			case <-r.Context().Done():
				return
			case <-ctx.Done():
				return
			}
		}
	}))
	h := build(&config.Config{
		Listen:    "127.0.0.1:8080",
		Servers:   []config.ServerConfig{{Name: "sse", Transport: "http", URL: backend.URL, RequestTimeout: config.Duration(5 * time.Second)}},
		RateLimit: &config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: 1},
	})
	rig.front = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		value, ok := rig.requests.Load(r.URL.Query().Get("test_id"))
		if !ok {
			http.Error(w, "unknown test request", http.StatusBadRequest)
			return
		}
		state := value.(*inFlightSSERequest)
		defer close(state.gatewayDone)
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		cancel()
		rig.front.CloseClientConnections()
		rig.front.Close()
		backend.CloseClientConnections()
		backend.Close()
	})
	return rig
}

func (rig *inFlightSSEGateway) request(t *testing.T, ctx context.Context, method string, stream bool) (*http.Response, *inFlightSSERequest) {
	t.Helper()
	state := &inFlightSSERequest{finish: make(chan struct{}), nextEvent: make(chan struct{}, 1), backendDone: make(chan struct{}), gatewayDone: make(chan struct{})}
	rig.nextID++
	id := strconv.Itoa(rig.nextID)
	rig.requests.Store(id, state)
	// Bound network operations, including reading the first event, without
	// using sleeps to decide whether the gateway has acquired or freed a slot.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	t.Cleanup(cancel)
	var body io.Reader
	if method == http.MethodPost {
		body = strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"slow","arguments":{}}}`)
	}
	req, err := http.NewRequestWithContext(ctx, method, rig.front.URL+"/mcp/sse?test_id="+id+"&stream="+strconv.FormatBool(stream), body)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := rig.front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp, state
}

func waitInFlightSSE(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stream handler did not finish")
	}
}

func readInFlightSSE(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("want SSE response, got status %d and content type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	reader := bufio.NewReader(resp.Body)
	event, err := reader.ReadString('\n')
	if err != nil || event != "data: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{}}\n" {
		t.Fatalf("first event = %q, error = %v", event, err)
	}
	separator, err := reader.ReadString('\n')
	if err != nil || separator != "\n" {
		t.Fatalf("event separator = %q, error = %v", separator, err)
	}
}

func (rig *inFlightSSEGateway) assertFull(t *testing.T) {
	t.Helper()
	resp, state := rig.request(t, rig.ctx, http.MethodPost, false)
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	waitInFlightSSE(t, state.gatewayDone)
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "1" || !strings.Contains(string(body), `"code":"rate_limited"`) || !strings.Contains(string(body), `"message":"rate limit exceeded"`) {
		t.Fatalf("want standard rate-limit response, got %d %s", resp.StatusCode, body)
	}
	if state.reachedBackend.Load() {
		t.Fatal("request rejected at capacity reached the backend")
	}
}

func finishInFlightSSE(t *testing.T, resp *http.Response, state *inFlightSSERequest) {
	t.Helper()
	close(state.finish)
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatalf("reading stream to its end: %v", err)
	}
	resp.Body.Close()
	waitInFlightSSE(t, state.gatewayDone)
	waitInFlightSSE(t, state.backendDone)
}

func TestMaxInFlightSSEPostLifetime(t *testing.T) {
	for _, ending := range []string{"completion", "disconnect", "cancellation"} {
		t.Run(ending, func(t *testing.T) {
			rig := newInFlightSSEGateway(t)
			ctx, cancel := context.WithCancel(rig.ctx)
			defer cancel()
			resp, state := rig.request(t, ctx, http.MethodPost, true)
			readInFlightSSE(t, resp)
			rig.assertFull(t) // flushing the first event must not release the slot

			switch ending {
			case "completion":
				finishInFlightSSE(t, resp, state)
			case "disconnect":
				resp.Body.Close() // leave the request context uncancelled
			case "cancellation":
				cancel()
			}
			waitInFlightSSE(t, state.gatewayDone)
			waitInFlightSSE(t, state.backendDone)
			if ending == "disconnect" && resp.Request.Context().Err() != nil {
				t.Fatal("stream ended because its context expired instead of the response body being closed")
			}

			// Check both that capacity is reusable and that it is still enforced;
			// releasing a slot twice must not allow an extra POST through.
			next, nextState := rig.request(t, rig.ctx, http.MethodPost, true)
			readInFlightSSE(t, next)
			rig.assertFull(t)
			finishInFlightSSE(t, next, nextState)
		})
	}
}

func TestMaxInFlightSSEGetExempt(t *testing.T) {
	for _, firstMethod := range []string{http.MethodGet, http.MethodPost} {
		t.Run(firstMethod+" first", func(t *testing.T) {
			rig := newInFlightSSEGateway(t)
			secondMethod := http.MethodPost
			if firstMethod == http.MethodPost {
				secondMethod = http.MethodGet
			}
			first, firstState := rig.request(t, rig.ctx, firstMethod, true)
			defer first.Body.Close()
			readInFlightSSE(t, first)
			second, secondState := rig.request(t, rig.ctx, secondMethod, true)
			defer second.Body.Close()
			readInFlightSSE(t, second)
			rig.assertFull(t)

			get, getState, post, postState := first, firstState, second, secondState
			if firstMethod == http.MethodPost {
				get, getState, post, postState = second, secondState, first, firstState
			}
			finishInFlightSSE(t, get, getState)
			rig.assertFull(t) // ending a GET must not release the POST's slot
			finishInFlightSSE(t, post, postState)

			resp, state := rig.request(t, rig.ctx, http.MethodPost, false)
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			waitInFlightSSE(t, state.gatewayDone)
			if resp.StatusCode != http.StatusOK || !state.reachedBackend.Load() {
				t.Fatalf("POST after stream completion: status %d, body %s", resp.StatusCode, body)
			}
		})
	}
}

func TestMaxInFlightSSEAcrossReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	var r *reloader
	var base string
	rig := newInFlightSSEGatewayWithHandler(t, func(cfg *config.Config) http.Handler {
		base = fmt.Sprintf("listen: %s\nauth:\n  enabled: false\nservers:\n  - name: sse\n    url: %s\n    request_timeout: 5s\n", cfg.Listen, cfg.Servers[0].URL)
		writeConfig(t, path, base+concurrencyConfig(true, 2))
		initial, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		r = newTestReloader(t, initial)
		return r.handler
	})
	first, firstState := rig.request(t, rig.ctx, http.MethodPost, true)
	defer first.Body.Close()
	readInFlightSSE(t, first)
	second, secondState := rig.request(t, rig.ctx, http.MethodPost, true)
	defer second.Body.Close()
	readInFlightSSE(t, second)
	rig.assertFull(t)

	writeConfig(t, path, base+concurrencyConfig(true, 1))
	if err := r.loadAndApply(path); err != nil {
		t.Fatal(err)
	}
	// Read another event from each original connection after the swap. This
	// proves reload keeps both old streams alive, rather than only their count.
	firstState.nextEvent <- struct{}{}
	readInFlightSSE(t, first)
	secondState.nextEvent <- struct{}{}
	readInFlightSSE(t, second)
	rig.assertFull(t)

	finishInFlightSSE(t, first, firstState)
	rig.assertFull(t) // one old stream still occupies the new cap of one
	finishInFlightSSE(t, second, secondState)
	replacement, replacementState := rig.request(t, rig.ctx, http.MethodPost, true)
	readInFlightSSE(t, replacement)
	rig.assertFull(t) // both old slots were released exactly once
	finishInFlightSSE(t, replacement, replacementState)
}
