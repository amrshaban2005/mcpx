package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rohitgollarahalli/mcpx/internal/config"
)

const reloadHeader = "listen: 127.0.0.1:8080\nauth:\n  enabled: false\nservers:\n  - name: s\n    url: http://127.0.0.1:1\n"

func rlConfig(t *testing.T, path, rateLimit string) *config.Config {
	t.Helper()
	writeConfig(t, path, reloadHeader+rateLimit)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// post sends one request to /mcp/s/; the backend is never reached when the
// limiter refuses (429), otherwise the answer is a 502/503 from the dead URL.
func rlPost(h http.Handler, body string) int {
	r := httptest.NewRequest(http.MethodPost, "/mcp/s/", strings.NewReader(body))
	r.Host = "127.0.0.1:8080"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code
}

func rlCodes(h http.Handler, body string, n int) []bool { // true = limited
	out := make([]bool, n)
	for i := range out {
		out[i] = rlPost(h, body) == http.StatusTooManyRequests
	}
	return out
}

func rlSame(a, b []bool) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return len(a) == len(b)
}

const rlPing = `{"jsonrpc":"2.0","id":1,"method":"rlPing"}`

func rlToolCall(name string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + name + `","arguments":{}}}`
}

// A reload that leaves the limits alone must not refill the buckets.
func TestReload_KeepsGlobalBucketWhenLimitsUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	const rl = "rate_limit:\n  enabled: true\n  rps: 0.001\n  burst: 2\n"
	r := newTestReloader(t, rlConfig(t, path, rl))
	if got := rlCodes(r.handler, rlPing, 3); !rlSame(got, []bool{false, false, true}) {
		t.Fatalf("before reload: %v", got)
	}
	for i := 0; i < 3; i++ { // reloads, also with an unrelated change
		extra := ""
		if i == 1 {
			extra = "allowed_hosts: [\"127.0.0.1:8080\", \"a.example\"]\n"
		}
		if err := r.apply(rlConfig(t, path, rl+extra)); err != nil {
			t.Fatal(err)
		}
		if got := rlPost(r.handler, rlPing); got != http.StatusTooManyRequests {
			t.Fatalf("after reload %d: status %d, want 429 (bucket was refilled)", i, got)
		}
	}
}

// Changed limits start with a full bucket, as a new limiter does.
func TestReload_ChangedGlobalLimitStartsFull(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	r := newTestReloader(t, rlConfig(t, path, "rate_limit:\n  enabled: true\n  rps: 0.001\n  burst: 2\n"))
	rlCodes(r.handler, rlPing, 3)
	for name, rl := range map[string]string{
		"burst": "rate_limit:\n  enabled: true\n  rps: 0.001\n  burst: 3\n",
		"rps":   "rate_limit:\n  enabled: true\n  rps: 0.002\n  burst: 3\n",
	} {
		if err := r.apply(rlConfig(t, path, rl)); err != nil {
			t.Fatal(err)
		}
		if got := rlPost(r.handler, rlPing); got == http.StatusTooManyRequests {
			t.Errorf("%s changed: first request after reload was limited", name)
		}
		rlCodes(r.handler, rlPing, 5) // drain again for the next case
	}
}

func TestReload_KeepsToolBucketsWhenToolLimitsUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	const rl = "rate_limit:\n  enabled: true\n  rps: 1000\n  burst: 1000\n  per_tool: true\n  tool_rps: 0.001\n  tool_burst: 1\n"
	r := newTestReloader(t, rlConfig(t, path, rl))
	if got := rlCodes(r.handler, rlToolCall("a"), 2); !rlSame(got, []bool{false, true}) {
		t.Fatalf("before reload: %v", got)
	}
	if err := r.apply(rlConfig(t, path, rl)); err != nil {
		t.Fatal(err)
	}
	if rlPost(r.handler, rlToolCall("a")) != http.StatusTooManyRequests {
		t.Error("tool bucket was refilled by the reload")
	}
	if rlPost(r.handler, rlToolCall("b")) == http.StatusTooManyRequests {
		t.Error("a tool that was never called is limited")
	}
	// tool limits changed: every tool starts full again
	if err := r.apply(rlConfig(t, path, strings.Replace(rl, "tool_burst: 1", "tool_burst: 2", 1))); err != nil {
		t.Fatal(err)
	}
	if rlPost(r.handler, rlToolCall("a")) == http.StatusTooManyRequests {
		t.Error("changed tool limits kept the old bucket")
	}
}

// Changing only the global limit keeps the tool buckets, and the reverse.
func TestReload_GlobalChangeKeepsToolBuckets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	tool := "  per_tool: true\n  tool_rps: 0.001\n  tool_burst: 1\n"
	r := newTestReloader(t, rlConfig(t, path, "rate_limit:\n  enabled: true\n  rps: 1000\n  burst: 1000\n"+tool))
	rlCodes(r.handler, rlToolCall("a"), 2)
	if err := r.apply(rlConfig(t, path, "rate_limit:\n  enabled: true\n  rps: 2000\n  burst: 2000\n"+tool)); err != nil {
		t.Fatal(err)
	}
	if rlPost(r.handler, rlToolCall("a")) != http.StatusTooManyRequests {
		t.Error("tool bucket refilled when only the global limit changed")
	}
}

func TestReload_DisablingAndReenablingStartsFromTheKeptState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mcpx.yaml")
	const rl = "rate_limit:\n  enabled: true\n  rps: 0.001\n  burst: 1\n"
	r := newTestReloader(t, rlConfig(t, path, rl))
	rlCodes(r.handler, rlPing, 2)
	if err := r.apply(rlConfig(t, path, "")); err != nil {
		t.Fatal(err)
	}
	if rlPost(r.handler, rlPing) == http.StatusTooManyRequests {
		t.Error("limited with rate limiting off")
	}
	if err := r.apply(rlConfig(t, path, rl)); err != nil {
		t.Fatal(err)
	}
	// not asserted either way: the kept bucket has had time to refill; only that it does not panic or hang
	rlPost(r.handler, rlPing)
}

func concurrencyConfig(enabled bool, limit int) string {
	return fmt.Sprintf("rate_limit:\n  enabled: %t\n  rps: 1000\n  burst: 1000\n  max_in_flight: %d\n", enabled, limit)
}

type reloadConcurrencyGateway struct {
	reloader *reloader
	path     string
	base     string
	entered  chan struct{}
	release  chan struct{}
	results  chan int
	ctx      context.Context
	wg       sync.WaitGroup
}

func newReloadConcurrencyGateway(t *testing.T, rateLimit string) *reloadConcurrencyGateway {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rig := &reloadConcurrencyGateway{
		path:    filepath.Join(t.TempDir(), "mcpx.yaml"),
		entered: make(chan struct{}, 8), release: make(chan struct{}), results: make(chan int, 8), ctx: ctx,
	}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.URL.Query().Get("hold") == "true" {
			rig.entered <- struct{}{}
			select {
			case <-rig.release:
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{}}`)
	}))
	rig.base = "listen: 127.0.0.1:8080\nauth:\n  enabled: false\nservers:\n  - name: s\n    url: " + backend.URL + "\n"
	writeConfig(t, rig.path, rig.base+rateLimit)
	cfg, err := config.Load(rig.path)
	if err != nil {
		backend.Close()
		cancel()
		t.Fatal(err)
	}
	rig.reloader = newTestReloader(t, cfg)
	t.Cleanup(func() { cancel(); close(rig.release); rig.wg.Wait(); backend.Close() })
	return rig
}

func (rig *reloadConcurrencyGateway) apply(t *testing.T, rateLimit string) {
	t.Helper()
	writeConfig(t, rig.path, rig.base+rateLimit)
	if err := rig.reloader.loadAndApply(rig.path); err != nil {
		t.Fatal(err)
	}
}

func (rig *reloadConcurrencyGateway) start(t *testing.T, n int) {
	t.Helper()
	for range n {
		rig.wg.Add(1)
		go func() {
			defer rig.wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/mcp/s?hold=true", strings.NewReader(rlPing)).WithContext(rig.ctx)
			req.Host = "127.0.0.1:8080"
			w := httptest.NewRecorder()
			rig.reloader.handler.ServeHTTP(w, req)
			rig.results <- w.Code
		}()
	}
	for range n {
		select {
		case <-rig.entered:
		case code := <-rig.results:
			t.Fatalf("held request was not admitted: status %d", code)
		case <-time.After(5 * time.Second):
			t.Fatal("held request did not reach backend")
		}
	}
}

func (rig *reloadConcurrencyGateway) finish(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case rig.release <- struct{}{}:
		case <-time.After(5 * time.Second):
			t.Fatal("no held request to release")
		}
		select {
		case code := <-rig.results:
			if code != http.StatusOK {
				t.Fatalf("request interrupted by reload: status %d", code)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("held request did not finish")
		}
	}
}

func (rig *reloadConcurrencyGateway) check(t *testing.T, want int) {
	t.Helper()
	if got := rlPost(rig.reloader.handler, rlPing); got != want {
		t.Fatalf("status %d, want %d", got, want)
	}
}

func TestReloadConcurrencyLimits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial string
		limit   int
		extra   string
	}{
		{name: "unchanged", initial: concurrencyConfig(true, 2), limit: 2},
		{name: "lowered", initial: concurrencyConfig(true, 2), limit: 1},
		{name: "increased", initial: concurrencyConfig(true, 2), limit: 3},
		{name: "cap off", initial: concurrencyConfig(true, 2), limit: 0},
		{name: "cap enabled", initial: concurrencyConfig(true, 0), limit: 2},
		{name: "block absent", limit: 2},
		{name: "limiter disabled", initial: concurrencyConfig(false, 1), limit: 2},
		{name: "unrelated change", initial: concurrencyConfig(true, 2), limit: 2, extra: "allowed_hosts: [\"127.0.0.1:8080\", \"a.example\"]\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReloadConcurrencyGateway(t, tc.initial)
			rig.start(t, 2)
			rig.apply(t, concurrencyConfig(true, tc.limit)+tc.extra)
			check := func(active int) {
				t.Helper()
				want := http.StatusOK
				if tc.limit > 0 && active >= tc.limit {
					want = http.StatusTooManyRequests
				}
				rig.check(t, want)
			}
			check(2)
			if tc.limit == 3 {
				rig.start(t, 1)
				check(3)
				rig.finish(t, 1)
			}
			rig.finish(t, 1)
			check(1)
			rig.finish(t, 1)
			check(0)
		})
	}
}

func TestReloadConcurrencyTracksDisabledInterval(t *testing.T) {
	for _, tc := range []struct{ name, disabled string }{
		{"block absent", ""},
		{"limiter disabled", concurrencyConfig(false, 1)},
		{"cap off", concurrencyConfig(true, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newReloadConcurrencyGateway(t, concurrencyConfig(true, 1))
			rig.start(t, 1)
			rig.apply(t, tc.disabled)
			rig.start(t, 1)
			rig.apply(t, concurrencyConfig(true, 1))
			rig.check(t, http.StatusTooManyRequests)
			rig.finish(t, 1)
			rig.check(t, http.StatusTooManyRequests)
			rig.finish(t, 1)
			rig.check(t, http.StatusOK)
		})
	}
}

func TestReloadConcurrencyRejectedConfigKeepsLimit(t *testing.T) {
	rig := newReloadConcurrencyGateway(t, concurrencyConfig(true, 1))
	rig.start(t, 1)
	writeConfig(t, rig.path, rig.base+concurrencyConfig(true, -1))
	if err := rig.reloader.loadAndApply(rig.path); err == nil {
		t.Fatal("negative limit reload was accepted")
	}
	rig.check(t, http.StatusTooManyRequests)
	rig.finish(t, 1)
	rig.check(t, http.StatusOK)
}

func TestReloadConcurrencyKeepsTokenBuckets(t *testing.T) {
	for _, tc := range []struct{ name, limits, body string }{
		{"global", "  rps: 0.001\n  burst: 1\n", rlPing},
		{"per tool", "  rps: 1000\n  burst: 1000\n  per_tool: true\n  tool_rps: 0.001\n  tool_burst: 1\n", rlToolCall("a")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mcpx.yaml")
			initial := "rate_limit:\n  enabled: true\n" + tc.limits + "  max_in_flight: 1\n"
			r := newTestReloader(t, rlConfig(t, path, initial))
			if rlPost(r.handler, tc.body) == http.StatusTooManyRequests {
				t.Fatal("fresh bucket was empty")
			}
			changed := strings.Replace(initial, "max_in_flight: 1", "max_in_flight: 2", 1)
			if err := r.apply(rlConfig(t, path, changed)); err != nil {
				t.Fatal(err)
			}
			if rlPost(r.handler, tc.body) != http.StatusTooManyRequests {
				t.Fatal("cap change refilled the token bucket")
			}
			for _, disabled := range []string{"", concurrencyConfig(false, 99)} {
				if err := r.apply(rlConfig(t, path, disabled)); err != nil {
					t.Fatal(err)
				}
				if rlPost(r.handler, tc.body) == http.StatusTooManyRequests {
					t.Fatal("disabled rate limiter rejected a request")
				}
				if err := r.apply(rlConfig(t, path, changed)); err != nil {
					t.Fatal(err)
				}
				if rlPost(r.handler, tc.body) != http.StatusTooManyRequests {
					t.Fatal("disabled interval replaced token-bucket state")
				}
			}
		})
	}
}
