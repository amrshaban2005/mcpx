package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rohitgollarahalli/mcpx/internal/config"
)

// concurrencyChain composes the separate rate and concurrency wrappers in
// the same order as main, obtaining token buckets only when enabled.
func concurrencyChain(k *Keeper, cfg *config.RateLimitConfig) func(http.Handler) http.Handler {
	var rl *Limiter
	if cfg != nil && cfg.Enabled {
		rl = k.For(*cfg)
	}
	concurrency := k.InFlight(cfg)
	return func(next http.Handler) http.Handler {
		if rl != nil {
			next = rl.PerTool()(next)
		}
		next = concurrency(next)
		if rl != nil {
			next = rl.Global()(next)
		}
		return next
	}
}

func waitInFlight[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("request did not make progress")
		var zero T
		return zero
	}
}

func TestMaxInFlightConcurrentAdmission(t *testing.T) {
	const capacity, requests = 4, 32
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: capacity}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	entered := make(chan struct{}, requests)
	release := make(chan struct{})
	start := make(chan struct{})
	results := make(chan *httptest.ResponseRecorder, requests)
	var wg sync.WaitGroup
	defer func() { close(release); wg.Wait() }()
	h := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	for range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
			results <- w
		}()
	}
	close(start)
	for range capacity {
		waitInFlight(t, entered)
	}
	for range requests - capacity {
		w := waitInFlight(t, results)
		if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), `"code":"rate_limited"`) || !strings.Contains(w.Body.String(), `"message":"rate limit exceeded"`) {
			t.Fatalf("want standard rate-limit response, got %d %s", w.Code, w.Body.String())
		}
	}
	if got := k.inFlight.active.Load(); got != capacity {
		t.Fatalf("active count = %d, want %d", got, capacity)
	}
	if got := len(entered); got != 0 {
		t.Fatalf("%d excess requests reached the handler", got)
	}

	// Completing one request makes exactly one slot available.
	release <- struct{}{}
	if w := waitInFlight(t, results); w.Code != http.StatusOK {
		t.Fatalf("admitted request: status %d", w.Code)
	}
	next := httptest.NewRecorder()
	chain(okHandler()).ServeHTTP(next, httptest.NewRequest(http.MethodPost, "/", nil))
	if next.Code != http.StatusOK || k.inFlight.active.Load() != capacity-1 {
		t.Fatal("completion did not free a slot or released it more than once")
	}
	for range capacity - 1 {
		release <- struct{}{}
		waitInFlight(t, results)
	}
	if got := k.inFlight.active.Load(); got != 0 {
		t.Fatalf("%d slots still held after completion", got)
	}
}

func TestMaxInFlightGETExemptAndRejectionBeforeBodyRead(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: 1, PerTool: true}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	calls := 0
	inner := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++ }))
	outer := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		get := httptest.NewRecorder()
		inner.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/", nil))
		if get.Code != http.StatusOK || calls != 1 || k.inFlight.active.Load() != 1 {
			t.Fatal("GET consumed a slot or was rejected at capacity")
		}

		body := strings.NewReader(toolCallBody("a"))
		size := body.Len()
		rejected := httptest.NewRecorder()
		inner.ServeHTTP(rejected, httptest.NewRequest(http.MethodPost, "/", body))
		if rejected.Code != http.StatusTooManyRequests || calls != 1 || body.Len() != size || k.inFlight.active.Load() != 1 {
			t.Fatal("excess POST read its body, reached the handler, or changed the count")
		}
	}))
	outer.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
	if k.inFlight.active.Load() != 0 {
		t.Fatal("outer request leaked its slot")
	}
}

func TestMaxInFlightOff(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cfg       config.RateLimitConfig
		wantCount int64
	}{
		{name: "zero cap", cfg: config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000}, wantCount: 2},
		{name: "disabled limiter", cfg: config.RateLimitConfig{MaxInFlight: 1}, wantCount: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKeeper()
			chain := concurrencyChain(k, &tc.cfg)
			called := false
			inner := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				if got := k.inFlight.active.Load(); got != tc.wantCount {
					t.Errorf("active count = %d, want %d", got, tc.wantCount)
				}
			}))
			outer := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { inner.ServeHTTP(w, r) }))
			w := httptest.NewRecorder()
			outer.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
			if w.Code != http.StatusOK || !called || k.inFlight.active.Load() != 0 {
				t.Fatal("disabled cap rejected a request or leaked a slot")
			}
		})
	}
}

func TestMaxInFlightPerToolRejectionReleasesSlot(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: 1, PerTool: true, ToolRPS: 0.001, ToolBurst: 1}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	calls := 0
	h := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++ }))
	for i, tool := range []string{"a", "a", "b"} {
		w := toolCall(h, tool)
		want := http.StatusOK
		if i == 1 {
			want = http.StatusTooManyRequests
		}
		if w.Code != want || k.inFlight.active.Load() != 0 {
			t.Fatalf("call %d: status %d (want %d), held slots %d", i, w.Code, want, k.inFlight.active.Load())
		}
	}
	if calls != 2 {
		t.Fatalf("handler called %d times, want 2", calls)
	}
}

func TestMaxInFlightGlobalRateCheckFirst(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 0.001, Burst: 2, MaxInFlight: 1}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	inner := chain(okHandler())
	outer := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rejected := httptest.NewRecorder()
		inner.ServeHTTP(rejected, httptest.NewRequest(http.MethodPost, "/", nil))
		if rejected.Code != http.StatusTooManyRequests || k.inFlight.active.Load() != 1 {
			t.Fatal("concurrency rejection changed the active count")
		}
	}))
	outer.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
	// Both tokens were spent, including the concurrency-rejected request.
	// GET bypasses the concurrency cap but still has to pass the rate check.
	rejected := httptest.NewRecorder()
	inner.ServeHTTP(rejected, httptest.NewRequest(http.MethodGet, "/", nil))
	if rejected.Code != http.StatusTooManyRequests || k.inFlight.active.Load() != 0 {
		t.Fatal("global rate check was bypassed or leaked a slot")
	}
}

func TestMaxInFlightConcurrentReleases(t *testing.T) {
	const capacity = 32
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: capacity}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	// A second wave verifies that all slots, and no extra slots, are reusable.
	for range 2 {
		func() {
			entered, release := make(chan struct{}, capacity), make(chan struct{})
			results := make(chan int, capacity)
			var wg sync.WaitGroup
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer func() { unblock(); wg.Wait() }()
			h := chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { entered <- struct{}{}; <-release }))
			for range capacity {
				wg.Add(1)
				go func() {
					defer wg.Done()
					w := httptest.NewRecorder()
					h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
					results <- w.Code
				}()
			}
			for range capacity {
				waitInFlight(t, entered)
			}
			if got := k.inFlight.active.Load(); got != capacity {
				t.Fatalf("active count = %d, want %d", got, capacity)
			}
			if got := concurrencyStatus(chain); got != http.StatusTooManyRequests {
				t.Fatalf("full wave admitted another request: %d", got)
			}
			unblock() // broadcast lets all handlers release their slots concurrently
			for range capacity {
				if got := waitInFlight(t, results); got != http.StatusOK {
					t.Fatalf("admitted request: status %d", got)
				}
			}
			if got := k.inFlight.active.Load(); got != 0 {
				t.Fatalf("active count after concurrent releases = %d", got)
			}
		}()
	}
}

type inFlightHeaderObserver struct {
	*httptest.ResponseRecorder
	observe func()
}

func (w *inFlightHeaderObserver) WriteHeader(code int) {
	w.observe()
	w.ResponseRecorder.WriteHeader(code)
}

func TestMaxInFlightTokenBucketRejectionDoesNotAcquire(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 0.001, Burst: 1, MaxInFlight: 2}
	k := NewKeeper()
	chain := concurrencyChain(k, &cfg)
	stop := holdInFlight(t, chain) // spend the token while keeping one slot occupied
	observed, called := false, false
	w := &inFlightHeaderObserver{ResponseRecorder: httptest.NewRecorder(), observe: func() {
		observed = true
		// Observe during the rejection, before a misplaced defer could hide an
		// accidental acquisition by releasing the slot on handler return.
		if got := k.inFlight.active.Load(); got != 1 {
			t.Errorf("rate rejection acquired a slot: active count %d, want 1", got)
		}
	}}
	chain(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { called = true })).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
	if !observed || called || w.Code != http.StatusTooManyRequests || k.inFlight.active.Load() != 1 {
		t.Fatal("rate rejection bypassed ordering or changed slot count")
	}
	stop()
	if k.inFlight.active.Load() != 0 {
		t.Fatal("held request did not release its slot")
	}
}
