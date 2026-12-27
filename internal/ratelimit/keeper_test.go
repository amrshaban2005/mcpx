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

func TestKeeper_KeepsOverflowBucketWhenToolLimitsUnchanged(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, PerTool: true, ToolRPS: 0.001, ToolBurst: 1}
	k := NewKeeper()
	long := strings.Repeat("n", maxToolNameLen+1)
	a := k.For(cfg)
	if !a.getToolLimiter(long).Allow() || a.getToolLimiter(long).Allow() {
		t.Fatal("overflow bucket should hold exactly one token")
	}
	b := k.For(cfg)
	if b.getToolLimiter(long).Allow() {
		t.Error("overflow bucket refilled by For")
	}
	cfg.ToolBurst = 2
	if !k.For(cfg).getToolLimiter(long).Allow() {
		t.Error("changed tool limits kept the old overflow bucket")
	}
}

func TestKeeper_NilBuildsFreshLimiter(t *testing.T) {
	var k *Keeper
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1, Burst: 1}
	first, second := k.For(cfg), k.For(cfg)
	if first == second {
		t.Error("nil keeper returned a shared limiter")
	}
}

func TestKeeper_SameSettingsSameGlobalBucket(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 0.001, Burst: 1}
	k := NewKeeper()
	a, b := k.For(cfg), k.For(cfg)
	if a.global != b.global {
		t.Error("global bucket not carried over")
	}
	cfg.Burst = 0 // defaults to 1: same bucket parameters
	if k.For(cfg).global != b.global {
		t.Error("burst 0 and 1 are the same bucket")
	}
}

// With tool_rps and tool_burst unset the per-tool buckets are built from rps
// and burst, so changing those starts them full again; changing only the
// global bucket's settings when tool_rps is set does not.
func TestKeeper_ToolBucketsFallBackToGlobalSettings(t *testing.T) {
	k := NewKeeper()
	cfg := config.RateLimitConfig{Enabled: true, RPS: 0.001, Burst: 1, PerTool: true}
	a := k.For(cfg)
	if !a.getToolLimiter("t").Allow() || a.getToolLimiter("t").Allow() {
		t.Fatal("bucket should hold one token")
	}
	if k.For(cfg).getToolLimiter("t").Allow() {
		t.Error("unchanged settings refilled the tool bucket")
	}
	cfg.RPS = 0.002
	if !k.For(cfg).getToolLimiter("t").Allow() {
		t.Error("rps changed with tool_rps unset: the tool bucket should start full")
	}
}

// holdInFlight returns only after admission, and its stop function waits for
// the old handler's deferred release. Cleanup also owns the request goroutine.
func holdInFlight(t *testing.T, middleware func(http.Handler) http.Handler) func() {
	t.Helper()
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	w := httptest.NewRecorder()
	stop := func() {
		once.Do(func() { close(release) })
		waitInFlight(t, done)
		if w.Code != http.StatusOK {
			t.Errorf("held request finished with status %d", w.Code)
		}
	}
	t.Cleanup(stop)
	h := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(entered); <-release }))
	go func() { defer close(done); h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil)) }()
	select {
	case <-entered:
	case <-done:
		t.Fatalf("held request was rejected with status %d", w.Code)
	case <-time.After(5 * time.Second):
		t.Fatal("held request was not admitted")
	}
	return stop
}

func concurrencyStatus(middleware func(http.Handler) http.Handler) int {
	w := httptest.NewRecorder()
	middleware(okHandler()).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", nil))
	return w.Code
}

func TestKeeperConcurrencyReload(t *testing.T) {
	enabled := func(limit int) *config.RateLimitConfig {
		return &config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: limit}
	}
	for _, tc := range []struct {
		name    string
		initial *config.RateLimitConfig
		limit   int
	}{
		{"unchanged", enabled(2), 2},
		{"lowered", enabled(2), 1},
		{"increased", enabled(2), 3},
		{"cap off", enabled(2), 0},
		{"cap enabled", enabled(0), 2},
		{"block absent", nil, 2},
		{"limiter disabled", &config.RateLimitConfig{MaxInFlight: 1}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k := NewKeeper()
			old := concurrencyChain(k, tc.initial)
			first, second := holdInFlight(t, old), holdInFlight(t, old)
			cfg := enabled(tc.limit)
			cfg.RPS = 2000 // changing a token-bucket setting must not reset the count
			current := concurrencyChain(k, cfg)
			check := func(active int) {
				t.Helper()
				want := http.StatusOK
				if tc.limit > 0 && active >= tc.limit {
					want = http.StatusTooManyRequests
				}
				if got := concurrencyStatus(current); got != want {
					t.Fatalf("%d active, cap %d: status %d, want %d", active, tc.limit, got, want)
				}
			}
			check(2)
			if tc.limit == 3 {
				third := holdInFlight(t, current)
				check(3)
				third()
			}
			first()
			check(1)
			second()
			check(0)
			if got := k.inFlight.active.Load(); got != 0 {
				t.Fatalf("active count after completion = %d", got)
			}
		})
	}
}

func TestKeeperConcurrencyCountsDisabledInterval(t *testing.T) {
	k := NewKeeper()
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: 1}
	first := holdInFlight(t, concurrencyChain(k, &cfg))
	second := holdInFlight(t, concurrencyChain(k, &config.RateLimitConfig{MaxInFlight: 1}))
	current := concurrencyChain(k, &cfg)
	for _, finish := range []func(){first, second} {
		if got := concurrencyStatus(current); got != http.StatusTooManyRequests {
			t.Fatalf("reenabled cap ignored old requests: status %d", got)
		}
		finish()
	}
	if got := concurrencyStatus(current); got != http.StatusOK {
		t.Fatalf("old requests did not release capacity: status %d", got)
	}
}

func TestKeeperConcurrencyStateIsIndependent(t *testing.T) {
	cfg := config.RateLimitConfig{Enabled: true, RPS: 1000, Burst: 1000, MaxInFlight: 1}
	k := NewKeeper()
	stop := holdInFlight(t, concurrencyChain(k, &cfg))
	if got := concurrencyStatus(concurrencyChain(k, &cfg)); got != http.StatusTooManyRequests {
		t.Fatal("handlers from the same Keeper did not share the tracker")
	}
	var absent *Keeper
	for _, mw := range []func(http.Handler) http.Handler{
		concurrencyChain(NewKeeper(), &cfg),
		concurrencyChain(absent, &cfg),
	} {
		if got := concurrencyStatus(mw); got != http.StatusOK {
			t.Fatalf("independent tracker was limited: status %d", got)
		}
	}
	stop()
}

func TestKeeperConcurrencyChangeKeepsTokenBuckets(t *testing.T) {
	k := NewKeeper()
	cfg := config.RateLimitConfig{Enabled: true, RPS: 0.001, Burst: 1, PerTool: true, ToolRPS: 0.001, ToolBurst: 1, MaxInFlight: 1}
	old := k.For(cfg)
	if !old.global.Allow() || !old.getToolLimiter("a").Allow() {
		t.Fatal("new token buckets were empty")
	}
	// Tracking with a disabled or absent config must not replace bucket state.
	for _, disabled := range []*config.RateLimitConfig{nil, {RPS: 2000, Burst: 2000, MaxInFlight: 99}} {
		if got := concurrencyStatus(k.InFlight(disabled)); got != http.StatusOK {
			t.Fatal("disabled cap enforced a limit")
		}
	}
	cfg.MaxInFlight = 3
	current := k.For(cfg)
	if current.global.Allow() || current.getToolLimiter("a").Allow() {
		t.Fatal("changing only the cap refilled a token bucket")
	}
}
