package provider

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	pub "github.com/goose-network/goose/pkg/plugin"
)

// fakeProvider is a minimal Provider for testing the merge loop. It returns a
// configurable set of outbounds and emits a Watch signal when poked.
type fakeProvider struct {
	name  string
	mu    sync.Mutex
	cfgs  []pub.OutboundConfig
	watch chan struct{}
	calls int32
}

func (f *fakeProvider) Name() string           { return f.name }
func (f *fakeProvider) Watch() <-chan struct{} { return f.watch }
func (f *fakeProvider) Outbounds(_ context.Context) ([]pub.OutboundConfig, error) {
	atomic.AddInt32(&f.calls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]pub.OutboundConfig, len(f.cfgs))
	copy(out, f.cfgs)
	return out, nil
}

func (f *fakeProvider) set(cfgs []pub.OutboundConfig) {
	f.mu.Lock()
	f.cfgs = cfgs
	f.mu.Unlock()
}

func (f *fakeProvider) signal() {
	select {
	case f.watch <- struct{}{}:
	default:
	}
}

func newFakeFactory(p pub.Provider) pub.ProviderFactory {
	return func(_ map[string]any) (pub.Provider, error) { return p, nil }
}

// TestManagerMergesProviderOutboundsIntoPool verifies the core "get proxy
// server config from plugin into pool" behavior: a provider's Outbounds result
// is merged into the config store as outbounds + a managed pool, and a Watch
// signal triggers a re-poll that updates the pool.
func TestManagerMergesProviderOutboundsIntoPool(t *testing.T) {
	// Register a fake provider plugin.
	fp := &fakeProvider{name: "fake", watch: make(chan struct{}, 1)}
	pub.RegisterProvider("fake-merge-test", newFakeFactory(fp))
	t.Cleanup(func() {
		// The registry panics on duplicate registration, so we can't easily
		// re-register across tests; this test uses a unique name.
	})

	store := config.NewStore()
	store.SetProvider(&config.ProviderSpec{
		ID:       "p1",
		Provider: "fake-merge-test",
		PoolIDs:  []string{"pool-from-provider"},
		Config:   map[string]any{},
	})

	// Bootstrap outbounds.
	fp.set([]pub.OutboundConfig{
		{ID: "fake-a", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:1"}},
		{ID: "fake-b", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:2"}},
	})

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	// Wait for the bootstrap poll to land in the store.
	waitFor(t, func() bool {
		pool, ok := store.Pool("pool-from-provider")
		return ok && len(pool.OutboundIDs) == 2
	}, 2*time.Second, "bootstrap pool fill")

	pool, _ := store.Pool("pool-from-provider")
	if got, want := len(pool.OutboundIDs), 2; got != want {
		t.Fatalf("bootstrap pool size = %d, want %d", got, want)
	}
	if _, ok := store.Outbound("fake-a"); !ok {
		t.Fatal("managed outbound fake-a not in store")
	}

	// Refresh: drop one, add one, and signal Watch. The dropped server is
	// RETAINED (a refetch must not delete the old fetched servers immediately);
	// it expires only via the retention sweep, not on the refresh itself.
	fp.set([]pub.OutboundConfig{
		{ID: "fake-a", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:1"}},
		{ID: "fake-c", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:3"}},
	})
	fp.signal()

	waitFor(t, func() bool {
		pool, ok := store.Pool("pool-from-provider")
		if !ok {
			return false
		}
		// expect fake-a + fake-c fresh, fake-b retained
		if len(pool.OutboundIDs) != 3 {
			return false
		}
		_, hasB := store.Outbound("fake-b")
		_, hasC := store.Outbound("fake-c")
		return hasB && hasC
	}, 2*time.Second, "refresh adds new outbound and retains the dropped one")

	if _, ok := store.Outbound("fake-b"); !ok {
		t.Fatal("dropped managed outbound fake-b must be retained on refetch, not deleted")
	}
}

// TestManagerDefaultsToDefaultPool verifies the goal-1 default-pool rule: a
// provider spec created without a pool_id merges its outbounds into the
// "default" pool, so a provider can be created with just a plugin + config.
func TestManagerDefaultsToDefaultPool(t *testing.T) {
	fp := &fakeProvider{name: "fake", watch: make(chan struct{}, 1)}
	pub.RegisterProvider("fake-default-pool-test", newFakeFactory(fp))

	store := config.NewStore()
	// No PoolID: should land in the "default" pool.
	store.SetProvider(&config.ProviderSpec{
		ID:       "pdef",
		Provider: "fake-default-pool-test",
		Config:   map[string]any{},
	})
	fp.set([]pub.OutboundConfig{
		{ID: "def-a", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:21"}},
	})

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	waitFor(t, func() bool {
		pool, ok := store.Pool(config.DefaultPoolID)
		return ok && len(pool.OutboundIDs) == 1
	}, 2*time.Second, "poolless provider fills the default pool")

	// Deleting the provider drops the default pool it owned.
	store.DeleteProvider("pdef")
	waitFor(t, func() bool {
		_, ok := store.Pool(config.DefaultPoolID)
		return !ok
	}, 2*time.Second, "deleted poolless provider drops its default pool")
}

// TestManagerKeepsPoolOnProviderError verifies a transient Outbounds error
// does not drain the pool.
func TestManagerKeepsPoolOnProviderError(t *testing.T) {
	errProv := &errorProvider{watch: make(chan struct{}, 1)}
	pub.RegisterProvider("fake-err-test", newFakeFactory(errProv))
	t.Cleanup(func() {})

	store := config.NewStore()
	// Seed the pool with a static outbound so there's something to keep.
	store.SetOutbound(&config.OutboundSpec{ID: "static-1", Protocol: "direct", Config: map[string]any{}})
	store.SetProvider(&config.ProviderSpec{
		ID:       "perr",
		Provider: "fake-err-test",
		PoolIDs:  []string{"pool-err"},
		Config:   map[string]any{},
	})

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	// The provider always errors, so the managed pool stays empty but the
	// engine keeps running (no panic, no fatal). Just assert the manager
	// didn't crash and the static outbound survives.
	time.Sleep(100 * time.Millisecond)
	if _, ok := store.Outbound("static-1"); !ok {
		t.Fatal("static outbound should survive a provider error")
	}
}

type errorProvider struct{ watch chan struct{} }

func (e *errorProvider) Name() string           { return "err" }
func (e *errorProvider) Watch() <-chan struct{} { return e.watch }
func (e *errorProvider) Outbounds(_ context.Context) ([]pub.OutboundConfig, error) {
	return nil, errFake
}

var errFake = errSentinel{}

type errSentinel struct{}

func (errSentinel) Error() string { return "fake provider error" }

// TestManagerReconcilesOnConfigChange verifies the admin-API flow: creating
// a provider spec in the store after Start() launches its poll loop without
// an engine restart; changing its config restarts it; deleting it stops it
// and drops its managed outbounds.
func TestManagerReconcilesOnConfigChange(t *testing.T) {
	store := config.NewStore()

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	// Register a fake provider plugin.
	fp := &fakeProvider{name: "fake", watch: make(chan struct{}, 1)}
	pub.RegisterProvider("fake-reconcile-test", newFakeFactory(fp))

	// Create a provider spec after the manager is already running — the
	// pattern the admin API's POST /api/providers takes.
	store.SetProvider(&config.ProviderSpec{
		ID:       "late",
		Provider: "fake-reconcile-test",
		PoolIDs:  []string{"pool-late"},
		Config:   map[string]any{"url": "http://one"},
	})
	fp.set([]pub.OutboundConfig{
		{ID: "late-a", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:11"}},
	})

	waitFor(t, func() bool {
		pool, ok := store.Pool("pool-late")
		return ok && len(pool.OutboundIDs) == 1
	}, 2*time.Second, "late-created provider starts and fills its pool")

	// Changing the spec config restarts the provider under the same id: the
	// new outbound set is fetched, and the previously fetched servers are
	// retained (a refetch never deletes the old ones immediately).
	fp.set([]pub.OutboundConfig{
		{ID: "late-b", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:12"}},
	})
	store.SetProvider(&config.ProviderSpec{
		ID:       "late",
		Provider: "fake-reconcile-test",
		PoolIDs:  []string{"pool-late"},
		Config:   map[string]any{"url": "http://two"},
	})

	waitFor(t, func() bool {
		pool, ok := store.Pool("pool-late")
		if !ok || len(pool.OutboundIDs) != 2 {
			return false
		}
		_, hasA := store.Outbound("late-a")
		_, hasB := store.Outbound("late-b")
		return hasA && hasB
	}, 2*time.Second, "changed spec restarts provider; new outbounds merge, old retained")

	// Deleting the spec stops the poll loop and drops the managed pool.
	store.DeleteProvider("late")
	waitFor(t, func() bool {
		_, ok := store.Pool("pool-late")
		return !ok
	}, 2*time.Second, "deleted provider drops its pool")

	if _, ok := store.Outbound("late-b"); ok {
		t.Fatal("managed outbound late-b should be gone after provider delete")
	}
}

// stubUpstreamDialer is handed to factories by fakeUpstreamSource; no test
// here actually dials through it, so it refuses loudly.
type stubUpstreamDialer struct{}

func (stubUpstreamDialer) DialUpstream(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("provider manager test: unexpected upstream dial")
}

// fakeUpstreamSource records the specs it resolved dialers for.
type fakeUpstreamSource struct {
	mu    sync.Mutex
	specs []*config.ProviderSpec
}

func (f *fakeUpstreamSource) UpstreamDialer(spec *config.ProviderSpec) pub.UpstreamDialer {
	f.mu.Lock()
	f.specs = append(f.specs, spec)
	f.mu.Unlock()
	return stubUpstreamDialer{}
}

// TestManagerInjectsUpstreamDialer verifies the upstream_proxy wiring: the
// manager asks the upstream source for a dialer and passes the factory a
// config copy carrying it under the reserved key — without polluting the
// spec's shared config map (which providerChanged compares and the store
// hands out to every reader).
func TestManagerInjectsUpstreamDialer(t *testing.T) {
	var (
		mu      sync.Mutex
		gotCfgs []map[string]any
	)
	// The registry panics on duplicate names, so each test registers a
	// unique one.
	pub.RegisterProvider("fake-upstream-inject-test", func(cfg map[string]any) (pub.Provider, error) {
		mu.Lock()
		gotCfgs = append(gotCfgs, cfg)
		mu.Unlock()
		return &fakeProvider{name: "fake-upstream-inject-test", watch: make(chan struct{}, 1)}, nil
	})

	store := config.NewStore()
	spec := &config.ProviderSpec{
		ID:            "p1",
		Provider:      "fake-upstream-inject-test",
		UpstreamProxy: "pool:relays",
		Config:        map[string]any{"url": "https://example.com/sub"},
	}
	store.SetProvider(spec)

	up := &fakeUpstreamSource{}
	mgr := New(store, up, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotCfgs) == 1
	}, 2*time.Second, "factory instantiation with injected config")

	mu.Lock()
	cfg := gotCfgs[0]
	mu.Unlock()

	if _, ok := cfg[pub.UpstreamDialerKey].(pub.UpstreamDialer); !ok {
		t.Fatalf("factory config lacks the upstream dialer under %q: %v", pub.UpstreamDialerKey, cfg)
	}
	if cfg["url"] != "https://example.com/sub" {
		t.Errorf("plugin's own config keys lost: %v", cfg)
	}
	if _, polluted := spec.Config[pub.UpstreamDialerKey]; polluted {
		t.Fatal("the spec's shared config map must not gain the dialer key")
	}

	up.mu.Lock()
	resolved := len(up.specs)
	up.mu.Unlock()
	if resolved != 1 {
		t.Fatalf("upstream source resolved %d specs, want 1", resolved)
	}
}

// TestProviderChangedOnUpstreamProxyEdit: an upstream_proxy edit counts as a
// behavior change, so the watch loop restarts the provider and the factory
// sees a config carrying the newly resolved dialer.
func TestProviderChangedOnUpstreamProxyEdit(t *testing.T) {
	spec := func(upstream string) *config.ProviderSpec {
		return &config.ProviderSpec{
			ID:            "p",
			Provider:      "sub",
			UpstreamProxy: upstream,
			Config:        map[string]any{"url": "https://example.com/sub"},
		}
	}
	if providerChanged(spec(""), spec("")) {
		t.Fatal("identical specs should not count as changed")
	}
	if !providerChanged(spec(""), spec("pool:p")) {
		t.Fatal("adding upstream_proxy must count as changed")
	}
	if !providerChanged(spec("outbound:a"), spec("outbound:b")) {
		t.Fatal("changing the upstream_proxy route must count as changed")
	}
}

// stubStackDialer stands in for the engine's stack dialer; no test here dials
// through it, so it refuses loudly.
type stubStackDialer struct{}

func (stubStackDialer) Dial(context.Context, string, string) (net.Conn, error) {
	return nil, errors.New("provider manager test: unexpected stack dial")
}

// fakeStackSource hands out the stack dialer.
type fakeStackSource struct{}

func (fakeStackSource) StackDialer() pub.StackDialer { return stubStackDialer{} }

// TestManagerInjectsStackDialer verifies the L3/L4-ability wiring: the manager
// passes every factory a config copy carrying the engine's stack dialer under
// the reserved key — even with no upstream_proxy — without polluting the
// spec's shared config map.
func TestManagerInjectsStackDialer(t *testing.T) {
	var (
		mu      sync.Mutex
		gotCfgs []map[string]any
	)
	pub.RegisterProvider("fake-stack-inject-test", func(cfg map[string]any) (pub.Provider, error) {
		mu.Lock()
		gotCfgs = append(gotCfgs, cfg)
		mu.Unlock()
		return &fakeProvider{name: "fake-stack-inject-test", watch: make(chan struct{}, 1)}, nil
	})

	store := config.NewStore()
	spec := &config.ProviderSpec{
		ID:       "pstack",
		Provider: "fake-stack-inject-test",
		Config:   map[string]any{"region": "de"},
	}
	store.SetProvider(spec)

	mgr := New(store, nil, fakeStackSource{}, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(gotCfgs) == 1
	}, 2*time.Second, "factory instantiation with injected stack dialer")

	mu.Lock()
	cfg := gotCfgs[0]
	mu.Unlock()

	if _, ok := cfg[pub.StackDialerKey].(pub.StackDialer); !ok {
		t.Fatalf("factory config lacks the stack dialer under %q: %v", pub.StackDialerKey, cfg)
	}
	if cfg["region"] != "de" {
		t.Errorf("plugin's own config keys lost: %v", cfg)
	}
	if _, polluted := spec.Config[pub.StackDialerKey]; polluted {
		t.Fatal("the spec's shared config map must not gain the dialer key")
	}
}

// closableProvider wraps a fakeProvider and records Close calls, the shape a
// resource-owning provider (running tunnels, a datastore, a process) has.
type closableProvider struct {
	fakeProvider
	closed int32
}

func (c *closableProvider) Close() error {
	atomic.AddInt32(&c.closed, 1)
	return nil
}

// TestManagerCallsProviderCloseOnStop verifies the provider lifecycle: stopping
// a provider — deleting its spec (via Close) or editing it into a restart —
// calls the provider's Close, releasing resources it owned for its whole life.
func TestManagerCallsProviderCloseOnStop(t *testing.T) {
	cp := &closableProvider{fakeProvider: fakeProvider{name: "closable", watch: make(chan struct{}, 1)}}
	pub.RegisterProvider("fake-closable-test", newFakeFactory(cp))

	store := config.NewStore()
	store.SetProvider(&config.ProviderSpec{
		ID:       "pclose",
		Provider: "fake-closable-test",
		PoolIDs:  []string{"pool-close"},
		Config:   map[string]any{},
	})

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	waitFor(t, func() bool {
		return atomic.LoadInt32(&cp.calls) > 0
	}, 2*time.Second, "closable provider is polled at least once")

	// Deleting the spec stops the poll loop, which must Close the provider.
	store.DeleteProvider("pclose")
	waitFor(t, func() bool {
		return atomic.LoadInt32(&cp.closed) == 1
	}, 2*time.Second, "deleted provider is Closed")

	if got := atomic.LoadInt32(&cp.closed); got != 1 {
		t.Fatalf("provider Closed %d times, want exactly 1", got)
	}
}

// waitFor polls cond until it returns true or the timeout elapses.
func waitFor(t *testing.T, cond func() bool, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// statusFakeProvider extends the fake with a self-reported status, to verify
// the engine view merges plugin reports.
type statusFakeProvider struct {
	fakeProvider
	status atomic.Value // pub.ProviderStatus
}

func (f *statusFakeProvider) Status() pub.ProviderStatus {
	if v, ok := f.status.Load().(pub.ProviderStatus); ok {
		return v
	}
	return pub.ProviderStatus{}
}

// TestManagerStatusView verifies the per-provider observability view: a
// successfully polled provider reports running with its outbound count and
// pools; a failing provider reports error with the last message; a plugin
// implementing StatusReporter contributes its live self-assessment; and a
// deleted provider leaves a stopped snapshot behind instead of silence.
func TestManagerStatusView(t *testing.T) {
	okProv := &statusFakeProvider{fakeProvider: fakeProvider{name: "fake", watch: make(chan struct{}, 1)}}
	okProv.set([]pub.OutboundConfig{
		{ID: "a", Protocol: "direct", Config: map[string]any{}},
		{ID: "b", Protocol: "direct", Config: map[string]any{}},
	})
	okProv.status.Store(pub.ProviderStatus{
		State:   "running",
		Message: "all good",
		Details: map[string]any{"servers": 2},
	})
	pub.RegisterProvider("fake-status-ok", newFakeFactory(okProv))

	errProv := &errorProvider{watch: make(chan struct{}, 1)}
	pub.RegisterProvider("fake-status-err", newFakeFactory(errProv))

	store := config.NewStore()
	store.SetProvider(&config.ProviderSpec{
		ID:       "sok",
		Provider: "fake-status-ok",
		PoolIDs:  []string{"pool-s"},
		Config:   map[string]any{},
	})
	store.SetProvider(&config.ProviderSpec{
		ID:       "serr",
		Provider: "fake-status-err",
		PoolIDs:  []string{"pool-s"},
		Config:   map[string]any{},
	})

	mgr := New(store, nil, nil, nil)
	if err := mgr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer mgr.Close()

	waitFor := func(cond func([]ProviderStatus) bool) []ProviderStatus {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			sts := mgr.Status()
			if cond(sts) {
				return sts
			}
			time.Sleep(10 * time.Millisecond)
		}
		return mgr.Status()
	}

	// Wait for BOTH providers to settle: each is polled on its own goroutine,
	// so a condition on only the successful one lets the failing one still be
	// "starting" when its assertions below run.
	sts := waitFor(func(sts []ProviderStatus) bool {
		var okRunning, errErrored bool
		for _, st := range sts {
			switch st.ID {
			case "sok":
				okRunning = st.State == "running" && st.OutboundCount == 2
			case "serr":
				errErrored = st.State == "error"
			}
		}
		return okRunning && errErrored
	})
	var okStatus ProviderStatus
	for _, st := range sts {
		if st.ID == "sok" {
			okStatus = st
		}
	}
	if okStatus.State != "running" {
		t.Errorf("ok provider state = %q, want running", okStatus.State)
	}
	if okStatus.OutboundCount != 2 {
		t.Errorf("ok provider outbound count = %d, want 2", okStatus.OutboundCount)
	}
	if len(okStatus.Pools) != 1 || okStatus.Pools[0] != "pool-s" {
		t.Errorf("ok provider pools = %v, want [pool-s]", okStatus.Pools)
	}
	if okStatus.Plugin == nil {
		t.Fatal("ok provider status missing plugin report")
	}
	if okStatus.Plugin.State != "running" || okStatus.Plugin.Message != "all good" {
		t.Errorf("plugin report = %+v, want state running / message all good", okStatus.Plugin)
	}
	if okStatus.Plugin.Details["servers"] != 2 {
		t.Errorf("plugin details = %v, want servers=2", okStatus.Plugin.Details)
	}
	if okStatus.LastOKAt.IsZero() || okStatus.LastPollAt.IsZero() || okStatus.StartedAt.IsZero() {
		t.Errorf("timestamps not populated: %+v", okStatus)
	}

	var errStatus ProviderStatus
	for _, st := range sts {
		if st.ID == "serr" {
			errStatus = st
		}
	}
	if errStatus.State != "error" {
		t.Errorf("err provider state = %q, want error", errStatus.State)
	}
	if errStatus.Message == "" {
		t.Error("err provider status carries no error message")
	}
	if errStatus.Plugin != nil {
		t.Errorf("err provider has a plugin report without implementing StatusReporter: %+v", errStatus.Plugin)
	}

	// Deleting the provider leaves a terminal snapshot, not silence.
	store.DeleteProvider("sok")
	deadline := time.Now().Add(2 * time.Second)
	var stopped ProviderStatus
	found := false
	for time.Now().Before(deadline) {
		for _, st := range mgr.Status() {
			if st.ID == "sok" && st.State == "stopped" {
				stopped, found = st, true
			}
		}
		if found {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found {
		t.Fatalf("deleted provider left no stopped snapshot: %+v", mgr.Status())
	}
	if stopped.Plugin != nil {
		t.Errorf("stopped snapshot still carries a live plugin report: %+v", stopped.Plugin)
	}
}

// TestManagerCloseLifecycle pins the shutdown edges around the expiry sweep:
// Close without Start must not block (there is no sweep goroutine to join),
// and repeated or concurrent Close after Start must be safe — the one-time
// shutdown must not double-close the sweep's stop channel.
func TestManagerCloseLifecycle(t *testing.T) {
	// Never started: Close has nothing to join and must return promptly.
	m := New(config.NewStore(), nil, nil, nil)
	done := make(chan struct{})
	go func() {
		_ = m.Close()
		_ = m.Close() // idempotent
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close without Start blocked")
	}

	// Started: concurrent Closers race on the one-time shutdown; exactly one
	// closes expireStop, all must return.
	m2 := New(config.NewStore(), nil, nil, nil)
	if err := m2.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m2.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent Close blocked")
	}
}
