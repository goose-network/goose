// Package provider manages dynamic outbound providers: plugins that source
// their own proxy server configs and feed them into the engine's pool. This
// is the engine-side counterpart to pkg/plugin.Provider.
//
// A Manager is constructed with the config store and a set of ProviderSpecs.
// For each spec it instantiates the registered provider, then runs a goroutine
// that:
//   - calls Outbounds immediately (bootstrap);
//   - re-calls Outbounds on each Watch() signal (provider-driven refresh, e.g.
//     Psiphon's remote server list fetcher completing a download);
//   - re-calls Outbounds on a periodic interval (poll fallback, in case the
//     provider has no Watch signal or misses one).
//
// Each poll result is merged into the config store via
// Store.SetProviderOutbounds, which replaces the provider's managed outbounds
// and rebuilds every pool it feeds (a provider can target several pools via
// pool_ids), bumping the config version so the router rebuilds.
//
// A provider whose spec is removed (or changed, restarting it) is cancelled;
// when it implements Close() error the manager calls it, releasing resources
// the provider owned for its whole life (running tunnels, datastores,
// processes).
package provider

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/goose-network/goose/internal/config"
	pub "github.com/goose-network/goose/pkg/plugin"
)

// pollInterval is the periodic re-poll fallback. Providers that emit Watch
// signals refresh faster; this only bounds staleness when a signal is missed
// or absent.
const pollInterval = 2 * time.Minute

// expireInterval is how often the manager sweeps expired provider-fetched
// outbounds (Store.ExpireProviderOutbounds). A refetch retains dropped servers
// for config.ProviderOutboundRetention; this cadence only bounds how soon
// after the window an expired server is actually removed, so an hour is ample
// against a 30-day window.
const expireInterval = time.Hour

// PollInterval exposes the periodic re-poll cadence for cross-package
// invariants (the router's full-probe settling tail must keep its quiet
// window longer than this, or an inter-poll lull reads as a settled fleet).
func PollInterval() time.Duration { return pollInterval }

// Manager runs the engine's dynamic outbound providers.
type Manager struct {
	cfg *config.Store

	// upstream resolves a provider spec's upstream_proxy reference into a
	// dialer the manager injects into the provider's config (see upstream.go).
	// The engine wires the router in; tests can stand in or omit it.
	upstream upstreamSource

	// stack supplies the engine's layer-3/4 stack dialer (system or
	// gvisor), injected into every provider's config under
	// pkg/plugin.StackDialerKey so plugins route their own connections
	// through the engine's network stack. The router implements it; tests
	// can stand in or omit it.
	stack stackSource

	// reach supplies the latest measured local-reachability verdict the
	// expiry sweep reads (config.ReachabilitySource), so a retained server
	// still measured reachable is never expired. The engine wires the metrics
	// store in; nil decides expiry on fetch absence alone.
	reach config.ReachabilitySource

	cancel  context.CancelFunc
	mu      sync.Mutex
	running []specCancel // running provider goroutines + the specs they came from

	// closeOnce guards the one-time shutdown (cancel + expiry-sweep join) so
	// concurrent or repeated Close calls are safe; mu still guards running.
	closeOnce sync.Once

	// expireStop closes to end the expiry sweep goroutine; expireDone closes
	// when that goroutine has exited, so Close joins it.
	expireStop chan struct{}
	expireDone chan struct{}

	// statusMu guards the per-provider observability view below. It is a
	// separate lock from mu so Status (frequent, UI-polled) never contends
	// with reconcile/start/stop churn.
	statusMu sync.Mutex
	// status holds one engine-observed snapshot per running provider ID.
	status map[string]*ProviderStatus
}

// stackSource supplies the engine's configured network-stack dialer. The
// router implements it (Router.StackDialer).
type stackSource interface {
	StackDialer() pub.StackDialer
}

// New constructs a Manager. The upstream source (the router, in the engine)
// supplies fetch dialers for providers whose spec routes fetches through an
// upstream proxy; the stack source (also the router) supplies the engine
// stack dialer injected into every provider. Either may be nil when nothing
// needs resolving (the corresponding dialer is then simply never injected).
// reach supplies the reachability verdicts the expiry sweep exempts still-
// reachable retained servers by; nil expires on fetch absence alone.
// It does not start polling; call Start.
func New(cfg *config.Store, upstream upstreamSource, stack stackSource, reach config.ReachabilitySource) *Manager {
	return &Manager{
		cfg:        cfg,
		upstream:   upstream,
		stack:      stack,
		reach:      reach,
		status:     map[string]*ProviderStatus{},
		expireStop: make(chan struct{}),
		expireDone: make(chan struct{}),
	}
}

// Start instantiates and begins polling every provider currently in the config
// store, and subscribes to the config store so providers added or removed
// through the admin API are started/stopped without an engine restart.
//
// A provider that fails to start (unknown plugin, bad config) is logged and
// skipped rather than aborting: the remaining providers keep serving, the
// watch/reconcile loop still runs (so fixing the spec through the admin API
// starts it live), and a restart of the engine retries it.
func (m *Manager) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel

	for _, spec := range m.cfg.Providers() {
		if err := m.startOne(ctx, spec); err != nil {
			log.Printf("provider: start %s: %v", spec.ID, err)
		}
	}

	// Reconcile the running set on every config change. The store bumps its
	// version for ANY mutation (inbounds, pools, ...), so this runs on every
	// admin edit; diffing by spec keeps it cheap and idempotent.
	go m.watch(ctx, m.cfg.Subscribe())

	// Sweep expired provider-fetched outbounds: a refetch retains dropped
	// servers, and this removes the ones past their retention window.
	go m.expireLoop()
	return nil
}

// expireLoop periodically removes provider-fetched outbounds that have been
// absent from their provider's fetches for longer than the retention window
// (and are not still measured reachable). It exits when Close stops it.
func (m *Manager) expireLoop() {
	defer close(m.expireDone)
	ticker := time.NewTicker(expireInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.expireStop:
			return
		case <-ticker.C:
			if removed := m.cfg.ExpireProviderOutbounds(time.Now(), m.reach); len(removed) > 0 {
				log.Printf("provider: expired %d retained outbound(s) past the %s retention window", len(removed), config.ProviderOutboundRetention)
			}
		}
	}
}

// watch diffs the running provider set against the config on each version
// bump, starting goroutines for new specs, restarting specs whose config
// changed, and cancelling goroutines for removed specs.
func (m *Manager) watch(ctx context.Context, ch <-chan uint64) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			m.reconcile(ctx)
		}
	}
}

// reconcile aligns running provider goroutines with the config store.
func (m *Manager) reconcile(ctx context.Context) {
	want := map[string]*config.ProviderSpec{}
	for _, spec := range m.cfg.Providers() {
		want[spec.ID] = spec
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Restart changed specs and drop removed ones.
	kept := map[string]struct{}{}
	next := m.running[:0]
	for _, sc := range m.running {
		w, ok := want[sc.spec.ID]
		if !ok || providerChanged(sc.spec, w) {
			sc.cancel()
			m.recordStop(sc.spec.ID, nil)
			continue
		}
		next = append(next, sc)
		kept[sc.spec.ID] = struct{}{}
	}
	// Commit the kept set BEFORE starting new specs: startOneLocked appends
	// to m.running, so assigning m.running after the start loop would
	// truncate those entries out of the running set — the next reconcile
	// would then consider the spec not-running and start yet another
	// instance of it (leaking the old goroutine), on every config bump.
	m.running = next

	// Start specs not already running (kept), including ones just cancelled
	// above because their config changed.
	for id, w := range want {
		if _, ok := kept[id]; ok {
			continue
		}
		if err := m.startOneLocked(ctx, w); err != nil {
			log.Printf("provider: start %s: %v", id, err)
		}
	}
}

// specCancel pairs a running provider's goroutine cancel with the spec it
// was started from, so reconcile can detect config changes, and with the
// live provider instance, so Status can reach plugins implementing
// pub.StatusReporter.
type specCancel struct {
	spec   *config.ProviderSpec
	prov   pub.Provider
	cancel context.CancelFunc
}

// providerChanged reports whether a ProviderSpec's behavior-relevant fields
// differ. The spec pointer itself is replaced by the store on every
// SetProvider, so compare by value. UpstreamProxy is compared too: a changed
// fetch route re-instantiates the provider so its config gets the newly
// resolved dialer.
func providerChanged(a, b *config.ProviderSpec) bool {
	if a.ID != b.ID || a.Provider != b.Provider {
		return true
	}
	if a.UpstreamProxy != b.UpstreamProxy {
		return true
	}
	if len(a.PoolIDs) != len(b.PoolIDs) {
		return true
	}
	for i := range a.PoolIDs {
		if a.PoolIDs[i] != b.PoolIDs[i] {
			return true
		}
	}
	if len(a.Config) != len(b.Config) {
		return true
	}
	for k, v := range a.Config {
		if w, ok := b.Config[k]; !ok || fmt.Sprint(v) != fmt.Sprint(w) {
			return true
		}
	}
	return false
}

// startOne launches the poll/refresh goroutine for one provider spec.
func (m *Manager) startOne(ctx context.Context, spec *config.ProviderSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.startOneLocked(ctx, spec)
}

// startOneLocked is startOne with m.mu held; callers that already hold the
// lock (reconcile) use this form. Caller holds m.mu.
func (m *Manager) startOneLocked(ctx context.Context, spec *config.ProviderSpec) error {
	factory, ok := pub.LookupProvider(spec.Provider)
	if !ok {
		m.recordStop(spec.ID, fmt.Errorf("unknown provider plugin %q (registered: %v)", spec.Provider, pub.ProviderNames()))
		return fmt.Errorf("unknown provider plugin %q (registered: %v)", spec.Provider, pub.ProviderNames())
	}
	// The config map the plugin is instantiated from carries the engine's
	// injection keys: the stack dialer (L3/L4 ability) always, and the
	// upstream-proxy dialer when the spec routes fetches through one. It is a
	// copy — the spec's map is shared with the store and providerChanged's
	// comparison — and passes through as-is when neither applies.
	cfg := m.prepareProviderConfig(spec)
	prov, err := factory(cfg)
	if err != nil {
		err = fmt.Errorf("instantiate provider %q: %w", spec.Provider, err)
		m.recordStop(spec.ID, err)
		return err
	}

	provCtx, cancel := context.WithCancel(ctx)
	m.running = append(m.running, specCancel{spec: spec, prov: prov, cancel: cancel})
	m.recordStart(spec)

	go m.run(provCtx, spec, prov)
	return nil
}

// run is the per-provider loop: bootstrap, then select on Watch + ticker.
func (m *Manager) run(ctx context.Context, spec *config.ProviderSpec, prov pub.Provider) {
	// The provider owns background resources its whole life (Psiphon's
	// controller and datastore, a running Tor process, ...). Stopping the
	// poll loop releases them: a provider may expose a Close for that, and
	// stopping without one keeps its semantics (e.g. tor's process is left
	// to the plugin's own cleanup elsewhere).
	defer func() {
		if c, ok := prov.(interface{ Close() error }); ok {
			if err := c.Close(); err != nil {
				log.Printf("provider: %s Close: %v", spec.ID, err)
			}
		}
	}()

	// Bootstrap: populate the pool immediately so the engine doesn't start
	// with an empty provider pool. If the provider isn't ready yet (e.g.
	// Psiphon hasn't established its tunnel), Outbounds returns an empty set
	// and the pool fills in on the next refresh signal.
	m.poll(ctx, spec, prov)

	watch := prov.Watch()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.poll(ctx, spec, prov)
		case <-watch:
			// Coalesce: drain any pending signals, then poll once.
			for {
				select {
				case <-watch:
					continue
				default:
				}
				break
			}
			m.poll(ctx, spec, prov)
		}
	}
}

// poll calls the provider's Outbounds and merges the result into every pool
// the spec targets (multi-pool fan-out: SetProviderOutbounds reads the
// spec's effective pool IDs itself). The outcome — success or failure — is
// recorded for the status view either way.
func (m *Manager) poll(ctx context.Context, spec *config.ProviderSpec, prov pub.Provider) {
	cfgs, err := prov.Outbounds(ctx)
	m.recordResult(spec.ID, len(cfgs), err)
	if err != nil {
		// Keep the previous pools; a transient fetch failure shouldn't drain
		// them. The provider's next refresh will retry.
		log.Printf("provider: %s Outbounds: %v (keeping existing pools)", spec.ID, err)
		return
	}
	specs := make([]*config.OutboundSpec, 0, len(cfgs))
	for _, c := range cfgs {
		specs = append(specs, &config.OutboundSpec{
			ID:       c.ID,
			Protocol: c.Protocol,
			Config:   c.Config,
		})
	}
	m.cfg.SetProviderOutbounds(spec.ID, specs)
}

// Close stops all provider goroutines and the expiry sweep. It is idempotent
// and safe to call concurrently.
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		started := m.cancel != nil
		if m.cancel != nil {
			m.cancel()
		}
		// Signal the expiry sweep to stop and join it, so a Close never leaves
		// it writing into the store after teardown. The sweep only runs when
		// Start was called; without Start there is nothing to join.
		close(m.expireStop)
		if started {
			<-m.expireDone
		}
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, sc := range m.running {
		sc.cancel()
	}
	m.running = nil
	return nil
}
