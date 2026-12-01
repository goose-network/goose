// Package engine wires the engine's subsystems together: config store,
// metrics store, network stack, router, inbound listeners, and the admin
// API. It subscribes to config changes and reconciles its runtime listeners
// (starting/stopping inbound ports) when inbounds are added or removed.
package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/goose-network/goose/internal/api"
	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/exitip"
	"github.com/goose-network/goose/internal/geo"
	"github.com/goose-network/goose/internal/inbound"
	"github.com/goose-network/goose/internal/logfile"
	"github.com/goose-network/goose/internal/metrics"
	"github.com/goose-network/goose/internal/provider"
	"github.com/goose-network/goose/internal/router"
	"github.com/goose-network/goose/internal/stack"
)

// listenerEntry pairs a running inbound listener with the signature of the
// config that produced it, so reconcile can detect credential/policy changes
// that don't change the listen address.
type listenerEntry struct {
	inbound.Listener
	sig string
}

// Engine is the running goose engine.
type Engine struct {
	cfg        *config.Store
	ms         *metrics.Store
	geo        *geo.Manager
	stack      stack.Stack
	router     *router.Router
	api        *api.Server
	providers  *provider.Manager
	exitChecks *exitip.Manager
	logs       *logfile.Manager

	mu        sync.Mutex
	listeners map[string]*listenerEntry // keyed by inbound id
	apiSrv    *http.Server

	// done is closed in Close to stop the watch goroutine and make reconcile
	// a no-op, so config changes arriving during shutdown cannot spawn new
	// listeners after Close has torn the existing ones down.
	done   chan struct{}
	once   sync.Once
	closed bool

	// logPrev is the standard logger's output before New installed the log
	// manager; Close restores it.
	logPrev io.Writer
}

// New constructs and starts the engine from a config store.
func New(cfg *config.Store) (*Engine, error) {
	engCfg := cfg.Engine()

	stk, err := stack.New(engCfg.Stack)
	if err != nil {
		return nil, fmt.Errorf("engine: stack: %w", err)
	}

	ms, err := metrics.Open(engCfg.DB)
	if err != nil {
		stk.Close()
		return nil, fmt.Errorf("engine: metrics: %w", err)
	}

	geoMgr := geo.NewManager(geo.Noop()) // TODO: wire real resolver from engCfg.Geo

	rtr := router.New(cfg, ms, stk)

	e := &Engine{
		cfg:       cfg,
		ms:        ms,
		geo:       geoMgr,
		stack:     stk,
		router:    rtr,
		listeners: map[string]*listenerEntry{},
		done:      make(chan struct{}),
	}

	// Bounded durable logging: fan the standard logger (the engine and every
	// linked plugin that logs through it) out to stderr and the configured
	// rotating file, whose total storage never exceeds the budget. The
	// previous output is restored on Close so embedded uses (tests) leave
	// the process logger as they found it.
	e.logs = logfile.NewManager()
	logPath, logMaxSize, logMaxTotal := engCfg.Log.Resolve()
	e.logs.Reconfigure(logPath, logMaxSize, logMaxTotal)
	e.logPrev = log.Writer()
	log.SetOutput(e.logs)

	e.api = api.New(cfg, ms)
	e.exitChecks = exitip.NewManager(ms, rtr)
	e.exitChecks.Reconfigure(engCfg.ExitChecks)
	e.api.SetExitRunner(e.exitChecks)
	e.api.SetProbeRunner(rtr)
	e.api.SetFullProbeRunner(rtr)
	e.api.SetStickySource(rtr)

	// initial reconcile of listeners
	e.reconcile()

	// Start dynamic outbound providers. Each provider polls/refreshes its
	// server list and merges outbounds into a managed pool, bumping the config
	// version so the router rebuilds. Done after the initial reconcile so the
	// first provider poll triggers a rebuild with the router already wired.
	// Manager.Start itself is failure-tolerant: a provider that cannot start
	// (unknown plugin, bad config) is logged and skipped, not fatal.
	//
	// The router is both sources the provider manager needs: a spec whose
	// upstream_proxy routes its server-list fetches through an engine
	// outbound/pool gets a dialer resolved against live config (see
	// internal/router/upstream.go), and every provider is handed the engine's
	// layer-3/4 stack dialer so plugins route their own connections through the
	// configured network stack (Router.StackDialer) — including the data-path
	// dials of the outbounds they emit, which never ride the provider upstream.
	// The metrics store is the reachability source the provider manager's
	// expiry sweep reads: a retained (dropped-from-fetch) server still
	// measured reachable is exempt from the 1-month expiry, so real traffic
	// or probes keep a working server alive even when its provider's list no
	// longer advertises it.
	e.providers = provider.New(cfg, rtr, rtr, ms)
	e.api.SetProviderStatusSource(e.providers)
	if err := e.providers.Start(); err != nil {
		log.Printf("engine: provider start: %v", err)
	}

	// subscribe to config changes for hot reload
	go e.watch(cfg.Subscribe())

	return e, nil
}

// watch reconciles listeners on every config version change. It returns when
// the engine's done channel is closed (in Close), so the goroutine does not
// leak past shutdown.
func (e *Engine) watch(ch <-chan uint64) {
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
			// An iteration dequeued just before Close must not resurrect any
			// subsystem after shutdown: Rebuild can spawn a fresh probe loop
			// and exitChecks.Reconfigure restarts the scheduler, neither of
			// which anything would ever stop again.
			e.mu.Lock()
			closed := e.closed
			e.mu.Unlock()
			if closed {
				return
			}
			e.router.Rebuild()
			e.exitChecks.Reconfigure(e.cfg.Engine().ExitChecks)
			logPath, logMaxSize, logMaxTotal := e.cfg.Engine().Log.Resolve()
			e.logs.Reconfigure(logPath, logMaxSize, logMaxTotal)
			e.reconcile()
		case <-e.done:
			return
		}
	}
}

// reconcile starts/stops inbound listeners to match the current config. It
// restarts a listener when any field that affects its behavior changes — not
// just the listen address, but also credentials and per-user policy — so
// hot-reloading users/credentials (requirement #4) actually takes effect.
// It is a no-op once the engine is closed.
func (e *Engine) reconcile() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	want := map[string]*config.Inbound{}
	for _, in := range e.cfg.Inbounds() {
		want[in.ID] = in
	}
	// stop removed
	for id, ln := range e.listeners {
		if _, ok := want[id]; !ok {
			_ = ln.Close()
			delete(e.listeners, id)
		}
	}
	// start new / restart changed. We restart when the protocol differs OR
	// the normalized listen address differs OR the credential/policy
	// signature differs. Address normalization is needed because the OS
	// resolves the listen address (e.g. ":8080" -> "[::]:8080") so a naive
	// string compare against the raw config would spuriously restart every
	// time.
	for id, in := range want {
		existing, ok := e.listeners[id]
		if ok && existing.Protocol() == in.Protocol &&
			normalizeListen(existing.Address()) == normalizeListen(in.Listen) &&
			inboundSignature(in) == existing.sig {
			continue // unchanged
		}
		if ok {
			_ = existing.Close()
			delete(e.listeners, id)
		}
		auth := inbound.NewAuthStore(toInboundUsers(in.Users))
		resolve := func(user string) string {
			// user-specific chain overrides inbound default
			for _, u := range in.Users {
				if u.Username == user && u.Policy != nil && u.Policy.ChainID != "" {
					return u.Policy.ChainID
				}
			}
			return in.Policy.ChainID
		}
		ln, err := inbound.New(in.ID, in.Protocol, in.Listen, auth, resolve, e.router)
		if err != nil {
			// Keep the engine running, but say so: a silently skipped
			// listener reads as a live inbound that never answers.
			log.Printf("engine: inbound %s (%s %s) failed to start: %v", in.ID, in.Protocol, in.Listen, err)
			continue
		}
		e.listeners[id] = &listenerEntry{Listener: ln, sig: inboundSignature(in)}
	}
}

// normalizeListen canonicalizes a listen address so that config forms like
// ":8080", "0.0.0.0:8080" and the OS-resolved "[::]:8080" compare equal.
func normalizeListen(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = ""
	}
	return net.JoinHostPort(host, port)
}

// inboundSignature returns a string that changes when the inbound's
// credentials or per-user policy change, so reconcile can detect hot-reload
// of users without restarting on address-only noise.
func inboundSignature(in *config.Inbound) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d:", len(in.Users))
	for _, u := range in.Users {
		fmt.Fprintf(&b, "%s=%s:%s|", u.Username, u.Password, userChain(u.Policy))
	}
	fmt.Fprintf(&b, "chain=%s;outbound=%s;pool=%s;filters=%s", in.Policy.ChainID, in.Policy.OutboundID, in.Policy.PoolID, policyFilters(in.Policy.Filters))
	if in.Session != nil {
		fmt.Fprintf(&b, ";session=exclusive:%t", in.Session.Exclusive)
	}
	return b.String()
}

func userChain(p *config.InboundPolicy) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%s/%s/%s/%s", p.ChainID, p.OutboundID, p.PoolID, policyFilters(p.Filters))
}

// policyFilters renders filter specs into the signature so adding/removing
// a policy filter restarts the listener with the new route.
func policyFilters(fs []config.FilterSpec) string {
	parts := make([]string, 0, len(fs))
	for _, f := range fs {
		params, _ := json.Marshal(f.Params)
		parts = append(parts, f.Type+"="+string(params))
	}
	return strings.Join(parts, ",")
}

func toInboundUsers(users []config.User) []inbound.User {
	out := make([]inbound.User, 0, len(users))
	for _, u := range users {
		out = append(out, inbound.User{Username: u.Username, Password: u.Password})
	}
	return out
}

// StartAPI starts the admin API server (non-blocking).
func (e *Engine) StartAPI() error {
	engCfg := e.cfg.Engine()
	h := e.api.Auth(engCfg.API.Token)
	e.apiSrv = &http.Server{
		Addr:              engCfg.API.Listen,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		// ReadTimeout bounds the WHOLE request read (headers + body).
		// ReadHeaderTimeout alone leaves a client that sends headers promptly
		// then dribbles a sub-1MiB body free to block in readJSON forever
		// (MaxBytesReader bounds size, not time); even with the body parse
		// moved outside writeMu, that request would pin a connection and
		// stall engine.Close's 5s Shutdown. 30s is generous for admin config
		// bodies (<=1MiB) on any sane link, and bounds slow-loris senders.
		ReadTimeout: 30 * time.Second,
		// WriteTimeout bounds the response write. Config writes do bounded
		// work and answer small bodies — apply in seconds of validation +
		// writes — so a flat 60s cannot break them, and it stops a client
		// that never reads the response from pinning the handler (and
		// writeMu, which spans the response write) indefinitely. Large reads
		// (metrics, probe records, exit checks, full-probe results, job
		// snapshots and the job list, and the config collection GETs) are
		// the exception: their response is bounded only by n × row-size, so
		// tens of MB can take minutes on a slow admin link. A trigger
		// endpoint's 200-complete response is in that same class — it IS the
		// round's records (a probe round's rows carry up to 1MiB of body
		// each; an exit-check round is uncapped by fleet size), and the 25s
		// wait window has already spent part of the flat budget — while its
		// 202/error responses are small. The history-class handlers push the
		// write deadline out via writeListJSON (api.go) so a steady reader
		// is not severed mid-body; none streams an unbounded response (no
		// SSE/websocket/Flush).
		WriteTimeout: 60 * time.Second,
	}
	go func() { _ = e.apiSrv.ListenAndServe() }()
	return nil
}

// Close shuts the engine down gracefully. It signals the watch goroutine to
// stop and marks the engine closed so any config change racing in during
// shutdown cannot spawn new listeners.
func (e *Engine) Close() error {
	// Fully idempotent: the whole shutdown runs exactly once. A second Close
	// (e.g. an explicit call followed by a t.Cleanup, or a deferred Close
	// after an error) must be a no-op, not a panic — metrics.Close closes a
	// channel and stack.Close may close a TUN, neither of which tolerates a
	// double close.
	e.once.Do(func() {
		close(e.done)
		e.mu.Lock()
		e.closed = true
		for _, ln := range e.listeners {
			_ = ln.Close()
		}
		e.listeners = nil
		e.mu.Unlock()
		if e.apiSrv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = e.apiSrv.Shutdown(ctx)
		}
		if e.providers != nil {
			_ = e.providers.Close()
		}
		e.exitChecks.Close()
		e.router.Close()
		_ = e.ms.Close()
		_ = e.stack.Close()
		e.logs.Close()
		log.SetOutput(e.logPrev)
	})
	return nil
}
