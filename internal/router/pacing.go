package router

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"golang.org/x/time/rate"
)

// Anti-scraping traffic pacing (config.PacingSpec on an inbound). The inbound
// declares concurrency caps and rate limits at two levels — per exit and
// inbound-wide total — plus a per-exit Gaussian delay; the router applies
// them to the LAST hop of the resolved route — the exit proxy's dial toward
// the actual target — so the target site sees a slow, jittery, human-like
// connection pattern instead of a scraper's burst.
//
// Per-exit gates are keyed per (inbound, exit outbound): each exit OUTBOUND
// the inbound rides gets its OWN budget — two outbound entries pointing at
// one server/IP each get a full budget — so a pool of exits spreads load
// while every individual exit still looks like a low-rate client. With sticky
// sessions each user's BOUND EXIT carries its own budget; accounts sharing an
// exit share its budget unless exclusive isolation makes bindings one-to-one.
// The total gate is ONE gate per inbound, bounding the aggregate across ALL
// exit outbounds combined — the ceiling the target fleet sees from this
// inbound no matter how many exits it rides.
//
// Only dispatch is paced. The gate is looked up by meta.InboundID, which ONLY
// real inbound listeners set; the engine's own probe, full-probe, exit-check
// and proxy-server (upstream) dials build a fresh Metadata with an empty
// InboundID, so they ride unpaced (both levels) and keep measuring the true
// path.
//
// A request must pass BOTH budgets, in order: total slot -> total token ->
// exit slot -> exit token -> Gaussian delay (per-exit only) -> dial. A
// concurrency slot at either level is held from admission through ALL later
// waits, the target dial and the whole bridged transfer. It is released when
// the upstream connection closes: dialHops wraps the final conn in a
// pacedConn whose Close fires the composed two-level release, and Bridge's
// deferred upstream.Close (or the idle timer, or a wait/dial error) is what
// triggers it. Tokens at either level are spent at admission and never
// refunded on a later failure.

// Pacing wait failures. Typed so the metric row carries a pacing reason slug
// rather than a generic network timeout/canceled: the request was refused by
// the inbound's anti-scraping gate before its last-hop dial, not by the path.
// Both wrap the underlying context error, so errors.Is still sees
// context.Canceled / context.DeadlineExceeded for callers that check.
var (
	errPacingCanceled = errors.New("pacing: wait canceled")
	errPacingTimeout  = errors.New("pacing: wait exceeded deadline")
)

// pacingWaitErr classifies a wait that ended early: an explicit cancellation
// is pacing_canceled, anything else (a deadline expiry, or the rate limiter
// reporting the token would arrive after the deadline) is pacing_timeout.
func pacingWaitErr(err error) error {
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %w", errPacingCanceled, err)
	}
	return fmt.Errorf("%w: %w", errPacingTimeout, err)
}

// inboundPacer is one inbound's live pacing state: its normalized spec, the
// eager inbound-wide total gate and the per-exit gates built lazily at dial
// time. It survives a rebuild when the spec is unchanged
// (reconcilePacingLocked), so token-bucket state and in-flight slot counts —
// at BOTH levels — are not reset by provider churn. Guarded by mu.
type inboundPacer struct {
	spec  config.PacingSpec // normalized; comparable, which is the keep-across-rebuild test
	mu    sync.Mutex
	gates map[string]*pacingGate // per-exit gates, keyed by exit outbound ID
	// total is the ONE inbound-wide gate (Total* knobs), built eagerly when
	// the pacer is created and immutable for its lifetime, so acquire reads
	// it without mu. nil when no total knob is set. It is never pruned: it
	// belongs to the inbound, not to any exit outbound.
	total *pacingGate
}

// pacingGate is one budget: a concurrency semaphore, a rate token bucket and
// the Gaussian delay parameters. It serves both levels — a per-(inbound,
// exit outbound) gate built from the per-exit fields, or the inbound-wide
// total gate built from the Total* fields (which carries no delay knobs).
// Either limiter is nil when its knob is unset (unlimited).
type pacingGate struct {
	sem     chan struct{} // buffered to Concurrency; nil = unlimited
	limiter *rate.Limiter // nil = unlimited
	mean    time.Duration // Gaussian delay mean
	stddev  time.Duration // Gaussian delay standard deviation
	max     time.Duration // sampled-delay clamp
}

// newPacingGate builds one PER-EXIT gate from the spec's per-exit fields:
// Concurrency/RatePerSecond/Burst plus the Gaussian delay knobs.
func newPacingGate(spec config.PacingSpec) *pacingGate {
	g := &pacingGate{
		mean:   time.Duration(spec.DelayMeanMs) * time.Millisecond,
		stddev: time.Duration(spec.DelayStddevMs) * time.Millisecond,
		max:    time.Duration(spec.DelayMaxMs) * time.Millisecond,
	}
	if spec.Concurrency > 0 {
		g.sem = make(chan struct{}, spec.Concurrency)
	}
	if spec.RatePerSecond > 0 {
		// spec is normalized, so Burst >= 1 whenever a rate is set.
		g.limiter = rate.NewLimiter(rate.Limit(spec.RatePerSecond), spec.Burst)
	}
	return g
}

// newTotalPacingGate builds the ONE inbound-wide total gate from the Total*
// fields: a semaphore and a token bucket covering ALL exit outbounds of the
// inbound combined. Delay stays per-exit only, so mean/stddev/max stay 0.
func newTotalPacingGate(spec config.PacingSpec) *pacingGate {
	g := &pacingGate{}
	if spec.TotalConcurrency > 0 {
		g.sem = make(chan struct{}, spec.TotalConcurrency)
	}
	if spec.TotalRatePerSecond > 0 {
		// spec is normalized, so TotalBurst >= 1 whenever a total rate is set.
		g.limiter = rate.NewLimiter(rate.Limit(spec.TotalRatePerSecond), spec.TotalBurst)
	}
	return g
}

// acquire admits one request through the gate, blocking on the concurrency
// slot, the rate token and the Gaussian delay in that order. It returns an
// idempotent release func the caller MUST invoke when the request's upstream
// connection closes (or on any error after admission). The release is always
// non-nil on success — a no-op when the gate imposes no concurrency cap.
// (The (nil, nil) "nothing to release" result belongs to Router.acquirePacing's
// seam for inbounds with no active pacing, not to this method.)
func (g *pacingGate) acquire(ctx context.Context) (func(), error) {
	if g.sem != nil {
		select {
		case g.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, pacingWaitErr(ctx.Err())
		}
	}
	var once sync.Once
	release := func() {
		if g.sem == nil {
			return
		}
		once.Do(func() { <-g.sem })
	}
	if g.limiter != nil {
		if err := g.limiter.Wait(ctx); err != nil {
			release()
			return nil, pacingWaitErr(err)
		}
	}
	if d := g.sampleDelay(); d > 0 {
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			release()
			return nil, pacingWaitErr(ctx.Err())
		}
	}
	return release, nil
}

// sampleDelay draws one Gaussian delay N(mean, stddev) clamped to [0, max].
// stddev 0 makes it a constant mean; mean 0 with stddev > 0 is a half-normal
// (negative draws clamp to 0). rand/v2's top-level NormFloat64 is goroutine
// safe and lock-free, so concurrent dials do not contend on a global source.
func (g *pacingGate) sampleDelay() time.Duration {
	if g.mean <= 0 && g.stddev <= 0 {
		return 0
	}
	d := float64(g.mean)
	if g.stddev > 0 {
		d += float64(g.stddev) * rand.NormFloat64()
	}
	if d <= 0 {
		return 0
	}
	if m := float64(g.max); d > m {
		d = m
	}
	return time.Duration(d)
}

// acquire admits one request through BOTH budgets: the inbound-wide total
// gate FIRST (when present), then the per-exit gate for outboundID, looked
// up (or lazily built) under mu. A per-exit failure releases the total
// admission before returning the error. On success it returns ONE composed
// idempotent release (sync.Once over both levels' releases) that the caller
// fires when the upstream connection closes; it is non-nil whenever any
// level admitted, and reduces to the single level's release when the other
// is absent.
func (p *inboundPacer) acquire(ctx context.Context, outboundID string) (func(), error) {
	var totalRelease func()
	if p.total != nil { // immutable after construction; no lock needed
		rel, err := p.total.acquire(ctx)
		if err != nil {
			return nil, err
		}
		totalRelease = rel
	}
	p.mu.Lock()
	g, ok := p.gates[outboundID]
	if !ok {
		g = newPacingGate(p.spec)
		p.gates[outboundID] = g
	}
	p.mu.Unlock()
	exitRelease, err := g.acquire(ctx)
	if err != nil {
		if totalRelease != nil {
			totalRelease()
		}
		return nil, err
	}
	if totalRelease == nil {
		return exitRelease, nil
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			exitRelease()
			totalRelease()
		})
	}, nil
}

// pruneGates drops PER-EXIT gates whose exit outbound no longer exists,
// bounding the map across provider churn. The total gate is never touched:
// it belongs to the inbound, not to any exit. An in-flight request still
// holding a slot on a pruned gate releases into the orphaned object
// harmlessly; it is garbage collected once the last such connection closes.
func (p *inboundPacer) pruneGates(live map[string]core.Outbound) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id := range p.gates {
		if _, ok := live[id]; !ok {
			delete(p.gates, id)
		}
	}
}

// acquirePacing is dialHops' seam: it returns the release func for the final
// hop's exit outbound — composed across the total and per-exit levels when
// both are set — or (nil, nil) when the inbound declares no active pacing.
// The pacer lookup is under the read lock; the waits themselves run without
// it, per dialChain's no-lock-during-dial rule.
func (r *Router) acquirePacing(ctx context.Context, inboundID, outboundID string) (func(), error) {
	r.mu.RLock()
	p := r.pacing[inboundID]
	r.mu.RUnlock()
	if p == nil {
		return nil, nil
	}
	return p.acquire(ctx, outboundID)
}

// reconcilePacingLocked is rebuild's pacing pass. It rebuilds the per-inbound
// pacer map from the epoch snapshot, KEEPING a live pacer (and its total and
// per-exit gates' token/slot state) when the normalized spec is unchanged,
// and dropping pacers for inbounds that disappeared or turned pacing off.
// A fresh pacer builds its total gate EAGERLY from the normalized spec;
// per-exit gates stay lazy. Caller holds r.mu. Runs after the outbounds pass
// so pruneGates sees the new fleet.
func (r *Router) reconcilePacingLocked(inbounds []*config.Inbound) {
	next := make(map[string]*inboundPacer, len(inbounds))
	for _, in := range inbounds {
		if in.Pacing == nil {
			continue
		}
		spec := in.Pacing.Normalize()
		if !spec.Active() {
			continue
		}
		if p, ok := r.pacing[in.ID]; ok && p.spec == spec {
			p.pruneGates(r.outbounds)
			next[in.ID] = p
			continue
		}
		p := &inboundPacer{spec: spec, gates: map[string]*pacingGate{}}
		if spec.TotalConcurrency > 0 || spec.TotalRatePerSecond > 0 {
			p.total = newTotalPacingGate(spec)
		}
		next[in.ID] = p
	}
	r.pacing = next
}

// pacedConn wraps the final hop's upstream connection so closing it releases
// the pacing admission the request holds (the total and per-exit concurrency
// slots, via the composed release). It embeds net.Conn, forwarding every
// method (Read/Write/RemoteAddr/the path recorder's peerAddr probe) unchanged;
// only Close is decorated. release is already idempotent (sync.Once inside
// acquire), so the wrapper needs no guard of its own — Bridge's deferred
// Close, the idle timer's Close and a double Close all release exactly once.
type pacedConn struct {
	net.Conn
	release func()
}

func (c *pacedConn) Close() error {
	err := c.Conn.Close()
	c.release()
	return err
}

// Unwrap exposes the underlying connection, mirroring outboundWrapper's
// transparency so a future caller can assert optional conn capabilities on
// the real implementation rather than the pacing decorator.
func (c *pacedConn) Unwrap() net.Conn { return c.Conn }
