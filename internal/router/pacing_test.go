package router

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/core/fake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pacingRouter builds a router with one testdirect outbound "ob1" and an
// inbound "in" pinned to it, carrying the given pacing spec.
func pacingRouter(t *testing.T, spec *config.PacingSpec) (*Router, *config.Store) {
	t.Helper()
	in := &config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
		Pacing: spec,
	}
	return testRouter(t,
		[]*config.OutboundSpec{{ID: "ob1", Protocol: "testdirect", Config: map[string]any{"id": "ob1"}}},
		nil, nil,
		[]*config.Inbound{in},
	)
}

// holdDials installs an OnDial hook that returns one end of a net.Pipe whose
// peer is kept open (so the dialed conn never EOFs on its own) and counts dial
// starts. Every peer is closed on cleanup. The counter lets a test observe
// exactly how many requests the gate admitted.
func holdDials(t *testing.T, f *fake.FakeOutbound) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	var mu sync.Mutex
	var peers []net.Conn
	f.OnDial = func(core.Network, string) (net.Conn, error) {
		a, b := net.Pipe()
		mu.Lock()
		peers = append(peers, a)
		mu.Unlock()
		n.Add(1)
		return b, nil
	}
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, p := range peers {
			_ = p.Close()
		}
	})
	return &n
}

// TestPacingConcurrencyCap: with Concurrency 2, four parallel dispatch dials
// admit exactly two; the rest queue until a held connection closes, which
// releases its slot.
func TestPacingConcurrencyCap(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 2})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	started := holdDials(t, f)

	type result struct {
		conn net.Conn
		err  error
	}
	results := make(chan result, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 4; i++ {
		go func() {
			c, _, err := r.Dial(ctx, metaFor("in", "example.com", "80"))
			results <- result{c, err}
		}()
	}
	require.Eventually(t, func() bool { return started.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	// The other two stay queued while both slots are held.
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, int64(2), started.Load())

	r1 := <-results
	require.NoError(t, r1.err)
	require.NoError(t, r1.conn.Close())
	require.Eventually(t, func() bool { return started.Load() == 3 }, 2*time.Second, 5*time.Millisecond)

	r2 := <-results
	require.NoError(t, r2.err)
	require.NoError(t, r2.conn.Close())
	require.Eventually(t, func() bool { return started.Load() == 4 }, 2*time.Second, 5*time.Millisecond)

	for i := 0; i < 2; i++ {
		rx := <-results
		require.NoError(t, rx.err)
		require.NoError(t, rx.conn.Close())
	}
}

// TestPacingReleaseOnClose: a cap-1 gate refuses a second request while the
// first conn is open (pacing_timeout on the request's deadline), admits it
// after Close, and tolerates a double Close without corrupting the semaphore.
func TestPacingReleaseOnClose(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")

	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout)
	// The refusal is recorded with the pacing reason slug.
	require.Eventually(t, func() bool {
		rows, rerr := r.metrics.Recent(5)
		return rerr == nil && len(rows) > 0 && rows[0].Reason == reasonPacingTimeout
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, c1.Close())
	require.NoError(t, c1.Close()) // idempotent release

	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	c2, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err)
	require.NoError(t, c2.Close())
}

// TestPacingRateLimit: a 50/s token bucket with the default burst of 1 spaces
// four sequential dials by ~20ms each after the first (3 gaps ≈ 60ms). The
// [55ms, 250ms] window pins the RATE VALUE: a semaphore-swap mutant (~0ms)
// falls below the floor, a hardcoded rate-5 mutant (~600ms) above the ceiling.
func TestPacingRateLimit(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{RatePerSecond: 50})
	meta := metaFor("in", "example.com", "80")
	start := time.Now()
	for i := 0; i < 4; i++ {
		c, _, err := r.Dial(context.Background(), meta)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 55*time.Millisecond, "rate limit must space the dials")
	assert.LessOrEqual(t, elapsed, 250*time.Millisecond, "the bucket must run at the configured 50/s, not a slower hardcoded rate")
}

// TestPacingGaussianDelayConstant: stddev 0 makes the delay a constant mean,
// added before the last-hop dial.
func TestPacingGaussianDelayConstant(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{DelayMeanMs: 40})
	start := time.Now()
	c, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.GreaterOrEqual(t, time.Since(start), 35*time.Millisecond)
}

// TestPacingDelaySampleBounds: the Gaussian sampler stays inside [0, max],
// centers on the mean, and actually varies (stddev > 0).
func TestPacingDelaySampleBounds(t *testing.T) {
	spec := config.PacingSpec{DelayMeanMs: 50, DelayStddevMs: 20}.Normalize()
	require.Equal(t, 130, spec.DelayMaxMs) // mean + 4*stddev
	g := newPacingGate(spec)
	const n = 4000
	var sum float64
	seen := map[time.Duration]bool{}
	for i := 0; i < n; i++ {
		d := g.sampleDelay()
		require.GreaterOrEqual(t, d, time.Duration(0))
		require.LessOrEqual(t, d, 130*time.Millisecond)
		sum += float64(d)
		seen[d] = true
	}
	assert.InDelta(t, float64(50*time.Millisecond), sum/n, float64(8*time.Millisecond))
	assert.Greater(t, len(seen), 100, "stddev > 0 must produce varied delays")
}

// TestPacingLastHopOnly: on a two-hop chain the delay applies before the
// FINAL hop's dial toward the target, not before the first hop's dial toward
// the next proxy server.
func TestPacingLastHopOnly(t *testing.T) {
	r, _ := testRouter(t,
		[]*config.OutboundSpec{
			{ID: "hop1", Protocol: "testdirect", Config: map[string]any{"id": "hop1", "address": "hop1.example:1080"}},
			{ID: "hop2", Protocol: "testchain", Config: map[string]any{"id": "hop2", "address": "hop2.example:1080"}},
		},
		nil,
		[]*config.ChainSpec{{ID: "c1", Layers: []string{"hop1", "hop2"}}},
		[]*config.Inbound{{
			ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
			Policy: config.InboundPolicy{ChainID: "c1"},
			Pacing: &config.PacingSpec{DelayMeanMs: 60},
		}},
	)
	h1 := unwrap(t, r, "hop1").(*fake.FakeOutbound)
	h2 := unwrap(t, r, "hop2").(*fake.ChainFakeOutbound)
	var t1, t2 time.Time
	start := time.Now()
	h1.OnDial = func(core.Network, string) (net.Conn, error) {
		t1 = time.Now()
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close() })
		return b, nil
	}
	h2.OnDialThrough = func(_ core.Network, _ string, via net.Conn) (net.Conn, error) {
		t2 = time.Now()
		_ = via.Close()
		a, b := net.Pipe()
		t.Cleanup(func() { _ = a.Close() })
		return b, nil
	}
	conn, chain, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	assert.Equal(t, []string{"hop1", "hop2"}, chain)
	require.NoError(t, conn.Close())
	assert.Less(t, t1.Sub(start), 30*time.Millisecond, "first hop must dial immediately")
	assert.GreaterOrEqual(t, t2.Sub(start), 50*time.Millisecond, "delay must precede the final hop")
	assert.True(t, t2.After(t1))
}

// TestPacingProbesBypass: a dial whose meta carries no InboundID (the shape
// every probe/full-probe/upstream/exit-check path builds) rides unpaced even
// when the inbound's only concurrency slot is occupied and a delay is set.
func TestPacingProbesBypass(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1, DelayMeanMs: 80})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	held, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	defer held.Close()

	r.mu.RLock()
	ob := r.outbounds["ob1"]
	r.mu.RUnlock()
	probeMeta := core.Metadata{
		Network: core.NetworkTCP, TargetHost: "example.com", TargetPort: "80",
		StartedAt: time.Now(), Path: core.NewPathRecorder(),
	}
	start := time.Now()
	c, _, err := r.dialHops(context.Background(), []core.Outbound{ob}, probeMeta)
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.Less(t, time.Since(start), 40*time.Millisecond, "probe dials must not be paced")
}

// TestPacingPerExitBudgets: gates are keyed per exit outbound, so a cap of 1
// still admits two concurrent requests riding DIFFERENT pool members.
func TestPacingPerExitBudgets(t *testing.T) {
	r, _ := testRouter(t,
		[]*config.OutboundSpec{
			{ID: "a", Protocol: "testdirect", Config: map[string]any{"id": "a"}},
			{ID: "b", Protocol: "testdirect", Config: map[string]any{"id": "b"}},
		},
		[]*config.Pool{{ID: "p1", OutboundIDs: []string{"a", "b"}, Selector: config.SelectorSpec{Type: "roundrobin"}}},
		nil,
		[]*config.Inbound{{
			ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
			Policy: config.InboundPolicy{PoolID: "p1"},
			Pacing: &config.PacingSpec{Concurrency: 1},
		}},
	)
	na := holdDials(t, unwrap(t, r, "a").(*fake.FakeOutbound))
	nb := holdDials(t, unwrap(t, r, "b").(*fake.FakeOutbound))

	conns := make(chan net.Conn, 2)
	errs := make(chan error, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		go func() {
			c, _, err := r.Dial(ctx, metaFor("in", "example.com", "80"))
			if err != nil {
				errs <- err
				return
			}
			conns <- c
		}()
	}
	require.Eventually(t, func() bool { return na.Load()+nb.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	for i := 0; i < 2; i++ {
		select {
		case c := <-conns:
			require.NoError(t, c.Close())
		case err := <-errs:
			t.Fatalf("per-exit budgets must admit both: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the two admitted dials")
		}
	}
}

// TestPacingRebuildPreservesGate: an equal-spec rebuild keeps the live gate
// (its spent rate token is still spent), while a changed spec builds a fresh
// one. Provider churn must not reset an inbound's pacing budget.
func TestPacingRebuildPreservesGate(t *testing.T) {
	r, cfg := pacingRouter(t, &config.PacingSpec{RatePerSecond: 1})
	meta := metaFor("in", "example.com", "80")
	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.NoError(t, c1.Close()) // consumes the bucket's only token

	r.mu.RLock()
	before := r.pacing["in"]
	r.mu.RUnlock()
	require.NotNil(t, before)

	// Equal spec, fresh pointer: the pacer (and its gate state) survives.
	cfg.SetInbound(&config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
		Pacing: &config.PacingSpec{RatePerSecond: 1},
	})
	r.Rebuild()
	r.mu.RLock()
	after := r.pacing["in"]
	r.mu.RUnlock()
	assert.Same(t, before, after)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout, "the spent token must still be spent after an equal-spec rebuild")

	// Changed spec: a fresh gate with burst 5 admits immediately.
	cfg.SetInbound(&config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
		Pacing: &config.PacingSpec{RatePerSecond: 1, Burst: 5},
	})
	r.Rebuild()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	c3, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err)
	require.NoError(t, c3.Close())
}

// TestPacingGatePrunedOnOutboundRemoval: a gate whose exit outbound leaves the
// fleet is dropped at rebuild, bounding the map across provider churn.
func TestPacingGatePrunedOnOutboundRemoval(t *testing.T) {
	r, cfg := pacingRouter(t, &config.PacingSpec{Concurrency: 1})
	c, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)

	require.True(t, cfg.DeleteOutbound("ob1"))
	r.Rebuild()
	r.mu.RLock()
	p := r.pacing["in"]
	r.mu.RUnlock()
	require.NotNil(t, p)
	p.mu.Lock()
	n := len(p.gates)
	p.mu.Unlock()
	assert.Equal(t, 0, n, "the removed outbound's gate must be pruned")
	// The in-flight conn still releases into its orphaned gate harmlessly.
	require.NoError(t, c.Close())
}

// TestPacingDialErrorReleases: a failed last-hop dial releases the slot it
// acquired, so the next request is not stuck behind a dead one.
func TestPacingDialErrorReleases(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	meta := metaFor("in", "example.com", "80")
	f.DialErr = errors.New("boom")
	_, _, err := r.Dial(context.Background(), meta)
	require.Error(t, err)
	f.DialErr = nil

	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	c, _, err := r.Dial(ctx2, meta)
	require.NoError(t, err, "the error path must release the concurrency slot")
	require.NoError(t, c.Close())
}

// TestPacingWaitCanceled: cancelling the request context while it queues for a
// full gate yields pacing_canceled, recorded with that reason slug. The
// held-slot precondition is asserted white-box: with the semaphore FULL the
// send case can never win the select, so the pre-canceled dial takes the
// ctx.Done branch deterministically (an empty semaphore would make the select
// pick a ready case at random).
func TestPacingWaitCanceled(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	held, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	defer held.Close()
	g := exitGate(r, "in", "ob1")
	require.NotNil(t, g)
	require.Equal(t, 1, len(g.sem), "held-slot precondition: the canceled dial must face a FULL semaphore")

	ctx2, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingCanceled)
	require.Eventually(t, func() bool {
		rows, rerr := r.metrics.Recent(5)
		return rerr == nil && len(rows) > 0 && rows[0].Reason == reasonPacingCanceled
	}, 2*time.Second, 10*time.Millisecond)
}

// TestPacingBridgeReleasesSlot: the slot lives and dies with the upstream
// connection — Bridge's teardown on client EOF closes the pacedConn, which
// releases the slot for the next request.
func TestPacingBridgeReleasesSlot(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	up, chain, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	meta.Chain = chain

	inA, inB := net.Pipe()
	done := make(chan struct{})
	go func() {
		r.Bridge(inA, up, meta)
		close(done)
	}()
	require.NoError(t, inB.Close()) // client hangs up
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Bridge did not return after client EOF")
	}
	require.NoError(t, inA.Close())

	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	c2, _, err := r.Dial(ctx2, meta)
	require.NoError(t, err, "Bridge teardown must release the slot")
	require.NoError(t, c2.Close())
}

// TestPacingDisabledSpec: a declared-but-empty spec (all zeros) paces nothing —
// no pacer is built and dispatch is untouched.
func TestPacingDisabledSpec(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{})
	r.mu.RLock()
	n := len(r.pacing)
	r.mu.RUnlock()
	assert.Equal(t, 0, n)
	start := time.Now()
	c, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.Less(t, time.Since(start), 40*time.Millisecond)
}
