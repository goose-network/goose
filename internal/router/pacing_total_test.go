package router

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/core/fake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This file carries plan T11's runtime gap-fixes G1–G3 (per-exit knobs whose
// existing tests left mutants alive) plus the total-knob tests N1–N8 for the
// inbound-wide Total* budgets and the review-fix tests N11–N13 (exit-failure
// rollback of the total admission; total burst runtime; delay applied once).
// G4/G5 tighten existing tests in pacing_test.go; N9 lives in the config/api
// packages; N10 is test/integration/total_pacing_test.go.

// totalPoolRouter builds a router with two testdirect exits "a"/"b" in a
// roundrobin pool "p1" and an inbound "in" riding the pool, carrying spec.
// Sequential dials alternate exits deterministically (a, b, a, b, ...), which
// is what lets the total-knob tests tell an aggregate budget apart from two
// independent per-exit budgets.
func totalPoolRouter(t *testing.T, spec *config.PacingSpec) (*Router, *config.Store) {
	t.Helper()
	return testRouter(t,
		[]*config.OutboundSpec{
			{ID: "a", Protocol: "testdirect", Config: map[string]any{"id": "a"}},
			{ID: "b", Protocol: "testdirect", Config: map[string]any{"id": "b"}},
		},
		[]*config.Pool{{ID: "p1", OutboundIDs: []string{"a", "b"}, Selector: config.SelectorSpec{Type: "roundrobin"}}},
		nil,
		[]*config.Inbound{{
			ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
			Policy: config.InboundPolicy{PoolID: "p1"},
			Pacing: spec,
		}},
	)
}

// totalGate returns the inbound's live total gate, or nil when the pacer is
// absent or declares no total knob. The pacer lookup runs under r.mu.RLock;
// p.total is immutable for the pacer's lifetime (built eagerly in
// reconcilePacingLocked), so the returned pointer needs no further locking.
// len(g.sem) is safe to read concurrently (channel length is atomic).
func totalGate(r *Router, inboundID string) *pacingGate {
	r.mu.RLock()
	p := r.pacing[inboundID]
	r.mu.RUnlock()
	if p == nil {
		return nil
	}
	return p.total
}

// exitGate returns the per-exit gate for (inboundID, outboundID), or nil when
// the pacer is absent or the gate has not been built lazily yet. The gates map
// is guarded by p.mu, so the lookup takes it; the returned gate's sem length
// is safe to read without the lock.
func exitGate(r *Router, inboundID, outboundID string) *pacingGate {
	r.mu.RLock()
	p := r.pacing[inboundID]
	r.mu.RUnlock()
	if p == nil {
		return nil
	}
	p.mu.Lock()
	g := p.gates[outboundID]
	p.mu.Unlock()
	return g
}

// --- G1–G3: per-exit runtime gap fixes (plan T11) ---

// TestPacingBurstRuntime (G1): burst 3 at 50/s admits the first three dials
// immediately (the bucket starts full), and the fourth waits for the ~20ms
// refill. Kills the hardcoded-burst-1 mutant, which would space dial 2 and 3
// by 20ms each and push the first-three window past 30ms. The 4th-dial floor
// is measured from start, NOT from burst-end: x/time/rate anchors the refill
// to the FIRST consumption, so subtracting the burst window would make the
// floor silently require burst <= ~5ms while the test tolerates < 30ms — a
// latent flake on loaded runners.
func TestPacingBurstRuntime(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{RatePerSecond: 50, Burst: 3})
	meta := metaFor("in", "example.com", "80")
	start := time.Now()
	for i := 0; i < 3; i++ {
		c, _, err := r.Dial(context.Background(), meta)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	burst := time.Since(start)
	assert.Less(t, burst, 30*time.Millisecond, "burst 3 must admit the first three dials immediately")

	c4, _, err := r.Dial(context.Background(), meta)
	fourth := time.Since(start)
	require.NoError(t, err)
	require.NoError(t, c4.Close())
	assert.GreaterOrEqual(t, fourth, 15*time.Millisecond, "the 4th dial must wait for the 50/s refill (~20ms after the FIRST dial)")
	assert.Less(t, fourth, 250*time.Millisecond, "the refill must not be slower than the configured rate")
}

// TestPacingFractionalRateRuntime (G2): rate 2.5 spaces four sequential
// instantly-closed dials by 400ms (3 gaps ≈ 1200ms). The [1100ms, 1400ms)
// window kills BOTH the int-truncation mutant (2/s → 500ms gaps → ~1500ms,
// above the window) and a floor-to-zero mutant (instant, below it).
func TestPacingFractionalRateRuntime(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{RatePerSecond: 2.5})
	meta := metaFor("in", "example.com", "80")
	start := time.Now()
	for i := 0; i < 4; i++ {
		c, _, err := r.Dial(context.Background(), meta)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 1100*time.Millisecond, "2.5/s must space four dials by ~400ms each")
	assert.Less(t, elapsed, 1400*time.Millisecond, "truncating 2.5 to 2/s would stretch the gaps to 500ms (~1500ms)")
}

// TestPacingCombinedAcquireOrder (G3 part A): with {Concurrency:1,
// RatePerSecond:1} the slot is held from admission through the token wait and
// the whole transfer. While the first conn lives, a second dial fails
// pacing_timeout; after Close the third dial still waits for the 1/s token
// (the Close released the SLOT, not a token refund).
func TestPacingCombinedAcquireOrder(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1, RatePerSecond: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	started := holdDials(t, f)
	meta := metaFor("in", "example.com", "80")

	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.Equal(t, int64(1), started.Load())

	ctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout, "the second dial must fail while the first conn holds the slot")
	g := exitGate(r, "in", "ob1")
	require.NotNil(t, g)
	require.Equal(t, 1, len(g.sem), "the failed dial must leave the held slot intact")

	require.NoError(t, c1.Close())
	d3start := time.Now()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel3()
	c3, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err, "after Close the third dial admits once the 1/s token refills")
	assert.GreaterOrEqual(t, time.Since(d3start), 500*time.Millisecond, "the spent token must still gate the third dial")
	require.NoError(t, c3.Close())
}

// TestPacingSlotHeldDuringTokenWait (G3 part B, white-box): with
// {Concurrency:2, RatePerSecond:0.5} a request parked in limiter.Wait HOLDS
// its concurrency slot (len(sem)==1 for the whole park). Kills the
// acquire-order-swap mutant (token before slot → the parked request holds no
// slot) and the release-before-token-wait mutant (slot dropped during Wait).
// After cancel the slot is freed — the white-box len(sem)==0 checks below are
// the leak discriminator: with cap 2 a single leaked slot leaves the semaphore
// HALF full, so the follow-up dial still admits instantly and the timing
// alone cannot tell leak from no-leak.
func TestPacingSlotHeldDuringTokenWait(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 2, RatePerSecond: 0.5})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")

	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.NoError(t, c1.Close()) // spends the bucket's only token; next at ~2s

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	errCh := make(chan error, 1)
	go func() {
		_, _, err := r.Dial(ctx2, meta)
		errCh <- err
	}()
	// The second dial takes a slot, then parks in limiter.Wait (~2s away).
	require.Eventually(t, func() bool {
		g := exitGate(r, "in", "ob1")
		return g != nil && g.sem != nil && len(g.sem) == 1
	}, 2*time.Second, 5*time.Millisecond, "the parked request must hold its slot during the token wait")
	time.Sleep(60 * time.Millisecond)
	g := exitGate(r, "in", "ob1")
	require.Equal(t, 1, len(g.sem), "the slot must stay held for the whole park, not just transiently")

	cancel2()
	require.ErrorIs(t, <-errCh, errPacingCanceled)
	require.Eventually(t, func() bool { return len(g.sem) == 0 }, 2*time.Second, 5*time.Millisecond,
		"canceling the token wait must release the slot")

	// The freed slot must be reusable: the next dial goes STRAIGHT to the
	// token wait (the spent token still gates it) and fails fast on its own
	// short deadline. The fast-fail proves reusability, NOT leak-freedom —
	// cap 2 with one leaked slot still admits instantly; the len(sem)==0
	// checks above and below are what kill a cancel-leak mutant.
	ctx3, cancel3 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel3()
	start := time.Now()
	_, _, err = r.Dial(ctx3, meta)
	fast := time.Since(start)
	require.ErrorIs(t, err, errPacingTimeout)
	assert.Less(t, fast, 50*time.Millisecond, "the freed slot must admit the next dial into the token wait at once")
	require.Equal(t, 0, len(g.sem), "the failed token wait must release the slot again")
}

// --- N1–N8: inbound-wide total budgets (plan T11) ---

// TestPacingTotalConcurrencyAcrossExits (N1): TotalConcurrency 1 with NO
// per-exit knob bounds the aggregate across the pool: two parallel dials to
// different exits admit exactly one until it closes. Kills enforcing the
// total knob per-exit (each exit would get its own slot → both admit at once).
func TestPacingTotalConcurrencyAcrossExits(t *testing.T) {
	r, _ := totalPoolRouter(t, &config.PacingSpec{TotalConcurrency: 1})
	na := holdDials(t, unwrap(t, r, "a").(*fake.FakeOutbound))
	nb := holdDials(t, unwrap(t, r, "b").(*fake.FakeOutbound))
	tg := totalGate(r, "in")
	require.NotNil(t, tg, "a total-only spec must build the eager total gate")
	require.Equal(t, 1, cap(tg.sem))

	type result struct {
		conn net.Conn
		err  error
	}
	results := make(chan result, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 2; i++ {
		go func() {
			c, _, err := r.Dial(ctx, metaFor("in", "example.com", "80"))
			results <- result{c, err}
		}()
	}
	require.Eventually(t, func() bool { return na.Load()+nb.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, int64(1), na.Load()+nb.Load(), "the total cap must hold the second dial even on a FREE exit")
	require.Equal(t, 1, len(tg.sem))
	// Exactly one exit admitted; roundrobin gave the two dials different exits.
	require.True(t, (na.Load() == 1 && nb.Load() == 0) || (na.Load() == 0 && nb.Load() == 1),
		"one dial admitted on a, the other queued: na=%d nb=%d", na.Load(), nb.Load())

	r1 := <-results
	require.NoError(t, r1.err)
	require.NoError(t, r1.conn.Close())
	require.Eventually(t, func() bool { return na.Load()+nb.Load() == 2 }, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, int64(1), na.Load(), "after release BOTH exits must have served one dial each")
	assert.Equal(t, int64(1), nb.Load())
	r2 := <-results
	require.NoError(t, r2.err)
	require.NoError(t, r2.conn.Close())
	require.Eventually(t, func() bool { return len(tg.sem) == 0 }, 2*time.Second, 5*time.Millisecond)
}

// TestPacingTotalRateAcrossExits (N2): TotalRatePerSecond 50 spaces four
// sequential dials that ALTERNATE exits (roundrobin) by ~20ms each in
// aggregate. A per-exit-only enforcement would give each exit a fresh 50/s
// bucket: a,b admit instantly, then a,b both wait ~20ms — the two buckets
// refill CONCURRENTLY, so the mutant's aggregate is ~20ms (measured ~21ms),
// below the 55ms floor. The na/nb split proves both exits really rode (a
// single-exit run would let the per-exit mutant pass the timing too).
func TestPacingTotalRateAcrossExits(t *testing.T) {
	r, _ := totalPoolRouter(t, &config.PacingSpec{TotalRatePerSecond: 50})
	na := holdDials(t, unwrap(t, r, "a").(*fake.FakeOutbound))
	nb := holdDials(t, unwrap(t, r, "b").(*fake.FakeOutbound))
	meta := metaFor("in", "example.com", "80")
	start := time.Now()
	for i := 0; i < 4; i++ {
		c, _, err := r.Dial(context.Background(), meta)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	elapsed := time.Since(start)
	assert.GreaterOrEqual(t, elapsed, 55*time.Millisecond, "the total bucket must space the aggregate, not each exit independently")
	assert.LessOrEqual(t, elapsed, 250*time.Millisecond, "a hardcoded slower total rate must not pass")
	assert.Equal(t, int64(2), na.Load(), "roundrobin must alternate exits (a,b,a,b)")
	assert.Equal(t, int64(2), nb.Load())
}

// TestPacingTotalBothLevelsCompose (N3): {Concurrency:1, TotalConcurrency:2}
// admits two parallel requests on DIFFERENT exits (total 2), queues a third
// (total full), and still serializes two requests on the SAME exit (exit 1)
// even though the total gate has room. Kills dropping either level when the
// other is set.
func TestPacingTotalBothLevelsCompose(t *testing.T) {
	spec := &config.PacingSpec{Concurrency: 1, TotalConcurrency: 2}
	r, _ := testRouter(t,
		[]*config.OutboundSpec{
			{ID: "a", Protocol: "testdirect", Config: map[string]any{"id": "a"}},
			{ID: "b", Protocol: "testdirect", Config: map[string]any{"id": "b"}},
		},
		[]*config.Pool{{ID: "p1", OutboundIDs: []string{"a", "b"}, Selector: config.SelectorSpec{Type: "roundrobin"}}},
		nil,
		[]*config.Inbound{
			{ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
				Policy: config.InboundPolicy{PoolID: "p1"}, Pacing: spec},
			// inA pins exit "a" directly: two of its requests share ONE exit.
			{ID: "inA", Protocol: "http", Listen: "127.0.0.1:0",
				Policy: config.InboundPolicy{OutboundID: "a"}, Pacing: spec},
		},
	)
	na := holdDials(t, unwrap(t, r, "a").(*fake.FakeOutbound))
	nb := holdDials(t, unwrap(t, r, "b").(*fake.FakeOutbound))
	tg := totalGate(r, "in")
	require.NotNil(t, tg)

	// Deterministic roundrobin: dial1→a, dial2→b. Both admit (total 2, exit 1 each).
	c1, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return na.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	c2, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return nb.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, 2, len(tg.sem), "both levels admitted: the total gate holds two slots")

	// Third dial (→a) queues on the FULL total gate: the composed cap is
	// exactly 2, not 2 per exit. (Queueing onto a FREE exit is N1's proof.)
	ctx3, cancel3 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel3()
	_, _, err = r.Dial(ctx3, metaFor("in", "example.com", "80"))
	require.ErrorIs(t, err, errPacingTimeout)
	require.Equal(t, 2, len(tg.sem), "the refused dial must not leak a total slot")

	// Free b's exit slot; the next dial (→b) admits on the SECOND total slot
	// while c1 still lives — total 2 really composes with per-exit 1.
	require.NoError(t, c2.Close())
	ctx4, cancel4 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel4()
	c4, _, err := r.Dial(ctx4, metaFor("in", "example.com", "80"))
	require.NoError(t, err, "a freed exit slot plus total room must admit the next dial")
	require.Equal(t, 2, len(tg.sem), "c1 and c4 hold the two total slots concurrently")
	require.NoError(t, c1.Close())
	require.NoError(t, c4.Close())

	// Same-exit serialization via inA: the total gate (cap 2) admits BOTH,
	// but the per-exit cap 1 holds the second until the first closes.
	base := na.Load()
	d1, _, err := r.Dial(context.Background(), metaFor("inA", "example.com", "80"))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return na.Load() == base+1 }, 2*time.Second, 5*time.Millisecond)
	errCh := make(chan error, 1)
	go func() {
		c, _, err := r.Dial(context.Background(), metaFor("inA", "example.com", "80"))
		if err == nil {
			errCh <- c.Close()
			return
		}
		errCh <- err
	}()
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, base+1, na.Load(), "the exit cap must serialize same-exit requests despite total room")
	tgA := totalGate(r, "inA")
	require.NotNil(t, tgA)
	require.Equal(t, 2, len(tgA.sem), "the parked same-exit request still holds its TOTAL slot")
	gA := exitGate(r, "inA", "a")
	require.NotNil(t, gA)
	require.Equal(t, 1, len(gA.sem), "the exit semaphore stays full while the second request queues")

	require.NoError(t, d1.Close())
	select {
	case err := <-errCh:
		require.NoError(t, err, "the queued same-exit dial must admit after Close")
	case <-time.After(2 * time.Second):
		t.Fatal("the queued same-exit dial never admitted")
	}
	require.Equal(t, base+2, na.Load())
}

// TestPacingTotalSlotHeldDuringTokenWait (N4, white-box): {TotalConcurrency:1,
// TotalRatePerSecond:0.5} — the second dial parks in the TOTAL limiter.Wait
// holding the total slot (len(total.sem)==1); a third dial with a short
// deadline fails pacing_timeout (same slug as per-exit waits, T7); canceling
// the parked dial frees the slot. Kills total acquire-order swap and
// release-before-total-token-wait mutants.
func TestPacingTotalSlotHeldDuringTokenWait(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1, TotalRatePerSecond: 0.5})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.NoError(t, c1.Close()) // spends the total bucket's only token; next at ~2s
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	require.Equal(t, 0, len(tg.sem))

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	errCh := make(chan error, 1)
	go func() {
		_, _, err := r.Dial(ctx2, meta)
		errCh <- err
	}()
	require.Eventually(t, func() bool { return len(tg.sem) == 1 }, 2*time.Second, 5*time.Millisecond,
		"the parked request must hold the TOTAL slot during the total token wait")
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, 1, len(tg.sem), "the total slot must stay held for the whole park")

	ctx3, cancel3 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel3()
	_, _, err = r.Dial(ctx3, meta)
	require.ErrorIs(t, err, errPacingTimeout, "the total slot held by the parked dial must refuse the third")
	require.Eventually(t, func() bool {
		rows, rerr := r.metrics.Recent(5)
		return rerr == nil && len(rows) > 0 && rows[0].Reason == reasonPacingTimeout
	}, 2*time.Second, 10*time.Millisecond, "total-level waits keep the pacing_timeout slug (T7)")
	require.Equal(t, 1, len(tg.sem), "the refused third dial must not leak or steal the slot")

	cancel2()
	require.ErrorIs(t, <-errCh, errPacingCanceled)
	require.Eventually(t, func() bool { return len(tg.sem) == 0 }, 2*time.Second, 5*time.Millisecond,
		"canceling the total token wait must release the total slot")
}

// TestPacingTotalReleaseOnClose (N5): Close releases the total slot (double
// Close idempotent), and the refusal carries the pacing_timeout slug.
func TestPacingTotalReleaseOnClose(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	require.Equal(t, 1, len(tg.sem))

	ctx2, cancel2 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout)
	require.Eventually(t, func() bool {
		rows, rerr := r.metrics.Recent(5)
		return rerr == nil && len(rows) > 0 && rows[0].Reason == reasonPacingTimeout
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, c1.Close())
	require.NoError(t, c1.Close()) // idempotent composed release
	require.Equal(t, 0, len(tg.sem), "double Close must not over-release the total semaphore")

	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	c2, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err, "Close must free the total slot for the next dial")
	require.NoError(t, c2.Close())
	require.Equal(t, 0, len(tg.sem))
}

// TestPacingTotalDialErrorReleases (N5): a last-hop dial error AFTER total
// admission releases the total slot synchronously, so the next request is not
// stuck behind a dead one.
func TestPacingTotalDialErrorReleases(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	meta := metaFor("in", "example.com", "80")
	f.DialErr = errors.New("boom")
	_, _, err := r.Dial(context.Background(), meta)
	require.Error(t, err)
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	require.Equal(t, 0, len(tg.sem), "the dial error path must release the total slot")
	f.DialErr = nil

	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	c, _, err := r.Dial(ctx2, meta)
	require.NoError(t, err)
	require.NoError(t, c.Close())
}

// TestPacingTotalWaitCanceledReleases (N5): a pre-canceled dial against a FULL
// total gate yields pacing_canceled without touching the held slot; after the
// holder closes, the next dial admits (no leak from the canceled waiter).
func TestPacingTotalWaitCanceledReleases(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	held, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	defer held.Close()
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	require.Equal(t, 1, len(tg.sem), "held-slot precondition: the canceled dial must face a FULL semaphore")

	ctx2, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingCanceled)
	require.Eventually(t, func() bool {
		rows, rerr := r.metrics.Recent(5)
		return rerr == nil && len(rows) > 0 && rows[0].Reason == reasonPacingCanceled
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, len(tg.sem), "the canceled waiter must neither take nor drop the held slot")

	require.NoError(t, held.Close())
	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	c3, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err)
	require.NoError(t, c3.Close())
	require.Equal(t, 0, len(tg.sem))
}

// TestPacingTotalRebuildPreservesGate (N6): an equal-spec rebuild (fresh
// inbound copy — published specs are immutable, never mutated in place) keeps
// the SAME pacer and total gate, so the spent 1/s total token is still spent;
// a changed total spec builds a fresh gate that admits at once.
func TestPacingTotalRebuildPreservesGate(t *testing.T) {
	r, cfg := pacingRouter(t, &config.PacingSpec{TotalRatePerSecond: 1})
	meta := metaFor("in", "example.com", "80")
	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.NoError(t, c1.Close()) // consumes the total bucket's only token

	r.mu.RLock()
	before := r.pacing["in"]
	r.mu.RUnlock()
	require.NotNil(t, before)
	require.NotNil(t, before.total)

	cfg.SetInbound(&config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
		Pacing: &config.PacingSpec{TotalRatePerSecond: 1},
	})
	r.Rebuild()
	r.mu.RLock()
	after := r.pacing["in"]
	r.mu.RUnlock()
	assert.Same(t, before, after, "equal-spec rebuild must keep the pacer")
	assert.Same(t, before.total, after.total, "equal-spec rebuild must keep the total gate's token state")

	ctx2, cancel2 := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout, "the spent TOTAL token must still be spent after an equal-spec rebuild")

	// Changed total spec: a fresh gate with total burst 5 admits immediately.
	cfg.SetInbound(&config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
		Pacing: &config.PacingSpec{TotalRatePerSecond: 1, TotalBurst: 5},
	})
	r.Rebuild()
	r.mu.RLock()
	fresh := r.pacing["in"]
	r.mu.RUnlock()
	assert.NotSame(t, before, fresh, "a changed total spec must build a fresh pacer")
	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	start := time.Now()
	c3, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 250*time.Millisecond, "the fresh total bucket starts full")
	require.NoError(t, c3.Close())
}

// TestPacingTotalOnlyActive (N7): {TotalConcurrency:1} ALONE builds a pacer
// and gates dispatch (T3); the per-exit gate stays unlimited.
func TestPacingTotalOnlyActive(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1})
	r.mu.RLock()
	n := len(r.pacing)
	r.mu.RUnlock()
	require.Equal(t, 1, n, "a total-only spec must build a pacer")
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	assert.Nil(t, tg.limiter, "no total rate → no total limiter")

	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	meta := metaFor("in", "example.com", "80")
	c1, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	g := exitGate(r, "in", "ob1")
	require.NotNil(t, g)
	assert.Nil(t, g.sem, "the per-exit gate stays unlimited when only the total knob is set")

	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, meta)
	require.ErrorIs(t, err, errPacingTimeout, "the total cap alone must gate dispatch")
	require.NoError(t, c1.Close())
	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	c3, _, err := r.Dial(ctx3, meta)
	require.NoError(t, err)
	require.NoError(t, c3.Close())
}

// TestPacingTotalBurstAloneInert (N7): {TotalBurst:5} without a total rate
// paces nothing — no pacer is built and dispatch is untouched (mirrors Burst).
func TestPacingTotalBurstAloneInert(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalBurst: 5})
	r.mu.RLock()
	n := len(r.pacing)
	r.mu.RUnlock()
	assert.Equal(t, 0, n, "total burst alone must stay inert")
	start := time.Now()
	c, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.Less(t, time.Since(start), 40*time.Millisecond)
}

// TestPacingTotalProbesBypass (N8): with the only total slot occupied (and a
// per-exit delay set), a probe-shaped dial (empty InboundID) rides unpaced —
// while a real inbound dial still fails against the occupied cap, proving the
// bypass is the probe seam and not a missing gate.
func TestPacingTotalProbesBypass(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1, DelayMeanMs: 80})
	f := unwrap(t, r, "ob1").(*fake.FakeOutbound)
	holdDials(t, f)
	held, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	require.NoError(t, err)
	defer held.Close()
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	require.Equal(t, 1, len(tg.sem), "the total cap must be occupied for the bypass proof")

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
	assert.Less(t, time.Since(start), 40*time.Millisecond, "probe dials must bypass BOTH pacing levels")

	// Two-sided: a real inbound dial is still refused by the occupied total cap.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	_, _, err = r.Dial(ctx2, metaFor("in", "example.com", "80"))
	require.ErrorIs(t, err, errPacingTimeout, "the gate must still hold real traffic while probes bypass it")
}

// TestPacingTotalReleasedOnExitFailure (N11): a dial that already took a
// TOTAL slot but is then refused by the per-exit gate must roll the total
// admission back. {Concurrency:1, TotalConcurrency:2}: conn A holds one total
// slot and the only exit slot; dial B passes the total gate (room for two)
// and times out on the FULL exit semaphore. Exactly ONE total slot must
// remain held (A's) — a leaked ghost slot permanently starves the inbound
// once the cap fills. Kills deleting the totalRelease-on-exit-failure branch
// in inboundPacer.acquire (pacing.go), which no other test exercises: N3's
// refused dial fails at the TOTAL level, never reaching the exit gate.
func TestPacingTotalReleasedOnExitFailure(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{Concurrency: 1, TotalConcurrency: 2})
	n := holdDials(t, unwrap(t, r, "ob1").(*fake.FakeOutbound))
	meta := metaFor("in", "example.com", "80")
	cA, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return n.Load() == 1 }, 2*time.Second, 5*time.Millisecond)
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	g := exitGate(r, "in", "ob1")
	require.NotNil(t, g)
	require.Equal(t, 1, len(tg.sem), "A holds one total slot")
	require.Equal(t, 1, len(g.sem), "A holds the only exit slot")

	// B rides past the total gate and dies on the full exit semaphore.
	ctxB, cancelB := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelB()
	_, _, err = r.Dial(ctxB, meta)
	require.ErrorIs(t, err, errPacingTimeout)
	assert.Equal(t, 1, len(tg.sem), "the exit-level failure must roll back B's total admission")
	assert.Equal(t, 1, len(g.sem), "A still holds the exit slot")
	assert.Equal(t, int64(1), n.Load(), "B never reached the exit dial")

	// Two-sided: the rollback must not over-release A's slot. A second short
	// dial still fails (exit full) and still leaves exactly one total slot.
	ctxD, cancelD := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelD()
	_, _, err = r.Dial(ctxD, meta)
	require.ErrorIs(t, err, errPacingTimeout)
	assert.Equal(t, 1, len(tg.sem), "repeated exit failures must neither leak nor over-release total slots")

	// After A closes, both levels admit again: the rolled-back slot is reusable.
	require.NoError(t, cA.Close())
	cC, _, err := r.Dial(context.Background(), meta)
	require.NoError(t, err, "the rolled-back total slot plus the freed exit slot must admit the next dial")
	require.NoError(t, cC.Close())
	require.Eventually(t, func() bool { return len(tg.sem) == 0 }, 2*time.Second, 5*time.Millisecond)
}

// TestPacingTotalBurstRuntime (N12): total burst 3 at 50/s admits the first
// three dials immediately even though they alternate exits (ONE shared
// bucket), and the fourth waits for the ~20ms refill. Kills the
// hardcoded-total-burst-1 mutant: dial 2 would wait ~20ms and push the
// first-three window past 30ms. N6's changed-spec leg cannot kill it — one
// dial on a freshly rebuilt bucket is immediate for burst 1 or 5 alike.
// The 4th-dial floor is measured from start (refill anchors to the FIRST
// consumption), not from burst-end — see G1's comment for the flake that
// subtraction would introduce.
func TestPacingTotalBurstRuntime(t *testing.T) {
	r, _ := totalPoolRouter(t, &config.PacingSpec{TotalRatePerSecond: 50, TotalBurst: 3})
	na := holdDials(t, unwrap(t, r, "a").(*fake.FakeOutbound))
	nb := holdDials(t, unwrap(t, r, "b").(*fake.FakeOutbound))
	meta := metaFor("in", "example.com", "80")
	start := time.Now()
	for i := 0; i < 3; i++ {
		c, _, err := r.Dial(context.Background(), meta)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	}
	burst := time.Since(start)
	assert.Less(t, burst, 30*time.Millisecond, "total burst 3 must admit the first three dials immediately")

	c4, _, err := r.Dial(context.Background(), meta)
	fourth := time.Since(start)
	require.NoError(t, err)
	require.NoError(t, c4.Close())
	assert.GreaterOrEqual(t, fourth, 15*time.Millisecond, "the 4th dial must wait for the 50/s total refill (~20ms after the FIRST dial)")
	assert.Less(t, fourth, 250*time.Millisecond, "the refill must not be slower than the configured total rate")
	assert.Equal(t, int64(2), na.Load(), "roundrobin must alternate exits (a,b,a,b)")
	assert.Equal(t, int64(2), nb.Load())
}

// TestPacingTotalDelayAppliedOnce (N13): the Gaussian delay lives ONLY on the
// per-exit gate (plan T2). With {TotalConcurrency:1, DelayMeanMs:80} (stddev 0
// → constant draw) one dial must wait ~80ms ONCE: the [75ms, 140ms) window
// kills the delay-inheritance mutant (total gate copies the delay knobs →
// ~160ms, above it) and a delay-drop mutant (~0ms, below it). N8 cannot kill
// inheritance: its probe bypasses both levels and its real dial is refused
// before any delay runs.
func TestPacingTotalDelayAppliedOnce(t *testing.T) {
	r, _ := pacingRouter(t, &config.PacingSpec{TotalConcurrency: 1, DelayMeanMs: 80})
	holdDials(t, unwrap(t, r, "ob1").(*fake.FakeOutbound))
	tg := totalGate(r, "in")
	require.NotNil(t, tg)
	assert.Zero(t, tg.mean, "the total gate must carry no delay knobs")
	assert.Zero(t, tg.stddev)
	assert.Zero(t, tg.max)

	start := time.Now()
	c, _, err := r.Dial(context.Background(), metaFor("in", "example.com", "80"))
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.NoError(t, c.Close())
	assert.GreaterOrEqual(t, elapsed, 75*time.Millisecond, "the configured 80ms delay must run once")
	assert.Less(t, elapsed, 140*time.Millisecond, "the delay must not run at BOTH levels (~160ms)")
}