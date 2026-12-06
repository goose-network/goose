package router

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core/fake"
	"github.com/goose-network/goose/internal/metrics"
	"github.com/goose-network/goose/internal/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- helpers for chain-route sticky tests (plan §7a) ---

// dialChainAs dials through the inbound as the given user and returns the FULL
// ordered hop-ID chain. dialAs returns only chain[0] — the PREFIX for a chain
// route — which would make every last-hop assertion vacuous. On error the
// partial chain Dial produced is returned alongside the error (so a test can
// see which hops were selected/dialed before the failure).
func dialChainAs(t *testing.T, r *Router, inboundID, user string) ([]string, error) {
	t.Helper()
	meta := metaFor(inboundID, "example.com", "80")
	meta.User = user
	conn, chain, err := r.Dial(context.Background(), meta)
	if conn != nil {
		conn.Close()
	}
	if err != nil {
		return chain, err
	}
	require.NotEmpty(t, chain)
	return chain, nil
}

// stickyChainInbound builds a session inbound whose default policy routes
// through chainID (the chain-route analogue of stickyInbound). Users carry no
// per-user policy unless the test sets one.
func stickyChainInbound(id, chainID string, exclusive bool, users ...string) *config.Inbound {
	in := stickyInbound(id, "", exclusive, users...)
	in.Policy = config.InboundPolicy{ChainID: chainID}
	return in
}

// chainFront builds a testdirect front outbound spec with a server address, so
// a multi-layer chain has a real first hop to dial toward.
func chainFront(id string) *config.OutboundSpec {
	return memberOutbound(id, "testdirect", id+".example:1080")
}

// lastLayerSelector recovers the built named chain's last layer selector under
// the read lock, for the non-leak assertions (the shared backing must survive
// sticky pin installation untouched).
func lastLayerSelector(t *testing.T, r *Router, chainID string) *poolSelector {
	t.Helper()
	r.mu.RLock()
	defer r.mu.RUnlock()
	ch, ok := r.chains[chainID]
	require.True(t, ok, "chain %s must be built", chainID)
	require.NotEmpty(t, ch)
	ps, ok := ch[len(ch)-1].Selector.(*poolSelector)
	require.True(t, ok, "last layer must remain a poolSelector, got %T", ch[len(ch)-1].Selector)
	return ps
}

// bindingOf reads the full durable assignment of one scope (OutboundID +
// AssignedAt), for shape-switch survival assertions.
func bindingOf(t *testing.T, r *Router, inboundID, user string) (string, time.Time) {
	t.Helper()
	v, ok := r.StickySessions(inboundID)
	require.True(t, ok)
	for _, a := range v.Assignments {
		if a.User == user {
			return a.OutboundID, a.AssignedAt
		}
	}
	return "", time.Time{}
}

// --- 1. last layer pinned, prefix rides ahead ---

// TestStickyChainLastLayerPinned: a chain [f1, pool(3)] with three exclusive
// users pins the LAST layer to one pool member per user while the prefix f1
// rides ahead unchanged. Pins are distinct, in the pool, and stable across
// repeated dials; the view carries three assignments and nobody unassigned.
func TestStickyChainLastLayerPinned(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2", "user3")})
	t.Cleanup(r.Close)

	seen := map[string]string{}
	for _, u := range []string{"user1", "user2", "user3"} {
		chain, err := dialChainAs(t, r, "in", u)
		require.NoError(t, err, u)
		require.Len(t, chain, 2, "chain route must keep both layers: %v", chain)
		assert.Equal(t, "f1", chain[0], "prefix rides ahead unchanged")
		assert.Contains(t, []string{"ob1", "ob2", "ob3"}, chain[1], "exit pin must be a pool member")
		seen[u] = chain[1]
	}
	assert.Len(t, map[string]bool{seen["user1"]: true, seen["user2"]: true, seen["user3"]: true}, 3,
		"exclusive distribution must give every user a distinct exit: %v", seen)

	// Repeated requests stick to the same full chain.
	for i := 0; i < 3; i++ {
		for u, pin := range seen {
			chain, err := dialChainAs(t, r, "in", u)
			require.NoError(t, err)
			assert.Equal(t, []string{"f1", pin}, chain, "%s must stick to its pinned exit", u)
		}
	}
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Len(t, v.Assignments, 3)
	assert.Empty(t, v.Unassigned)
	for u, pin := range seen {
		assert.Equal(t, pin, assignedTo(t, r, "in", u), "view agrees with dispatch for %s", u)
	}
}

// --- 2. prefix rotates, pinned exit constant, no shared-backing leak ---

// TestStickyChainPrefixRotatesAndNoLeak: the front pool keeps per-request
// rotation for the sticky user (chain[0] covers BOTH fronts) while the exit
// stays pinned. Installing the pin must NOT mutate the built named chain's
// shared backing: r.chains["c"] last layer is still a 3-member poolSelector
// with a non-fixed inner selector, and a second NON-sticky inbound on the same
// chain rotates over all three exits.
func TestStickyChainPrefixRotatesAndNoLeak(t *testing.T) {
	obs := []*config.OutboundSpec{chainFront("f1"), chainFront("f2")}
	obs = append(obs, stickyOutbounds(3)...)
	fronts := &config.Pool{ID: "fp", OutboundIDs: []string{"f1", "f2"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	r, _ := testRouter(t, obs,
		[]*config.Pool{fronts, stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"fp", "p"}}},
		[]*config.Inbound{
			stickyChainInbound("in", "c", true, "user1"),
			inboundOnChain("plain", "c"), // NON-sticky, same chain
		})
	t.Cleanup(r.Close)

	pin := assignedTo(t, r, "in", "user1")
	require.NotEmpty(t, pin)
	frontsSeen := map[string]bool{}
	for i := 0; i < 6; i++ {
		chain, err := dialChainAs(t, r, "in", "user1")
		require.NoError(t, err)
		require.Len(t, chain, 2)
		frontsSeen[chain[0]] = true
		assert.Equal(t, pin, chain[1], "exit must stay pinned across dials")
	}
	assert.True(t, frontsSeen["f1"] && frontsSeen["f2"],
		"prefix must rotate over BOTH fronts, saw %v", frontsSeen)

	// Non-leak: the built chain's last layer is untouched by pin installation.
	ps := lastLayerSelector(t, r, "c")
	assert.Len(t, ps.pool, 3, "built exit pool must still carry all 3 members")
	_, isFixed := ps.Selector.(*fixedSelector)
	assert.False(t, isFixed, "built exit selector must NOT be a fixed pin (shared-backing leak)")
	_, isDeny := ps.Selector.(denySelector)
	assert.False(t, isDeny, "built exit selector must NOT be a deny selector")

	// The non-sticky inbound rotates over ALL three exits (RoundRobin counters
	// are per-epoch instances, unaffected by the sticky pin).
	exitsSeen := map[string]bool{}
	for i := 0; i < 6; i++ {
		chain, err := dialChainAs(t, r, "plain", "")
		require.NoError(t, err)
		require.Len(t, chain, 2)
		exitsSeen[chain[1]] = true
	}
	assert.Len(t, exitsSeen, 3, "non-sticky inbound must rotate over all 3 exits, saw %v", exitsSeen)
}

// --- 3. exclusive exhaustion: whole-route deny, no front dial ---

// TestStickyChainExclusiveExhaustion: more users than exit members under
// exclusive distribution — the extra user gets the whole-route session deny
// (errSessionUnassigned), appears in view.Unassigned, and burns NO front dial
// (the deny replaces the entire route, not prefix+deny-last).
func TestStickyChainExclusiveExhaustion(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(2)...)
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 2)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2", "user3")})
	t.Cleanup(r.Close)

	frontDials := holdDials(t, unwrap(t, r, "f1").(*fake.FakeOutbound))
	_, err := dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	_, err = dialChainAs(t, r, "in", "user2")
	require.NoError(t, err)
	before := frontDials.Load()

	_, err = dialChainAs(t, r, "in", "user3")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "want session deny, got %v", err)
	assert.Equal(t, before, frontDials.Load(), "denied user must burn NO front dial (whole-route deny)")

	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Contains(t, v.Unassigned, "user3")
	assert.Len(t, v.Assignments, 2)
}

// TestStickyChainDenyBeatsUnreachablePrefix proves the deny REPLACES the whole
// route instead of riding behind the prefix (prefix+deny-last). dialLayers
// completes ALL layer selection before any dial fires, so with a healthy
// prefix even prefix+deny-last yields errSessionUnassigned with zero front
// dials — that shape alone cannot discriminate (test 3 covers it). The
// discriminating scenario is a DENIED user whose prefix is unreachable or
// filter-excluded: under prefix+deny-last the layer-0 gate error would MASK
// errSessionUnassigned. The installed deny route must be a single layer and
// must fire the session reason before any layer selection.
func TestStickyChainDenyBeatsUnreachablePrefix(t *testing.T) {
	// newFixture: chain [f1(testdirect), p(2)], 3 exclusive users — user3
	// exhausts the exit pool and is denied. frontFilters ride the inbound
	// policy; exitProto keeps the exits admissible under those filters while
	// the testdirect front is excluded.
	newFixture := func(t *testing.T, frontFilters []config.FilterSpec, exitProto string) (*Router, *metrics.Store) {
		t.Helper()
		obs := []*config.OutboundSpec{
			chainFront("f1"),
			{ID: "ob1", Protocol: exitProto, Config: map[string]any{"id": "ob1"}},
			{ID: "ob2", Protocol: exitProto, Config: map[string]any{"id": "ob2"}},
		}
		in := stickyChainInbound("in", "c", true, "user1", "user2", "user3")
		in.Policy.Filters = frontFilters
		r, _, ms, _ := testRouterMS(t, obs,
			[]*config.Pool{stickyPool("p", 2)},
			[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
			[]*config.Inbound{in})
		t.Cleanup(r.Close)
		// user1/user2 exhaust the pool; user3 holds the deny route.
		require.NotEmpty(t, assignedTo(t, r, "in", "user1"))
		require.NotEmpty(t, assignedTo(t, r, "in", "user2"))
		require.Empty(t, assignedTo(t, r, "in", "user3"))
		return r, ms
	}
	assertWholeRouteDeny := func(t *testing.T, r *Router) {
		t.Helper()
		// The installed deny route is ONE layer — the standalone
		// sessionDenyChain, never prefix+deny-last.
		r.mu.RLock()
		denyRoute := r.policy.inbounds["in"].userRoutes["user3"]
		r.mu.RUnlock()
		require.Len(t, denyRoute, 1, "whole-route deny replaces the route with a single deny layer")

		frontDials := holdDials(t, unwrap(t, r, "f1").(*fake.FakeOutbound))
		chain, err := dialChainAs(t, r, "in", "user3")
		require.Error(t, err)
		assert.True(t, errors.Is(err, errSessionUnassigned),
			"whole-route deny must fire before any layer selection, got %v", err)
		assert.Empty(t, chain, "no hop may be selected for a denied scope")
		assert.Equal(t, int64(0), frontDials.Load(), "denied user must burn NO front dial")
	}

	t.Run("unreachable front", func(t *testing.T) {
		r, ms := newFixture(t, nil, "testdirect")
		// The prefix hop is measured unreachable: under prefix+deny-last
		// the layer-0 reachability gate would fail BEFORE the deny layer is
		// consulted, masking errSessionUnassigned.
		seedProbeVerdict(t, ms, "f1", false, time.Now())
		assertWholeRouteDeny(t, r)
	})

	t.Run("filter-excluded front", func(t *testing.T) {
		// The policy admits only testchain: the testdirect front f1 is
		// excluded at layer 0 (the testchain exits stay admissible, so
		// user1/user2 place normally and only user3 is denied). Under
		// prefix+deny-last the layer-0 filter gate would mask
		// errSessionUnassigned.
		r, _ := newFixture(t, []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testchain"}}}}, "testchain")
		assertWholeRouteDeny(t, r)
	})
}

// --- 4. empty exit pool: participates, denies with the session reason ---

// TestStickyChainEmptyLastPool: a chain whose last layer is a pool that exists
// but built ZERO members still participates as a scope and denies with
// errSessionUnassigned — not the generic "empty pool" dispatch error.
func TestStickyChainEmptyLastPool(t *testing.T) {
	obs := []*config.OutboundSpec{chainFront("f1")}
	emptyPool := &config.Pool{ID: "p", OutboundIDs: []string{"no-such-outbound"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	r, _ := testRouter(t, obs,
		[]*config.Pool{emptyPool},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1")})
	t.Cleanup(r.Close)

	frontDials := holdDials(t, unwrap(t, r, "f1").(*fake.FakeOutbound))
	_, err := dialChainAs(t, r, "in", "user1")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "want session deny, got %v", err)
	assert.Equal(t, int64(0), frontDials.Load(), "empty exit pool denies the whole route, no front dial")
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Contains(t, v.Unassigned, "user1")
}

// --- 5. fixed-exit chain: static + reserved under exclusive ---

// TestStickyChainFixedExitStaticAndReserved: user A's per-user chain ends in a
// fixed outbound pin (static, no binding, reserved); user B inherits a
// pool-exit chain and never receives A's reserved exit.
func TestStickyChainFixedExitStaticAndReserved(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	in := stickyChainInbound("in", "c", true, "A", "B")
	in.Users[0].Policy = &config.InboundPolicy{ChainID: "cA"} // [f1, ob1] fixed exit
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{
			{ID: "c", Layers: []string{"f1", "p"}},
			{ID: "cA", Layers: []string{"f1", "ob1"}},
		},
		[]*config.Inbound{in})
	t.Cleanup(r.Close)

	// A: static fixed-exit chain, no binding, rides [f1, ob1] every time.
	assert.Empty(t, assignedTo(t, r, "in", "A"), "fixed-exit chain binds nothing")
	for i := 0; i < 3; i++ {
		chain, err := dialChainAs(t, r, "in", "A")
		require.NoError(t, err)
		assert.Equal(t, []string{"f1", "ob1"}, chain, "A keeps its operator-chosen static exit")
	}
	// B: distributed over the pool, never the reserved ob1.
	bPin := assignedTo(t, r, "in", "B")
	require.NotEmpty(t, bPin)
	assert.NotEqual(t, "ob1", bPin, "B must not ride A's reserved fixed exit")
	chain, err := dialChainAs(t, r, "in", "B")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", bPin}, chain)
}

// --- 6. unresolved chain falls through per resolveRoute precedence ---

// TestStickyChainUnresolvedFallsThrough: chain_id "ghost" + policy.pool_id set
// → the chain does not resolve, the pool wins, and the scope participates as a
// plain single-layer pool pin. A chain-only policy that resolves to nothing
// still fails closed (existing behavior preserved).
func TestStickyChainUnresolvedFallsThrough(t *testing.T) {
	in := stickyInbound("in", "p", true, "user1")
	in.Policy = config.InboundPolicy{ChainID: "ghost", PoolID: "p"}
	bad := stickyInbound("bad", "", true, "user2")
	bad.Policy = config.InboundPolicy{ChainID: "ghost"}
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{in, bad})
	t.Cleanup(r.Close)

	chain, err := dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	require.Len(t, chain, 1, "unresolved chain falls through to a single-layer pool pin")
	assert.Contains(t, []string{"ob1", "ob2", "ob3"}, chain[0])
	assert.Equal(t, chain[0], assignedTo(t, r, "in", "user1"))

	_, err = dialChainAs(t, r, "bad", "user2")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "unresolved chain with no fallback must deny, got %v", err)
}

// --- 7. path-pool chain layer: whole chain skipped, falls through ---

// TestStickyChainPathPoolLayerSkipped: a chain layer referencing a path-pool
// (a pool with ChainIDs) makes rebuild skip the WHOLE chain; the policy then
// falls through to its pool route per precedence. (TestStickyChainMemberPool in
// sticky_test.go covers the path-pool-as-route case and must pass unchanged.)
func TestStickyChainPathPoolLayerSkipped(t *testing.T) {
	pp := &config.Pool{ID: "pp", OutboundIDs: []string{"ob1"}, ChainIDs: []string{"hop"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	in := stickyInbound("in", "p", true, "user1", "user2")
	in.Policy = config.InboundPolicy{ChainID: "c", PoolID: "p"}
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{pp, stickyPool("p", 3)},
		[]*config.ChainSpec{
			{ID: "hop", Layers: []string{"ob2"}},
			{ID: "c", Layers: []string{"pp"}}, // references a path-pool → skipped whole
		},
		[]*config.Inbound{in})
	t.Cleanup(r.Close)

	r.mu.RLock()
	_, built := r.chains["c"]
	r.mu.RUnlock()
	assert.False(t, built, "a chain referencing a path-pool must be skipped whole")

	seen := map[string]string{}
	for _, u := range []string{"user1", "user2"} {
		chain, err := dialChainAs(t, r, "in", u)
		require.NoError(t, err)
		require.Len(t, chain, 1, "falls through to the single-layer pool route")
		assert.Contains(t, []string{"ob1", "ob2", "ob3"}, chain[0])
		seen[u] = chain[0]
	}
	assert.NotEqual(t, seen["user1"], seen["user2"], "exclusive isolation over the fall-through pool")
}

// --- 8. dangling trailing refs: backwards spec replay ---

// TestStickyChainDanglingLastRef: unknown trailing spec refs are skipped by
// build keeping order, so the last BUILT layer is the last RESOLVING ref.
// ["f1","p","ghost"] pins over p (backwards replay, never spec.Layers[last]).
// ["f1","ghost"] builds a single fixed layer → static, no binding, f1 reserved.
func TestStickyChainDanglingLastRef(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	pf := &config.Pool{ID: "pf", OutboundIDs: []string{"f1", "ob1", "ob2"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	fix := stickyInbound("fix", "pf", true, "A", "B")
	fix.Users[0].Policy = &config.InboundPolicy{ChainID: "c2"} // [f1, ghost] → built [f1]
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3), pf},
		[]*config.ChainSpec{
			{ID: "c", Layers: []string{"f1", "p", "ghost"}},
			{ID: "c2", Layers: []string{"f1", "ghost"}},
		},
		[]*config.Inbound{
			stickyChainInbound("dang", "c", true, "u1", "u2"),
			fix,
		})
	t.Cleanup(r.Close)

	// Dangling pool exit: pins over p, prefix f1 rides ahead.
	seen := map[string]string{}
	for _, u := range []string{"u1", "u2"} {
		chain, err := dialChainAs(t, r, "dang", u)
		require.NoError(t, err)
		require.Len(t, chain, 2, "ghost trailing ref skipped, built [f1, p]")
		assert.Equal(t, "f1", chain[0])
		assert.Contains(t, []string{"ob1", "ob2", "ob3"}, chain[1])
		seen[u] = chain[1]
	}
	assert.NotEqual(t, seen["u1"], seen["u2"])

	// Dangling fixed exit: built [f1] single layer → static, f1 reserved.
	assert.Empty(t, assignedTo(t, r, "fix", "A"), "single fixed layer binds nothing")
	chain, err := dialChainAs(t, r, "fix", "A")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1"}, chain, "A rides the single built fixed layer")
	bPin := assignedTo(t, r, "fix", "B")
	require.NotEmpty(t, bPin)
	assert.NotEqual(t, "f1", bPin, "B must not ride A's reserved fixed exit f1")
}

// --- 9. single-layer chain == pool pin ---

// TestStickyChainSingleLayerPool: a chain [pool] only produces a pin
// byte-identical in shape to a pool-route pin (chain len 1, same filters,
// single-member poolSelector wrapping a fixedSelector), and the layer-0
// reachability gate applies exactly as for pool pins.
func TestStickyChainSingleLayerPool(t *testing.T) {
	pool := stickyPool("p", 3)
	pool.Filters = []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testdirect"}}}}
	chainIn := stickyChainInbound("chain", "c", true, "user1")
	poolIn := stickyInbound("pool", "p", true, "user1")
	r, _, ms, _ := testRouterMS(t, stickyOutbounds(3),
		[]*config.Pool{pool},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"p"}}},
		[]*config.Inbound{chainIn, poolIn})
	t.Cleanup(r.Close)

	chainRoute, err := dialChainAs(t, r, "chain", "user1")
	require.NoError(t, err)
	require.Len(t, chainRoute, 1, "single-layer chain pin is one layer")
	poolRoute, err := dialChainAs(t, r, "pool", "user1")
	require.NoError(t, err)
	require.Len(t, poolRoute, 1)

	// Compare the installed route shapes under the lock.
	r.mu.RLock()
	cRoute := r.policy.inbounds["chain"].userRoutes["user1"]
	pRoute := r.policy.inbounds["pool"].userRoutes["user1"]
	r.mu.RUnlock()
	require.Len(t, cRoute, 1)
	require.Len(t, pRoute, 1)
	require.Len(t, cRoute[0].Filters, len(pRoute[0].Filters), "same filters on the pinned layer")
	for i := range cRoute[0].Filters {
		assert.Equal(t, pRoute[0].Filters[i].Name(), cRoute[0].Filters[i].Name())
	}
	cps, ok := cRoute[0].Selector.(*poolSelector)
	require.True(t, ok)
	assert.Len(t, cps.pool, 1, "single-member pin pool")
	_, fixed := cps.Selector.(*fixedSelector)
	assert.True(t, fixed, "pin wraps a fixedSelector")

	// Layer-0 reachability gate applies to the single-layer chain pin.
	mine := assignedTo(t, r, "chain", "user1")
	seedProbeVerdict(t, ms, mine, false, time.Now())
	_, err = dialChainAs(t, r, "chain", "user1")
	require.Error(t, err, "unreachable single-layer pin must fail at the layer-0 gate")
	assert.Contains(t, err.Error(), "layer 0 no reachable outbound")
	assert.Equal(t, mine, assignedTo(t, r, "chain", "user1"), "binding must not move")
}

// --- 10. filter-excluded binding: keep, fail closed, no move ---

// TestStickyChainFilterExcludedFailsClosedNoMove: a KEPT chain binding whose
// exit turns filter-excluded keeps its pin and fails closed at dispatch (not a
// session deny, not a re-placement). New placements skip the excluded member.
func TestStickyChainFilterExcludedFailsClosedNoMove(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, cfg := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2")})
	t.Cleanup(r.Close)

	mine := assignedTo(t, r, "in", "user1")
	require.NotEmpty(t, mine)
	other := assignedTo(t, r, "in", "user2")
	// Turn user1's exit inadmissible: flip its protocol, republish the pool
	// admitting testdirect only. Raw membership unchanged → binding survives.
	for _, o := range stickyOutbounds(3) {
		if o.ID == mine {
			o.Protocol = "testchain"
		}
		cfg.SetOutbound(o)
	}
	pool := stickyPool("p", 3)
	pool.Filters = []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testdirect"}}}}
	cfg.SetPool(pool)
	r.Rebuild()

	assert.Equal(t, mine, assignedTo(t, r, "in", "user1"), "filter exclusion must not move the binding")
	_, err := dialChainAs(t, r, "in", "user1")
	require.Error(t, err, "excluded pin fails closed at dispatch")
	assert.False(t, errors.Is(err, errSessionUnassigned), "the scope IS assigned; the failure is the filter gate")
	// user2 keeps riding its admissible member.
	chain, err := dialChainAs(t, r, "in", "user2")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", other}, chain)

	// A NEW placement skips the excluded member.
	cfg.SetInbound(stickyChainInbound("in", "c", true, "user1", "user2", "user3"))
	r.Rebuild()
	newPin := assignedTo(t, r, "in", "user3")
	require.NotEmpty(t, newPin)
	assert.NotEqual(t, mine, newPin, "new placement must skip the filter-excluded member")
	assert.NotEqual(t, other, newPin, "exclusive isolation holds for the new user")
	chain, err = dialChainAs(t, r, "in", "user3")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", newPin}, chain)
}

// --- 11. unreachable exit: final-hop fail (multi) vs layer-0 (single) ---

// TestStickyChainUnreachableExitNoSwitch: a measured-unreachable pinned exit
// does NOT move the binding. For a multi-layer chain the exit rides behind the
// prefix, so the dial fails at the FINAL hop (the front dial fires); for a
// single-layer chain the pin IS layer 0, so the reachability gate refuses it
// with NO dial at all (the S8 asymmetry).
func TestStickyChainUnreachableExitNoSwitch(t *testing.T) {
	t.Run("multi-layer final-hop", func(t *testing.T) {
		obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
		r, _, ms, _ := testRouterMS(t, obs,
			[]*config.Pool{stickyPool("p", 3)},
			[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
			[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2")})
		t.Cleanup(r.Close)

		mine := assignedTo(t, r, "in", "user1")
		require.NotEmpty(t, mine)
		frontDials := holdDials(t, unwrap(t, r, "f1").(*fake.FakeOutbound))
		// The exit is measured unreachable AND its dial fails: the layer-0 gate
		// does not apply to it (it is layer 1), so the front dials and the
		// final-hop dial fails.
		seedProbeVerdict(t, ms, mine, false, time.Now())
		unwrap(t, r, mine).(*fake.FakeOutbound).DialErr = errors.New("exit down")

		_, err := dialChainAs(t, r, "in", "user1")
		require.Error(t, err, "unreachable pinned exit must fail closed, not switch")
		assert.False(t, errors.Is(err, errSessionUnassigned))
		assert.Contains(t, err.Error(), "layer 1 dial", "failure is at the FINAL hop, not layer 0")
		assert.Equal(t, int64(1), frontDials.Load(), "the front dial fired before the final-hop failure")
		assert.Equal(t, mine, assignedTo(t, r, "in", "user1"), "binding must not move on unreachability")
		// The other user is unaffected.
		_, err = dialChainAs(t, r, "in", "user2")
		require.NoError(t, err)
	})

	t.Run("single-layer layer-0", func(t *testing.T) {
		r, _, ms, _ := testRouterMS(t, stickyOutbounds(3),
			[]*config.Pool{stickyPool("p", 3)},
			[]*config.ChainSpec{{ID: "c", Layers: []string{"p"}}},
			[]*config.Inbound{stickyChainInbound("in", "c", true, "user1")})
		t.Cleanup(r.Close)

		mine := assignedTo(t, r, "in", "user1")
		require.NotEmpty(t, mine)
		exitDials := holdDials(t, unwrap(t, r, mine).(*fake.FakeOutbound))
		seedProbeVerdict(t, ms, mine, false, time.Now())

		_, err := dialChainAs(t, r, "in", "user1")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "layer 0 no reachable outbound", "single-layer pin refused at layer 0")
		assert.Equal(t, int64(0), exitDials.Load(), "NO dial fires when the layer-0 gate refuses the pin")
		assert.Equal(t, mine, assignedTo(t, r, "in", "user1"), "binding must not move")
	})
}

// --- 12. binding survival across route-shape switches ---

// TestStickyChainShapeSwitchSurvival: SessionScope is route-agnostic; phase-1
// keep validates membership against the RAW exit pool. Pool→chain with the
// SAME exit pool keeps OutboundID + AssignedAt; a DIFFERENT exit pool voids and
// re-places; switching back re-places again. Also covers chain→pool.
func TestStickyChainShapeSwitchSurvival(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(5)...)
	p2 := &config.Pool{ID: "p2", OutboundIDs: []string{"ob4", "ob5"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	r, cfg := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3), p2},
		[]*config.ChainSpec{
			{ID: "c", Layers: []string{"f1", "p"}},
			{ID: "c2", Layers: []string{"f1", "p2"}},
		},
		[]*config.Inbound{stickyInbound("in", "p", true, "user1")})
	t.Cleanup(r.Close)

	id0, at0 := bindingOf(t, r, "in", "user1")
	require.NotEmpty(t, id0)
	assert.Contains(t, []string{"ob1", "ob2", "ob3"}, id0)

	// Pool → chain, SAME exit pool: binding survives verbatim.
	cfg.SetInbound(stickyChainInbound("in", "c", true, "user1"))
	r.Rebuild()
	id1, at1 := bindingOf(t, r, "in", "user1")
	assert.Equal(t, id0, id1, "same exit pool keeps the pinned member")
	assert.True(t, at0.Equal(at1), "same exit pool keeps AssignedAt")
	chain, err := dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", id0}, chain)

	// Chain → chain, DIFFERENT exit pool: void → re-place into the new pool.
	cfg.SetInbound(stickyChainInbound("in", "c2", true, "user1"))
	r.Rebuild()
	id2, at2 := bindingOf(t, r, "in", "user1")
	assert.Contains(t, []string{"ob4", "ob5"}, id2, "different exit pool re-places into the new pool")
	assert.NotEqual(t, id0, id2)
	assert.False(t, at0.Equal(at2), "re-placement stamps a new AssignedAt")

	// Chain → original pool: the old binding was voided, placed again.
	cfg.SetInbound(stickyInbound("in", "p", true, "user1"))
	r.Rebuild()
	id3, _ := bindingOf(t, r, "in", "user1")
	assert.Contains(t, []string{"ob1", "ob2", "ob3"}, id3, "switching back re-places into the original pool")
	chain, err = dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, []string{id3}, chain, "pool route is a single-layer pin")
}

// --- 13. restart durability (chain route) ---

// TestStickyChainRestartDurability: chain-route bindings survive an engine
// restart; after reopening the durable store the full chain (prefix + pin) is
// identical. Placement is fully deterministic (sorted scopes, sorted
// candidates, JumpHash), so identical pins alone would NOT prove durability —
// a fresh router with zero persisted bindings re-places identically. The
// proof is threefold: (1) the chain scopes are actually persisted after the
// first allocation, (2) AssignedAt survives the restart EXACTLY (a kept
// binding preserves it; re-placement stamps a new time), and (3) the free set
// is perturbed between runs (two new exit members) so fresh JumpHash
// placement would MOVE user1 — the kept binding must not move. bbolt forbids
// concurrent Open — close r+ms before reopening.
func TestStickyChainRestartDurability(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, cfg, ms, dbPath := testRouterMS(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2")})

	before := map[string][]string{}
	at := map[string]time.Time{}
	for _, u := range []string{"user1", "user2"} {
		chain, err := dialChainAs(t, r, "in", u)
		require.NoError(t, err)
		before[u] = chain
		id, assignedAt := bindingOf(t, r, "in", u)
		require.Equal(t, chain[1], id, "view agrees with dispatch for %s", u)
		require.False(t, assignedAt.IsZero(), "%s must carry an assignment time", u)
		at[u] = assignedAt
	}
	// Durable-state assertion: the chain scopes are persisted, not merely
	// held in memory (a recordSession no-op for chain scopes would leave the
	// store empty and the restart would silently re-place everyone).
	durable := ms.SessionAssignments()
	require.Len(t, durable, 2, "both chain scopes must be persisted")
	for _, u := range []string{"user1", "user2"} {
		a, ok := durable["in/"+u]
		require.True(t, ok, "chain scope in/%s must be in the durable store", u)
		assert.Equal(t, before[u][1], a.OutboundID)
		assert.True(t, at[u].Equal(a.AssignedAt), "persisted AssignedAt matches the view for %s", u)
	}
	r.Close()
	require.NoError(t, ms.Close())

	// Perturb the free set across the restart: ob4+ob5 join the exit pool.
	// Fresh JumpHash placement over the 5-member pool would move user1
	// (ob2 -> ob5), so identical pins after the restart can only come from
	// the reseeded durable bindings, never from deterministic re-placement.
	for _, o := range stickyOutbounds(5)[3:] {
		cfg.SetOutbound(o)
	}
	cfg.SetPool(stickyPool("p", 5))

	ms2, err := metrics.Open(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { ms2.Close() })
	stk, err := stack.New("system")
	require.NoError(t, err)
	t.Cleanup(func() { stk.Close() })
	r2 := New(cfg, ms2, stk)
	t.Cleanup(r2.Close)

	for u, want := range before {
		got, err := dialChainAs(t, r2, "in", u)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%s must keep its full pinned chain across restart (free set grew)", u)
		id, assignedAt := bindingOf(t, r2, "in", u)
		assert.Equal(t, want[1], id, "%s binding must not move across restart", u)
		assert.True(t, at[u].Equal(assignedAt),
			"%s: a KEPT binding preserves AssignedAt exactly; re-placement stamps a new time", u)
	}
}

// --- 14. release moves to a different member ---

// TestStickyChainRelease: releasing a chain binding re-places the scope on a
// different free exit member (releaseAvoid); post-release traffic rides the
// new pin behind the unchanged prefix, and the other user is untouched.
func TestStickyChainRelease(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "user1", "user2")})
	t.Cleanup(r.Close)

	before1 := assignedTo(t, r, "in", "user1")
	before2 := assignedTo(t, r, "in", "user2")
	require.NoError(t, r.ReleaseSticky("in", "user1"))
	after1 := assignedTo(t, r, "in", "user1")
	assert.NotEqual(t, before1, after1, "release must prefer a different free member")
	assert.NotEqual(t, before2, after1, "isolation holds after release")
	assert.Equal(t, before2, assignedTo(t, r, "in", "user2"), "the other user's pin is untouched")

	chain, err := dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", after1}, chain, "post-release traffic rides the new pin")
}

// --- 15. no-auth scope on a chain route ---

// TestStickyChainNoAuth: a userless session inbound with a chain policy binds
// the whole listener (scope "") to one exit; the inbound default route is
// replaced and every unauthenticated request rides [f1, pin].
func TestStickyChainNoAuth(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true)})
	t.Cleanup(r.Close)

	first, err := dialChainAs(t, r, "in", "")
	require.NoError(t, err)
	require.Len(t, first, 2)
	assert.Equal(t, "f1", first[0])
	for i := 0; i < 3; i++ {
		got, err := dialChainAs(t, r, "in", "")
		require.NoError(t, err)
		assert.Equal(t, first, got)
	}
	// The inbound default route was replaced by the pinned chain.
	r.mu.RLock()
	route := r.policy.inbounds["in"].route
	r.mu.RUnlock()
	require.Len(t, route, 2, "no-auth scope replaces ip.route with the pinned chain")

	v, ok := r.StickySessions("in")
	require.True(t, ok)
	require.Len(t, v.Assignments, 1)
	assert.Equal(t, "", v.Assignments[0].User)
	assert.Equal(t, "in", v.Assignments[0].Scope)
	assert.Equal(t, first[1], v.Assignments[0].OutboundID)
}

// --- 16. mixed scopes on one exclusive inbound ---

// TestStickyChainMixedScopes: one exclusive inbound carries a pool-route user,
// a chain-route user over the SAME exit pool, a static outbound pin, and a
// fixed-exit chain. All four are isolated; the static pin and fixed-exit chain
// exits are reserved; exhaustion accounting counts the reserved members.
func TestStickyChainMixedScopes(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(4)...)
	in := stickyInbound("in", "p", true, "user1", "user2", "user3", "user4", "user5")
	in.Users[0].Policy = &config.InboundPolicy{PoolID: "p"}       // pool route
	in.Users[1].Policy = &config.InboundPolicy{ChainID: "c"}      // chain over same exit pool
	in.Users[2].Policy = &config.InboundPolicy{OutboundID: "ob3"} // static pin
	in.Users[3].Policy = &config.InboundPolicy{ChainID: "c4"}     // fixed-exit chain [f1, ob4]
	// user5: nil policy, inherits the inbound pool route → no free member left.
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 4)},
		[]*config.ChainSpec{
			{ID: "c", Layers: []string{"f1", "p"}},
			{ID: "c4", Layers: []string{"f1", "ob4"}},
		},
		[]*config.Inbound{in})
	t.Cleanup(r.Close)

	p1 := assignedTo(t, r, "in", "user1")
	p2 := assignedTo(t, r, "in", "user2")
	assert.Contains(t, []string{"ob1", "ob2"}, p1, "user1 avoids the reserved ob3/ob4")
	assert.Contains(t, []string{"ob1", "ob2"}, p2, "user2 avoids the reserved ob3/ob4")
	assert.NotEqual(t, p1, p2, "the two distributed users are isolated")

	chain1, err := dialChainAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, []string{p1}, chain1, "pool-route user is a single-layer pin")
	chain2, err := dialChainAs(t, r, "in", "user2")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", p2}, chain2, "chain-route user rides the prefix + pin")

	chain3, err := dialChainAs(t, r, "in", "user3")
	require.NoError(t, err)
	assert.Equal(t, []string{"ob3"}, chain3, "static pin keeps its route")
	assert.Empty(t, assignedTo(t, r, "in", "user3"))
	chain4, err := dialChainAs(t, r, "in", "user4")
	require.NoError(t, err)
	assert.Equal(t, []string{"f1", "ob4"}, chain4, "fixed-exit chain keeps its route")
	assert.Empty(t, assignedTo(t, r, "in", "user4"))

	// Exhaustion accounting: 4 members, 2 reserved, 2 distributed → user5 denied.
	_, err = dialChainAs(t, r, "in", "user5")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned))
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Len(t, v.Assignments, 2, "only the two distributed users hold bindings")
	assert.Equal(t, []string{"user5"}, v.Unassigned)
}

// --- 17. nil-policy users inherit the inbound chain route ---

// TestStickyChainNilPolicyUsers: users with NO own policy inherit the inbound
// chain route and participate. The policy pass creates no userRoutes entry for
// them (u.Policy == nil), so reconcile must create the pins.
func TestStickyChainNilPolicyUsers(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(3)...)
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{stickyChainInbound("in", "c", true, "u1", "u2")})
	t.Cleanup(r.Close)

	// reconcile installed a user route for each nil-policy user.
	r.mu.RLock()
	ip := r.policy.inbounds["in"]
	r1 := ip.userRoutes["u1"]
	r2 := ip.userRoutes["u2"]
	r.mu.RUnlock()
	require.Len(t, r1, 2, "reconcile must create the pin for a nil-policy user")
	require.Len(t, r2, 2)

	seen := map[string]string{}
	for _, u := range []string{"u1", "u2"} {
		chain, err := dialChainAs(t, r, "in", u)
		require.NoError(t, err)
		assert.Equal(t, "f1", chain[0])
		assert.Contains(t, []string{"ob1", "ob2", "ob3"}, chain[1])
		seen[u] = chain[1]
	}
	assert.NotEqual(t, seen["u1"], seen["u2"], "nil-policy users are isolated under exclusive")
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Len(t, v.Assignments, 2)
	assert.Empty(t, v.Unassigned)
}

// --- 18. pacing composition: per-exit gates over chain sticky ---

// TestStickyChainPacingComposition: chain sticky + PacingSpec{Concurrency:1}.
// Gates key on the real pinned exit, so two users on DISTINCT exits are both
// admitted concurrently; the same user's second concurrent request times out
// (errPacingTimeout); closing the first conn releases the slot.
func TestStickyChainPacingComposition(t *testing.T) {
	obs := append([]*config.OutboundSpec{chainFront("f1")}, stickyOutbounds(2)...)
	in := stickyChainInbound("in", "c", true, "u1", "u2")
	in.Pacing = &config.PacingSpec{Concurrency: 1}
	r, _ := testRouter(t, obs,
		[]*config.Pool{stickyPool("p", 2)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"f1", "p"}}},
		[]*config.Inbound{in})
	t.Cleanup(r.Close)

	pin1 := assignedTo(t, r, "in", "u1")
	pin2 := assignedTo(t, r, "in", "u2")
	require.NotEqual(t, pin1, pin2, "two users must pin distinct exits for per-exit budgets")
	n1 := holdDials(t, unwrap(t, r, pin1).(*fake.FakeOutbound))
	n2 := holdDials(t, unwrap(t, r, pin2).(*fake.FakeOutbound))

	type result struct {
		user string
		conn net.Conn
		err  error
	}
	results := make(chan result, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, u := range []string{"u1", "u2"} {
		go func(u string) {
			meta := metaFor("in", "example.com", "80")
			meta.User = u
			c, _, err := r.Dial(ctx, meta)
			results <- result{u, c, err}
		}(u)
	}
	require.Eventually(t, func() bool { return n1.Load()+n2.Load() == 2 }, 2*time.Second, 5*time.Millisecond)

	held := map[string]net.Conn{}
	for i := 0; i < 2; i++ {
		select {
		case res := <-results:
			require.NoError(t, res.err, "per-exit budgets must admit both users")
			held[res.user] = res.conn
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for the two admitted dials")
		}
	}

	// Same user's second concurrent request: its exit gate is full → timeout.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel2()
	meta2 := metaFor("in", "example.com", "80")
	meta2.User = "u1"
	_, _, err := r.Dial(ctx2, meta2)
	require.ErrorIs(t, err, errPacingTimeout, "the same exit's second concurrent request must time out")

	// Release on close: closing u1's first conn frees its exit slot.
	require.NoError(t, held["u1"].Close())
	ctx3, cancel3 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel3()
	meta3 := metaFor("in", "example.com", "80")
	meta3.User = "u1"
	c3, _, err := r.Dial(ctx3, meta3)
	require.NoError(t, err, "closing the first conn must release the slot")
	require.NoError(t, c3.Close())
	require.NoError(t, held["u2"].Close())
}

// --- 19. policy filters narrow the PREFIX ---

// TestStickyChainPolicyFiltersOnPrefix: a policy filter that excludes front f2
// narrows the PREFIX for the pinned user (chain[0] is always f1) while the exit
// pin holds — the policy filters ride every prefix layer exactly as
// chainWithFilters would, and the pinned last layer keeps the exit admissible.
// The filter write must land on the CLONED prefix, never on the built chain's
// shared backing: a second NON-sticky inbound on the same chain (no policy
// filters) must still rotate over BOTH fronts, and r.chains["c"][0].Filters
// must stay empty after the sticky rebuild.
func TestStickyChainPolicyFiltersOnPrefix(t *testing.T) {
	obs := []*config.OutboundSpec{
		chainFront("f1"),
		memberOutbound("f2", "testchain", "f2.example:1080"), // excluded by the protocol filter
	}
	obs = append(obs, stickyOutbounds(3)...)
	fronts := &config.Pool{ID: "fp", OutboundIDs: []string{"f1", "f2"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	in := stickyChainInbound("in", "c", true, "user1")
	in.Policy.Filters = []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testdirect"}}}}
	r, _ := testRouter(t, obs,
		[]*config.Pool{fronts, stickyPool("p", 3)},
		[]*config.ChainSpec{{ID: "c", Layers: []string{"fp", "p"}}},
		[]*config.Inbound{
			in,
			inboundOnChain("plain", "c"), // NON-sticky, same chain, NO filters
		})
	t.Cleanup(r.Close)

	pin := assignedTo(t, r, "in", "user1")
	require.NotEmpty(t, pin)
	assert.Contains(t, []string{"ob1", "ob2", "ob3"}, pin, "the exit pin stays admissible under the policy filter")
	for i := 0; i < 6; i++ {
		chain, err := dialChainAs(t, r, "in", "user1")
		require.NoError(t, err)
		require.Len(t, chain, 2)
		assert.Equal(t, "f1", chain[0], "the policy filter narrows the PREFIX to f1 (f2 excluded)")
		assert.Equal(t, pin, chain[1], "the exit pin holds across dials")
	}

	// Non-leak: the sticky user's protocol filter was appended to the CLONED
	// prefix — the built chain's front layer backing must be untouched.
	r.mu.RLock()
	built := r.chains["c"]
	r.mu.RUnlock()
	require.Len(t, built, 2)
	assert.Empty(t, built[0].Filters,
		"the built chain's front layer must carry NO filters (sticky policy filter leaked into the shared backing)")

	// The non-sticky inbound on the same chain still rotates over BOTH
	// fronts: the sticky user's filter must not narrow anyone else's prefix.
	frontsSeen := map[string]bool{}
	for i := 0; i < 6; i++ {
		chain, err := dialChainAs(t, r, "plain", "")
		require.NoError(t, err)
		require.Len(t, chain, 2)
		frontsSeen[chain[0]] = true
	}
	assert.True(t, frontsSeen["f1"] && frontsSeen["f2"],
		"non-sticky inbound must rotate over BOTH fronts (sticky filter leaked into the shared chain), saw %v", frontsSeen)
}
