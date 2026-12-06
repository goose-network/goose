package router

import (
	"bytes"
	"log"
	"sync"
	"testing"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRebuildMemberAttachSkipsUnbuiltPool drives the member-attach pass
// directly with the mismatched-epoch shapes the old three-read rebuild
// could produce under concurrent config writes: a path-pool spec whose ID
// was never built into r.pools (absent key), and one whose built entry is
// nil. The pass must skip those pools' members with a log — never nil-deref
// the *builtPool — and still attach eligible members of pools that WERE
// built.
func TestRebuildMemberAttachSkipsUnbuiltPool(t *testing.T) {
	r, _ := testRouter(t,
		[]*config.OutboundSpec{
			memberOutbound("h1", "testdirect", "127.0.0.1:9931"),
			memberOutbound("h2", "testchain", "127.0.0.1:9932"),
		},
		[]*config.Pool{{ID: "built", ChainIDs: []string{"c1"}, Selector: config.SelectorSpec{Type: "roundrobin"}}},
		[]*config.ChainSpec{{ID: "c1", Layers: []string{"h1", "h2"}}},
		nil,
	)
	t.Cleanup(r.Close)

	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })

	// Mismatched snapshots: `ghost` exists only in the pool-spec list, not
	// in r.pools — exactly what a SetPool landing between the pools pass
	// and a freshly-read member-attach list used to yield. `nilpool` covers
	// the other guard branch: a present-but-nil built entry.
	ghost := &config.Pool{ID: "ghost", ChainIDs: []string{"c1"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	nilPool := &config.Pool{ID: "nilpool", ChainIDs: []string{"c1"}, Selector: config.SelectorSpec{Type: "roundrobin"}}
	chainSpecs := map[string]*config.ChainSpec{"c1": {ID: "c1", Layers: []string{"h1", "h2"}}}
	r.mu.Lock()
	r.pools["nilpool"] = nil
	before := len(r.pools["built"].outbounds)
	require.NotPanics(t, func() {
		r.attachChainMembersLocked([]*config.Pool{ghost, nilPool, {ID: "built", ChainIDs: []string{"c1"}}}, chainSpecs)
	})
	after := len(r.pools["built"].outbounds)
	r.mu.Unlock()

	assert.Contains(t, logs.String(), "pool ghost has chain members but was not built")
	assert.Contains(t, logs.String(), "pool nilpool has chain members but was not built")
	r.mu.RLock()
	_, ghostBuilt := r.pools["ghost"]
	member := r.pools["built"].outbounds[after-1]
	r.mu.RUnlock()
	assert.False(t, ghostBuilt, "an unbuilt pool must never be conjured into r.pools")
	assert.Equal(t, before+1, after, "the built pool's eligible member must still attach")
	assert.Equal(t, "c1", member.ID(), "the attached candidate is the member token")
}

// TestRebuildSingleEpochUnderConcurrentWrites is the crash regression for
// the multi-read hazard: the engine watch goroutine rebuilds while a writer
// hammers SetChain/SetPool/SetOutbound/SetInbound with overlapping IDs —
// the exact back-to-back write pattern of a pool-mode full-probe apply
// (SetChain xN -> SetPool -> SetInbound), plus pool IDs appearing and
// disappearing, chains whose layers name path-pools (forbidden-layer
// backstop), and member chains referencing pools (pool-shadow backstop).
// Before the single-snapshot fix, a SetPool landing between rebuild's
// pools read and its member-attach read made the attach pass deref a nil
// *builtPool and crash the process. Must pass under -race with no panic.
//
// The writer mix also churns a STICKY CHAIN-ROUTED inbound ("sin" over
// chain "sc"): its exit layer flips between a pool, a trailing-dangling
// pool ref (backwards spec replay), a fixed outbound exit (static+reserved)
// and a path-pool ref (whole-chain skip -> deny fall-through), while the
// exit pool's membership churns and vanishes. Every completed rebuild must
// leave coherent pins from BOTH sides: each durable binding installed as a
// single-member fixed exit pin with exclusive pins never colliding, AND the
// converse route-side invariant keyed on the BUILT chain's exit shape — a
// pool exit leaves every user pinned (to a built-pool member) or denied, a
// fixed exit leaves the static chain with no bindings, an unresolved chain
// leaves the whole-route deny (plan §7a test 20).
func TestRebuildSingleEpochUnderConcurrentWrites(t *testing.T) {
	pool, in := poolOnMembers("in", "pp", []string{"c1", "c2"}, "roundrobin", nil)
	// stickyIn builds a fresh sticky chain-routed inbound spec per write.
	stickyIn := func(users ...string) *config.Inbound {
		sin := &config.Inbound{
			ID:       "sin",
			Protocol: "http",
			Listen:   "127.0.0.1:0",
			Policy:   config.InboundPolicy{ChainID: "sc"},
			Session:  &config.SessionSpec{Exclusive: true},
		}
		for _, u := range users {
			sin.Users = append(sin.Users, config.User{Username: u, Password: "pw-" + u})
		}
		return sin
	}
	r, cfg := testRouter(t,
		[]*config.OutboundSpec{
			memberOutbound("h1", "testdirect", "127.0.0.1:9941"),
			memberOutbound("h2", "testchain", "127.0.0.1:9942"),
			memberOutbound("h3", "testdirect", "127.0.0.1:9943"),
			memberOutbound("h4", "testchain", "127.0.0.1:9944"),
			memberOutbound("h5", "testdirect", "127.0.0.1:9945"),
			memberOutbound("h6", "testchain", "127.0.0.1:9946"),
		},
		[]*config.Pool{
			pool,
			{ID: "xp", OutboundIDs: []string{"h5", "h6"}, Selector: config.SelectorSpec{Type: "roundrobin"}},
		},
		[]*config.ChainSpec{
			{ID: "c1", Layers: []string{"h1", "h2"}},
			{ID: "c2", Layers: []string{"h3", "h4"}},
			{ID: "sc", Layers: []string{"h1", "xp"}},
		},
		[]*config.Inbound{in, stickyIn("su1", "su2")},
	)
	t.Cleanup(r.Close)

	// checkPins asserts the coherent-epoch invariant for the sticky chain
	// inbound from BOTH sides:
	//   - binding side: every durable binding is installed as a single-member
	//     fixed pin matching the assignment, and exclusive pins never collide;
	//   - route side (converse): the BUILT chain's exit shape this epoch
	//     dictates every participating user's effective route — a pool exit
	//     must leave a single-member pin (a member of the BUILT exit pool) or
	//     the exhaustion deny, a fixed exit must leave the static chain with
	//     no bindings, and an unresolved chain must leave the whole-route
	//     deny. The binding side alone is one-sided: a misclassification that
	//     sweeps every binding leaves it iterating zero entries (vacuously
	//     green), and a pin coherent with a mid-pass config re-read passes it
	//     too. The route side starts from r.chains["sc"] — the epoch's built
	//     artifact — so it fires even when r.sessions holds nothing.
	// Uses assert (not require) so it is safe inside the rebuild goroutine.
	checkPins := func(iter int) {
		r.mu.RLock()
		defer r.mu.RUnlock()
		ip := r.policy.inbounds["sin"]
		if ip == nil {
			assert.Fail(t, "sticky inbound sin missing from the policy after rebuild")
			return
		}
		seen := map[string]bool{}
		for _, a := range r.sessions {
			if a.InboundID != "sin" {
				continue
			}
			ch := ip.userRoutes[a.User]
			if !assert.NotEmpty(t, ch, "binding %s holds no installed route", a.Scope) {
				continue
			}
			ps, ok := ch[len(ch)-1].Selector.(*poolSelector)
			if !assert.True(t, ok, "binding %s: last layer is not a poolSelector", a.Scope) {
				continue
			}
			if !assert.Len(t, ps.pool, 1, "binding %s: pinned exit must hold exactly one member", a.Scope) {
				continue
			}
			assert.Equal(t, a.OutboundID, ps.pool[0].ID(), "binding %s: installed pin diverged from the assignment", a.Scope)
			_, fixed := ps.Selector.(*fixedSelector)
			assert.True(t, fixed, "binding %s: pinned exit must dispatch via fixedSelector", a.Scope)
			assert.False(t, seen[a.OutboundID], "exclusive pins collided on %s", a.OutboundID)
			seen[a.OutboundID] = true
		}

		// Converse: classify the epoch by the BUILT chain, never by a config
		// re-read (the writer keeps flipping sc's exit shape). su1/su2 are in
		// EVERY sin spec the writer publishes, so they are checked
		// unconditionally; su3 (odd writer iterations) joins whenever this
		// epoch's observable state shows it participated.
		users := []string{"su1", "su2"}
		if _, ok := r.sessions[core.SessionScope("sin", "su3")]; ok {
			users = append(users, "su3")
		} else if len(ip.userRoutes["su3"]) > 0 {
			users = append(users, "su3")
		} else {
			for _, u := range ip.stickyDenied {
				if u == "su3" {
					users = append(users, "su3")
					break
				}
			}
		}
		// effective mirrors resolveChain: the user's installed route when
		// present, else the inbound default.
		effective := func(user string) core.Chain {
			if ch := ip.userRoutes[user]; len(ch) > 0 {
				return ch
			}
			return ip.route
		}
		sinSwept := func(why string) {
			for _, a := range r.sessions {
				assert.NotEqual(t, "sin", a.InboundID, "iter %d: %s: binding %s must have been swept", iter, why, a.Scope)
			}
		}
		built := r.chains["sc"]
		if len(built) == 0 {
			// Path-pool layer skip or deleted sc: the chain route resolves to
			// nothing -> every user fails closed on the whole-route deny and
			// no binding survives the sweep.
			sinSwept("unresolved sc")
			for _, u := range users {
				ch := effective(u)
				if assert.NotEmpty(t, ch, "iter %d: unresolved sc: user %s must hold a deny route", iter, u) {
					assert.Error(t, stickyDeny(ch[len(ch)-1].Selector),
						"iter %d: unresolved sc: user %s must ride the session deny, got %T", iter, u, ch[len(ch)-1].Selector)
				}
			}
			return
		}
		lastPS, ok := built[len(built)-1].Selector.(*poolSelector)
		if !assert.True(t, ok, "iter %d: built sc last layer must be a poolSelector, got %T", iter, built[len(built)-1].Selector) {
			return
		}
		if _, fixedExit := lastPS.Selector.(*fixedSelector); fixedExit {
			// Fixed-exit epoch (also sc shortened to its fixed front when xp
			// vanished mid-pass): the operator's static chain stays installed
			// for every user — no bindings, no per-user installs, and never
			// pins over xp members outside the epoch's route.
			sinSwept("fixed-exit sc")
			for _, u := range []string{"su1", "su2"} {
				assert.Empty(t, ip.userRoutes[u], "iter %d: fixed-exit sc: user %s is static, no route may be installed", iter, u)
				ch := effective(u)
				if assert.Len(t, ch, len(built), "iter %d: fixed-exit sc: user %s must ride the static built chain", iter, u) {
					ps, ok := ch[len(ch)-1].Selector.(*poolSelector)
					if assert.True(t, ok, "iter %d: fixed-exit sc: user %s last layer shape", iter, u) {
						fs, ok := ps.Selector.(*fixedSelector)
						if assert.True(t, ok, "iter %d: fixed-exit sc: user %s exit must stay the static fixed outbound", iter, u) {
							assert.Equal(t, lastPS.pool[0].ID(), fs.out.ID(),
								"iter %d: fixed-exit sc: user %s exit diverged from the epoch's static exit", iter, u)
						}
					}
				}
			}
			return
		}
		// Pool-exit epoch: EVERY participating user's effective route ends in
		// a single-member fixed pin drawn from THIS epoch's built exit pool,
		// or the fail-closed deny — never the shared rotating exit (which
		// would mean the scope was misclassified static and its binding
		// swept), and never a pin over a member the built pool does not hold.
		poolIDs := map[string]bool{}
		for _, o := range lastPS.pool {
			poolIDs[o.ID()] = true
		}
		pinnedBy := map[string]string{}
		for _, u := range users {
			ch := effective(u)
			if !assert.NotEmpty(t, ch, "iter %d: pool-exit sc: user %s holds no effective route", iter, u) {
				continue
			}
			sel := ch[len(ch)-1].Selector
			if stickyDeny(sel) != nil {
				// Exhaustion deny is legal only when the exit pool cannot
				// serve the first two sorted scopes: with >=2 members and no
				// static reservations su1/su2 always place (su3 may exhaust).
				if u != "su3" {
					assert.Less(t, len(lastPS.pool), 2,
						"iter %d: pool-exit sc: user %s denied despite %d built exit members", iter, u, len(lastPS.pool))
				}
				continue
			}
			ps, ok := sel.(*poolSelector)
			if !assert.True(t, ok, "iter %d: pool-exit sc: user %s last layer is %T, not a pinned exit", iter, u, sel) {
				continue
			}
			if !assert.Len(t, ps.pool, 1, "iter %d: pool-exit sc: user %s rides a %d-member rotating exit", iter, u, len(ps.pool)) {
				continue
			}
			_, fixed := ps.Selector.(*fixedSelector)
			assert.True(t, fixed, "iter %d: pool-exit sc: user %s exit must dispatch via fixedSelector", iter, u)
			id := ps.pool[0].ID()
			assert.True(t, poolIDs[id], "iter %d: pool-exit sc: user %s pinned %s outside the epoch's built exit pool", iter, u, id)
			assert.Empty(t, pinnedBy[id], "iter %d: pool-exit sc: exclusive pins collided on %s (%s and %s)", iter, id, pinnedBy[id], u)
			pinnedBy[id] = u
		}
	}

	const iters = 400
	var wg sync.WaitGroup
	wg.Add(2)

	// Rebuild side: the public Rebuild entry point, exactly what the engine
	// watch goroutine calls on every config version bump.
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			r.Rebuild()
			checkPins(i)
		}
	}()

	// Writer side: fresh immutable specs per write (the store hands spec
	// pointers to readers, so specs are replaced, never mutated).
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			// Member chains rewritten first, as full-probe apply does.
			cfg.SetChain(&config.ChainSpec{ID: "c1", Layers: []string{"h1", "h2"}})
			cfg.SetChain(&config.ChainSpec{ID: "c2", Layers: []string{"h3", "h4"}})
			// A chain traversing the path-pool exercises the whole-chain
			// skip backstop; a member chain naming a pool exercises the
			// pool-shadow skip.
			cfg.SetChain(&config.ChainSpec{ID: "bad", Layers: []string{"h1", "pp"}})
			cfg.SetChain(&config.ChainSpec{ID: "shadowed", Layers: []string{"pp"}})

			// Path-pool membership churn: pp gains/loses members and even
			// flips between path-pool and plain pool between passes.
			if i%2 == 0 {
				cfg.SetPool(&config.Pool{ID: "pp", ChainIDs: []string{"c1", "c2", "shadowed", "gone"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
			} else {
				cfg.SetPool(&config.Pool{ID: "pp", OutboundIDs: []string{"h1"}, ChainIDs: []string{"c1"}, Selector: config.SelectorSpec{Type: "random"}})
			}
			// A pool that appears only AFTER the chains above were written:
			// under multi-read rebuild this ID could enter the attach pass
			// without ever having been built.
			cfg.SetPool(&config.Pool{ID: "ephemeral", ChainIDs: []string{"c2", "bad"}, Selector: config.SelectorSpec{Type: "roundrobin"}})

			cfg.SetOutbound(memberOutbound("h1", "testdirect", "127.0.0.1:9941"))
			cfg.SetOutbound(memberOutbound("h4", "testchain", "127.0.0.1:9944"))
			cfg.SetInbound(&config.Inbound{ID: "in", Protocol: "http", Listen: "127.0.0.1:0", Policy: config.InboundPolicy{PoolID: "pp"}})

			// Deletions make IDs vanish between passes, too.
			cfg.DeletePool("ephemeral")
			cfg.DeleteChain("bad")
			cfg.DeleteOutbound("h4")
			cfg.SetOutbound(memberOutbound("h4", "testchain", "127.0.0.1:9944"))
			cfg.SetChain(&config.ChainSpec{ID: "bad", Layers: []string{"h1", "pp"}})

			// Sticky chain-route churn: the exit layer flips between a
			// pool, a trailing-dangling pool ref (the last BUILT layer is
			// still xp — backwards spec replay), a fixed outbound exit
			// (static + reserved under exclusive), and a path-pool ref
			// (whole-chain skip -> unresolved -> deny fall-through).
			switch i % 4 {
			case 0:
				cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "xp"}})
			case 1:
				cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "xp", "ghost"}})
			case 2:
				cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "h5"}})
			case 3:
				cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "pp"}})
			}
			// Exit-pool membership churn (bindings void + re-place when a
			// member leaves), and the pool vanishing between passes.
			if i%2 == 0 {
				cfg.SetPool(&config.Pool{ID: "xp", OutboundIDs: []string{"h5", "h6"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
			} else {
				cfg.SetPool(&config.Pool{ID: "xp", OutboundIDs: []string{"h2", "h3"}, Selector: config.SelectorSpec{Type: "random"}})
			}
			if i%5 == 0 {
				cfg.DeletePool("xp")
				cfg.SetPool(&config.Pool{ID: "xp", OutboundIDs: []string{"h5", "h6"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
			}
			if i%7 == 0 {
				cfg.DeleteChain("sc")
				cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "xp"}})
			}
			cfg.SetOutbound(memberOutbound("h5", "testdirect", "127.0.0.1:9945"))
			cfg.DeleteOutbound("h6")
			cfg.SetOutbound(memberOutbound("h6", "testchain", "127.0.0.1:9946"))
			// A third user on odd iterations drives exclusive exhaustion
			// when the exit pool shrank to two members.
			if i%2 == 1 {
				cfg.SetInbound(stickyIn("su1", "su2", "su3"))
			} else {
				cfg.SetInbound(stickyIn("su1", "su2"))
			}
		}
	}()
	wg.Wait()

	// The stress must actually have exercised the member-attach pass: after
	// a final clean config + rebuild, pp holds its chain-member tokens.
	cfg.DeletePool("ephemeral")
	cfg.SetPool(&config.Pool{ID: "pp", ChainIDs: []string{"c1", "c2"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
	r.Rebuild()
	r.mu.RLock()
	members := r.pools["pp"].outbounds
	r.mu.RUnlock()
	require.Len(t, members, 2, "member-attach pass must run: pp holds both chain members")
	for _, m := range members {
		_, isMember := m.(*chainMember)
		assert.True(t, isMember, "pool candidates must be chain-member tokens, got %T", m)
	}

	// Final clean sticky config: the chain's exit pool is restored, both
	// users pinned to DISTINCT exit members, the prefix layer intact, and
	// the shared built chain uncorrupted by the pins (no backing leak).
	cfg.SetOutbound(memberOutbound("h5", "testdirect", "127.0.0.1:9945"))
	cfg.SetOutbound(memberOutbound("h6", "testchain", "127.0.0.1:9946"))
	cfg.SetPool(&config.Pool{ID: "xp", OutboundIDs: []string{"h5", "h6"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
	cfg.SetChain(&config.ChainSpec{ID: "sc", Layers: []string{"h1", "xp"}})
	cfg.SetInbound(stickyIn("su1", "su2"))
	r.Rebuild()
	checkPins(iters)
	v, ok := r.StickySessions("sin")
	require.True(t, ok)
	require.Len(t, v.Assignments, 2)
	assert.Empty(t, v.Unassigned)
	for _, a := range v.Assignments {
		assert.Contains(t, []string{"h5", "h6"}, a.OutboundID, "chain-scope pins must come from the exit pool")
	}
	r.mu.RLock()
	ip := r.policy.inbounds["sin"]
	for _, a := range v.Assignments {
		ch := ip.userRoutes[a.User]
		if assert.Len(t, ch, 2, "chain scope: prefix layer + pinned exit") {
			ps, ok := ch[0].Selector.(*poolSelector)
			if assert.True(t, ok, "prefix layer shape") {
				fs, ok := ps.Selector.(*fixedSelector)
				if assert.True(t, ok, "prefix is the fixed front") {
					assert.Equal(t, "h1", fs.out.ID(), "prefix must ride the chain's front unchanged")
				}
			}
		}
	}
	shared := r.chains["sc"]
	if assert.Len(t, shared, 2) {
		ps, ok := shared[1].Selector.(*poolSelector)
		if assert.True(t, ok) {
			assert.Len(t, ps.pool, 2, "sticky pins must not leak into the shared chain's exit layer")
			_, fixed := ps.Selector.(*fixedSelector)
			assert.False(t, fixed, "the shared exit layer keeps its rotating selector")
		}
	}
	r.mu.RUnlock()
}
