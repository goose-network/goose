package router

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/metrics"
	"github.com/goose-network/goose/internal/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- helpers ---

// stickyOutbounds builds n testdirect outbound specs named ob1..obN.
func stickyOutbounds(n int) []*config.OutboundSpec {
	out := make([]*config.OutboundSpec, 0, n)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("ob%d", i)
		out = append(out, &config.OutboundSpec{ID: id, Protocol: "testdirect", Config: map[string]any{"id": id}})
	}
	return out
}

// stickyPool builds a plain pool over ob1..obN.
func stickyPool(id string, n int) *config.Pool {
	ids := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		ids = append(ids, fmt.Sprintf("ob%d", i))
	}
	return &config.Pool{ID: id, OutboundIDs: ids, Selector: config.SelectorSpec{Type: "roundrobin"}}
}

// stickyInbound builds a session inbound over poolID with the given
// usernames (no per-user policies — everyone inherits the pool route).
func stickyInbound(id, poolID string, exclusive bool, users ...string) *config.Inbound {
	in := &config.Inbound{
		ID:       id,
		Protocol: "http",
		Listen:   "127.0.0.1:0",
		Policy:   config.InboundPolicy{PoolID: poolID},
		Session:  &config.SessionSpec{Exclusive: exclusive},
	}
	for _, u := range users {
		in.Users = append(in.Users, config.User{Username: u, Password: "pw-" + u})
	}
	return in
}

// dialAs dials through the inbound as the given user and returns the picked
// first-hop ID. The fake outbounds' default dial succeeds (net.Pipe).
func dialAs(t *testing.T, r *Router, inboundID, user string) (string, error) {
	t.Helper()
	meta := metaFor(inboundID, "example.com", "80")
	meta.User = user
	conn, chain, err := r.Dial(context.Background(), meta)
	if conn != nil {
		conn.Close()
	}
	if err != nil {
		return "", err
	}
	require.NotEmpty(t, chain)
	return chain[0], nil
}

// assignedTo reads the durable binding of one scope.
func assignedTo(t *testing.T, r *Router, inboundID, user string) string {
	t.Helper()
	v, ok := r.StickySessions(inboundID)
	require.True(t, ok)
	for _, a := range v.Assignments {
		if a.User == user {
			return a.OutboundID
		}
	}
	return ""
}

// testRouterMS is testRouter with the metrics store and its path exposed, so
// restart tests can close and reopen the durable state. Cleanup closes the
// router and store; a restart test closes them itself first (bbolt forbids
// concurrent Open) and re-registers the replacements.
func testRouterMS(t *testing.T, outbounds []*config.OutboundSpec, pools []*config.Pool, chains []*config.ChainSpec, inbounds []*config.Inbound) (*Router, *config.Store, *metrics.Store, string) {
	t.Helper()
	registerTestPlugins()
	cfg := config.NewStore()
	for _, o := range outbounds {
		cfg.SetOutbound(o)
	}
	for _, p := range pools {
		cfg.SetPool(p)
	}
	for _, c := range chains {
		cfg.SetChain(c)
	}
	for _, in := range inbounds {
		cfg.SetInbound(in)
	}
	stk, err := stack.New("system")
	require.NoError(t, err)
	t.Cleanup(func() { stk.Close() })
	dbPath := t.TempDir() + "/m.db"
	ms, err := metrics.Open(dbPath)
	require.NoError(t, err)
	r := New(cfg, ms, stk)
	t.Cleanup(func() { r.Close(); ms.Close() })
	return r, cfg, ms, dbPath
}

// --- the goal: distinct sticky proxies per user, isolation ---

// TestStickyExclusiveDistinctAndStable is the feature's core contract: each
// user of one inbound port rides a DISTINCT pool member, and repeated
// requests (and rebuilds) keep riding it.
func TestStickyExclusiveDistinctAndStable(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2", "user3")})
	t.Cleanup(r.Close)

	seen := map[string]string{}
	for _, u := range []string{"user1", "user2", "user3"} {
		id, err := dialAs(t, r, "in", u)
		require.NoError(t, err, u)
		seen[u] = id
	}
	assert.Len(t, map[string]bool{seen["user1"]: true, seen["user2"]: true, seen["user3"]: true}, 3,
		"exclusive distribution must give every user a distinct proxy: %v", seen)

	// Repeated requests stick.
	for i := 0; i < 3; i++ {
		for u, want := range seen {
			got, err := dialAs(t, r, "in", u)
			require.NoError(t, err)
			assert.Equal(t, want, got, "%s must stick to its proxy", u)
		}
	}
	// A rebuild (provider polls do this constantly) must not move anyone.
	r.Rebuild()
	for u, want := range seen {
		got, err := dialAs(t, r, "in", u)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%s must survive a rebuild", u)
	}
	// The durable view agrees with dispatch.
	for u, want := range seen {
		assert.Equal(t, want, assignedTo(t, r, "in", u))
	}
}

// TestStickyPersistsAcrossRestart verifies bindings survive an engine
// restart: close router + metrics, reopen the same DB, rebuild — every user
// keeps the exact proxy it had.
func TestStickyPersistsAcrossRestart(t *testing.T) {
	obs := stickyOutbounds(3)
	pools := []*config.Pool{stickyPool("p", 3)}
	ins := []*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")}
	r, cfg, ms, dbPath := testRouterMS(t, obs, pools, nil, ins)

	before := map[string]string{}
	for _, u := range []string{"user1", "user2"} {
		id, err := dialAs(t, r, "in", u)
		require.NoError(t, err)
		before[u] = id
	}
	// Close the live pair BEFORE reopening (bbolt forbids concurrent Open).
	r.Close()
	require.NoError(t, ms.Close())

	ms2, err := metrics.Open(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { ms2.Close() })
	stk, err := stack.New("system")
	require.NoError(t, err)
	t.Cleanup(func() { stk.Close() })
	r2 := New(cfg, ms2, stk)
	t.Cleanup(r2.Close)

	for u, want := range before {
		got, err := dialAs(t, r2, "in", u)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%s must keep its proxy across restart", u)
	}
}

// TestStickyExhaustionFailsClosed: more users than members under exclusive
// distribution — the extra users get NO route and their dials fail with the
// session reason, never a shared proxy.
func TestStickyExhaustionFailsClosed(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(2),
		[]*config.Pool{stickyPool("p", 2)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2", "user3")})
	t.Cleanup(r.Close)

	id1, err := dialAs(t, r, "in", "user1")
	require.NoError(t, err)
	id2, err := dialAs(t, r, "in", "user2")
	require.NoError(t, err)
	assert.NotEqual(t, id1, id2)

	_, err = dialAs(t, r, "in", "user3")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "want session deny, got %v", err)

	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Equal(t, []string{"user3"}, v.Unassigned)
	assert.Len(t, v.Assignments, 2)
}

// TestStickyUnreachableFailsClosedNoSwitch: a measured-unreachable assigned
// proxy must NOT silently re-place the user on another member — the dial
// fails closed at the reachability gate and the binding stays put.
func TestStickyUnreachableFailsClosedNoSwitch(t *testing.T) {
	r, _, ms, _ := testRouterMS(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	mine := assignedTo(t, r, "in", "user1")
	require.NotEmpty(t, mine)
	// Mark user1's proxy measured unreachable (probe-row evidence).
	seedProbeVerdict(t, ms, mine, false, time.Now())

	_, err := dialAs(t, r, "in", "user1")
	require.Error(t, err, "assigned proxy down: dial must fail closed, not switch")
	assert.Equal(t, mine, assignedTo(t, r, "in", "user1"), "binding must not move on unreachability")
	// The other user is unaffected.
	_, err = dialAs(t, r, "in", "user2")
	require.NoError(t, err)
}

// TestStickyMemberLossReassigns: when the assigned member LEAVES the pool,
// the binding is void and the user is re-placed on a free member; everyone
// else keeps theirs.
func TestStickyMemberLossReassigns(t *testing.T) {
	r, cfg := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	before1 := assignedTo(t, r, "in", "user1")
	before2 := assignedTo(t, r, "in", "user2")
	require.NotEqual(t, before1, before2)

	// Drop user1's member from the pool.
	remaining := []string{}
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("ob%d", i)
		if id != before1 {
			remaining = append(remaining, id)
		}
	}
	cfg.SetPool(&config.Pool{ID: "p", OutboundIDs: remaining, Selector: config.SelectorSpec{Type: "roundrobin"}})
	r.Rebuild()

	after1 := assignedTo(t, r, "in", "user1")
	assert.NotEmpty(t, after1, "user1 must be re-placed after membership loss")
	assert.NotEqual(t, before1, after1)
	assert.Equal(t, before2, assignedTo(t, r, "in", "user2"), "user2 must not move")
	got, err := dialAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, after1, got)
}

// TestStickyStaticPinReservesMember: a user with an explicit outbound_id
// policy keeps that proxy, and the allocator never hands it to a
// distributed user (exclusive isolation covers operator pins too).
func TestStickyStaticPinReservesMember(t *testing.T) {
	in := stickyInbound("in", "p", true, "user1", "user2", "pinned")
	in.Users[2].Policy = &config.InboundPolicy{OutboundID: "ob1"}
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil, []*config.Inbound{in})
	t.Cleanup(r.Close)

	got, err := dialAs(t, r, "in", "pinned")
	require.NoError(t, err)
	assert.Equal(t, "ob1", got, "explicit pin keeps its route")
	for _, u := range []string{"user1", "user2"} {
		id, err := dialAs(t, r, "in", u)
		require.NoError(t, err)
		assert.NotEqual(t, "ob1", id, "%s must not ride the reserved pin", u)
	}
}

// TestStickyNonExclusiveShares: without Exclusive, users stick but may share
// a member when the pool is smaller than the user count — no fail-closed.
func TestStickyNonExclusiveShares(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(1),
		[]*config.Pool{stickyPool("p", 1)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", false, "user1", "user2")})
	t.Cleanup(r.Close)

	for _, u := range []string{"user1", "user2"} {
		id, err := dialAs(t, r, "in", u)
		require.NoError(t, err)
		assert.Equal(t, "ob1", id)
	}
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.False(t, v.Exclusive)
	assert.Empty(t, v.Unassigned)
	assert.Len(t, v.Assignments, 2)
}

// TestStickyNoAuthScope: a userless session inbound binds the whole listener
// to one member; every (unauthenticated) request rides it.
func TestStickyNoAuthScope(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true)})
	t.Cleanup(r.Close)

	first, err := dialAs(t, r, "in", "")
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		got, err := dialAs(t, r, "in", "")
		require.NoError(t, err)
		assert.Equal(t, first, got)
	}
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	require.Len(t, v.Assignments, 1)
	assert.Equal(t, "", v.Assignments[0].User)
	assert.Equal(t, "in", v.Assignments[0].Scope)
}

// TestStickySweepOnConfigChange: bindings are swept when their scope stops
// participating — user removed, session turned off, inbound deleted.
func TestStickySweepOnConfigChange(t *testing.T) {
	in := stickyInbound("in", "p", true, "user1", "user2")
	r, cfg, ms, _ := testRouterMS(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil, []*config.Inbound{in})
	t.Cleanup(r.Close)
	require.Len(t, ms.SessionAssignments(), 2)

	// Remove user2 → its binding is swept, user1 keeps theirs.
	in2 := stickyInbound("in", "p", true, "user1")
	cfg.SetInbound(in2)
	r.Rebuild()
	require.Len(t, ms.SessionAssignments(), 1)
	assert.Equal(t, "in/user1", ms.SessionAssignments()["in/user1"].Scope)

	// Turn the session off → all bindings swept, plain pool routing returns.
	in3 := stickyInbound("in", "p", true, "user1")
	in3.Session = nil
	cfg.SetInbound(in3)
	r.Rebuild()
	assert.Empty(t, ms.SessionAssignments())
	_, ok := r.StickySessions("in")
	assert.False(t, ok, "no session spec → no sticky view")

	// Delete the inbound entirely.
	cfg.SetInbound(stickyInbound("gone", "p", true, "x"))
	r.Rebuild()
	require.Len(t, ms.SessionAssignments(), 1)
	cfg.DeleteInbound("gone")
	r.Rebuild()
	assert.Empty(t, ms.SessionAssignments())
}

// TestStickyUnresolvedUserFailsClosed: a user whose pool override names a
// missing pool must fail closed, never fall through to the inbound's shared
// route (which would leak it onto another user's proxy).
func TestStickyUnresolvedUserFailsClosed(t *testing.T) {
	in := stickyInbound("in", "p", true, "user1", "broken")
	in.Users[1].Policy = &config.InboundPolicy{PoolID: "no-such-pool"}
	r, _ := testRouter(t, stickyOutbounds(2),
		[]*config.Pool{stickyPool("p", 2)}, nil, []*config.Inbound{in})
	t.Cleanup(r.Close)

	_, err := dialAs(t, r, "in", "broken")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "want session deny, got %v", err)
	_, err = dialAs(t, r, "in", "user1")
	require.NoError(t, err)
}

// TestReleaseSticky: releasing a binding re-places the scope on a different
// free member when one exists, and the released member becomes free for
// future placements. Error cases map to the API's 404.
func TestReleaseSticky(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	before := assignedTo(t, r, "in", "user1")
	require.NoError(t, r.ReleaseSticky("in", "user1"))
	after := assignedTo(t, r, "in", "user1")
	assert.NotEqual(t, before, after, "release must prefer a different free member")
	assert.NotEqual(t, assignedTo(t, r, "in", "user2"), after, "isolation holds after release")
	got, err := dialAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Equal(t, after, got)

	assert.True(t, errors.Is(r.ReleaseSticky("in", "nobody"), ErrNoBinding))
	assert.True(t, errors.Is(r.ReleaseSticky("no-such-inbound", "user1"), ErrNotSticky))
}

// TestReleaseStickyNoAlternativeKeepsProxy: with every other member taken,
// release is best-effort — the scope keeps its old proxy rather than failing
// closed or stealing.
func TestReleaseStickyNoAlternativeKeepsProxy(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(2),
		[]*config.Pool{stickyPool("p", 2)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	before := assignedTo(t, r, "in", "user1")
	require.NoError(t, r.ReleaseSticky("in", "user1"))
	assert.Equal(t, before, assignedTo(t, r, "in", "user1"),
		"no free alternative: keep the old proxy, never steal user2's")
}

// TestStickyNoAuthUnresolvedFailsClosed: a userless session inbound whose
// pool does not resolve must fail closed on the shared scope, never fall
// through to the all-outbounds fallback selector.
func TestStickyNoAuthUnresolvedFailsClosed(t *testing.T) {
	in := stickyInbound("in", "missing-pool", true)
	r, _ := testRouter(t, stickyOutbounds(2),
		[]*config.Pool{stickyPool("p", 2)}, nil, []*config.Inbound{in})
	t.Cleanup(r.Close)

	_, err := dialAs(t, r, "in", "")
	require.Error(t, err)
	assert.True(t, errors.Is(err, errSessionUnassigned), "want session deny, got %v", err)
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Equal(t, []string{""}, v.Unassigned)
}

// TestStickyFilterAwareAllocation: the allocator must place users only on
// filter-ADMISSIBLE members. A pool mixing protocols with a protocol filter
// would otherwise hand a user an excluded member whose pin denies every
// request forever — even while admissible members sit free.
func TestStickyFilterAwareAllocation(t *testing.T) {
	obs := stickyOutbounds(4)
	// ob3/ob4 speak a different protocol; the pool admits only testdirect.
	obs[2].Protocol = "testchain"
	obs[2].Config["id"] = "ob3"
	obs[3].Protocol = "testchain"
	obs[3].Config["id"] = "ob4"
	pool := stickyPool("p", 4)
	pool.Filters = []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testdirect"}}}}
	// Four users, two admissible members: exclusive distribution must place
	// exactly two (on ob1/ob2) and deny the rest — never "place" a user on an
	// excluded member whose pin would deny every request forever.
	r, _ := testRouter(t, obs, []*config.Pool{pool}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2", "user3", "user4")})
	t.Cleanup(r.Close)

	v, ok := r.StickySessions("in")
	require.True(t, ok)
	require.Len(t, v.Assignments, 2, "only the admissible members are placeable")
	require.Len(t, v.Unassigned, 2)
	seen := map[string]string{}
	for _, a := range v.Assignments {
		assert.Contains(t, []string{"ob1", "ob2"}, a.OutboundID)
		id, err := dialAs(t, r, "in", a.User)
		require.NoError(t, err, "%s must ride its admissible pin", a.User)
		assert.Equal(t, a.OutboundID, id)
		seen[a.User] = id
	}
	assert.Len(t, seen, 2)
	for u, id := range seen {
		for u2, id2 := range seen {
			if u != u2 {
				assert.NotEqual(t, id, id2, "exclusive isolation over the admissible set")
			}
		}
	}
}

// TestStickyUserFilterAwareAllocation: a per-user policy filter narrows that
// user's candidate set only — the user is placed inside its own admissible
// subset, other users keep the whole pool, and isolation still holds.
func TestStickyUserFilterAwareAllocation(t *testing.T) {
	obs := stickyOutbounds(3)
	obs[2].Protocol = "testchain"
	obs[2].Config["id"] = "ob3"
	in := stickyInbound("in", "p", true, "user1", "user2")
	in.Users[1].Policy = &config.InboundPolicy{
		Filters: []config.FilterSpec{{Type: "protocol", Params: map[string]any{"allow": []any{"testchain"}}}},
	}
	r, _ := testRouter(t, obs, []*config.Pool{stickyPool("p", 3)}, nil, []*config.Inbound{in})
	t.Cleanup(r.Close)

	id2, err := dialAs(t, r, "in", "user2")
	require.NoError(t, err)
	assert.Equal(t, "ob3", id2, "user2's own filter admits only ob3")
	id1, err := dialAs(t, r, "in", "user1")
	require.NoError(t, err)
	assert.Contains(t, []string{"ob1", "ob2"}, id1, "user1 keeps the unfiltered pool")
	assert.NotEqual(t, id1, id2)
}

// TestStickyFilterExcludedBindingFailsClosedNoMove: a KEPT binding whose
// member turns filter-excluded (a config change, or a latency spike past the
// operator's max) keeps its pin and fails closed at dispatch — it is NOT
// re-placed onto another member, which would silently switch the account's
// exit IP. Reassignment stays reserved for pool departure / operator release.
func TestStickyFilterExcludedBindingFailsClosedNoMove(t *testing.T) {
	r, cfg := testRouter(t, stickyOutbounds(3),
		[]*config.Pool{stickyPool("p", 3)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	mine := assignedTo(t, r, "in", "user1")
	require.NotEmpty(t, mine)
	// Turn user1's member inadmissible: flip its protocol to testchain and
	// re-publish the pool admitting testdirect only. The member stays in the
	// pool (raw membership unchanged), so the binding must survive.
	obs := stickyOutbounds(3)
	for _, o := range obs {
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
	_, err := dialAs(t, r, "in", "user1")
	require.Error(t, err, "excluded pin fails closed at dispatch")
	assert.False(t, errors.Is(err, errSessionUnassigned), "the scope IS assigned; the failure is the filter gate")
	// user2 is untouched and keeps riding its admissible member.
	_, err = dialAs(t, r, "in", "user2")
	require.NoError(t, err)
}

// TestStickyChainMemberPool: a path-pool (chain members) distributes the
// same way — a user bound to a chain member rides that member's entry hop
// and the pin expands through the ordinary chain-member dispatch.
func TestStickyChainMemberPool(t *testing.T) {
	obs := stickyOutbounds(2) // ob1, ob2
	chains := []*config.ChainSpec{
		{ID: "hop", Layers: []string{"ob2"}},
	}
	pool := &config.Pool{
		ID:          "p",
		OutboundIDs: []string{"ob1"},
		ChainIDs:    []string{"hop"},
		Selector:    config.SelectorSpec{Type: "roundrobin"},
	}
	r, _ := testRouter(t, obs, []*config.Pool{pool}, chains,
		[]*config.Inbound{stickyInbound("in", "p", true, "user1", "user2")})
	t.Cleanup(r.Close)

	seen := map[string]string{}
	for _, u := range []string{"user1", "user2"} {
		id, err := dialAs(t, r, "in", u)
		require.NoError(t, err, u)
		seen[u] = id
	}
	assert.Len(t, map[string]bool{seen["user1"]: true, seen["user2"]: true}, 2,
		"exclusive distribution over outbound + chain members: %v", seen)
	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.Empty(t, v.Unassigned)
	for _, a := range v.Assignments {
		assert.Contains(t, []string{"ob1", "hop"}, a.OutboundID)
	}
}

// TestStickyViewShape: the API read model carries the exclusive flag, sorted
// assignments with scope/user/outbound, and an empty (non-nil) unassigned
// list when everyone is placed.
func TestStickyViewShape(t *testing.T) {
	r, _ := testRouter(t, stickyOutbounds(2),
		[]*config.Pool{stickyPool("p", 2)}, nil,
		[]*config.Inbound{stickyInbound("in", "p", true, "zed", "amy")})
	t.Cleanup(r.Close)

	v, ok := r.StickySessions("in")
	require.True(t, ok)
	assert.True(t, v.Exclusive)
	assert.Equal(t, "in", v.InboundID)
	require.Len(t, v.Assignments, 2)
	assert.Equal(t, "in/amy", v.Assignments[0].Scope, "assignments sorted by scope")
	assert.Equal(t, "amy", v.Assignments[0].User)
	assert.NotEmpty(t, v.Assignments[0].OutboundID)
	assert.False(t, v.Assignments[0].AssignedAt.IsZero())
	assert.NotNil(t, v.Unassigned)
	assert.Empty(t, v.Unassigned)

	_, ok = r.StickySessions("missing")
	assert.False(t, ok)
}
