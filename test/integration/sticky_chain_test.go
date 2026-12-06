// Sticky-session chain-route end-to-end tests: the inbound's policy names a
// two-layer chain [fronts pool, exits pool]. The prefix (fronts) keeps normal
// per-request selection while the LAST layer (exits) is pinned per user —
// proven by real traffic: each front is a FORWARDING CONNECT proxy (honors
// req.Host, so it can serve as a chain front), each exit is a FIXED CONNECT
// proxy (ignores req.Host and stamps "exit:<name>", so the response body
// names the proxy the request actually exited through). The fronts' atomic
// CONNECT counters prove the prefix rotates even while the exit body sticks —
// attributed PER USER: within one user's own request window BOTH front
// counters must advance (aggregate counters would tolerate a static per-user
// prefix, e.g. user1->front1 always and user2->front2 always).
package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startForwardProxy runs a real CONNECT proxy that HONORS req.Host: it dials
// the requested target, replies 200 and copies both ways (draining br's
// buffered bytes past the CONNECT line first). Unlike startFixedProxy it can
// serve as a chain FRONT — a fixed proxy would tunnel every request to its
// own origin and fake the exit proof. Accepted CONNECTs are counted
// atomically so tests can prove the prefix rotated across fronts.
func startForwardProxy(t *testing.T, name string) (string, *atomic.Int64) {
	t.Helper()
	var connects atomic.Int64
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				c.SetDeadline(time.Now().Add(10 * time.Second))
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				connects.Add(1)
				// Honor req.Host: tunnel to the REQUESTED target (the next
				// hop's proxy server), never to a fixed origin.
				up, err := net.DialTimeout("tcp", req.Host, 2*time.Second)
				if err != nil {
					fmt.Fprintf(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
					return
				}
				defer up.Close()
				if _, err := c.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
					return
				}
				c.SetDeadline(time.Time{})
				go io.Copy(up, br) // br may hold buffered bytes past the CONNECT line
				io.Copy(c, up)
			}(c)
		}
	}()
	return ln.Addr().String(), &connects
}

// stickyChainEngineCfg builds a store with two forwarding fronts (front1,
// front2 http outbounds), one fixed exit per address (exit1..exitN http
// outbounds), pools fronts(roundrobin)/exits(roundrobin), the chain
// [fronts, exits], and a sticky-exclusive http inbound carrying user1/user2
// on policy chain_id. dbPath is explicit so the restart variant can reuse it.
func stickyChainEngineCfg(t *testing.T, dbPath, front1, front2 string, exits []string) (*config.Store, string) {
	t.Helper()
	store := config.NewStore()
	store.SetEngine(config.Engine{Stack: "system", API: config.APIConfig{Listen: "127.0.0.1:0"}, DB: dbPath})
	store.SetOutbound(&config.OutboundSpec{ID: "front1", Protocol: "http", Config: map[string]any{"address": front1}})
	store.SetOutbound(&config.OutboundSpec{ID: "front2", Protocol: "http", Config: map[string]any{"address": front2}})
	exitIDs := make([]string, 0, len(exits))
	for i, addr := range exits {
		id := fmt.Sprintf("exit%d", i+1)
		exitIDs = append(exitIDs, id)
		store.SetOutbound(&config.OutboundSpec{ID: id, Protocol: "http", Config: map[string]any{"address": addr}})
	}
	store.SetPool(&config.Pool{ID: "fronts", OutboundIDs: []string{"front1", "front2"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
	store.SetPool(&config.Pool{ID: "exits", OutboundIDs: exitIDs, Selector: config.SelectorSpec{Type: "roundrobin"}})
	store.SetChain(&config.ChainSpec{ID: "tunnel", Layers: []string{"fronts", "exits"}})
	port := freePort(t)
	store.SetInbound(&config.Inbound{
		ID:       "chainmulti",
		Protocol: "http",
		Listen:   fmt.Sprintf("127.0.0.1:%d", port),
		Users: []config.User{
			{Username: "user1", Password: "pass1"},
			{Username: "user2", Password: "pass2"},
		},
		Policy:  config.InboundPolicy{ChainID: "tunnel"},
		Session: &config.SessionSpec{Exclusive: true},
	})
	return store, fmt.Sprintf("127.0.0.1:%d", port)
}

// chainFixture bundles the loopback proxies and the inbound address.
type chainFixture struct {
	front1, front2 string
	f1c, f2c       *atomic.Int64
	exits          []string // fixed-proxy addresses, exit1..exitN
	store          *config.Store
	addr           string
	dbPath         string
}

// newChainFixture starts two forwarding fronts and n fixed exits.
func newChainFixture(t *testing.T, n int) *chainFixture {
	t.Helper()
	fx := &chainFixture{dbPath: filepath.Join(t.TempDir(), "sticky-chain.db")}
	fx.front1, fx.f1c = startForwardProxy(t, "front1")
	fx.front2, fx.f2c = startForwardProxy(t, "front2")
	for i := 1; i <= n; i++ {
		fx.exits = append(fx.exits, startFixedProxy(t, fmt.Sprintf("exit%d", i)))
	}
	fx.store, fx.addr = stickyChainEngineCfg(t, fx.dbPath, fx.front1, fx.front2, fx.exits)
	return fx
}

const chainTarget = "http://account.example.com/login"

// stickBody issues one request as user/pass and requires the pinned exit's
// body — the exit proof for a chain-routed sticky scope.
func stickBody(t *testing.T, addr, user, pass, want string) {
	t.Helper()
	st, body, err := getThrough(t, "http", addr, user, pass, chainTarget)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st)
	require.Equal(t, want, body, "%s must ride its pinned exit through the chain front", user)
}

// requirePrefixRotation issues 4 requests as ONE user and requires that BOTH
// forwarding fronts served part of that single user's window: snapshot the
// CONNECT counters immediately before the burst, then assert both deltas are
// positive. A per-user STATIC prefix (user1->front1 always, user2->front2
// always) leaves identical aggregate counters but fails one user's window.
func requirePrefixRotation(t *testing.T, fx *chainFixture, user, pass, want, phase string) {
	t.Helper()
	f1, f2 := fx.f1c.Load(), fx.f2c.Load()
	for i := 0; i < 4; i++ {
		stickBody(t, fx.addr, user, pass, want)
	}
	assert.Positive(t, fx.f1c.Load()-f1, "%s: front1 must serve part of %s's own prefix rotation", phase, user)
	assert.Positive(t, fx.f2c.Load()-f2, "%s: front2 must serve part of %s's own prefix rotation", phase, user)
}

// TestStickyChainSessionsDistinctExits is the goal scenario over a real
// two-layer chain: user1&user2 on ONE port exit through DIFFERENT fixed
// proxies behind rotating forwarding fronts. Bodies prove the pinned exit on
// EVERY request; the fronts' CONNECT counters prove the prefix keeps its
// per-request selection (both fronts serve one user's repeated requests).
func TestStickyChainSessionsDistinctExits(t *testing.T) {
	fx := newChainFixture(t, 2)
	eng, err := engine.New(fx.store)
	require.NoError(t, err)
	defer eng.Close()

	st1, b1, err := getThrough(t, "http", fx.addr, "user1", "pass1", chainTarget)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st1)
	st2, b2, err := getThrough(t, "http", fx.addr, "user2", "pass2", chainTarget)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st2)
	assert.Contains(t, []string{"exit:exit1", "exit:exit2"}, b1)
	assert.Contains(t, []string{"exit:exit1", "exit:exit2"}, b2)
	assert.NotEqual(t, b1, b2, "exclusive chain users must NOT share an exit proxy")

	// Repeated fresh connections: each user's body stays its pinned exit,
	// and the rotation is attributed to a SINGLE user at a time — within
	// user1's own window BOTH fronts must serve traffic (a static per-user
	// prefix would fake the aggregates while failing this), then user2's.
	requirePrefixRotation(t, fx, "user1", "pass1", b1, "initial")
	requirePrefixRotation(t, fx, "user2", "pass2", b2, "initial")
	// 10 requests through a roundrobin front pool: one front CONNECT per
	// request (the exit is reached THROUGH the front, never directly).
	assert.EqualValues(t, 10, fx.f1c.Load()+fx.f2c.Load(),
		"every request dialed exactly one front CONNECT")
}

// TestStickyChainSessionsSurviveEngineRestart proves the bindings are RE-READ
// from durable state, not deterministically RE-PLACED: JumpHash over the same
// sorted exit pool reproduces identical pins with zero persisted bindings, so
// body equality alone cannot tell the two apart. The fixture carries THREE
// exits and user1's binding is perturbed before the restart — the API release
// moves user1 off its deterministic fresh choice onto the free third member
// (user2 holds one of the other two, so releaseAvoid has a real alternative).
// After close + reopen of the same config + metrics DB, the RELEASED pin must
// survive (traffic bodies AND the sticky API view), and untouched user2 must
// keep its exact AssignedAt — the keep-path preserves the durable stamp while
// re-placement would stamp a new time. The post-restart prefix rotation is
// asserted on counter DELTAS attributed to a single user's own burst, so
// pre-restart traffic cannot mask a frozen prefix.
func TestStickyChainSessionsSurviveEngineRestart(t *testing.T) {
	fx := newChainFixture(t, 3)
	apiPort := freePort(t)
	engCfg := fx.store.Engine()
	engCfg.API.Listen = fmt.Sprintf("127.0.0.1:%d", apiPort)
	fx.store.SetEngine(engCfg)
	eng, err := engine.New(fx.store)
	require.NoError(t, err)
	require.NoError(t, eng.StartAPI())
	apiBase := fmt.Sprintf("http://127.0.0.1:%d", apiPort)

	view := func() core.StickyView {
		var v core.StickyView
		require.Eventually(t, func() bool {
			resp, err := http.Get(apiBase + "/api/inbounds/chainmulti/sticky")
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return false
			}
			return json.NewDecoder(resp.Body).Decode(&v) == nil
		}, 5*time.Second, 50*time.Millisecond, "sticky API view must come up")
		return v
	}

	st1, before1, err := getThrough(t, "http", fx.addr, "user1", "pass1", chainTarget)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st1)
	st2, before2, err := getThrough(t, "http", fx.addr, "user2", "pass2", chainTarget)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st2)
	require.NotEqual(t, before1, before2)

	v := view()
	require.Len(t, v.Assignments, 2)
	assert.Empty(t, v.Unassigned)
	byUser := map[string]core.SessionAssignment{}
	for _, a := range v.Assignments {
		byUser[a.User] = a
	}
	assert.Equal(t, "exit:"+byUser["user1"].OutboundID, before1)
	assert.Equal(t, "exit:"+byUser["user2"].OutboundID, before2)

	// Perturb user1's binding through the live API: release re-places it on
	// a DIFFERENT free exit (never user2's). The engine started with an
	// empty durable state, so user1's pre-release pin IS the deterministic
	// fresh JumpHash choice over the sorted three-member pool — the released
	// pin differing from it is exactly what a zero-binding re-placement
	// after restart could never reproduce.
	req, err := http.NewRequest(http.MethodDelete, apiBase+"/api/inbounds/chainmulti/sticky?user=user1", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	var released string
	var releasedAt time.Time
	require.Eventually(t, func() bool {
		v = view()
		for _, a := range v.Assignments {
			if a.User == "user1" && a.OutboundID != byUser["user1"].OutboundID {
				released = a.OutboundID
				releasedAt = a.AssignedAt
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "released user1 must be re-placed on a different exit")
	assert.NotEqual(t, byUser["user2"].OutboundID, released, "release must never steal another user's exit")
	want1 := "exit:" + released
	stickBody(t, fx.addr, "user1", "pass1", want1)
	stickBody(t, fx.addr, "user2", "pass2", before2)

	require.NoError(t, eng.Close()) // closes listeners, API, router AND the metrics store before the DB is reopened

	// Fresh engine, same DB, same three-member config: the listener rebinds
	// the same port and the router must seed its chain-scope bindings from
	// durable state instead of re-placing them.
	store2, _ := stickyChainEngineCfg(t, fx.dbPath, fx.front1, fx.front2, fx.exits)
	cfg2 := store2.Engine()
	cfg2.API.Listen = fmt.Sprintf("127.0.0.1:%d", apiPort)
	store2.SetEngine(cfg2)
	in, _ := store2.Inbound("chainmulti")
	in.Listen = fx.addr // reuse the exact listen address so the restart is transparent
	store2.SetInbound(in)
	eng2, err := engine.New(store2)
	require.NoError(t, err)
	defer eng2.Close()
	require.NoError(t, eng2.StartAPI())

	// Traffic proves the RELEASED pin survived — user1 keeps the exit the
	// release chose, not the one a fresh placement would re-derive — and
	// each user's own post-restart burst rotates over BOTH fronts (counter
	// deltas, snapshotted immediately before the burst: the cumulative
	// counters are already positive from pre-restart traffic).
	requirePrefixRotation(t, fx, "user1", "pass1", want1, "post-restart")
	requirePrefixRotation(t, fx, "user2", "pass2", before2, "post-restart")

	// The API view agrees: user1 holds the released pin, and untouched
	// user2 preserves its exact durable AssignedAt across the restart.
	v2 := view()
	require.Len(t, v2.Assignments, 2)
	assert.Empty(t, v2.Unassigned)
	after := map[string]core.SessionAssignment{}
	for _, a := range v2.Assignments {
		after[a.User] = a
	}
	assert.Equal(t, released, after["user1"].OutboundID,
		"the RELEASED pin must survive restart — proof the binding was re-read from durable state, not re-placed")
	assert.Equal(t, byUser["user2"].OutboundID, after["user2"].OutboundID, "user2 keeps its exit across restart")
	assert.True(t, after["user2"].AssignedAt.Equal(byUser["user2"].AssignedAt),
		"untouched binding must keep its durable AssignedAt across restart (re-placement would stamp a new time): before=%s after=%s",
		byUser["user2"].AssignedAt, after["user2"].AssignedAt)
	assert.True(t, after["user1"].AssignedAt.Equal(releasedAt),
		"the re-placed binding's AssignedAt must also survive restart (keep-path, not a fresh stamp): before=%s after=%s",
		releasedAt, after["user1"].AssignedAt)
}

// TestStickyChainSessionsAPIReleaseReplaces: the live sticky view names each
// user's pinned EXIT member (not the front), and DELETE releases one user's
// binding so the distributor re-places it on a DIFFERENT free exit — the
// body flips while the other user's pin is untouched. Three exits give the
// release somewhere to go: with only two, the released user's old exit is
// the sole free member and releaseAvoid keeps it (best effort).
func TestStickyChainSessionsAPIReleaseReplaces(t *testing.T) {
	fx := newChainFixture(t, 3)
	apiPort := freePort(t)
	engCfg := fx.store.Engine()
	engCfg.API.Listen = fmt.Sprintf("127.0.0.1:%d", apiPort)
	fx.store.SetEngine(engCfg)
	eng, err := engine.New(fx.store)
	require.NoError(t, err)
	defer eng.Close()
	require.NoError(t, eng.StartAPI())
	apiBase := fmt.Sprintf("http://127.0.0.1:%d", apiPort)

	_, b1, err := getThrough(t, "http", fx.addr, "user1", "pass1", chainTarget)
	require.NoError(t, err)
	_, b2, err := getThrough(t, "http", fx.addr, "user2", "pass2", chainTarget)
	require.NoError(t, err)
	require.NotEqual(t, b1, b2)

	view := func() core.StickyView {
		var v core.StickyView
		require.Eventually(t, func() bool {
			resp, err := http.Get(apiBase + "/api/inbounds/chainmulti/sticky")
			if err != nil {
				return false
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return false
			}
			return json.NewDecoder(resp.Body).Decode(&v) == nil
		}, 5*time.Second, 50*time.Millisecond, "sticky API view must come up")
		return v
	}
	v := view()
	assert.True(t, v.Exclusive)
	require.Len(t, v.Assignments, 2)
	assert.Empty(t, v.Unassigned)
	// The API's outbound IDs are the EXIT members the traffic actually rode.
	byUser := map[string]string{}
	for _, a := range v.Assignments {
		byUser[a.User] = a.OutboundID
	}
	assert.Equal(t, "exit:"+byUser["user1"], b1)
	assert.Equal(t, "exit:"+byUser["user2"], b2)
	assert.Contains(t, []string{"exit1", "exit2", "exit3"}, byUser["user1"])
	assert.Contains(t, []string{"exit1", "exit2", "exit3"}, byUser["user2"])

	// Release user1: the re-placement must avoid the old exit and land on
	// the free third one (never steal user2's).
	req, err := http.NewRequest(http.MethodDelete, apiBase+"/api/inbounds/chainmulti/sticky?user=user1", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)

	var newPin string
	require.Eventually(t, func() bool {
		v = view()
		for _, a := range v.Assignments {
			if a.User == "user1" && a.OutboundID != byUser["user1"] {
				newPin = a.OutboundID
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond, "released user1 must be re-placed on a different exit")
	assert.NotEqual(t, byUser["user2"], newPin, "release must never steal another user's exit")
	for _, a := range v.Assignments {
		if a.User == "user2" {
			assert.Equal(t, byUser["user2"], a.OutboundID, "user2's pin must be untouched by user1's release")
		}
	}
	// Traffic proves the flip: user1's body now names the NEW fixed proxy.
	for i := 0; i < 3; i++ {
		stickBody(t, fx.addr, "user1", "pass1", "exit:"+newPin)
		stickBody(t, fx.addr, "user2", "pass2", b2)
	}
}
