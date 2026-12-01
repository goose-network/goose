// Sticky-session end-to-end tests: one inbound listener port carries two
// user/pass pairs, and each user rides a DISTINCT real upstream proxy —
// proven by the response body, which each fixed CONNECT proxy stamps with
// its own identity (it tunnels to its own origin regardless of the CONNECT
// target, so the body names the proxy the request actually exited through).
// This is the fingerprint-browser multi-account shape: user1's traffic can
// never appear to come from user2's proxy, across connections and restarts.
package integration

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startFixedProxy runs a minimal CONNECT proxy that ignores the requested
// target and tunnels every connection to its own fixed HTTP origin, whose
// responses are stamped "exit:<name>". The response body therefore proves
// WHICH proxy served the request, not just that some proxy did.
func startFixedProxy(t *testing.T, name string) string {
	t.Helper()
	// The fixed origin.
	originLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	origin := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "exit:%s", name)
	})}
	go origin.Serve(originLn)
	t.Cleanup(func() { origin.Close(); originLn.Close() })
	originAddr := originLn.Addr().String()

	// The CONNECT front.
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
				// Ignore req.Host: tunnel to the fixed origin instead.
				up, err := net.DialTimeout("tcp", originAddr, 2*time.Second)
				if err != nil {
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
	return ln.Addr().String()
}

// stickyEngineCfg builds a store with two http outbounds (one per fixed
// proxy), a pool over both, and a sticky-exclusive inbound carrying
// user1/user2. dbPath is explicit so a restart test can reuse it.
func stickyEngineCfg(t *testing.T, dbPath, protocol string, proxy1, proxy2 string) (*config.Store, string) {
	t.Helper()
	store := config.NewStore()
	store.SetEngine(config.Engine{Stack: "system", API: config.APIConfig{Listen: "127.0.0.1:0"}, DB: dbPath})
	store.SetOutbound(&config.OutboundSpec{ID: "proxy1", Protocol: "http", Config: map[string]any{"address": proxy1}})
	store.SetOutbound(&config.OutboundSpec{ID: "proxy2", Protocol: "http", Config: map[string]any{"address": proxy2}})
	store.SetPool(&config.Pool{ID: "fleet", OutboundIDs: []string{"proxy1", "proxy2"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
	port := freePort(t)
	store.SetInbound(&config.Inbound{
		ID:       "multi",
		Protocol: protocol,
		Listen:   fmt.Sprintf("127.0.0.1:%d", port),
		Users: []config.User{
			{Username: "user1", Password: "pass1"},
			{Username: "user2", Password: "pass2"},
		},
		Policy:  config.InboundPolicy{PoolID: "fleet"},
		Session: &config.SessionSpec{Exclusive: true},
	})
	return store, fmt.Sprintf("127.0.0.1:%d", port)
}

// getThrough issues a plain-HTTP GET through the inbound proxy with the
// given credentials (scheme selects HTTP-proxy vs SOCKS5) and returns the
// status and body — the body names the exit proxy that actually served it.
func getThrough(t *testing.T, scheme, addr, user, pass, target string) (int, string, error) {
	t.Helper()
	proxyURL := scheme + "://" + addr
	if user != "" {
		proxyURL = scheme + "://" + user + ":" + pass + "@" + addr
	}
	cli := &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{
		Proxy:             http.ProxyURL(mustURL(proxyURL)),
		DisableKeepAlives: true, // a fresh proxy connection per request
	}}
	resp, err := cli.Get(target)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

// TestStickySessionsHTTPTwoUsersDistinctProxies is the goal scenario over a
// real HTTP inbound: user1&pass1 and user2&pass2 on ONE port exit through
// DIFFERENT proxies, every request sticks, and the bodies prove it.
func TestStickySessionsHTTPTwoUsersDistinctProxies(t *testing.T) {
	p1 := startFixedProxy(t, "proxy1")
	p2 := startFixedProxy(t, "proxy2")
	store, addr := stickyEngineCfg(t, filepath.Join(t.TempDir(), "sticky.db"), "http", p1, p2)
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()

	const target = "http://account.example.com/login"
	st1, b1, err := getThrough(t, "http", addr, "user1", "pass1", target)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st1)
	st2, b2, err := getThrough(t, "http", addr, "user2", "pass2", target)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, st2)
	assert.Contains(t, []string{"exit:proxy1", "exit:proxy2"}, b1)
	assert.Contains(t, []string{"exit:proxy1", "exit:proxy2"}, b2)
	assert.NotEqual(t, b1, b2, "user2 must NOT ride user1's proxy (risk isolation)")

	// Repeated fresh connections keep each user on its own exit.
	for i := 0; i < 3; i++ {
		_, got1, err := getThrough(t, "http", addr, "user1", "pass1", target)
		require.NoError(t, err)
		assert.Equal(t, b1, got1, "user1 must stick")
		_, got2, err := getThrough(t, "http", addr, "user2", "pass2", target)
		require.NoError(t, err)
		assert.Equal(t, b2, got2, "user2 must stick")
	}
}

// TestStickySessionsSOCKS5TwoUsersDistinctProxies: the same isolation over a
// real SOCKS5 inbound with username/password auth.
func TestStickySessionsSOCKS5TwoUsersDistinctProxies(t *testing.T) {
	p1 := startFixedProxy(t, "proxy1")
	p2 := startFixedProxy(t, "proxy2")
	store, addr := stickyEngineCfg(t, filepath.Join(t.TempDir(), "sticky.db"), "socks5", p1, p2)
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()

	const target = "http://account.example.com/login"
	_, b1, err := getThrough(t, "socks5", addr, "user1", "pass1", target)
	require.NoError(t, err)
	_, b2, err := getThrough(t, "socks5", addr, "user2", "pass2", target)
	require.NoError(t, err)
	assert.NotEqual(t, b1, b2, "SOCKS5 users must exit through distinct proxies")
	for i := 0; i < 3; i++ {
		_, got, err := getThrough(t, "socks5", addr, "user1", "pass1", target)
		require.NoError(t, err)
		assert.Equal(t, b1, got)
	}
}

// TestStickySessionsSurviveEngineRestart: close the engine, reopen the same
// config + metrics DB on a fresh engine — each user keeps the exact exit
// proxy (the binding is durable, which is what keeps an account's IP stable).
func TestStickySessionsSurviveEngineRestart(t *testing.T) {
	p1 := startFixedProxy(t, "proxy1")
	p2 := startFixedProxy(t, "proxy2")
	dbPath := filepath.Join(t.TempDir(), "sticky.db")
	store, addr := stickyEngineCfg(t, dbPath, "http", p1, p2)
	eng, err := engine.New(store)
	require.NoError(t, err)

	const target = "http://account.example.com/login"
	_, before1, err := getThrough(t, "http", addr, "user1", "pass1", target)
	require.NoError(t, err)
	_, before2, err := getThrough(t, "http", addr, "user2", "pass2", target)
	require.NoError(t, err)
	require.NotEqual(t, before1, before2)
	require.NoError(t, eng.Close())

	// Fresh engine, same DB: the listeners rebind the same port and the
	// router seeds its bindings from durable state.
	store2, _ := stickyEngineCfg(t, dbPath, "http", p1, p2)
	// Reuse the exact listen address so the restart is transparent.
	in, _ := store2.Inbound("multi")
	in.Listen = addr
	store2.SetInbound(in)
	eng2, err := engine.New(store2)
	require.NoError(t, err)
	defer eng2.Close()

	_, after1, err := getThrough(t, "http", addr, "user1", "pass1", target)
	require.NoError(t, err)
	_, after2, err := getThrough(t, "http", addr, "user2", "pass2", target)
	require.NoError(t, err)
	assert.Equal(t, before1, after1, "user1 keeps its exit IP across restart")
	assert.Equal(t, before2, after2, "user2 keeps its exit IP across restart")
}

// TestStickySessionsExhaustionFailsClosedE2E: a third user on a two-member
// exclusive pool gets no proxy — the request fails at the listener, never
// leaking onto user1's or user2's exit.
func TestStickySessionsExhaustionFailsClosedE2E(t *testing.T) {
	p1 := startFixedProxy(t, "proxy1")
	p2 := startFixedProxy(t, "proxy2")
	store, addr := stickyEngineCfg(t, filepath.Join(t.TempDir(), "sticky.db"), "http", p1, p2)
	in, _ := store.Inbound("multi")
	extra := *in // fresh spec: published store specs are immutable
	extra.Users = append(append([]config.User{}, in.Users...), config.User{Username: "user3", Password: "pass3"})
	store.SetInbound(&extra)
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()

	const target = "http://account.example.com/login"
	_, b1, err := getThrough(t, "http", addr, "user1", "pass1", target)
	require.NoError(t, err)
	_, b2, err := getThrough(t, "http", addr, "user2", "pass2", target)
	require.NoError(t, err)
	assert.NotEqual(t, b1, b2)

	// The HTTP inbound answers a failed dial with 502 (the client sees a
	// status, not a transport error). The exhausted user must get that
	// refusal — never a 200 carrying another user's exit body.
	st3, body, err := getThrough(t, "http", addr, "user3", "pass3", target)
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadGateway, st3, "exhausted user must fail closed, not share a proxy")
	assert.False(t, strings.HasPrefix(body, "exit:"), "no exit body may leak to the exhausted user")
}

// TestStickySessionsAPIAndHotReload proves the engine wires the sticky seam
// (GET /api/inbounds/{id}/sticky serves the live view) and that a config
// hot-reload — adding a user beyond the pool's capacity — surfaces the new
// scope as unassigned without a restart, then recovers when the user goes.
func TestStickySessionsAPIAndHotReload(t *testing.T) {
	p1 := startFixedProxy(t, "proxy1")
	p2 := startFixedProxy(t, "proxy2")
	store, addr := stickyEngineCfg(t, filepath.Join(t.TempDir(), "sticky.db"), "http", p1, p2)
	apiPort := freePort(t)
	engCfg := store.Engine()
	engCfg.API.Listen = fmt.Sprintf("127.0.0.1:%d", apiPort)
	store.SetEngine(engCfg)
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()
	require.NoError(t, eng.StartAPI())
	apiBase := fmt.Sprintf("http://127.0.0.1:%d", apiPort)

	// Warm the data path so bindings exist, then read the API view.
	const target = "http://account.example.com/login"
	_, b1, err := getThrough(t, "http", addr, "user1", "pass1", target)
	require.NoError(t, err)
	_, b2, err := getThrough(t, "http", addr, "user2", "pass2", target)
	require.NoError(t, err)
	require.NotEqual(t, b1, b2)

	view := func() core.StickyView {
		var v core.StickyView
		require.Eventually(t, func() bool {
			resp, err := http.Get(apiBase + "/api/inbounds/multi/sticky")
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
	// The API's outbound IDs match the exits the traffic actually rode.
	byUser := map[string]string{}
	for _, a := range v.Assignments {
		byUser[a.User] = a.OutboundID
	}
	assert.Equal(t, "exit:"+byUser["user1"], b1)
	assert.Equal(t, "exit:"+byUser["user2"], b2)

	// Hot-reload: a third user on the two-member exclusive pool. The watch
	// goroutine rebuilds; the new scope must surface as unassigned.
	// Replace with a FRESH spec — store specs are immutable once published
	// (the watch goroutine reads them concurrently; mutating the stored
	// pointer in place is a data race, and the API itself always replaces).
	in, _ := store.Inbound("multi")
	hot := *in
	hot.Users = append(append([]config.User{}, in.Users...), config.User{Username: "user3", Password: "pass3"})
	store.SetInbound(&hot)
	require.Eventually(t, func() bool {
		v = view()
		return len(v.Unassigned) == 1 && v.Unassigned[0] == "user3"
	}, 5*time.Second, 50*time.Millisecond, "hot-reloaded user3 must appear unassigned")
	assert.Len(t, v.Assignments, 2)

	// Remove the extra user: the view recovers, the original pins intact.
	back := *in
	back.Users = append([]config.User{}, in.Users[:2]...)
	store.SetInbound(&back)
	require.Eventually(t, func() bool {
		v = view()
		return len(v.Assignments) == 2 && len(v.Unassigned) == 0
	}, 5*time.Second, 50*time.Millisecond, "view must recover after the user is removed")
	for _, a := range v.Assignments {
		assert.Equal(t, byUser[a.User], a.OutboundID, "existing users must not move")
	}
}
