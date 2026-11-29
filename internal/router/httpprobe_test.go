// HTTP reachability probe tests: a probe issues a real HTTP request toward a
// target through a chosen route and records the response. The topology is the
// reachability fixture's — a SOCKS5 relay the engine can dial, a work server
// the local network may or may not reach — with a local HTTP server as the
// target, so "does traffic through this route work end to end" is answered by
// a real response rather than a handshake.
package router

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/metrics"
	"github.com/goose-network/goose/internal/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// probeTarget is an HTTP server that echoes what it received, so a probe's
// request (method, headers, body) is observable in the response a probe
// records.
func probeTarget(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Echo-Method", r.Method)
		w.Header().Set("X-Echo-Token", r.Header.Get("X-Token"))
		w.Header().Set("X-Echo-Agent", r.Header.Get("User-Agent"))
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "method=%s path=%s body=%s", r.Method, r.URL.Path, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// newProbeOnlyRouter builds a router whose dial sweep is disabled and which
// has one SOCKS5 outbound, so the only metric rows in play are HTTP probe
// rows. That isolation is what makes the probe rows' leg-aware reachability
// evidence observable on its own.
func newProbeOnlyRouter(t *testing.T) (*Router, *metrics.Store) {
	t.Helper()
	registerTestPlugins()
	addr := socks5Server(t)
	stk, err := stack.New("system")
	require.NoError(t, err)
	t.Cleanup(func() { stk.Close() })
	cfg := config.NewStore() // Probes zero value: no dial sweep
	cfg.SetOutbound(&config.OutboundSpec{ID: "work", Protocol: "socks5", Config: map[string]any{"address": addr}})
	ms, err := metrics.Open(t.TempDir() + "/m.db")
	require.NoError(t, err)
	t.Cleanup(func() { ms.Close() })
	r := New(cfg, ms, stk)
	t.Cleanup(r.Close)
	return r, ms
}

// TestHTTPProbeThroughOutbound verifies the core case: a request toward a
// target through one outbound really rides that outbound's tunnel, and the
// recorded result carries the response.
func TestHTTPProbeThroughOutbound(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL + "/ip"},
		Routes:  []string{"outbound:relay"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)

	p := res[0]
	assert.True(t, p.Success, "probe through a working route should get a response: %s", p.Error)
	assert.Equal(t, http.StatusOK, p.Status)
	assert.Equal(t, "outbound:relay", p.Route)
	assert.Equal(t, target.URL+"/ip", p.Target)
	assert.Equal(t, "GET", p.Method)
	assert.Contains(t, p.Body, "method=GET path=/ip")
	assert.Equal(t, "goose-probe/1.0", p.Headers["X-Echo-Agent"], "a default User-Agent is supplied")
	assert.Greater(t, p.Latency, time.Duration(0))
	assert.False(t, p.StartedAt.IsZero())

	// The result is durable before the call returns, so a caller that times
	// out on the response still finds the row.
	rows, err := f.ms.RecentHTTPProbes(10, "outbound:relay")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, p.ID, rows[0].ID)
}

// TestHTTPProbeSendsMethodHeadersBody verifies the spec's request reaches the
// target verbatim: method, custom headers and body.
func TestHTTPProbeSendsMethodHeadersBody(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL + "/submit"},
		Method:  "POST",
		Headers: map[string]string{"X-Token": "sekret", "Content-Type": "application/json"},
		Body:    `{"a":1}`,
		Routes:  []string{"outbound:relay"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)

	p := res[0]
	require.True(t, p.Success, p.Error)
	assert.Equal(t, "POST", p.Method)
	assert.Equal(t, "sekret", p.Headers["X-Echo-Token"])
	assert.Contains(t, p.Body, `method=POST path=/submit body={"a":1}`)
}

// TestHTTPProbeFanout verifies one round covers every (target, route) pair:
// targets in spec order, routes in expanded order, one result each.
func TestHTTPProbeFanout(t *testing.T) {
	f := newReachFixture(t, false)
	t1, t2 := probeTarget(t), probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{t1.URL + "/one", t2.URL + "/two"},
		Routes:  []string{"outbound:relay", "direct"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 4)

	var got []string
	for _, p := range res {
		got = append(got, p.Route+" "+p.Target)
		assert.True(t, p.Success, "%s via %s: %s", p.Target, p.Route, p.Error)
	}
	assert.Equal(t, []string{
		"outbound:relay " + t1.URL + "/one",
		"direct " + t1.URL + "/one",
		"outbound:relay " + t2.URL + "/two",
		"direct " + t2.URL + "/two",
	}, got)
}

// TestHTTPProbeDefaultsToEveryOutbound verifies an empty route list probes
// every built outbound, and that a route which cannot be dialed yields a
// failed result rather than an error for the whole round — an unreachable
// route is exactly what a probe is for.
func TestHTTPProbeDefaultsToEveryOutbound(t *testing.T) {
	f := newReachFixture(t, true) // the local network blocks the work server
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 2, "one result per built outbound")

	byRoute := map[string]core.HTTPProbe{}
	for _, p := range res {
		byRoute[p.Route] = p
	}
	require.Contains(t, byRoute, "outbound:relay")
	require.Contains(t, byRoute, "outbound:work")
	assert.True(t, byRoute["outbound:relay"].Success, byRoute["outbound:relay"].Error)
	assert.False(t, byRoute["outbound:work"].Success, "a blocked route must fail")
	assert.Contains(t, byRoute["outbound:work"].Error, "blocked by local network")
	assert.Equal(t, phaseConnect, byRoute["outbound:work"].Phase,
		"the local→proxy leg failed, even when the reason is unclassifiable")
	assert.Zero(t, byRoute["outbound:work"].Status, "no response arrived")
}

// TestHTTPProbeThroughPool verifies a route reference that is not a single
// outbound — a pool — is probed through the pool's own selection path, the
// same one dispatch uses.
func TestHTTPProbeThroughPool(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL},
		Routes:  []string{"pool:relays"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.True(t, res[0].Success, res[0].Error)
	assert.Equal(t, "pool:relays", res[0].Route)
}

// TestHTTPProbeTruncatesBody verifies the body cap is reported as a fact: a
// body longer than MaxBodyBytes is cut to it and Truncated is set, so a regex
// that misses knows why.
func TestHTTPProbeTruncatesBody(t *testing.T) {
	f := newReachFixture(t, false)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, strings.Repeat("x", 5000))
	}))
	t.Cleanup(srv.Close)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets:      []string{srv.URL},
		Routes:       []string{"direct"},
		Timeout:      10 * time.Second,
		MaxBodyBytes: 128,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.True(t, res[0].Success, res[0].Error)
	assert.True(t, res[0].Truncated)
	assert.Len(t, res[0].Body, 128)
}

// TestHTTPProbeRejectsUnrunnableSpec verifies the spec errors: a target that
// is not an absolute http(s) URL, an empty target list, and a fan-out beyond
// the round limit.
func TestHTTPProbeRejectsUnrunnableSpec(t *testing.T) {
	f := newReachFixture(t, false)
	ok := probeTarget(t)

	for _, targets := range [][]string{
		{},
		{"example.com/ip"},
		{"ftp://example.com/ip"},
		{ok.URL, "://bad"},
	} {
		_, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
			Targets: targets,
			Routes:  []string{"direct"},
		})
		assert.Error(t, err, "targets %v must be rejected", targets)
	}

	// 33 unique targets exceeds core.MaxProbeTargets (32).
	many := make([]string, 0, core.MaxProbeTargets+1)
	for i := range core.MaxProbeTargets + 1 {
		many = append(many, fmt.Sprintf("%s/%d", ok.URL, i))
	}
	_, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{Targets: many, Routes: []string{"direct"}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds")
}

// TestHTTPProbeRouteCapStaysOutOfTheWay pins the relationship between the two
// caps: maxProbeRoutes is far above maxProbeFanout, so a long route list is
// judged by the work it asks for, not by its length. A 200-route round against
// one target is inside both; against three targets the fan-out speaks, and the
// error it gives is the fan-out's — not the route cap's, which would have
// rejected the same list outright when it was 128.
func TestHTTPProbeRouteCapStaysOutOfTheWay(t *testing.T) {
	routes := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("outbound:o%d", i)
		}
		return out
	}

	t.Run("the fan-out is what rejects a long list", func(t *testing.T) {
		f := newReachFixture(t, false)
		ok := probeTarget(t)

		// 200 routes × 3 targets = 600 requests, over maxProbeFanout. The
		// round is rejected before a single request is issued, so this costs
		// nothing but the arithmetic.
		_, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
			Targets: []string{ok.URL + "/a", ok.URL + "/b", ok.URL + "/c"},
			Routes:  routes(200),
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "fan-out")
		assert.NotContains(t, err.Error(), "probe routes exceeds")
	})

	t.Run("the route cap still bounds the list itself", func(t *testing.T) {
		f := newReachFixture(t, false)
		ok := probeTarget(t)

		_, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
			Targets: []string{ok.URL},
			Routes:  routes(maxProbeRoutes + 1),
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), fmt.Sprintf("%d probe routes exceeds the %d limit", maxProbeRoutes+1, maxProbeRoutes))
	})
}

// TestHTTPProbeDedupesTargets verifies a repeated target is probed once, so a
// pasted list with duplicates does not double the round.
func TestHTTPProbeDedupesTargets(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL + "/x", " " + target.URL + "/x ", target.URL + "/x"},
		Routes:  []string{"direct"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
}

// TestHTTPProbeRowsStayInformational verifies the poisoning hazard is closed:
// a probe that fails because of the TARGET (a closed port) leaves the route's
// reachability unmeasured, so routing does not drop a healthy outbound over
// it. The metric row is still recorded, for display.
// TestHTTPProbeTargetFailureSetsNoVerdict verifies the leg-aware rule's
// protective side: a probe through a WORKING proxy toward a target that
// refuses the connection fails on the proxy→target leg (phase "proxy"), so it
// must not demote the proxy's local reachability — the route is fine, the
// target is what refused. Nor may it feed the outbound's latency stats (the
// latency is target-bound, not hop-bound).
func TestHTTPProbeTargetFailureSetsNoVerdict(t *testing.T) {
	r, ms := newProbeOnlyRouter(t)

	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{"http://127.0.0.1:1/ip"}, // nothing listens there
		Routes:  []string{"outbound:work"},
		Timeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	assert.False(t, res[0].Success)
	assert.NotEmpty(t, res[0].Error)
	assert.Equal(t, "proxy", res[0].Phase, "the refusal is beyond the local leg")

	_, _, measured := ms.Reachability("work")
	assert.False(t, measured, "a target-side failure must not produce a reachability verdict")
	assert.Empty(t, ms.Stats("work").Samples, "a probe row must not feed an outbound's latency stats")

	// The row exists, tagged as a probe row, so the metrics table shows it.
	require.Eventually(t, func() bool {
		rows, err := ms.Recent(50)
		require.NoError(t, err)
		for _, m := range rows {
			if len(m.Chain) == 2 && m.Chain[0] == core.HopProbe && m.Chain[1] == "outbound:work" {
				assert.Equal(t, "127.0.0.1:1", m.Target, "the row's target is the probed host:port")
				assert.False(t, m.Success)
				return true
			}
		}
		return false
	}, 5*time.Second, 100*time.Millisecond, "probe metric row never landed")
}

// TestHTTPProbeVerdictsFeedFiltering verifies the goal of the shared probe
// store: a probe round's results land in the same durable per-outbound view
// the dial sweep writes, and routing's first-hop narrowing reads them. A
// success marks the outbound reachable; a local-leg failure (the proxy's own
// server refuses the dial) marks it unreachable and drops it from selection —
// including after a restart, with the dial sweep still disabled.
func TestHTTPProbeVerdictsFeedFiltering(t *testing.T) {
	registerTestPlugins()
	addr := socks5Server(t)
	stk, err := stack.New("system")
	require.NoError(t, err)
	t.Cleanup(func() { stk.Close() })
	cfg := config.NewStore() // Probes zero value: no dial sweep
	cfg.SetOutbound(&config.OutboundSpec{ID: "work", Protocol: "socks5", Config: map[string]any{"address": addr}})
	cfg.SetOutbound(&config.OutboundSpec{ID: "dead", Protocol: "socks5", Config: map[string]any{"address": "127.0.0.1:1"}})
	cfg.SetPool(&config.Pool{ID: "fleet", OutboundIDs: []string{"work", "dead"}, Selector: config.SelectorSpec{Type: "random"}})

	dbPath := t.TempDir() + "/m.db"
	ms, err := metrics.Open(dbPath)
	require.NoError(t, err)
	r := New(cfg, ms, stk)
	target := probeTarget(t)

	// One round over both outbounds: work succeeds, dead's own server refuses
	// the local dial — a local-leg failure.
	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL + "/ip"},
		Timeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 2)

	ok, _, measured := ms.Reachability("work")
	require.True(t, measured, "a successful probe must set a verdict")
	assert.True(t, ok)
	ok, _, measured = ms.Reachability("dead")
	require.True(t, measured, "a local-leg failure must set a verdict")
	assert.False(t, ok, "the proxy's own server refusing the dial is a local reachability failure")

	// The filtering site reads the probe results: the dead member is dropped
	// from the pool's first-hop candidates, the working one survives.
	pool, _ := r.snapshotPool("fleet")
	cands := r.reachableCandidates(pool.candidates)
	require.Len(t, cands, 1)
	assert.Equal(t, "work", cands[0].ID())

	// Restart: close router and store, reopen the same DB. The verdicts are
	// durable, so a fresh router with the dial sweep still disabled narrows
	// the pool by the probe results immediately.
	r.Close()
	require.NoError(t, ms.Close())
	ms2, err := metrics.Open(dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { ms2.Close() })
	r2 := New(cfg, ms2, stk)
	t.Cleanup(r2.Close)
	pool, _ = r2.snapshotPool("fleet")
	cands = r2.reachableCandidates(pool.candidates)
	require.Len(t, cands, 1, "the probe verdicts must survive the restart")
	assert.Equal(t, "work", cands[0].ID())
}

// TestScheduledHTTPProbeRound verifies the engine config drives a scheduled
// round: with probes.http configured, the probe loop issues it and the
// results land in the durable history without anyone calling RunHTTPProbes.
func TestScheduledHTTPProbeRound(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	eng := f.cfg.Engine()
	eng.Probes.HTTP = &config.HTTPProbeConfig{
		Targets:    []string{target.URL + "/scheduled"},
		Method:     "HEAD",
		Routes:     []string{"outbound:relay"},
		TimeoutSec: 10,
	}
	f.cfg.SetEngine(eng)
	f.router.Rebuild()

	require.Eventually(t, func() bool {
		rows, err := f.ms.RecentHTTPProbes(20, "outbound:relay")
		if err != nil || len(rows) == 0 {
			return false
		}
		for _, p := range rows {
			if strings.HasSuffix(p.Target, "/scheduled") && p.Method == "HEAD" {
				return true
			}
		}
		return false
	}, 15*time.Second, 100*time.Millisecond, "scheduled HTTP probe round never ran")
}

// TestScheduledHTTPProbeIgnoredWithoutTargets verifies an HTTP probe config
// with no targets is ignored rather than run as an empty (erroring) round:
// enabling the TCP dial sweep without an application-level probe is the
// common case.
func TestScheduledHTTPProbeIgnoredWithoutTargets(t *testing.T) {
	f := newReachFixture(t, false)
	eng := f.cfg.Engine()
	eng.Probes.HTTP = &config.HTTPProbeConfig{Method: "GET", Routes: []string{"direct"}}
	f.cfg.SetEngine(eng)
	f.router.Rebuild()

	f.awaitVerdict(t, "relay") // the dial sweep ran, so the round certainly did
	time.Sleep(200 * time.Millisecond)
	rows, err := f.ms.RecentHTTPProbes(20, "")
	require.NoError(t, err)
	assert.Empty(t, rows, "no HTTP probe records without targets")
}

// TestHTTPProbeHonorsSpecHost verifies a spec Host reaches the wire: probing
// an origin by address with a vhost Host is a normal operator move, and
// net/http silently drops a Host left in the header map.
func TestHTTPProbeHonorsSpecHost(t *testing.T) {
	r, _ := newProbeOnlyRouter(t)
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		got <- req.Host
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{srv.URL + "/ip"},
		Routes:  []string{"direct"},
		Headers: map[string]string{"Host": "vhost.example.com"},
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.True(t, res[0].Success, "probe should get a response: %s", res[0].Error)
	assert.Equal(t, "vhost.example.com", <-got)
}

// TestHTTPProbeDecodesCallerAcceptEncoding verifies a caller-set
// Accept-Encoding — which switches the transport's transparent decode off —
// still yields the plaintext body for assertions and the history pane.
func TestHTTPProbeDecodesCallerAcceptEncoding(t *testing.T) {
	r, _ := newProbeOnlyRouter(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.Contains(req.Header.Get("Accept-Encoding"), "gzip") {
			fmt.Fprint(w, "PLAINTEXT-MARKER")
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		fmt.Fprint(gz, "PLAINTEXT-MARKER")
		_ = gz.Close()
	}))
	t.Cleanup(srv.Close)

	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{srv.URL + "/ip"},
		Routes:  []string{"direct"},
		Headers: map[string]string{"Accept-Encoding": "gzip"},
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.True(t, res[0].Success, "probe should get a response: %s", res[0].Error)
	assert.Contains(t, res[0].Body, "PLAINTEXT-MARKER", "a forced Accept-Encoding must not record compressed bytes")
}

// TestHTTPProbeUnissuedJobLeavesNoRow pins the assemble/record split: a job
// the round's end cancelled before it was issued is reported to the caller
// but never stands in history as a failed probe.
func TestHTTPProbeUnissuedJobLeavesNoRow(t *testing.T) {
	_, ms := newProbeOnlyRouter(t)
	p := assembleProbe(core.HTTPProbeSpec{Method: "GET"}, "http://example.com/ip", "direct",
		time.Now(), probeOutcome{err: context.Canceled, stage: stageQueue})
	assert.False(t, p.Success)
	assert.Contains(t, p.Error, "context canceled")
	assert.Equal(t, reasonRoundBudget, p.Reason, "an unissued job is a round-budget casualty, not a path failure")
	assert.Empty(t, p.Phase, "no leg of the path was involved")

	rows, err := ms.RecentHTTPProbes(10, "")
	require.NoError(t, err)
	assert.Empty(t, rows, "a request that never left must not be recorded")
}

// TestHTTPProbeSuccessCarriesPathEvidence verifies a successful row shows
// where the time went: the route-dial total (which every stack provides), the
// connect and first-byte timings the trace hooks observed, and the address the
// first hop connected to.
func TestHTTPProbeSuccessCarriesPathEvidence(t *testing.T) {
	r, _ := newProbeOnlyRouter(t)
	target := probeTarget(t)

	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL + "/ip"},
		Routes:  []string{"direct"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	p := res[0]
	require.True(t, p.Success, p.Error)

	assert.Empty(t, p.Phase, "a success has no failure phase")
	assert.Empty(t, p.Reason)
	assert.Greater(t, p.RouteDial, time.Duration(0), "the route dial is always bracketed")
	assert.Greater(t, p.Connect, time.Duration(0), "the system stack fires the connect hooks")
	assert.Greater(t, p.TTFB, time.Duration(0), "the first response byte was observed")

	// A direct route's first hop is the target itself.
	u, err := url.Parse(target.URL)
	require.NoError(t, err)
	assert.Equal(t, u.Host, p.DialAddr)
	assert.Empty(t, p.DialVia, "a direct route picks no outbound")
}

// TestHTTPProbeOutboundRouteNamesServerAndVia verifies the leg attribution a
// probe through an outbound reports: the connected address is the PROXY
// SERVER (the local→proxy leg), not the target, and a pool route names the
// member its failover picked.
func TestHTTPProbeOutboundRouteNamesServerAndVia(t *testing.T) {
	f := newReachFixture(t, false)
	target := probeTarget(t)

	res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{target.URL},
		Routes:  []string{"outbound:relay", "pool:relays"},
		Timeout: 10 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 2)

	pinned, pooled := res[0], res[1]
	require.True(t, pinned.Success, pinned.Error)
	require.True(t, pooled.Success, pooled.Error)

	assert.Equal(t, f.rAddr, pinned.DialAddr, "the connect hook must see the proxy server, not the target")
	assert.Equal(t, "relay", pinned.DialVia, "a pinned outbound route reports the outbound that served it")

	assert.Equal(t, f.rAddr, pooled.DialAddr)
	assert.Equal(t, "relay", pooled.DialVia, "the pool's picked member is reported")
}

// stalledTCPServer accepts TCP connections and never writes: the local network
// can reach it, but a proxy handshake through it never completes.
func stalledTCPServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var held []net.Conn
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			c.Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	return ln.Addr().String()
}

// TestHTTPProbeClassifiesFailureLegs is the requirement behind Phase and
// Reason: a failed probe says WHICH leg failed — local→proxy or proxy→target
// — and why, with the full error still on Error.
func TestHTTPProbeClassifiesFailureLegs(t *testing.T) {
	f := newReachFixture(t, true) // the local network blocks the work server

	// A proxy server that accepts TCP and then never answers its handshake:
	// the local→proxy leg succeeds; the proxy itself stalls.
	stalled := stalledTCPServer(t)
	f.cfg.SetOutbound(&config.OutboundSpec{ID: "stalled", Protocol: "socks5", Config: map[string]any{"address": stalled}})

	// A target that answers headers and then stalls mid-body.
	slowBody := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, rq *http.Request) {
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "partial")
		w.(http.Flusher).Flush()
		<-rq.Context().Done() // released as soon as the probe gives up
	}))
	t.Cleanup(slowBody.Close)

	// A target that accepts the TCP connection and never answers.
	silent := stalledTCPServer(t)
	f.router.Rebuild()
	target := probeTarget(t)

	cases := []struct {
		name   string
		target string
		route  string
		phase  string
		reason string
	}{
		{"target port refused", "http://127.0.0.1:1/ip", "direct", phaseConnect, reasonConnectRefused},
		{"target accepts, never answers", "http://" + silent, "direct", phaseHeaders, reasonHeaderTimeout},
		{"target stalls mid-body", slowBody.URL, "direct", phaseBody, reasonBodyTimeout},
		{"proxy handshake stalls", target.URL, "outbound:stalled", phaseProxy, reasonProxyTimeout},
		{"local network blocks the proxy server", target.URL, "outbound:work", phaseConnect, reasonUnknown},
		{"route not configured", target.URL, "outbound:nope", phaseRequest, reasonRouteInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := f.router.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
				Targets: []string{tc.target},
				Routes:  []string{tc.route},
				Timeout: 500 * time.Millisecond,
			})
			require.NoError(t, err)
			require.Len(t, res, 1)
			p := res[0]
			require.False(t, p.Success, "expected a failure, got status %d", p.Status)
			assert.NotEmpty(t, p.Error, "the full diagnostic survives classification")
			assert.Equal(t, tc.phase, p.Phase, "error was %q", p.Error)
			assert.Equal(t, tc.reason, p.Reason, "error was %q", p.Error)
		})
	}
}

// TestProbeMetricRowCarriesReason verifies the metric row beside a probe row
// carries the same classified reason, so the metrics table can group probe
// failures without parsing prose.
func TestProbeMetricRowCarriesReason(t *testing.T) {
	r, ms := newProbeOnlyRouter(t)

	res, err := r.RunHTTPProbes(context.Background(), core.HTTPProbeSpec{
		Targets: []string{"http://127.0.0.1:1/ip"},
		Routes:  []string{"direct"},
		Timeout: 5 * time.Second,
	})
	require.NoError(t, err)
	require.Len(t, res, 1)
	require.False(t, res[0].Success)
	require.Equal(t, reasonConnectRefused, res[0].Reason)

	require.Eventually(t, func() bool {
		rows, err := ms.Recent(50)
		require.NoError(t, err)
		for _, m := range rows {
			if len(m.Chain) == 2 && m.Chain[0] == core.HopProbe {
				assert.Equal(t, res[0].Reason, m.Reason, "the metric row carries the probe's classified reason")
				return true
			}
		}
		return false
	}, 5*time.Second, 100*time.Millisecond, "probe metric row never landed")
}
