// Total-pacing end-to-end tests (plan T11 N10): a REAL engine with an http
// inbound riding a pool of TWO real CONNECT forward proxies toward a local
// target that counts concurrent requests itself. The target-side watermark
// and inter-arrival gaps are the ground truth the inbound-wide Total* knobs
// must shape — per-exit-only enforcement of a total knob lets both proxies
// drive the target at once (watermark 2, ~0 gaps on alternating exits), which
// these tests kill. Fixed loopback ports stay in the engine-tests lane
// (18090–18095, api 9095); the web e2e lane owns 18196–18198.
package integration

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	totalPacingProxy1Port  = 18090
	totalPacingProxy2Port  = 18091
	totalPacingTargetPort  = 18092
	totalPacingInboundPort = 18095
	totalPacingAPIPort     = 9095
)

// requireTotalPacingPortsFree checks the fixture's fixed ports are bindable
// before starting anything (collision check within this test's own lane).
func requireTotalPacingPortsFree(t *testing.T, ports ...int) {
	t.Helper()
	for _, p := range ports {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		require.NoError(t, err, "port %d must be free for the total-pacing fixture", p)
		require.NoError(t, ln.Close())
	}
}

// startTotalPacingProxy runs a real CONNECT forward proxy on a FIXED port
// (startForwardProxy idiom): it honors req.Host, tunnels to the requested
// target and counts accepted CONNECTs atomically so the test can prove BOTH
// exits carried traffic within its own request window.
func startTotalPacingProxy(t *testing.T, port int) (string, *atomic.Int64) {
	t.Helper()
	var connects atomic.Int64
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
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
				go io.Copy(up, br)
				io.Copy(c, up)
			}(c)
		}
	}()
	return ln.Addr().String(), &connects
}

// totalPacingTarget is the local origin both proxies tunnel to. It records
// every request's arrival/departure and the max concurrent-request watermark
// it actually served — the target-side ground truth, independent of any
// engine counter.
type totalPacingTarget struct {
	cur, max atomic.Int64
	mu       sync.Mutex
	visits   []totalPacingVisit
}

type totalPacingVisit struct{ arrival, departure time.Time }

func (st *totalPacingTarget) snapshot() []totalPacingVisit {
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([]totalPacingVisit(nil), st.visits...)
}

// startTotalPacingTarget serves "target-ok" on a fixed port, holding each
// request for `hold` so concurrency overlap is observable. Connection: close
// makes the upstream EOF (and the engine's pacing release) prompt.
func startTotalPacingTarget(t *testing.T, port int, hold time.Duration) *totalPacingTarget {
	t.Helper()
	st := &totalPacingTarget{}
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := st.cur.Add(1)
		for {
			m := st.max.Load()
			if n <= m || st.max.CompareAndSwap(m, n) {
				break
			}
		}
		arrival := time.Now()
		if hold > 0 {
			time.Sleep(hold)
		}
		departure := time.Now()
		st.cur.Add(-1)
		st.mu.Lock()
		st.visits = append(st.visits, totalPacingVisit{arrival, departure})
		st.mu.Unlock()
		w.Header().Set("Connection", "close")
		fmt.Fprint(w, "target-ok")
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close(); ln.Close() })
	return st
}

// totalPacingStore builds the engine config: two http outbounds aimed at the
// forward proxies, a roundrobin pool, and (optionally) an http inbound on the
// fixed port carrying the given pacing spec. dbPath is the test's own.
func totalPacingStore(t *testing.T, dbPath, proxy1, proxy2 string, in *config.Inbound) *config.Store {
	t.Helper()
	store := config.NewStore()
	store.SetEngine(config.Engine{
		Stack: "system",
		API:   config.APIConfig{Listen: fmt.Sprintf("127.0.0.1:%d", totalPacingAPIPort)},
		DB:    dbPath,
	})
	store.SetOutbound(&config.OutboundSpec{ID: "exit1", Protocol: "http", Config: map[string]any{"address": proxy1}})
	store.SetOutbound(&config.OutboundSpec{ID: "exit2", Protocol: "http", Config: map[string]any{"address": proxy2}})
	store.SetPool(&config.Pool{ID: "exits", OutboundIDs: []string{"exit1", "exit2"}, Selector: config.SelectorSpec{Type: "roundrobin"}})
	if in != nil {
		store.SetInbound(in)
	}
	return store
}

func totalPacingInbound(id string, spec *config.PacingSpec) *config.Inbound {
	return &config.Inbound{
		ID:       id,
		Protocol: "http",
		Listen:   fmt.Sprintf("127.0.0.1:%d", totalPacingInboundPort),
		Policy:   config.InboundPolicy{PoolID: "exits"},
		Pacing:   spec,
	}
}

// TestTotalPacingConcurrencyAcrossExits: TotalConcurrency 1 (no per-exit knob)
// bounds the TARGET at one in-flight request across BOTH forward proxies. Two
// parallel proxied requests must serialize target-side: watermark exactly 1,
// the second arrival strictly after the first departure, and each proxy's
// CONNECT delta exactly 1 (both exits really rode — a single-exit run would
// make a per-exit cap vacuously pass).
func TestTotalPacingConcurrencyAcrossExits(t *testing.T) {
	requireTotalPacingPortsFree(t, totalPacingProxy1Port, totalPacingProxy2Port, totalPacingTargetPort, totalPacingInboundPort, totalPacingAPIPort)
	p1, c1 := startTotalPacingProxy(t, totalPacingProxy1Port)
	p2, c2 := startTotalPacingProxy(t, totalPacingProxy2Port)
	st := startTotalPacingTarget(t, totalPacingTargetPort, 250*time.Millisecond)
	store := totalPacingStore(t, filepath.Join(t.TempDir(), "total-conc.db"), p1, p2,
		totalPacingInbound("totalconc", &config.PacingSpec{TotalConcurrency: 1}))
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()
	require.NoError(t, eng.StartAPI())

	// The live API echoes the total knob RAW (no Normalize at write).
	// StartAPI's listener comes up asynchronously; retry until it answers.
	var echoed config.Inbound
	require.Eventually(t, func() bool {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/api/inbounds/totalconc", totalPacingAPIPort))
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		return json.NewDecoder(resp.Body).Decode(&echoed) == nil
	}, 5*time.Second, 50*time.Millisecond, "the API must come up and echo the inbound")
	require.NotNil(t, echoed.Pacing)
	assert.Equal(t, 1, echoed.Pacing.TotalConcurrency)
	assert.Equal(t, 0, echoed.Pacing.TotalBurst, "stored spec stays raw")

	addr := fmt.Sprintf("127.0.0.1:%d", totalPacingInboundPort)
	target := fmt.Sprintf("http://127.0.0.1:%d/slow", totalPacingTargetPort)
	b1, b2 := c1.Load(), c2.Load()

	type result struct {
		status int
		body   string
		err    error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			status, body, err := getThrough(t, "http", addr, "", "", target)
			results <- result{status, body, err}
		}()
	}
	for i := 0; i < 2; i++ {
		r := <-results
		require.NoError(t, r.err, "both requests must complete")
		require.Equal(t, http.StatusOK, r.status)
		require.Equal(t, "target-ok", r.body)
	}

	visits := st.snapshot()
	require.Len(t, visits, 2, "the target must have served BOTH requests")
	assert.EqualValues(t, 1, st.max.Load(), "total_concurrency 1 must bound the target across BOTH exits")
	assert.True(t, visits[1].arrival.After(visits[0].departure),
		"the second request must reach the target only after the first closed: arrival2=%s departure1=%s",
		visits[1].arrival, visits[0].departure)
	assert.EqualValues(t, 1, c1.Load()-b1, "proxy1 must carry exactly one request of this window")
	assert.EqualValues(t, 1, c2.Load()-b2, "proxy2 must carry exactly one request of this window")
}

// TestTotalPacingRateAcrossExits: the inbound is CREATED through the live API
// with TotalRatePerSecond 5 (the user-facing "set the total rate when creating
// an inbound" path). Six sequential requests alternate exits (roundrobin);
// the target-side inter-arrival gaps must ALL be >= 170ms — ONE aggregate 5/s
// bucket. A per-exit-only mutant alternates fresh buckets (~0 gaps) and fails;
// the per-gap ceiling and total-elapsed ceiling kill a hardcoded slower rate.
func TestTotalPacingRateAcrossExits(t *testing.T) {
	requireTotalPacingPortsFree(t, totalPacingProxy1Port, totalPacingProxy2Port, totalPacingTargetPort, totalPacingInboundPort, totalPacingAPIPort)
	p1, c1 := startTotalPacingProxy(t, totalPacingProxy1Port)
	p2, c2 := startTotalPacingProxy(t, totalPacingProxy2Port)
	st := startTotalPacingTarget(t, totalPacingTargetPort, 0)
	// No inbound yet: it is created via the API below, so the listener only
	// comes up after the rebuild that installs the pacer (watch order).
	store := totalPacingStore(t, filepath.Join(t.TempDir(), "total-rate.db"), p1, p2, nil)
	eng, err := engine.New(store)
	require.NoError(t, err)
	defer eng.Close()
	require.NoError(t, eng.StartAPI())
	apiBase := fmt.Sprintf("http://127.0.0.1:%d", totalPacingAPIPort)

	in := totalPacingInbound("totalrate", &config.PacingSpec{TotalRatePerSecond: 5})
	payload, err := json.Marshal(in)
	require.NoError(t, err)
	// StartAPI's listener comes up asynchronously; retry until it accepts.
	var resp *http.Response
	require.Eventually(t, func() bool {
		resp, err = http.Post(apiBase+"/api/inbounds", "application/json", bytes.NewReader(payload))
		return err == nil
	}, 5*time.Second, 50*time.Millisecond, "the API must come up to create the inbound")
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, resp.StatusCode, "create body: %s", body)

	addr := fmt.Sprintf("127.0.0.1:%d", totalPacingInboundPort)
	target := fmt.Sprintf("http://127.0.0.1:%d/fast", totalPacingTargetPort)
	// The listener appears asynchronously after the create; the first
	// successful request is arrival 1 (refused attempts never reach the target).
	var firstStatus int
	var firstBody string
	require.Eventually(t, func() bool {
		status, b, err := getThrough(t, "http", addr, "", "", target)
		if err != nil {
			return false
		}
		firstStatus, firstBody = status, b
		return true
	}, 5*time.Second, 50*time.Millisecond, "the created inbound must come up and serve")
	require.Equal(t, http.StatusOK, firstStatus)
	require.Equal(t, "target-ok", firstBody)

	b1, b2 := c1.Load(), c2.Load() // window starts AFTER the first request
	start := time.Now()
	for i := 0; i < 5; i++ {
		status, b, err := getThrough(t, "http", addr, "", "", target)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "target-ok", b)
	}
	elapsed := time.Since(start)

	visits := st.snapshot()
	require.Len(t, visits, 6, "the target must have served all six requests")
	for i := 1; i < len(visits); i++ {
		gap := visits[i].arrival.Sub(visits[i-1].arrival)
		assert.GreaterOrEqual(t, gap, 170*time.Millisecond,
			"gap %d must reflect the ONE aggregate 5/s bucket, not per-exit fresh buckets", i)
		assert.LessOrEqual(t, gap, 600*time.Millisecond,
			"gap %d must not be slower than the configured total rate", i)
	}
	assert.GreaterOrEqual(t, elapsed, 850*time.Millisecond, "five 200ms gaps must dominate the window")
	assert.LessOrEqual(t, elapsed, 2500*time.Millisecond, "five 200ms gaps plus overhead must stay near ~1s")
	// Both exits carried the window (proxy1 served request 1 before the
	// snapshot, then 3,5; proxy2 served 2,4,6): the spacing proof is aggregate
	// across proxies, not one proxy's per-exit bucket.
	assert.EqualValues(t, 2, c1.Load()-b1, "proxy1 serves requests 3,5 after the first")
	assert.EqualValues(t, 3, c2.Load()-b2, "proxy2 serves requests 2,4,6")
	assert.EqualValues(t, 3, c1.Load(), "proxy1 served requests 1,3,5 in total")
	assert.EqualValues(t, 3, c2.Load(), "proxy2 served requests 2,4,6 in total")
}