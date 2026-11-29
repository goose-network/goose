package metrics

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProbeReachEvidence table-tests the leg-aware rule that turns one HTTP
// probe record — a plain probe round's result or a full-probe sweep attempt —
// into the reachability verdict of the outbound whose LOCAL leg it measured.
// Success revives the entry hop; only dns/connect-phase network failures
// demote; anything target-side, config-side or unattributable measures
// nothing, so a healthy route is never dropped for the target's sake.
func TestProbeReachEvidence(t *testing.T) {
	cases := []struct {
		name     string
		p        core.HTTPProbe
		id       string
		ok       bool
		measured bool
	}{
		{"outbound success", core.HTTPProbe{Route: "outbound:ob", Success: true}, "ob", true, true},
		{"bare id success", core.HTTPProbe{Route: "ob", Success: true}, "ob", true, true},
		{"bare pool ref prefers dial-via", core.HTTPProbe{Route: "fleet", DialVia: "m2", Success: true}, "m2", true, true},
		{"pool route picks dialed member", core.HTTPProbe{Route: "pool:fleet", DialVia: "m1", Success: true}, "m1", true, true},
		{"chain route picks entry member", core.HTTPProbe{Route: "chain:via", DialVia: "m1", Success: true}, "m1", true, true},
		{"pool failed before pick", core.HTTPProbe{Route: "pool:fleet", Phase: "connect", Reason: "connect_refused"}, "", false, false},
		{"bare route ref with colon", core.HTTPProbe{Route: "pool:fleet"}, "", false, false},
		{"direct route measures no outbound", core.HTTPProbe{Route: "direct", Success: true}, "", false, false},
		{"empty route", core.HTTPProbe{Success: true}, "", false, false},
		{"dial-via direct is not an outbound", core.HTTPProbe{Route: "fleet", DialVia: "direct", Success: true}, "", false, false},
		{"pseudo hops are not outbounds", core.HTTPProbe{Route: core.HopLocal, Success: true}, "", false, false},

		{"full-probe success names entry hop", core.HTTPProbe{FullProbeID: "j", Route: "a>b>c", Success: true}, "a", true, true},
		{"full-probe single hop", core.HTTPProbe{FullProbeID: "j", Route: "a", Success: true}, "a", true, true},
		{"full-probe local failure demotes entry only", core.HTTPProbe{FullProbeID: "j", Route: "a>b", Phase: "connect", Reason: "connect_refused"}, "a", false, true},
		{"full-probe deeper-leg failure measures nothing", core.HTTPProbe{FullProbeID: "j", Route: "a>b", Phase: "proxy", Reason: "proxy_auth"}, "", false, false},

		{"connect refused demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "connect_refused"}, "ob", false, true},
		{"connect timeout demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "connect_timeout"}, "ob", false, true},
		{"connect unreachable demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "connect_unreachable"}, "ob", false, true},
		{"dns timeout demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "dns", Reason: "dns_timeout"}, "ob", false, true},
		{"dns nxdomain demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "dns", Reason: "dns_nxdomain"}, "ob", false, true},
		{"dns failure demotes", core.HTTPProbe{Route: "outbound:ob", Phase: "dns", Reason: "dns_failure"}, "ob", false, true},

		{"proxy handshake stays informational", core.HTTPProbe{Route: "outbound:ob", Phase: "proxy", Reason: "proxy_auth"}, "", false, false},
		{"tls failure stays informational", core.HTTPProbe{Route: "outbound:ob", Phase: "tls", Reason: "tls_handshake"}, "", false, false},
		{"headers failure stays informational", core.HTTPProbe{Route: "outbound:ob", Phase: "headers", Reason: "header_timeout"}, "", false, false},
		{"body failure stays informational", core.HTTPProbe{Route: "outbound:ob", Phase: "body", Reason: "body_timeout"}, "", false, false},
		{"connect phase with non-network reason", core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "canceled"}, "", false, false},
		{"config failure stays informational", core.HTTPProbe{Route: "outbound:ob", Phase: "request", Reason: "route_invalid"}, "", false, false},
		{"scheduling failure stays informational", core.HTTPProbe{Route: "outbound:ob", Reason: "round_budget"}, "", false, false},
		{"unclassified failure stays informational", core.HTTPProbe{Route: "outbound:ob"}, "", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			id, ok, measured := probeReachEvidence(c.p)
			assert.Equal(t, c.measured, measured)
			assert.Equal(t, c.id, id)
			assert.Equal(t, c.ok, ok)
		})
	}
}

// TestObserveProbeNewestAtWins verifies verdict ordering is by measurement
// time, not arrival time: an older attempt landing late must not overwrite a
// newer verdict, while a newer failure must demote a revived hop.
func TestObserveProbeNewestAtWins(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "m.db"))
	require.NoError(t, err)
	defer s.Close()

	t0 := time.Now()
	s.observeProbe(core.HTTPProbe{Route: "outbound:ob", Success: true, StartedAt: t0})
	// An older failure arriving late changes nothing.
	s.observeProbe(core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "connect_refused", StartedAt: t0.Add(-time.Minute)})
	ok, at, measured := s.Reachability("ob")
	require.True(t, measured)
	assert.True(t, ok)
	assert.Equal(t, t0, at)
	// A newer failure demotes.
	s.observeProbe(core.HTTPProbe{Route: "outbound:ob", Phase: "connect", Reason: "connect_timeout", StartedAt: t0.Add(time.Minute)})
	ok, _, measured = s.Reachability("ob")
	require.True(t, measured)
	assert.False(t, ok)
	// A newer success revives again.
	s.observeProbe(core.HTTPProbe{Route: "outbound:ob", Success: true, StartedAt: t0.Add(2 * time.Minute)})
	ok, _, _ = s.Reachability("ob")
	assert.True(t, ok)
}

// TestProjectionSurvivesRestart is the durable half of the shared-store goal:
// probe verdicts AND request-row stats live in the outbounds bucket, so
// Close flushes them and Open reseeds the live views — filtering sites read
// the same measurements after a restart without re-probing.
func TestProjectionSurvivesRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "m.db")
	s, err := Open(dbPath)
	require.NoError(t, err)

	now := time.Now()
	require.NoError(t, s.Record(core.RequestMetric{
		ID: "r1", Chain: []string{"ob"}, Target: "example.com:443", Success: true,
		Latency: 40 * time.Millisecond, StartedAt: now, FinishedAt: now.Add(40 * time.Millisecond),
	}))
	require.NoError(t, s.Record(core.RequestMetric{
		ID: "r2", Chain: []string{"ob"}, Target: "example.com:443", Success: false,
		Error: "dial: timeout", StartedAt: now, FinishedAt: now,
	}))
	require.NoError(t, s.RecordHTTPProbe(core.HTTPProbe{
		ID: "p1", Route: "outbound:dead", Phase: "connect", Reason: "connect_refused", StartedAt: now,
	}))
	require.NoError(t, s.RecordHTTPProbeAsync(core.HTTPProbe{
		FullProbeID: "j", ID: "p2", Route: "ob", Success: true, StartedAt: now.Add(time.Second),
	}))
	// Close drains both row pipelines, then flushes the projection last.
	require.NoError(t, s.Close())

	s2, err := Open(dbPath)
	require.NoError(t, err)
	defer s2.Close()

	ok, at, measured := s2.Reachability("ob")
	require.True(t, measured, "the sweep success verdict must be reseeded")
	assert.True(t, ok)
	assert.True(t, at.Equal(now.Add(time.Second)), "verdict timestamp must survive: %v", at)
	ok, _, measured = s2.Reachability("dead")
	require.True(t, measured, "the probe failure verdict must be reseeded")
	assert.False(t, ok)

	st := s2.Stats("ob")
	assert.InDelta(t, 0.5, st.SuccessRate, 0.001, "both request rows must be reseeded")
	assert.Greater(t, st.RecentLatency, time.Duration(0))
	require.Len(t, st.Samples, 2, "every request row carries a latency sample")
	assert.True(t, st.Samples[0].OK)
	assert.False(t, st.Samples[1].OK)
}

// TestProjectionFlushesPeriodically verifies the projection lands well before
// Close: a crash (no clean shutdown) still leaves recent verdicts durable,
// because projLoop flushes dirty outbounds on its ticker. bbolt's file lock
// forbids a second Open on the live path, so the test snapshots the file
// instead — bbolt is crash-consistent, and at copy time the DB is quiescent
// (the record's sync write committed long ago and the dirty set is empty
// between ticks), so the copy is exactly what a crashed process would leave.
func TestProjectionFlushesPeriodically(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "m.db")
	s, err := Open(dbPath)
	require.NoError(t, err)
	defer s.Close()

	require.NoError(t, s.RecordHTTPProbe(core.HTTPProbe{
		ID: "p1", Route: "outbound:ob", Phase: "connect", Reason: "connect_refused", StartedAt: time.Now(),
	}))
	// The ticker is 1s; give it a couple of beats to commit the dirty set.
	time.Sleep(2500 * time.Millisecond)

	raw, err := os.ReadFile(dbPath)
	require.NoError(t, err)
	copyPath := filepath.Join(dir, "crash.db")
	require.NoError(t, os.WriteFile(copyPath, raw, 0o600))
	s2, err := Open(copyPath)
	require.NoError(t, err)
	defer s2.Close()
	ok, _, measured := s2.Reachability("ob")
	require.True(t, measured, "the periodic flush must persist the verdict before Close")
	assert.False(t, ok)
}