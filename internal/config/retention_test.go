package config

import (
	"reflect"
	"testing"
	"time"
)

// stubReach is a ReachabilitySource returning canned verdicts per outbound.
// An absent id reads as unmeasured (unprobed).
type stubReach map[string]reachState

type reachState struct{ ok, measured bool }

func (s stubReach) Reachability(id string) (bool, time.Time, bool) {
	st, ok := s[id]
	if !ok {
		return false, time.Time{}, false
	}
	return st.ok, time.Time{}, st.measured
}

// ageSeen backdates an outbound's last-seen stamp so a sweep at time.Now()
// treats it as having dropped out of fetches long ago. In-package test hook.
func ageSeen(s *Store, id string, age time.Duration) {
	s.mu.Lock()
	s.managedSeen[id] = time.Now().Add(-age)
	s.mu.Unlock()
}

func version(s *Store) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// TestRefetchRetainsDroppedOutbounds pins the core goal: a refetch whose list
// no longer contains a previously fetched server must NOT delete that server
// immediately. It stays in the store and the pool, with its last-seen stamp
// frozen at its last appearance.
func TestRefetchRetainsDroppedOutbounds(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))

	s.SetProviderOutbounds("p", specs("a", "c"))

	for _, id := range []string{"a", "b", "c"} {
		if _, ok := s.Outbound(id); !ok {
			t.Fatalf("outbound %q missing after refetch; dropped servers must be retained", id)
		}
	}
	pool, ok := s.Pool(DefaultPoolID)
	if !ok {
		t.Fatal("default pool missing")
	}
	if want := []string{"a", "b", "c"}; !reflect.DeepEqual(poolIDs(pool), want) {
		t.Fatalf("pool = %v, want %v (retained b alongside fresh a,c)", poolIDs(pool), want)
	}

	// The retained server's stamp is frozen (older than the fresh ones), so
	// the expiry sweep can later tell it apart from servers still being fetched.
	s.mu.RLock()
	seenB, seenA := s.managedSeen["b"], s.managedSeen["a"]
	s.mu.RUnlock()
	if !seenB.Before(seenA) {
		t.Fatalf("retained b stamp %v should predate refreshed a stamp %v", seenB, seenA)
	}
}

// TestExpireProviderOutbounds exercises the expiry rule: a retained server is
// removed only after ProviderOutboundRetention of fetch absence, and only when
// it is not currently measured reachable. Fresh, in-window, and probe-success
// servers survive.
func TestExpireProviderOutbounds(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	// fresh: still fetched every poll. aged*: dropped out long ago.
	s.SetProviderOutbounds("p", specs("fresh", "aged-failed", "aged-unprobed", "aged-ok", "young"))
	s.SetProviderOutbounds("p", specs("fresh")) // drop the rest; they are retained

	age := ProviderOutboundRetention + time.Hour
	ageSeen(s, "aged-failed", age)
	ageSeen(s, "aged-unprobed", age)
	ageSeen(s, "aged-ok", age)
	ageSeen(s, "young", ProviderOutboundRetention-time.Hour) // still inside window

	reach := stubReach{
		"aged-failed": {ok: false, measured: true},
		"aged-ok":     {ok: true, measured: true},
		// aged-unprobed absent -> unmeasured
	}
	removed := s.ExpireProviderOutbounds(time.Now(), reach)
	sortStrings(removed)
	if want := []string{"aged-failed", "aged-unprobed"}; !reflect.DeepEqual(removed, want) {
		t.Fatalf("removed = %v, want %v", removed, want)
	}

	// Survivors: fresh (still fetched), young (in window), aged-ok (reachable).
	for _, id := range []string{"fresh", "young", "aged-ok"} {
		if _, ok := s.Outbound(id); !ok {
			t.Fatalf("outbound %q should survive the sweep", id)
		}
	}
	for _, id := range []string{"aged-failed", "aged-unprobed"} {
		if _, ok := s.Outbound(id); ok {
			t.Fatalf("outbound %q should have expired", id)
		}
	}
	pool, _ := s.Pool(DefaultPoolID)
	if want := []string{"aged-ok", "fresh", "young"}; !reflect.DeepEqual(poolIDs(pool), want) {
		t.Fatalf("pool after sweep = %v, want %v", poolIDs(pool), want)
	}
}

// TestExpireNilReachExpiresOnAbsence: with no reachability source, expiry is
// decided on fetch absence alone — an aged retained server expires even if it
// might have been reachable.
func TestExpireNilReachExpiresOnAbsence(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	s.SetProviderOutbounds("p", specs("a"))
	ageSeen(s, "b", ProviderOutboundRetention+time.Hour)

	if removed := s.ExpireProviderOutbounds(time.Now(), nil); !reflect.DeepEqual(removed, []string{"b"}) {
		t.Fatalf("removed = %v, want [b]", removed)
	}
	if _, ok := s.Outbound("b"); ok {
		t.Fatal("b should expire on absence when reach is nil")
	}
}

// TestExpireNoOpKeepsVersion: a sweep that removes nothing must not bump the
// config version (so it does not churn the router / persister every hour).
func TestExpireNoOpKeepsVersion(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	before := version(s)
	if removed := s.ExpireProviderOutbounds(time.Now(), nil); removed != nil {
		t.Fatalf("removed = %v, want nil (all fresh)", removed)
	}
	if after := version(s); after != before {
		t.Fatalf("version bumped on no-op sweep: %d -> %d", before, after)
	}
}

// TestReappearanceResetsRetention: a retained server that shows up in a later
// fetch is fresh again — its stamp resets, so it is no longer on the expiry
// clock even if it had been aged toward removal.
func TestReappearanceResetsRetention(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	s.SetProviderOutbounds("p", specs("a")) // b retained
	ageSeen(s, "b", ProviderOutboundRetention+time.Hour)

	// b comes back in the fetch before any sweep runs.
	s.SetProviderOutbounds("p", specs("a", "b"))
	if removed := s.ExpireProviderOutbounds(time.Now(), nil); removed != nil {
		t.Fatalf("removed = %v, want nil (b reappeared and is fresh)", removed)
	}
	if _, ok := s.Outbound("b"); !ok {
		t.Fatal("reappeared b must survive")
	}
}

// TestExpireIgnoresOperatorOutbounds: the sweep only touches provider-managed
// outbounds; an operator outbound of the same age is never expired.
func TestExpireIgnoresOperatorOutbounds(t *testing.T) {
	s := NewStore()
	s.SetOutbound(&OutboundSpec{ID: "operator", Protocol: "socks5", Config: map[string]any{}})
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	s.SetProviderOutbounds("p", specs("a"))
	ageSeen(s, "b", ProviderOutboundRetention+time.Hour)
	// Even if an operator id somehow carried an old stamp, it is not managed.
	ageSeen(s, "operator", ProviderOutboundRetention+time.Hour)

	removed := s.ExpireProviderOutbounds(time.Now(), nil)
	if !reflect.DeepEqual(removed, []string{"b"}) {
		t.Fatalf("removed = %v, want [b] only", removed)
	}
	if _, ok := s.Outbound("operator"); !ok {
		t.Fatal("operator outbound must never be expired")
	}
}

// TestDeleteProviderClearsRetained: deleting a provider drops its retained
// outbounds too (retention is a refetch grace, not a shield against an
// explicit provider removal).
func TestDeleteProviderClearsRetained(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	s.SetProviderOutbounds("p", specs("a")) // b retained
	s.DeleteProvider("p")
	for _, id := range []string{"a", "b"} {
		if _, ok := s.Outbound(id); ok {
			t.Fatalf("outbound %q should be gone after provider delete", id)
		}
	}
}

// TestOperatorTakeoverReleasesRetention: an operator SetOutbound on a
// provider-owned ID takes it over — the sweep must then never expire it, and
// DeleteOutbound must drop its stamp so no stale managedSeen entry survives.
func TestOperatorTakeoverReleasesRetention(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x"})
	s.SetProviderOutbounds("p", specs("a", "b"))
	s.SetProviderOutbounds("p", specs("a")) // b retained
	ageSeen(s, "b", ProviderOutboundRetention+time.Hour)

	// Operator claims b by hand; even aged, it is no longer provider-managed.
	s.SetOutbound(&OutboundSpec{ID: "b", Protocol: "socks5", Config: map[string]any{"addr": "operator"}})
	if removed := s.ExpireProviderOutbounds(time.Now(), nil); removed != nil {
		t.Fatalf("removed = %v, want nil (operator-owned b must survive)", removed)
	}
	got, ok := s.Outbound("b")
	if !ok || got.Config["addr"] != "operator" {
		t.Fatalf("operator spec clobbered: %+v ok=%v", got, ok)
	}

	// Operator deletes a provider-owned ID outright: ownership + stamp go too.
	s.DeleteOutbound("a")
	s.mu.RLock()
	_, stampA := s.managedSeen["a"]
	_, stampB := s.managedSeen["b"]
	owned := s.managedOutbounds["p"]
	s.mu.RUnlock()
	if stampA || stampB {
		t.Fatal("stale managedSeen entries survived operator takeover/delete")
	}
	if _, stillOwned := owned["a"]; stillOwned {
		t.Fatal("deleted a still in provider ownership")
	}
	if _, stillOwned := owned["b"]; stillOwned {
		t.Fatal("taken-over b still in provider ownership")
	}
}

// TestExpireCleansUnfedManagedPool: when the sweep removes the last servers
// of a provider-managed pool the provider no longer targets (spec edited,
// next fetch not yet landed), the pool itself is dropped — mirroring
// SetProviderOutbounds' unfed-pool cleanup. Operator pools are never touched.
func TestExpireCleansUnfedManagedPool(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x", PoolIDs: []string{"old"}})
	s.SetProviderOutbounds("p", specs("gone"))
	ageSeen(s, "gone", ProviderOutboundRetention+time.Hour)

	// Operator pool; must survive the sweep.
	s.SetPool(&Pool{ID: "operator", OutboundIDs: []string{}})

	// Provider spec moves to "new" but no fetch has landed yet: "old" is
	// still a managed pool holding the retained (aged) server.
	s.SetProvider(&ProviderSpec{ID: "p", Provider: "x", PoolIDs: []string{"new"}})
	if _, ok := s.Pool("old"); !ok {
		t.Fatal("precondition: old pool should still exist holding retained gone")
	}

	if removed := s.ExpireProviderOutbounds(time.Now(), nil); !reflect.DeepEqual(removed, []string{"gone"}) {
		t.Fatalf("removed = %v, want [gone]", removed)
	}
	if _, ok := s.Pool("old"); ok {
		t.Fatal("unfed managed pool should be dropped by the sweep")
	}
	if _, ok := s.Pool("operator"); !ok {
		t.Fatal("operator pool must survive the sweep")
	}
	if _, ok := s.Outbound("gone"); ok {
		t.Fatal("gone should be expired")
	}
}

// TestExpireSharedPoolKeepsOtherProvider: expiring one provider's retained
// servers from a shared pool must leave the other provider's servers intact.
func TestExpireSharedPoolKeepsOtherProvider(t *testing.T) {
	s := NewStore()
	s.SetProvider(&ProviderSpec{ID: "p1", Provider: "x"})
	s.SetProvider(&ProviderSpec{ID: "p2", Provider: "x"})
	s.SetProviderOutbounds("p1", specs("p1-a", "p1-b"))
	s.SetProviderOutbounds("p2", specs("p2-a"))
	s.SetProviderOutbounds("p1", specs("p1-a")) // p1-b retained
	ageSeen(s, "p1-b", ProviderOutboundRetention+time.Hour)

	if removed := s.ExpireProviderOutbounds(time.Now(), nil); !reflect.DeepEqual(removed, []string{"p1-b"}) {
		t.Fatalf("removed = %v, want [p1-b]", removed)
	}
	pool, _ := s.Pool(DefaultPoolID)
	if want := []string{"p1-a", "p2-a"}; !reflect.DeepEqual(poolIDs(pool), want) {
		t.Fatalf("shared pool after expiry = %v, want %v", poolIDs(pool), want)
	}
	if _, ok := s.Outbound("p2-a"); !ok {
		t.Fatal("other provider's outbound must survive")
	}
}

// sortStrings is a tiny local sort helper (avoid importing sort just for this).
func sortStrings(xs []string) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && xs[j] < xs[j-1]; j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}
