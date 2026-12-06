package router

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/filter"
	"github.com/goose-network/goose/internal/selector"
)

// Sticky-session distribution (config.SessionSpec on an inbound). One
// listener port carries many user/pass pairs; each authenticated scope is
// bound to ONE member of its exit pool — the inbound's pool route, or the
// LAST layer of its named chain when that layer is a pool — and every
// request of the scope rides that member as its exit. A chain's prefix
// layers keep their normal per-request selection: only the hop that dials
// the actual target is pinned. Bindings are durable (metrics bucketSessions)
// so a fingerprint-browser profile keeps its exit IP across config rebuilds
// and engine restarts. With Exclusive, the binding is one-to-one: a member
// assigned to one user is removed from every other user's candidate set, so
// user2 can never ride user1's proxy — even when user1's proxy is down
// (user2 fails closed instead of leaking onto it).
//
// The mechanism is rebuild-time pinning, not a runtime selector: the
// allocator (reconcileSessionsLocked) runs inside rebuild and replaces each
// participating scope's route with a single-member pinned exit (the same
// shape an explicit outbound_id policy resolves to; for chain routes the
// prefix layers ride ahead of the pin unchanged). Dispatch is unchanged —
// fixedSelector picks the one member — and isolation is structural: the
// exit layer literally contains only the user's proxy. Scopes with an
// explicit outbound_id policy, or a chain whose last layer is a fixed
// outbound pin, are static by the operator's own choice: they keep their
// route, and their pinned outbound (the chain's exit) is reserved from the
// free set under Exclusive so the allocator never hands it to another user.
//
// Reassignment happens ONLY when a binding's member leaves the exit pool
// (or the operator releases the binding). A member measured unreachable
// does NOT trigger reassignment. For pool routes and single-layer chains
// the pinned exit is layer 0, so it fails closed at the layer-0 reachability
// gate; for a multi-layer chain the exit rides behind the prefix, where
// local reachability says nothing — an unreachable pinned exit fails at the
// final-hop dial instead. Either way the user's exit IP never silently
// switches. (Request metric rows project onto Chain[0] — the first hop —
// so chain-scope traffic feeds the prefix hop's stats; the pinned exit's
// health comes from probes/full-probes, not from request rows.)

// errSessionUnassigned is the fail-closed error for a sticky scope that holds
// no assignment this rebuild: exclusive distribution exhausted the pool's
// free members, or the scope's pool route did not resolve.
var errSessionUnassigned = errors.New("sticky session: no outbound assigned (pool exhausted or unresolved)")

// denySelector never picks: it returns its error. Installed on the route of
// a sticky scope with no assignment so the user's requests fail closed
// instead of falling back to the shared all-outbounds selector (which would
// leak them onto another user's proxy).
type denySelector struct{ err error }

func (denySelector) Name() string { return "sticky-deny" }

func (s denySelector) Pick(_ []core.Outbound, _ core.Metadata) (core.Outbound, error) {
	return nil, s.err
}

// stickyDeny reports the fail-closed error of a deny route's selector, or
// nil. dialLayers checks it before the empty-pool branch so the metric row
// carries the session reason rather than a generic "empty pool".
func stickyDeny(sel core.Selector) error {
	if ps, ok := sel.(*poolSelector); ok {
		sel = ps.Selector
	}
	if ds, ok := sel.(denySelector); ok {
		return ds.err
	}
	return nil
}

// sessionDenyChain is the fail-closed route for an unassigned sticky scope.
// The empty pool alone would already refuse the dial; the denySelector
// names WHY on the error (and the request metric row).
func sessionDenyChain(scope string) core.Chain {
	return core.Chain{{Selector: &poolSelector{
		Selector: denySelector{err: fmt.Errorf("router: %s: %w", scope, errSessionUnassigned)},
	}}}
}

// sessionScopeInfo is one participating scope of a sticky inbound: a user
// (or the whole no-auth inbound) whose effective policy resolves to a pool,
// or to a named chain whose last built layer is a pool.
type sessionScopeInfo struct {
	scope  string // core.SessionScope(inboundID, user)
	user   string // "" for the no-auth scope
	poolID string // the EXIT pool: the policy's pool, or the chain's last layer
	// prefix holds the chain layers BEFORE the pinned exit (nil for pool
	// routes): a fresh slice cloned from the built chain at classification,
	// policy filters appended per layer exactly as chainWithFilters would.
	// pinRoute copies it into a fresh chain — never appends into its backing
	// (the built chain's backing is shared with every other route).
	prefix core.Chain
	// members is the exit pool's RAW built membership (rebuild epoch).
	// Persisted bindings are validated against it: a member that merely
	// turns filter-excluded (e.g. a latency spike past the operator's max)
	// keeps its pin and fails closed at dispatch — reassignment stays
	// reserved for pool departure / operator release, so a transient
	// measurement never moves a user's exit IP.
	members []core.Outbound
	// candidates is members narrowed by the exit pool's + the effective
	// policy's filters — the set NEW placements draw from. Assigning a
	// filter-excluded member would deny the scope forever (pinRoute keeps
	// the filters on the pinned layer) even while admissible members sit
	// free. All filters are request-independent today, so the
	// zero-metadata narrowing at allocation matches dispatch exactly.
	candidates []core.Outbound
	filters    []core.Filter // the effective policy's own filters (pool filters join at pin time)
}

// stickyScope classifies one effective policy for session distribution. It
// mirrors resolveRoute's precedence (chain > outbound > pool, each falling
// through when the reference does not resolve): a POOL route participates,
// and so does a resolved chain whose last built layer is a pool — the scope
// binds that exit pool and keeps the chain's prefix. A chain with a fixed
// outbound exit and an outbound pin are static by the operator's choice.
// Returns ok=false for static or unresolved routes. chainSpecs is the
// rebuild epoch's chain-spec snapshot (never re-read config here — see
// rebuild's snapshot-epoch comment).
func (r *Router) stickyScope(in *config.Inbound, user string, p config.InboundPolicy, chainSpecs map[string]*config.ChainSpec) (sessionScopeInfo, bool) {
	if p.ChainID != "" {
		if ch, ok := r.chains[p.ChainID]; ok && len(ch) > 0 {
			poolID, _, refOK := r.chainExitRef(chainSpecs, p.ChainID)
			if !refOK || poolID == "" {
				// Fixed-exit chain (or a missing spec, defensively): the
				// operator pinned the exit by hand — static, nothing to bind.
				return sessionScopeInfo{}, false
			}
			var filters []core.Filter
			for _, fs := range p.Filters {
				if f, err := filter.New(fs.Type, fs.Params); err == nil {
					filters = append(filters, f)
				}
			}
			bp := r.pools[poolID] // non-nil: chainExitRef resolved pool-first this epoch
			// Clone the prefix: chainWithFilters returns the built chain
			// ITSELF when the policy has no filters, so its backing is shared
			// with every other route on this chain — never write into it.
			prefix := slices.Clone(ch[:len(ch)-1])
			if len(filters) > 0 {
				for i, layer := range prefix {
					fs := make([]core.Filter, 0, len(layer.Filters)+len(filters))
					fs = append(fs, layer.Filters...)
					fs = append(fs, filters...)
					prefix[i] = core.ChainLayer{Filters: fs, Selector: layer.Selector}
				}
			}
			combined := make([]core.Filter, 0, len(bp.filters)+len(filters))
			combined = append(combined, bp.filters...)
			combined = append(combined, filters...)
			return sessionScopeInfo{
				scope:      core.SessionScope(in.ID, user),
				user:       user,
				poolID:     poolID,
				prefix:     prefix,
				members:    bp.outbounds,
				candidates: applyFilters(combined, bp.outbounds, core.Metadata{}),
				filters:    filters,
			}, true
		}
	}
	if p.OutboundID != "" {
		if _, ok := r.outbounds[p.OutboundID]; ok {
			return sessionScopeInfo{}, false
		}
	}
	if p.PoolID == "" {
		return sessionScopeInfo{}, false
	}
	bp, ok := r.pools[p.PoolID]
	if !ok {
		return sessionScopeInfo{}, false
	}
	var filters []core.Filter
	for _, fs := range p.Filters {
		if f, err := filter.New(fs.Type, fs.Params); err == nil {
			filters = append(filters, f)
		}
	}
	// New placements draw from the ADMISSIBLE members only: the pool's
	// filters plus the effective policy's filters narrow the candidate set
	// exactly as pinRoute's layer will at dispatch, so a filter-excluded
	// member is never assigned (its pin would deny the scope forever).
	combined := make([]core.Filter, 0, len(bp.filters)+len(filters))
	combined = append(combined, bp.filters...)
	combined = append(combined, filters...)
	return sessionScopeInfo{
		scope:      core.SessionScope(in.ID, user),
		user:       user,
		poolID:     p.PoolID,
		members:    bp.outbounds,
		candidates: applyFilters(combined, bp.outbounds, core.Metadata{}),
		filters:    filters,
	}, true
}

// chainExitRef recovers the LAST BUILT layer's spec reference by replaying
// the chain spec BACKWARDS against the same-epoch built pools/outbounds
// (pool-first, mirroring the chain build): unknown refs were skipped keeping
// order, so the last resolving ref IS the last built layer — never index
// spec.Layers[len-1] directly. Callers must already hold r.chains[chainID]
// ok && len>0 (which rules out path-pool-skipped and all-unknown chains).
// Returns poolID for a pool exit, outboundID for a fixed exit, ok=false
// when the spec is missing (defensive: degrade to static, never panic).
func (r *Router) chainExitRef(chainSpecs map[string]*config.ChainSpec, chainID string) (poolID, outboundID string, ok bool) {
	spec, sok := chainSpecs[chainID]
	if !sok || spec == nil {
		return "", "", false
	}
	for i := len(spec.Layers) - 1; i >= 0; i-- {
		ref := spec.Layers[i]
		if _, pok := r.pools[ref]; pok {
			return ref, "", true
		}
		if _, ook := r.outbounds[ref]; ook {
			return "", ref, true
		}
	}
	return "", "", false
}

// reconcileSessionsLocked is rebuild's sticky-session pass: it sweeps
// bindings whose scope no longer participates, keeps every still-valid
// binding, assigns free members to the remaining scopes deterministically,
// persists the deltas, and installs each scope's pinned (or deny) route on
// the inbound's policy. Caller holds r.mu (or is the pre-publication New
// constructor). inbounds and chainSpecs are the epoch snapshots the policy
// pass consumed.
func (r *Router) reconcileSessionsLocked(inbounds []*config.Inbound, chainSpecs map[string]*config.ChainSpec) {
	if r.sessions == nil {
		r.sessions = map[string]core.SessionAssignment{}
	}
	// Gather participants per sticky inbound and mark the policy view.
	type inboundSessions struct {
		in     *config.Inbound
		ip     *inboundPolicy
		scopes []sessionScopeInfo
	}
	var groups []inboundSessions
	live := map[string]bool{}
	for _, in := range inbounds {
		ip := r.policy.inbounds[in.ID]
		if ip == nil {
			continue
		}
		if !in.Session.Sticky() {
			continue
		}
		ip.sticky = true
		ip.exclusive = in.Session.Exclusive
		g := inboundSessions{in: in, ip: ip}
		if len(in.Users) == 0 {
			// No-auth listener: the whole inbound is one shared scope.
			if sc, ok := r.stickyScope(in, "", in.Policy, chainSpecs); ok {
				g.scopes = append(g.scopes, sc)
				live[sc.scope] = true
			} else if r.resolveRoute(in.Policy) == nil {
				// The shared scope's route resolves to nothing (missing
				// pool, no route): fail closed rather than fall through to
				// the all-outbounds fallback selector. A resolved static
				// pin or fixed-exit chain is the operator's choice and is
				// left alone.
				ip.route = sessionDenyChain(in.ID)
				ip.stickyDenied = append(ip.stickyDenied, "")
			}
		}
		for _, u := range in.Users {
			// Every configured user participates when their merged route is
			// a pool or a chain with a pool exit — including users with no
			// policy of their own (they inherit the inbound's). Static users
			// keep the route the policy pass already resolved.
			merged := effectivePolicy(in.Policy, u.Policy)
			if sc, ok := r.stickyScope(in, u.Username, merged, chainSpecs); ok {
				g.scopes = append(g.scopes, sc)
				live[sc.scope] = true
				continue
			}
			// A user whose merged route resolves to NOTHING must fail
			// closed on a sticky inbound: dispatch would otherwise fall
			// through to the inbound's shared route and leak the user onto
			// another user's proxy. (A resolved outbound pin or fixed-exit
			// chain is the operator's own static choice and is left alone.)
			if r.resolveRoute(merged) == nil {
				scope := core.SessionScope(in.ID, u.Username)
				ip.userRoutes[u.Username] = sessionDenyChain(scope)
				ip.stickyDenied = append(ip.stickyDenied, u.Username)
			}
		}
		slices.SortFunc(g.scopes, func(a, b sessionScopeInfo) int {
			if a.scope < b.scope {
				return -1
			}
			if a.scope > b.scope {
				return 1
			}
			return 0
		})
		groups = append(groups, g)
	}
	// Sweep: drop bindings whose scope is gone (deleted inbound, session
	// turned off, removed user, user switched to a static route).
	for scope := range r.sessions {
		if live[scope] {
			continue
		}
		delete(r.sessions, scope)
		delete(r.releaseAvoid, scope)
		r.deleteSession(scope)
	}
	for _, g := range groups {
		r.allocateInboundSessionsLocked(g.in, g.ip, g.scopes, chainSpecs)
	}
}

// allocateInboundSessionsLocked distributes one sticky inbound's exit-pool
// members across its participating scopes: keep valid persisted bindings
// first (stickiness), then place unassigned scopes on the free members with
// jump hash (deterministic, minimal-reshuffle). Under Exclusive the used set
// makes the distribution one-to-one and scopes that find no free member
// fail closed. Routes are installed as single-member exit pins carrying the
// exit pool's + policy's filters (chain scopes keep their prefix layers),
// so dispatch is the ordinary fixed-pin path.
func (r *Router) allocateInboundSessionsLocked(in *config.Inbound, ip *inboundPolicy, scopes []sessionScopeInfo, chainSpecs map[string]*config.ChainSpec) {
	exclusive := ip.exclusive
	// Reserved members: explicit outbound pins and fixed-exit chains of
	// static users on this inbound. The operator pinned those exits by
	// hand; the allocator must not hand the same proxy to a distributed
	// user (exclusive isolation).
	reserved := map[string]bool{}
	if exclusive {
		for _, u := range in.Users {
			merged := effectivePolicy(in.Policy, u.Policy)
			if merged.ChainID != "" {
				if ch, ok := r.chains[merged.ChainID]; ok && len(ch) > 0 {
					if _, exit, refOK := r.chainExitRef(chainSpecs, merged.ChainID); refOK && exit != "" {
						reserved[exit] = true // static fixed-exit chain: reserve its exit
					}
					continue // pool-exit chains participate as scopes; nothing to reserve
				}
			}
			if merged.OutboundID != "" {
				reserved[merged.OutboundID] = true
			}
		}
	}
	memberSet := func(sc sessionScopeInfo) map[string]core.Outbound {
		m := make(map[string]core.Outbound, len(sc.members))
		for _, o := range sc.members {
			m[o.ID()] = o
		}
		return m
	}
	// Phase 1: keep every persisted binding whose member is still in the
	// scope's pool and (under exclusive) not already claimed this pass.
	used := map[string]bool{}
	kept := map[string]core.SessionAssignment{}
	for _, sc := range scopes {
		a, ok := r.sessions[sc.scope]
		if !ok {
			continue
		}
		members := memberSet(sc)
		if _, inPool := members[a.OutboundID]; !inPool {
			// Member left the pool: the binding is void. Drop it (the scope
			// is reassigned in phase 2) — this is the ONLY automatic
			// reassignment trigger.
			delete(r.sessions, sc.scope)
			r.deleteSession(sc.scope)
			continue
		}
		if exclusive && (used[a.OutboundID] || reserved[a.OutboundID]) {
			// Two scopes claim one member (e.g. exclusive was just turned
			// on over shared bindings, or a static pin took the member):
			// first sorted scope keeps it, the rest re-place.
			delete(r.sessions, sc.scope)
			r.deleteSession(sc.scope)
			continue
		}
		kept[sc.scope] = a
		used[a.OutboundID] = true
	}
	// Phase 2: assign the unassigned scopes over the free members. Under
	// Exclusive the used set makes the placement one-to-one; without it,
	// every scope places over its whole candidate set (users stick, but may
	// share a member — a 1-member pool still serves everyone). Candidates
	// are filter-admissible, so a placed scope's pin always passes its own
	// layer's filters.
	for _, sc := range scopes {
		if _, ok := kept[sc.scope]; ok {
			continue
		}
		var free []core.Outbound
		for _, o := range sc.candidates {
			if exclusive && (used[o.ID()] || reserved[o.ID()]) {
				continue
			}
			free = append(free, o)
		}
		slices.SortFunc(free, func(a, b core.Outbound) int {
			if a.ID() < b.ID() {
				return -1
			}
			if a.ID() > b.ID() {
				return 1
			}
			return 0
		})
		// A just-released binding prefers a DIFFERENT member: drop the old
		// one from the free set when an alternative exists (best effort —
		// with no alternative the scope keeps its old proxy rather than
		// failing closed).
		if avoid, ok := r.releaseAvoid[sc.scope]; ok && len(free) > 1 {
			trimmed := make([]core.Outbound, 0, len(free))
			for _, o := range free {
				if o.ID() != avoid {
					trimmed = append(trimmed, o)
				}
			}
			if len(trimmed) > 0 {
				free = trimmed
			}
		}
		delete(r.releaseAvoid, sc.scope)
		if len(free) == 0 {
			ip.stickyDenied = append(ip.stickyDenied, sc.user)
			continue // deny route installed below
		}
		out := free[selector.JumpHash(sc.scope, len(free))]
		a := core.SessionAssignment{
			Scope:      sc.scope,
			InboundID:  in.ID,
			User:       sc.user,
			OutboundID: out.ID(),
			AssignedAt: time.Now(),
		}
		r.sessions[sc.scope] = a
		kept[sc.scope] = a
		used[out.ID()] = true
		r.recordSession(a)
	}
	// Install routes: assigned scopes get a single-member pin, denied
	// scopes a fail-closed deny chain.
	for _, sc := range scopes {
		a, ok := kept[sc.scope]
		if !ok {
			r.installSessionRoute(ip, sc, nil)
			continue
		}
		out := memberSet(sc)[a.OutboundID]
		r.installSessionRoute(ip, sc, out)
	}
}

// installSessionRoute writes one scope's resolved route onto the inbound
// policy: the no-auth scope replaces the inbound default route, a user
// scope replaces (or creates) the user's route. out == nil installs the
// fail-closed deny chain.
func (r *Router) installSessionRoute(ip *inboundPolicy, sc sessionScopeInfo, out core.Outbound) {
	var ch core.Chain
	if out == nil {
		ch = sessionDenyChain(sc.scope)
	} else {
		ch = r.pinRoute(sc, out)
	}
	if sc.user == "" {
		ip.route = ch
	} else {
		ip.userRoutes[sc.user] = ch
	}
}

// pinRoute builds the pinned-exit route for an assigned scope: the same
// shape resolveRoute produces for an explicit outbound_id, but keeping the
// exit pool's + the effective policy's filters on the pinned layer. For a
// chain scope the prefix layers ride ahead of the pin unchanged (they were
// cloned + policy-filtered at classification). A filter that excludes the
// assigned member fails the request closed — it never widens the candidate
// set, which holds exactly the one member. (All current filters are
// request-independent, so this matches the pre-pin narrowing; a future
// metadata-dependent filter errs toward fail-closed, never toward another
// user's proxy.)
func (r *Router) pinRoute(sc sessionScopeInfo, out core.Outbound) core.Chain {
	var filters []core.Filter
	if bp := r.pools[sc.poolID]; bp != nil {
		filters = append(filters, bp.filters...)
	}
	filters = append(filters, sc.filters...)
	pin := core.ChainLayer{
		Filters:  filters,
		Selector: &poolSelector{Selector: &fixedSelector{out: out}, pool: []core.Outbound{out}},
	}
	if len(sc.prefix) == 0 {
		return core.Chain{pin}
	}
	// Fresh backing: never append into the prefix slice (its backing may be
	// shared with the built named chain when the policy carries no filters).
	ch := make(core.Chain, len(sc.prefix)+1)
	copy(ch, sc.prefix)
	ch[len(sc.prefix)] = pin
	return ch
}

// recordSession / deleteSession persist binding deltas. Steady-state
// rebuilds (provider polls) write nothing: only new, voided or swept
// bindings touch the store. A persist failure leaves the in-memory binding
// intact (stickiness holds for the process lifetime) and logs.
func (r *Router) recordSession(a core.SessionAssignment) {
	if r.metrics == nil {
		return
	}
	if err := r.metrics.RecordSession(a); err != nil {
		log.Printf("router: persist sticky session %s: %v", a.Scope, err)
	}
}

func (r *Router) deleteSession(scope string) {
	if r.metrics == nil {
		return
	}
	if err := r.metrics.DeleteSession(scope); err != nil {
		log.Printf("router: delete sticky session %s: %v", scope, err)
	}
}

// StickySessions returns the sticky-session view of one inbound. ok is
// false when the inbound is unknown or has no session spec (the API maps
// that to 404).
func (r *Router) StickySessions(inboundID string) (core.StickyView, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	ip, ok := r.policy.inbounds[inboundID]
	if !ok || !ip.sticky {
		return core.StickyView{}, false
	}
	v := core.StickyView{
		InboundID:   inboundID,
		Exclusive:   ip.exclusive,
		Assignments: []core.SessionAssignment{},
		Unassigned:  append([]string{}, ip.stickyDenied...),
	}
	for _, a := range r.sessions {
		if a.InboundID == inboundID {
			v.Assignments = append(v.Assignments, a)
		}
	}
	slices.SortFunc(v.Assignments, func(a, b core.SessionAssignment) int {
		if a.Scope < b.Scope {
			return -1
		}
		if a.Scope > b.Scope {
			return 1
		}
		return 0
	})
	slices.Sort(v.Unassigned)
	return v, true
}

// ErrNotSticky is returned by ReleaseSticky for an inbound that is unknown
// or carries no session spec.
var ErrNotSticky = errors.New("inbound has no sticky session")

// ErrNoBinding is returned by ReleaseSticky when the scope holds no binding.
var ErrNoBinding = errors.New("no sticky binding for scope")

// ReleaseSticky drops one scope's binding and immediately re-runs the
// distribution, so the scope is placed on a different free member when one
// exists (best effort: with no alternative it keeps its old proxy). Under
// exclusive distribution the released member becomes free for the other
// scopes' future placements. Returns ErrNotSticky / ErrNoBinding for the
// API's 404 mapping.
func (r *Router) ReleaseSticky(inboundID, user string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	ip, ok := r.policy.inbounds[inboundID]
	if !ok || !ip.sticky {
		return ErrNotSticky
	}
	scope := core.SessionScope(inboundID, user)
	a, ok := r.sessions[scope]
	if !ok {
		return ErrNoBinding
	}
	delete(r.sessions, scope)
	r.deleteSession(scope)
	if r.releaseAvoid == nil {
		r.releaseAvoid = map[string]string{}
	}
	r.releaseAvoid[scope] = a.OutboundID
	r.rebuild()
	return nil
}
