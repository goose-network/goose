// Sticky-session admin surface: view an inbound's per-user proxy bindings
// and release one so the distributor re-places it. The distribution itself
// lives in the router (internal/router/sticky.go); bindings are durable
// (metrics bucketSessions) and survive restarts.
package api

import (
	"errors"
	"net/http"

	"github.com/goose-network/goose/internal/config"
)

// validateInboundSession enforces the session spec's shape at write time:
// sticky distribution needs a pool to distribute — the inbound's own
// pool_id, or a chain_id whose last layer distributes when it is a pool, or
// at least one per-user pool_id/chain_id override. A session on an inbound
// whose routes are all outbound pins/nothing would bind no scope at all,
// which is a config mistake, not a feature. (Reference existence and the
// chain's last-layer shape are deliberately not checked here — same as the
// rest of the inbound policy: the router fails closed per scope on a
// missing pool, and leaves a fixed-exit chain static by the operator's
// choice.)
func validateInboundSession(in *config.Inbound) error {
	if in.Session == nil {
		return nil
	}
	if in.Policy.PoolID != "" || in.Policy.ChainID != "" {
		return nil
	}
	for _, u := range in.Users {
		if u.Policy != nil && (u.Policy.PoolID != "" || u.Policy.ChainID != "") {
			return nil
		}
	}
	return errors.New("session requires a pool or chain route: set policy.pool_id or policy.chain_id, or a per-user policy override")
}

// inboundSticky dispatches /api/inbounds/{id}/sticky: GET views the bindings,
// DELETE releases one. The username for DELETE rides a query parameter
// (?user=), not a path segment, because usernames may contain "/". Each
// method is its own annotated handler below — swag merges multiple godoc
// blocks above ONE function into every method's operation (the repo-wide
// quirk visible on inbounds/fullProbeItem), so per-method handlers keep the
// spec's summaries, params and responses accurate.
func (s *Server) inboundSticky(w http.ResponseWriter, r *http.Request, id string) {
	if s.sticky == nil {
		writeJSON(w, errResponse{"sticky sessions unavailable"}, http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.inboundStickyView(w, r, id)
	case http.MethodDelete:
		s.inboundStickyRelease(w, r, id)
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// viewSticky godoc
//
//	@Summary      View sticky-session bindings
//	@Description  Returns the inbound's sticky-session state: the durable per-user proxy bindings (scope, outbound, assigned-at) and the users whose requests fail closed because no outbound is assigned (exclusive pool exhausted or the scope's pool / chain-exit pool unresolved). 404 when the inbound is unknown or carries no session spec.
//	@Tags         inbounds
//	@Produce      json
//	@Param        id path string true "Inbound id"
//	@Success      200 {object} core.StickyView
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Failure      405 {object} errResponse
//	@Failure      503 {object} errResponse
//	@Router       /api/inbounds/{id}/sticky [get]
func (s *Server) inboundStickyView(w http.ResponseWriter, r *http.Request, id string) {
	if v, ok := s.sticky.StickySessions(id); ok {
		writeJSON(w, v, http.StatusOK)
	} else {
		writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
	}
}

// releaseSticky godoc
//
//	@Summary      Release a sticky-session binding
//	@Description  Drops one scope's binding and immediately re-runs the distribution: the scope lands on a different free member of its exit pool when one exists (best effort — with no alternative it keeps its old proxy; under exclusive distribution it never steals another user's member). The user query parameter names the username; omit it (or pass empty) for the no-auth scope of a userless inbound. 404 when the inbound is unknown, carries no session spec, or the scope holds no binding.
//	@Tags         inbounds
//	@Produce      json
//	@Param        id path string true "Inbound id"
//	@Param        user query string false "Username whose binding to release (empty = the no-auth scope)"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Failure      405 {object} errResponse
//	@Failure      503 {object} errResponse
//	@Router       /api/inbounds/{id}/sticky [delete]
func (s *Server) inboundStickyRelease(w http.ResponseWriter, r *http.Request, id string) {
	user := r.URL.Query().Get("user")
	if err := s.sticky.ReleaseSticky(id, user); err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
