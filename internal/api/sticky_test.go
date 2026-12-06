package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSticky is a canned stickySource for the endpoint mechanics.
type fakeSticky struct {
	view       core.StickyView
	ok         bool
	releaseErr error
	released   [][2]string // (inboundID, user) pairs, in call order
}

func (f *fakeSticky) StickySessions(inboundID string) (core.StickyView, bool) {
	return f.view, f.ok
}

func (f *fakeSticky) ReleaseSticky(inboundID, user string) error {
	f.released = append(f.released, [2]string{inboundID, user})
	return f.releaseErr
}

// newStickyServer wires an API server with the fake sticky seam.
func newStickyServer(t *testing.T, fs *fakeSticky) (*httptest.Server, *config.Store) {
	t.Helper()
	_, cfg, ms := newAPIServer(t, "")
	srv := New(cfg, ms)
	if fs != nil {
		srv.SetStickySource(fs)
	}
	hs := httptest.NewServer(srv.Auth(""))
	t.Cleanup(hs.Close)
	return hs, cfg
}

// TestInboundSessionValidation: a session spec requires a pool or chain
// route — the inbound's own pool_id/chain_id or a per-user override.
// Anything else is a 400 at write time (the router would bind no scope at
// all). Validation is shape-only: a chain's last layer distributes when it
// is a pool; a fixed-exit chain simply binds no scope (router leaves it
// static), so chain_id is accepted without resolving the reference.
func TestInboundSessionValidation(t *testing.T) {
	hs, _ := newStickyServer(t, nil)

	base := config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Session: &config.SessionSpec{Exclusive: true},
	}

	// No route at all → 400.
	code, body := do(t, hs, http.MethodPost, "/api/inbounds", "", base)
	assert.Equal(t, http.StatusBadRequest, code)
	assert.Contains(t, string(body), "pool or chain route")

	// Chain-only route → 201 (its last layer distributes when it is a pool;
	// shape-only validation, same write-order independence as pool_id).
	chainOnly := base
	chainOnly.Policy = config.InboundPolicy{ChainID: "c1"}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", chainOnly)
	assert.Equal(t, http.StatusCreated, code)

	// Outbound-pin-only route → 400.
	pinOnly := base
	pinOnly.Policy = config.InboundPolicy{OutboundID: "ob1"}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", pinOnly)
	assert.Equal(t, http.StatusBadRequest, code)

	// Inbound pool route → 201.
	withPool := base
	withPool.Policy = config.InboundPolicy{PoolID: "p1"}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", withPool)
	assert.Equal(t, http.StatusCreated, code)

	// Per-user pool override on an otherwise routeless inbound → 201.
	userPool := base
	userPool.Users = []config.User{{Username: "u", Password: "p", Policy: &config.InboundPolicy{PoolID: "p2"}}}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", userPool)
	assert.Equal(t, http.StatusCreated, code)

	// Per-user chain override on an otherwise routeless inbound → 201.
	userChain := base
	userChain.Users = []config.User{{Username: "u", Password: "p", Policy: &config.InboundPolicy{ChainID: "c2"}}}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", userChain)
	assert.Equal(t, http.StatusCreated, code)

	// Per-user outbound pin only (no pool/chain anywhere) → 400.
	userPin := base
	userPin.Users = []config.User{{Username: "u", Password: "p", Policy: &config.InboundPolicy{OutboundID: "ob2"}}}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", userPin)
	assert.Equal(t, http.StatusBadRequest, code)

	// No session spec → unchanged acceptance (no pool needed).
	plain := config.Inbound{ID: "plain", Protocol: "http", Listen: "127.0.0.1:0"}
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", plain)
	assert.Equal(t, http.StatusCreated, code)

	// The session field roundtrips through the item GET (readJSON's
	// DisallowUnknownFields accepts it on writes).
	code, body = do(t, hs, http.MethodGet, "/api/inbounds/in", "", nil)
	require.Equal(t, http.StatusOK, code)
	var got config.Inbound
	require.NoError(t, json.Unmarshal(body, &got))
	require.NotNil(t, got.Session)
	assert.True(t, got.Session.Exclusive)
}

// TestStickyEndpoints covers the GET/DELETE mechanics over the seam: view
// JSON, 404s, the ?user= query parameter (usernames may contain "/"), 503
// without the seam, and 405 on other methods.
func TestStickyEndpoints(t *testing.T) {
	fs := &fakeSticky{
		ok: true,
		view: core.StickyView{
			InboundID: "in", Exclusive: true,
			Assignments: []core.SessionAssignment{
				{Scope: "in/user1", InboundID: "in", User: "user1", OutboundID: "ob1"},
			},
			Unassigned: []string{},
		},
	}
	hs, _ := newStickyServer(t, fs)

	// GET returns the view.
	code, body := do(t, hs, http.MethodGet, "/api/inbounds/in/sticky", "", nil)
	require.Equal(t, http.StatusOK, code)
	var v core.StickyView
	require.NoError(t, json.Unmarshal(body, &v))
	assert.Equal(t, "in", v.InboundID)
	assert.True(t, v.Exclusive)
	require.Len(t, v.Assignments, 1)
	assert.Equal(t, "ob1", v.Assignments[0].OutboundID)

	// GET unknown/non-sticky inbound → 404.
	fs.ok = false
	code, _ = do(t, hs, http.MethodGet, "/api/inbounds/in/sticky", "", nil)
	assert.Equal(t, http.StatusNotFound, code)
	fs.ok = true

	// DELETE with ?user= releases exactly that scope.
	code, _ = do(t, hs, http.MethodDelete, "/api/inbounds/in/sticky?user=user1", "", nil)
	assert.Equal(t, http.StatusNoContent, code)
	require.Len(t, fs.released, 1)
	assert.Equal(t, [2]string{"in", "user1"}, fs.released[0])

	// A username containing "/" survives the query-parameter roundtrip.
	code, _ = do(t, hs, http.MethodDelete, "/api/inbounds/in/sticky?user=a%2Fb", "", nil)
	assert.Equal(t, http.StatusNoContent, code)
	assert.Equal(t, [2]string{"in", "a/b"}, fs.released[1])

	// DELETE without user → the no-auth scope (empty username).
	code, _ = do(t, hs, http.MethodDelete, "/api/inbounds/in/sticky", "", nil)
	assert.Equal(t, http.StatusNoContent, code)
	assert.Equal(t, [2]string{"in", ""}, fs.released[2])

	// Release error → 404 with the reason.
	fs.releaseErr = errors.New("no sticky binding for scope")
	code, body = do(t, hs, http.MethodDelete, "/api/inbounds/in/sticky?user=nobody", "", nil)
	assert.Equal(t, http.StatusNotFound, code)
	assert.Contains(t, string(body), "no sticky binding")
	fs.releaseErr = nil

	// Other methods → 405.
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds/in/sticky", "", nil)
	assert.Equal(t, http.StatusMethodNotAllowed, code)

	// The plain item routes still work alongside the subresource.
	code, _ = do(t, hs, http.MethodGet, "/api/inbounds", "", nil)
	assert.Equal(t, http.StatusOK, code)
}

// TestStickyEndpointsNoSeam: without the router wired (embedded API use),
// the sticky endpoints report 503 rather than panicking.
func TestStickyEndpointsNoSeam(t *testing.T) {
	hs, _ := newStickyServer(t, nil)
	code, _ := do(t, hs, http.MethodGet, "/api/inbounds/in/sticky", "", nil)
	assert.Equal(t, http.StatusServiceUnavailable, code)
	code, _ = do(t, hs, http.MethodDelete, "/api/inbounds/in/sticky?user=u", "", nil)
	assert.Equal(t, http.StatusServiceUnavailable, code)
}
