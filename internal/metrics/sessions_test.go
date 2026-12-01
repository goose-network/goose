package metrics

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/goose-network/goose/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStoreSessionsRoundtrip verifies sticky-session bindings persist across
// a close/reopen (the router seeds its live view from them at startup), that
// RecordSession upserts by scope, and DeleteSession removes exactly one.
func TestStoreSessionsRoundtrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "m.db")
	s, err := Open(path)
	require.NoError(t, err)

	at := time.Now().Truncate(time.Millisecond)
	a1 := core.SessionAssignment{Scope: "in/user1", InboundID: "in", User: "user1", OutboundID: "ob1", AssignedAt: at}
	a2 := core.SessionAssignment{Scope: "in/user2", InboundID: "in", User: "user2", OutboundID: "ob2", AssignedAt: at}
	noAuth := core.SessionAssignment{Scope: "other", InboundID: "other", OutboundID: "ob9", AssignedAt: at}
	require.NoError(t, s.RecordSession(a1))
	require.NoError(t, s.RecordSession(a2))
	require.NoError(t, s.RecordSession(noAuth))

	got := s.SessionAssignments()
	require.Len(t, got, 3)
	assert.Equal(t, "ob1", got["in/user1"].OutboundID)
	assert.Equal(t, "user2", got["in/user2"].User)
	assert.Equal(t, "ob9", got["other"].OutboundID)

	// Upsert: same scope, new member.
	a1.OutboundID = "ob3"
	require.NoError(t, s.RecordSession(a1))
	assert.Equal(t, "ob3", s.SessionAssignments()["in/user1"].OutboundID)
	assert.Len(t, s.SessionAssignments(), 3)

	// Delete one; deleting an absent scope is a no-op.
	require.NoError(t, s.DeleteSession("in/user2"))
	require.NoError(t, s.DeleteSession("never-existed"))
	require.Len(t, s.SessionAssignments(), 2)

	// Reopen: bindings survive (bbolt forbids concurrent Open — close first).
	require.NoError(t, s.Close())
	s2, err := Open(path)
	require.NoError(t, err)
	defer s2.Close()
	got2 := s2.SessionAssignments()
	require.Len(t, got2, 2)
	assert.Equal(t, "ob3", got2["in/user1"].OutboundID)
	assert.True(t, got2["in/user1"].AssignedAt.Equal(at), "AssignedAt roundtrips")
	assert.Equal(t, "ob9", got2["other"].OutboundID)
}

// TestStoreSessionsClosed verifies the closed-store guards: writes return
// ErrClosed, reads return an empty map, deletes are rejected — never a panic
// on a closed DB.
func TestStoreSessionsClosed(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "m.db"))
	require.NoError(t, err)
	require.NoError(t, s.RecordSession(core.SessionAssignment{Scope: "x", InboundID: "x", OutboundID: "ob", AssignedAt: time.Now()}))
	s.Close()

	err = s.RecordSession(core.SessionAssignment{Scope: "y", InboundID: "y", OutboundID: "ob"})
	assert.True(t, errors.Is(err, ErrClosed))
	err = s.DeleteSession("x")
	assert.True(t, errors.Is(err, ErrClosed))
	assert.Empty(t, s.SessionAssignments())
}
