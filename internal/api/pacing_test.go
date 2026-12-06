package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/goose-network/goose/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestInboundPacingValidation: negative pacing knobs are 400s at write time
// (Normalize would silently turn them into "off"); a valid spec is accepted
// and echoed back unchanged.
func TestInboundPacingValidation(t *testing.T) {
	hs, _, _ := newAPIServer(t, "")

	base := config.Inbound{
		ID: "in", Protocol: "http", Listen: "127.0.0.1:0",
		Policy: config.InboundPolicy{OutboundID: "ob1"},
	}

	bad := []struct {
		name string
		spec config.PacingSpec
		want string
	}{
		{"concurrency", config.PacingSpec{Concurrency: -1}, "pacing.concurrency"},
		{"rate", config.PacingSpec{RatePerSecond: -0.5}, "pacing.rate_per_second"},
		{"burst", config.PacingSpec{RatePerSecond: 1, Burst: -2}, "pacing.burst"},
		{"mean", config.PacingSpec{DelayMeanMs: -10}, "pacing delay"},
		{"stddev", config.PacingSpec{DelayStddevMs: -10}, "pacing delay"},
		{"max", config.PacingSpec{DelayMaxMs: -10}, "pacing delay"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			in := base
			in.Pacing = &tc.spec
			code, body := do(t, hs, http.MethodPost, "/api/inbounds", "", in)
			assert.Equal(t, http.StatusBadRequest, code)
			assert.Contains(t, string(body), tc.want)
		})
	}

	// Valid spec → 201, echoed back intact (including the fractional rate).
	good := base
	good.Pacing = &config.PacingSpec{Concurrency: 4, RatePerSecond: 0.5, Burst: 2, DelayMeanMs: 100, DelayStddevMs: 30}
	code, body := do(t, hs, http.MethodPost, "/api/inbounds", "", good)
	require.Equal(t, http.StatusCreated, code)
	var echoed config.Inbound
	require.NoError(t, json.Unmarshal(body, &echoed))
	require.NotNil(t, echoed.Pacing)
	assert.Equal(t, *good.Pacing, *echoed.Pacing)

	// No pacing at all stays valid (the field is optional).
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", base)
	assert.Equal(t, http.StatusCreated, code)
}
