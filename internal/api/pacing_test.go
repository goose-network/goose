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
		{"total_concurrency", config.PacingSpec{TotalConcurrency: -1}, "pacing.total_concurrency must not be negative"},
		{"total_rate", config.PacingSpec{TotalRatePerSecond: -0.5}, "pacing.total_rate_per_second must not be negative"},
		{"total_burst", config.PacingSpec{TotalRatePerSecond: 1, TotalBurst: -2}, "pacing.total_burst must not be negative"},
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

	// Valid TOTAL spec → 201, echoed RAW: TotalBurst 0 stays 0 (the default-to-1
	// happens in Normalize at the live gate, never at write), and the total_*
	// JSON keys are present even at zero (no omitempty, T1).
	total := base
	total.Pacing = &config.PacingSpec{TotalConcurrency: 2, TotalRatePerSecond: 0.5}
	code, body = do(t, hs, http.MethodPost, "/api/inbounds", "", total)
	require.Equal(t, http.StatusCreated, code)
	echoed = config.Inbound{}
	require.NoError(t, json.Unmarshal(body, &echoed))
	require.NotNil(t, echoed.Pacing)
	assert.Equal(t, *total.Pacing, *echoed.Pacing)
	assert.Equal(t, 0, echoed.Pacing.TotalBurst, "the stored spec must stay RAW — no Normalize at write")
	var raw struct {
		Pacing map[string]json.RawMessage `json:"pacing"`
	}
	require.NoError(t, json.Unmarshal(body, &raw))
	for _, key := range []string{"total_concurrency", "total_rate_per_second", "total_burst"} {
		require.Contains(t, raw.Pacing, key, "total knobs must echo even at zero (no omitempty)")
	}
	assert.Equal(t, "0", string(raw.Pacing["total_burst"]))

	// Over-cap total values are clamped at the LIVE gate, not rejected at
	// write: the API accepts them and echoes the raw over-cap spec.
	over := base
	over.Pacing = &config.PacingSpec{
		TotalConcurrency:   config.PacingMaxConcurrency + 100,
		TotalRatePerSecond: config.PacingMaxRate + 1,
	}
	code, body = do(t, hs, http.MethodPost, "/api/inbounds", "", over)
	require.Equal(t, http.StatusCreated, code, "over-cap total knobs must be clamped, not rejected")
	echoed = config.Inbound{}
	require.NoError(t, json.Unmarshal(body, &echoed))
	require.NotNil(t, echoed.Pacing)
	assert.Equal(t, *over.Pacing, *echoed.Pacing, "the echoed spec keeps the raw over-cap values")

	// No pacing at all stays valid (the field is optional).
	code, _ = do(t, hs, http.MethodPost, "/api/inbounds", "", base)
	assert.Equal(t, http.StatusCreated, code)
}
