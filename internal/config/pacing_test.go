package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestPacingNormalizeDefaults: Normalize fills the burst and delay-max
// defaults, keeps sane values, and produces a comparable result (the router's
// keep-gate-across-rebuild test is spec equality).
func TestPacingNormalizeDefaults(t *testing.T) {
	p := PacingSpec{Concurrency: 4, RatePerSecond: 2.5, DelayMeanMs: 100, DelayStddevMs: 25}.Normalize()
	assert.Equal(t, 4, p.Concurrency)
	assert.Equal(t, 2.5, p.RatePerSecond)
	assert.Equal(t, 1, p.Burst)        // smooth spacing by default
	assert.Equal(t, 200, p.DelayMaxMs) // mean + 4*stddev
	assert.True(t, p.Active())
	assert.Equal(t, p, p.Normalize()) // idempotent + comparable
}

// TestPacingNormalizeClamps: negatives become 0, over-cap values are capped,
// and the delay-max default is capped too. A config loaded from disk bypasses
// API validation, so Normalize is the backstop that still yields a sane gate.
func TestPacingNormalizeClamps(t *testing.T) {
	p := PacingSpec{
		Concurrency:   -1,
		RatePerSecond: -2,
		Burst:         -3,
		DelayMeanMs:   -4,
		DelayStddevMs: -5,
		DelayMaxMs:    -6,
	}.Normalize()
	assert.Equal(t, PacingSpec{}, p)
	assert.False(t, p.Active())

	p = PacingSpec{
		Concurrency:   PacingMaxConcurrency + 1,
		RatePerSecond: PacingMaxRate + 1,
		DelayMeanMs:   PacingMaxDelayMs,
		DelayStddevMs: PacingMaxDelayMs,
	}.Normalize()
	assert.Equal(t, PacingMaxConcurrency, p.Concurrency)
	assert.Equal(t, float64(PacingMaxRate), p.RatePerSecond)
	assert.Equal(t, PacingMaxDelayMs, p.DelayMaxMs) // mean + 4*stddev clamped to the cap
	assert.Equal(t, 1, p.Burst)

	// Explicit burst and delay max survive normalization.
	p = PacingSpec{RatePerSecond: 10, Burst: 7, DelayMeanMs: 50, DelayStddevMs: 10, DelayMaxMs: 80}.Normalize()
	assert.Equal(t, 7, p.Burst)
	assert.Equal(t, 80, p.DelayMaxMs)
}

// TestPacingActive: any single knob turns the spec on; an all-zero spec is
// inert (dispatch skips it entirely).
func TestPacingActive(t *testing.T) {
	assert.False(t, PacingSpec{}.Active())
	assert.True(t, PacingSpec{Concurrency: 1}.Active())
	assert.True(t, PacingSpec{RatePerSecond: 0.5}.Active())
	assert.True(t, PacingSpec{DelayMeanMs: 1}.Active())
	assert.True(t, PacingSpec{DelayStddevMs: 1}.Active())
	// A burst alone (no rate) is inert: the bucket it would size does not exist.
	assert.False(t, PacingSpec{Burst: 5}.Active())
}
