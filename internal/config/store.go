// Package config defines the engine's configuration schema and a live store
// that supports hot, concurrency-safe updates from the RESTful API. The
// store is the single source of truth for inbounds, pools, outbounds and
// chains; the engine subscribes to changes and reconciles its runtime
// objects (listeners, pools) accordingly.
package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	pub "github.com/goose-network/goose/pkg/plugin"
)

// Engine is the top-level configuration.
type Engine struct {
	// Stack selects the network stack: "system" or "gvisor".
	Stack string `json:"stack"`
	// API is the admin server config.
	API APIConfig `json:"api"`
	// DB is the metrics database path.
	DB string `json:"db"`
	// Log configures durable engine logging: the standard logger's records
	// (the engine and every linked plugin that logs through it) are copied
	// to a rotating file whose total storage — active file plus retained
	// rotations — never exceeds the budget. Zero value keeps stderr-only
	// logging at the engine level; the goose binary resolves an empty File
	// to logs/goose.log beside the persisted config so the shipped engine
	// bounds its own log storage by default.
	Log LogConfig `json:"log"`
	// Geo is the offline IP database config.
	Geo GeoConfig `json:"geo"`
	// ExitChecks configures scheduled exit-IP checks: the engine dials each
	// outbound and asks an "what is my IP" style site for the exit IP,
	// recording results. Zero value (disabled) keeps the engine from making
	// any unsolicited outbound requests.
	ExitChecks ExitCheckConfig `json:"exit_checks"`
	// Probes configures scheduled reachability probes: the engine dials each
	// outbound's proxy server from the local network and records the outcome
	// as an outbound metric row (first hop "local"), so routing narrows a
	// pool's first-hop candidates by measured reachability. Zero value
	// (disabled) keeps the engine from making any unsolicited probe dials.
	Probes ProbeConfig `json:"probes"`
}

type APIConfig struct {
	Listen string `json:"listen"`
	// Token is the bearer token for admin auth; empty disables auth.
	Token string `json:"token"`
}

// Log sizes are expressed in megabytes of 1,000,000 bytes, so the hard cap
// of 1000 MB is exactly 1 GB (10^9 bytes) — under a GiB as well.
const (
	// DefaultLogMaxSizeMB is the per-file rotation threshold (32 MB).
	DefaultLogMaxSizeMB = 32
	// DefaultLogMaxTotalMB is the default total log budget (1 GB).
	DefaultLogMaxTotalMB = 1000
	// HardLogTotalCapMB is the ceiling on the total log budget: no
	// configuration may raise goose's own log storage above 1 GB.
	HardLogTotalCapMB = 1000

	logMB = 1_000_000
)

// LogConfig configures the engine's rotating log file. The standard logger
// always keeps writing to stderr (console / container output); when File is
// set, every record is copied to the file as well, and the writer rotates at
// MaxSizeMB and prunes the oldest rotations so the active file plus all
// retained rotations stay within MaxTotalMB — at every write, not just at
// rotation. Changes apply live through PUT /api/engine; changing File purges
// the previous location's logs so they cannot orphan outside the budget.
type LogConfig struct {
	// File is the active log file path. Empty means no file logging at the
	// engine level; the goose binary resolves it at startup to
	// logs/goose.log beside the persisted config. "-" explicitly disables
	// file logging and survives restarts.
	File string `json:"file,omitempty"`
	// MaxSizeMB rotates the active file once it reaches this many MB
	// (default 32). Clamped to MaxTotalMB.
	MaxSizeMB int64 `json:"max_size_mb,omitempty"`
	// MaxTotalMB is the total byte budget across the active file and all
	// retained rotations (default 1000). Values above the 1 GB hard cap
	// are clamped down to it; pre-existing files in the log directory left
	// by earlier runs count toward the budget and are pruned at startup.
	MaxTotalMB int64 `json:"max_total_mb,omitempty"`
}

// DefaultLogPath returns the default active log file for a binary run:
// logs/goose.log beside the persisted config, absolute so a later working
// directory change cannot silently move it.
func DefaultLogPath(persistPath string) string {
	dir := filepath.Dir(persistPath)
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	return filepath.Join(dir, "logs", "goose.log")
}

// SamePath reports whether two file paths refer to the same location:
// cleaned absolute forms, symlinks resolved where they exist, and — when
// both targets exist — inode identity, so a hardlink or symlink alias of a
// protected file (metrics DB, persisted config) cannot slip past a
// string-only comparison.
func SamePath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if filepath.Clean(a) == filepath.Clean(b) {
		return true
	}
	aa, errA := filepath.Abs(a)
	bb, errB := filepath.Abs(b)
	if errA == nil && errB == nil && aa == bb {
		return true
	}
	ra, errRA := filepath.EvalSymlinks(a)
	rb, errRB := filepath.EvalSymlinks(b)
	if errRA == nil && errRB == nil {
		if ra == rb {
			return true
		}
		ia, errIA := os.Stat(ra)
		ib, errIB := os.Stat(rb)
		if errIA == nil && errIB == nil && os.SameFile(ia, ib) {
			return true
		}
	}
	return false
}

// Resolve applies defaults and the hard cap, returning the effective file
// path ("" when file logging is off) and byte budgets for logfile.NewWriter.
func (l LogConfig) Resolve() (path string, maxSize, maxTotal int64) {
	path = l.File
	if path == "-" {
		path = ""
	}
	sizeMB, totalMB := l.MaxSizeMB, l.MaxTotalMB
	if sizeMB <= 0 {
		sizeMB = DefaultLogMaxSizeMB
	}
	if totalMB <= 0 {
		totalMB = DefaultLogMaxTotalMB
	}
	if totalMB > HardLogTotalCapMB {
		totalMB = HardLogTotalCapMB
	}
	if sizeMB > totalMB {
		sizeMB = totalMB
	}
	return path, sizeMB * logMB, totalMB * logMB
}

type GeoConfig struct {
	// Type is "mmdb", "qqwry", "zxinc" or "" (disabled).
	Type string `json:"type"`
	// Path is the database file path.
	Path string `json:"path"`
}

// Inbound describes a listener. One port may carry multiple users; each
// (port, user) pair resolves to an InboundPolicy.
type Inbound struct {
	ID       string        `json:"id"`
	Protocol string        `json:"protocol"` // "http" | "socks5"
	Listen   string        `json:"listen"`   // host:port
	Users    []User        `json:"users"`    // empty => no auth
	Policy   InboundPolicy `json:"policy"`
	// Session turns the inbound's pool route — or the last layer of its
	// chain route, when that layer is a pool — into a per-user sticky-session
	// distributor: each authenticated user is assigned one outbound of that
	// exit pool and every request of that user rides it as the final hop, so
	// one listener port can front many accounts (e.g. fingerprint-browser
	// profiles) with distinct, stable exit proxies. A chain's earlier hops
	// keep their normal per-request selection. Zero value (nil) keeps plain
	// pool/chain selection.
	Session *SessionSpec `json:"session,omitempty"`
	// Pacing shapes the inbound's traffic toward the target for anti-scraping:
	// per-exit-outbound concurrency, rate and Gaussian-delay budgets applied
	// at the LAST hop of the resolved route (the exit proxy's dial toward the
	// actual target), plus optional inbound-wide Total* budgets that cap the
	// aggregate across ALL exits of the inbound combined. Zero value (nil)
	// keeps dispatch unpaced.
	Pacing *PacingSpec `json:"pacing,omitempty"`
}

// SessionSpec configures sticky-session proxy distribution for an inbound
// whose policy routes through a pool (pool_id, optionally narrowed by
// filters) or through a named chain (chain_id) whose LAST layer is a pool.
// It applies to every user of the inbound whose effective route is such a
// pool — including users with no policy of their own and users whose
// per-user policy overrides the route — and to the no-auth scope when the
// listener has no users. Each participating scope is bound to ONE member
// of that exit pool and every request of the scope rides it as the final
// hop; a chain route's prefix layers keep their normal per-request
// selection. Bindings persist across config rebuilds and engine restarts.
// A user pinned to one outbound (outbound_id) or routed through a chain
// whose last layer is a fixed outbound is static by the operator's own
// choice and is left alone — under Exclusive, those pinned exits also
// reserve the member from the distributed free set.
type SessionSpec struct {
	// Exclusive isolates the users from each other: an outbound assigned to
	// one user of this inbound is removed from every other user's candidate
	// set, so user2 can never ride user1's proxy — not even when user1's
	// proxy is down (user2's requests fail instead of leaking onto it).
	// Assignments are one-to-one: when users outnumber exit-pool members,
	// the extra users get no route and their requests fail closed rather than
	// share. Default false.
	Exclusive bool `json:"exclusive"`
}

// Sticky reports whether the inbound distributes sticky per-user sessions.
// Declaring a SessionSpec at all opts in: every user of the inbound that
// resolves to a pool route — or a chain route whose last layer is a pool —
// is bound to one member of that exit pool, and the binding persists
// across restarts. Exclusive adds isolation on top of the same binding.
func (s *SessionSpec) Sticky() bool { return s != nil }

// Pacing caps for an inbound's anti-scraping traffic shaping. They mirror the
// full-probe ceilings: the concurrency cap bounds the semaphore a gate
// allocates, the rate cap bounds the token bucket, and the delay cap keeps a
// Gaussian tail from outliving the listener's dial budget.
const (
	// PacingMaxConcurrency caps PacingSpec.Concurrency and
	// PacingSpec.TotalConcurrency.
	PacingMaxConcurrency = 16384
	// PacingMaxRate caps PacingSpec.RatePerSecond and
	// PacingSpec.TotalRatePerSecond.
	PacingMaxRate = 10000
	// PacingMaxDelayMs caps each Gaussian delay parameter (10 minutes).
	PacingMaxDelayMs = 600000
)

// PacingSpec is an inbound's anti-scraping traffic shaping: it paces the
// requests the inbound dispatches so the target site sees a slow, jittery,
// human-like connection pattern instead of a scraper's burst. The shaping
// applies to the LAST hop of the resolved route — the exit proxy's connection
// toward the actual target — and never to the engine's own probe, exit-check
// or proxy-server (upstream) dials, which must measure the path unpaced.
//
// Budgets come in two levels. Per-exit gates are keyed per (inbound, exit
// outbound): each exit OUTBOUND the inbound rides gets its OWN
// concurrency/rate/delay budget — two outbound entries pointing at the same
// server/IP each get a full budget — so a pool of exits spreads load while
// every individual exit still looks like a low-rate client. With sticky
// sessions each user's BOUND EXIT carries its own budget; accounts sharing an
// exit share its budget unless exclusive isolation makes bindings one-to-one.
// The Total* knobs add ONE inbound-wide budget across ALL exit outbounds
// combined — the ceiling the target fleet sees from this inbound no matter
// how many exits it rides. Zero value (nil) keeps dispatch unpaced.
//
// A request must pass BOTH budgets: total first, then the per-exit gate. A
// concurrency slot at either level is held from admission through ALL later
// pacing waits, the target dial and the whole bridged transfer, releasing
// when the upstream connection closes (or on any wait/dial error). The knobs
// apply in order: total slot, total token, exit slot, exit token, Gaussian
// delay (per-exit only), then the dial. Tokens at either level are spent at
// admission, never refunded on a later failure.
type PacingSpec struct {
	// Concurrency caps simultaneous in-flight requests of this inbound
	// through one exit proxy (including their pacing waits). 0 = unlimited.
	// Negative is rejected at the API; values above PacingMaxConcurrency are
	// clamped.
	Concurrency int `json:"concurrency"`
	// RatePerSecond caps how many requests per second this inbound may admit
	// through one exit proxy, as a token bucket. Fractions are allowed
	// (0.5 = one request every two seconds). 0 = unlimited.
	RatePerSecond float64 `json:"rate_per_second"`
	// Burst is the token bucket's burst size. 0 defaults to 1 when a rate is
	// set (smooth spacing — the anti-scraping point); raise it to allow
	// short bursts up to this many requests at once.
	Burst int `json:"burst"`
	// TotalConcurrency caps simultaneous in-flight requests of this inbound
	// across ALL of its exit outbounds combined (including their pacing
	// waits) — the ceiling the target fleet sees from this inbound no matter
	// how many exits it rides. Applied BEFORE the per-exit gate. 0 =
	// unlimited. Negative is rejected at the API; values above
	// PacingMaxConcurrency are clamped.
	TotalConcurrency int `json:"total_concurrency"`
	// TotalRatePerSecond caps how many requests per second this inbound may
	// admit across ALL of its exit outbounds combined, as ONE token bucket
	// for the whole inbound. Fractions are allowed (0.5 = one request every
	// two seconds). 0 = unlimited. Negative is rejected at the API; values
	// above PacingMaxRate are clamped.
	TotalRatePerSecond float64 `json:"total_rate_per_second"`
	// TotalBurst is the total token bucket's burst size. 0 defaults to 1 when
	// TotalRatePerSecond > 0 (smooth spacing — the anti-scraping point); no
	// upper clamp. Negative is rejected at the API. Setting it alone (with
	// no total rate) paces nothing.
	TotalBurst int `json:"total_burst"`
	// DelayMeanMs is the mean of the Gaussian delay (milliseconds) added
	// before each last-hop dial. 0 with DelayStddevMs 0 = no delay.
	DelayMeanMs int `json:"delay_mean_ms"`
	// DelayStddevMs is the standard deviation of the Gaussian delay
	// (milliseconds). The sample is clamped to [0, DelayMaxMs]. 0 makes the
	// delay a constant DelayMeanMs.
	DelayStddevMs int `json:"delay_stddev_ms"`
	// DelayMaxMs caps a sampled delay. 0 defaults to mean + 4×stddev (a
	// Gaussian tail beyond that is vanishingly rare and would only stall a
	// request). Clamped to PacingMaxDelayMs.
	DelayMaxMs int `json:"delay_max_ms"`
}

// Active reports whether the spec sets any shaping knob. A declared-but-empty
// PacingSpec (all zeros) paces nothing, so dispatch skips it entirely. Burst
// and TotalBurst alone stay inert: a burst size without a rate has nothing
// to shape.
func (p PacingSpec) Active() bool {
	return p.Concurrency > 0 || p.RatePerSecond > 0 || p.DelayMeanMs > 0 || p.DelayStddevMs > 0 ||
		p.TotalConcurrency > 0 || p.TotalRatePerSecond > 0
}

// Normalize applies defaults and clamps to a copy of the spec, so a config
// loaded from disk (which bypasses API validation) still yields a sane gate:
// negatives become 0, over-cap values are capped, and the
// burst/total-burst/delay-max defaults are filled in. The result is
// comparable, which is what lets the router keep a live gate across rebuilds
// when the spec is unchanged.
func (p PacingSpec) Normalize() PacingSpec {
	if p.Concurrency < 0 {
		p.Concurrency = 0
	}
	if p.Concurrency > PacingMaxConcurrency {
		p.Concurrency = PacingMaxConcurrency
	}
	if p.RatePerSecond < 0 {
		p.RatePerSecond = 0
	}
	if p.RatePerSecond > PacingMaxRate {
		p.RatePerSecond = PacingMaxRate
	}
	if p.Burst < 0 {
		p.Burst = 0
	}
	if p.RatePerSecond > 0 && p.Burst == 0 {
		p.Burst = 1
	}
	if p.TotalConcurrency < 0 {
		p.TotalConcurrency = 0
	}
	if p.TotalConcurrency > PacingMaxConcurrency {
		p.TotalConcurrency = PacingMaxConcurrency
	}
	if p.TotalRatePerSecond < 0 {
		p.TotalRatePerSecond = 0
	}
	if p.TotalRatePerSecond > PacingMaxRate {
		p.TotalRatePerSecond = PacingMaxRate
	}
	if p.TotalBurst < 0 {
		p.TotalBurst = 0
	}
	if p.TotalRatePerSecond > 0 && p.TotalBurst == 0 {
		p.TotalBurst = 1
	}
	if p.DelayMeanMs < 0 {
		p.DelayMeanMs = 0
	}
	if p.DelayMeanMs > PacingMaxDelayMs {
		p.DelayMeanMs = PacingMaxDelayMs
	}
	if p.DelayStddevMs < 0 {
		p.DelayStddevMs = 0
	}
	if p.DelayStddevMs > PacingMaxDelayMs {
		p.DelayStddevMs = PacingMaxDelayMs
	}
	if p.DelayMaxMs < 0 {
		p.DelayMaxMs = 0
	}
	if p.DelayMaxMs == 0 && (p.DelayMeanMs > 0 || p.DelayStddevMs > 0) {
		p.DelayMaxMs = p.DelayMeanMs + 4*p.DelayStddevMs
	}
	if p.DelayMaxMs > PacingMaxDelayMs {
		p.DelayMaxMs = PacingMaxDelayMs
	}
	return p
}

// User is one authenticated inbound user. A port with multiple users
// dispatches each connection to that user's policy.
type User struct {
	Username string `json:"username"`
	Password string `json:"password"`
	// Policy overrides the inbound-level policy for this user. Route fields
	// (chain_id / outbound_id / pool_id) are replaced as a group when the
	// user policy sets any of them, otherwise the inbound's route is
	// inherited. Filters are the user's own: when present they replace the
	// inbound-level filters, so each user can be narrowed independently.
	Policy *InboundPolicy `json:"policy,omitempty"`
}

// InboundPolicy binds a route to an inbound or user. A route is one of:
//
//   - ChainID: a named chain (ordered pool/outbound layers) from the chain
//     store;
//   - OutboundID: one specific outbound server, pinned;
//   - PoolID + Filters: a single pool layer, with optional filters that
//     further narrow the pool;
//   - none of them: the engine falls back to picking any available outbound.
//
// Resolution order when several are set: ChainID, then OutboundID, then
// PoolID; an unresolvable reference (e.g. a missing chain) falls through to
// the next. Filters apply no matter which route resolved: they narrow every
// layer of a named chain as well as a pool's candidates.
type InboundPolicy struct {
	// ChainID references a Chain in the chain store.
	ChainID string `json:"chain_id"`
	// OutboundID references one Outbound to route through directly,
	// pinning this inbound (or user) to a single server. Takes precedence
	// over PoolID, but not over ChainID.
	OutboundID string `json:"outbound_id"`
	// PoolID references a Pool to route through directly, without needing a
	// named chain. Ignored when ChainID or OutboundID is set.
	PoolID string `json:"pool_id"`
	// Filters narrow the route's candidates for this inbound or user only
	// (same FilterSpec shape as a pool's filters). With pool routing they
	// apply on top of the pool's own filters; with chain routing they narrow
	// every layer's pool. A user's filters replace the inbound-level ones.
	Filters []FilterSpec `json:"filters"`
}

// OutboundSpec is the config form of an outbound, before it is built into a
// core.Outbound by the plugin factory.
type OutboundSpec struct {
	ID       string         `json:"id"`
	Protocol string         `json:"protocol"`
	Config   map[string]any `json:"config"`
	// UpstreamProxy routes this outbound's own connection to its proxy
	// server through an engine-managed route instead of dialing it directly
	// from the engine host. Empty (the default) keeps the pre-existing
	// behavior: the server connection rides the engine stack alone. The
	// reference forms are the same ones ProviderSpec.UpstreamProxy accepts
	// (outbound:<id>, pool:<id>, chain:<id>, a bare id, or "direct"). The
	// engine resolves the reference at dial time against live config and
	// injects the dialer into the plugin's config map under
	// pkg/plugin.UpstreamDialerKey; outbound plugins that support an
	// upstream (http, socks5, mihomo-*, singbox-*) reach their server
	// through it, composing with the engine stack: the route's own first
	// hop dials through the engine's system/gvisor stack.
	UpstreamProxy string `json:"upstream_proxy"`
}

// PinOnly reports whether the provider marked this outbound pin-only
// (pkg/plugin.PinOnlyKey): advertised and resolvable by an explicit reference,
// but excluded from automatic selection — provider-managed pool membership and
// the implicit all-outbounds fallback. A pin-only outbound is still built and
// still resolves as a chain layer or an operator-pool member; only auto-built
// rotation skips it.
func (s *OutboundSpec) PinOnly() bool {
	b, _ := s.Config[pub.PinOnlyKey].(bool)
	return b
}

// Pool is a named, ordered set of outbound IDs plus the filters and
// selection strategy applied when picking from it. Pools are plain views
// over the outbound set: one outbound may sit in several pools, and a pool
// carries no reachability machinery of its own — which candidates are
// usable from the local network is measured by probes and read back from
// the outbound metrics (see ProbeConfig).
type Pool struct {
	ID          string   `json:"id"`
	OutboundIDs []string `json:"outbound_ids"`
	// ChainIDs adds whole chains as selection-time pool members: picking one
	// expands into its hops (which must all be pinned outbound layers — no
	// pool references). Mixed pools are allowed; member IDs must be distinct
	// across OutboundIDs and ChainIDs. A pool with chain members is a
	// path-pool: no chain layer may reference it (expansion depth stays 1).
	ChainIDs []string     `json:"chain_ids,omitempty"`
	Filters  []FilterSpec `json:"filters"`
	Selector SelectorSpec `json:"selector"`
}

// ProbeConfig configures reachability probing of outbound proxy servers.
// Each round dials every outbound's server from the engine's local network
// and records the outcome as an outbound metric row whose first hop is
// "local" (core.HopLocal), alongside the request and chain rows already in
// the metrics store. Routing then filters a pool's first-hop candidates by
// those measured verdicts — an outbound whose server the local network
// cannot reach is dropped until a later round (or real traffic) says
// otherwise — which is what makes a hidden relay pool unnecessary: a
// server that needs a relay is simply reached through an explicit chain
// (or an outbound's upstream_proxy), and its success is measured per hop.
type ProbeConfig struct {
	// Enabled turns scheduled probes on. Default false.
	Enabled bool `json:"enabled"`
	// IntervalSec is seconds between probe rounds. Default 300; minimum 10.
	IntervalSec int `json:"interval_seconds"`
	// TimeoutSec bounds each probe dial. Default 5; minimum 1.
	TimeoutSec int `json:"timeout_seconds"`
	// HTTP adds a scheduled application-level probe to every round: the
	// engine issues this request toward each target through each route and
	// records the response (status, headers, body) plus a metric row. A TCP
	// dial only proves the server answers; an HTTP probe proves the route
	// actually proxies. Nil (the default) keeps rounds to TCP dials.
	HTTP *HTTPProbeConfig `json:"http,omitempty"`
}

// HTTPProbeConfig is the request a scheduled probe round issues. It mirrors
// core.HTTPProbeSpec, which the router runs; the JSON field names are the
// config file's.
type HTTPProbeConfig struct {
	// Targets are absolute http(s) URLs to request. Required: an HTTP probe
	// config with no targets is ignored.
	Targets []string `json:"targets"`
	// Method is the HTTP method; empty means GET.
	Method string `json:"method"`
	// Headers are added to every request. A User-Agent is supplied when none
	// is given; Host and Content-Length are the transport's to set.
	Headers map[string]string `json:"headers"`
	// Body is the request body, sent verbatim.
	Body string `json:"body"`
	// Routes are the route references to probe through — "outbound:<id>",
	// "pool:<id>", "chain:<id>", a bare id, or "direct". Empty probes every
	// built outbound.
	Routes []string `json:"routes"`
	// TimeoutSec bounds one request. Default 15; minimum 1.
	TimeoutSec int `json:"timeout_seconds"`
	// MaxBodyBytes caps the response body kept for assertions. Default 4096.
	MaxBodyBytes int `json:"max_body_bytes"`
}

// EffectiveTimeoutSec returns the per-request HTTP probe timeout with the
// default applied and the floor enforced.
func (h *HTTPProbeConfig) EffectiveTimeoutSec() int {
	if h == nil || h.TimeoutSec < 1 {
		return 15
	}
	return h.TimeoutSec
}

// EffectiveIntervalSec returns the probe interval with the default applied
// and the floor enforced.
func (p ProbeConfig) EffectiveIntervalSec() int {
	if p.IntervalSec < 10 {
		return 300
	}
	return p.IntervalSec
}

// EffectiveTimeoutSec returns the probe dial timeout with the default
// applied and the floor enforced.
func (p ProbeConfig) EffectiveTimeoutSec() int {
	if p.TimeoutSec < 1 {
		return 5
	}
	return p.TimeoutSec
}

// ExitCheckConfig configures the engine's exit-IP check subsystem: for each
// configured outbound, dial through it to an "what is my IP" style site and
// record the observed exit IP. A proxy's connect address is not its exit
// address — the exit IP can vary by target site and over time — so checks
// are recorded per (outbound, site) with timestamps.
type ExitCheckConfig struct {
	// Enabled turns scheduled checks on. Default false.
	Enabled bool `json:"enabled"`
	// Cron is a 5-field crontab expression (min hour dom mon dow) for the
	// check schedule. When set it takes precedence over IntervalSec.
	Cron string `json:"cron"`
	// IntervalSec is seconds between check rounds, used when Cron is empty.
	IntervalSec int `json:"interval_seconds"`
	// Sites are exit-IP check URLs that respond with the caller's IP as
	// plain text (e.g. https://ifconfig.me). Checks rotate round-robin
	// across this list so large batches spread load instead of tripping one
	// site's rate limits. Null or absent selects the built-in defaults; an
	// explicit empty list switches checks off — every site was deleted,
	// which is how the web UI makes the built-in defaults deletable.
	Sites []string `json:"sites"`
	// TimeoutSec bounds each check. Default 15; minimum 1.
	TimeoutSec int `json:"timeout_seconds"`
	// Concurrency caps parallel checks in one round, protecting the check
	// sites (and their rate limits) from a burst. Default 4; minimum 1.
	Concurrency int `json:"concurrency"`
}

// EffectiveTimeoutSec returns the per-check timeout with the default
// applied and the floor enforced.
func (c *ExitCheckConfig) EffectiveTimeoutSec() time.Duration {
	if c.TimeoutSec < 1 {
		return 15 * time.Second
	}
	return time.Duration(c.TimeoutSec) * time.Second
}

// EffectiveConcurrency returns the parallel-check cap with the default
// applied and the floor enforced.
func (c *ExitCheckConfig) EffectiveConcurrency() int {
	if c.Concurrency < 1 {
		return 4
	}
	return c.Concurrency
}

// FilterSpec configures one filter dimension.
type FilterSpec struct {
	// Type is "location", "latency", "protocol".
	Type string `json:"type"`
	// Params is filter-specific config, e.g. {"countries":["US"]}.
	Params map[string]any `json:"params"`
}

// SelectorSpec configures the load-balance strategy.
type SelectorSpec struct {
	// Type is "random", "roundrobin", "sticky", "leastlatency".
	Type string `json:"type"`
	// Params is strategy-specific config, e.g. sticky: {"key":"domain"}.
	Params map[string]any `json:"params"`
}

// ChainSpec is the config form of a proxy chain: an ordered list of layers.
// A layer references either a pool (which carries its own filters +
// selector) or a single outbound server (pinned for that hop). When an ID
// matches both a pool and an outbound, the pool wins.
type ChainSpec struct {
	ID     string   `json:"id"`
	Layers []string `json:"layers"` // pool or outbound IDs, in order
}

// DefaultPoolID is the managed pool providers populate when their spec does
// not name one, so a provider can be created with just a URL and still land
// somewhere routable.
const DefaultPoolID = "default"

// ProviderOutboundRetention is how long a provider-fetched proxy server is
// kept after it drops out of its provider's fetches. A refetch does NOT
// delete servers missing from the latest list: they are retained — still
// built, still probe-able, still resolvable — and expire only once they have
// been absent from fetches for this long ("expired after 1 month"). While
// retained they keep being probed like any outbound, so a server that comes
// back (in a fetch, or measured reachable) survives; one that stays gone —
// always probe-failed or unprobed — is swept after the window. See
// Store.ExpireProviderOutbounds.
const ProviderOutboundRetention = 30 * 24 * time.Hour

// ProviderSpec configures a dynamic outbound provider: a plugin that sources
// its own proxy server configs and feeds them into managed pools. The engine
// instantiates the provider from (Provider, Config), polls Outbounds, and
// merges the result into the store as managed outbounds plus one pool per
// listed PoolID. This is how a plugin like Psiphon (which fetches and
// refreshes a remote server list) gets its servers into the engine's pools.
//
// A provider may feed several pools at once — the same outbound set lands in
// each, so e.g. one subscription can back both a "fast" pool and a "fallback"
// pool without duplicating the fetch. The legacy singular `pool_id` JSON
// field is still accepted and is just a one-entry PoolIDs.
type ProviderSpec struct {
	ID       string `json:"id"`
	Provider string `json:"provider"` // plugin name, e.g. "psiphon"
	// PoolIDs are the managed pools to populate; empty means the default pool.
	PoolIDs []string `json:"pool_ids,omitempty"`
	// UpstreamProxy routes the provider's proxy-server-list fetches
	// (subscription download, server-list/roster fetch, and the control-plane
	// connections that are part of fetching it — broker auth/RPC, directory
	// fetches) through an engine-managed route instead of dialing directly
	// from the engine host. Fetches only: the outbounds the provider emits
	// never inherit this route — their server dials ride the engine stack,
	// and routing one outbound's server connection through another proxy is
	// the separate, explicit OutboundSpec.UpstreamProxy field. Empty (the
	// default) keeps direct fetches. The reference is one of:
	//
	//   - "outbound:<id>":  one specific proxy server (a configured outbound);
	//     a bare id is also accepted — resolved as a pool when a pool with
	//     that id exists, else as an outbound (same precedence as chain
	//     layers), so "pool:<id>" and "outbound:<id>" pin the meaning
	//   - "pool:<id>":      pick an outbound from a pool (its selector, with
	//     failover across members; candidates the local network cannot
	//     reach are dropped by the measured reachability verdicts)
	//   - "chain:<id>":     traverse a named chain layer by layer (real
	//     multi-hop semantics: hop i CONNECTs toward hop i+1's server, the
	//     last hop toward the fetch target)
	//   - "direct":         always dial directly (explicit no-op form)
	//
	// The engine resolves the reference at dial time against live config, so
	// pool membership changes apply without restarting the provider; editing
	// the reference itself restarts it. The resolved dialer is injected into
	// the provider's config map for plugins that support routed fetches (see
	// pkg/plugin.UpstreamDialer).
	UpstreamProxy string `json:"upstream_proxy"`
	// Config is the plugin-specific provider configuration.
	Config map[string]any `json:"config"`
}

// UnmarshalJSON accepts both the plural `pool_ids` array and the legacy
// singular `pool_id` string, so existing configs and API clients keep working.
func (p *ProviderSpec) UnmarshalJSON(b []byte) error {
	type plain ProviderSpec // avoid recursing into this method
	var raw struct {
		plain
		PoolID  string   `json:"pool_id"`
		PoolIDs []string `json:"pool_ids"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	*p = ProviderSpec(raw.plain)
	ids := raw.PoolIDs
	if raw.PoolID != "" {
		ids = append([]string{raw.PoolID}, ids...)
	}
	p.PoolIDs = ids
	return nil
}

// MarshalJSON emits only the canonical `pool_ids` form; the singular
// `pool_id` stays a read-compat input, not a second source of truth.
func (p ProviderSpec) MarshalJSON() ([]byte, error) {
	type plain ProviderSpec
	out := struct {
		plain
		PoolIDs []string `json:"pool_ids"`
	}{plain: plain(p), PoolIDs: p.PoolIDs}
	// An explicit (possibly empty) pool_ids so the field always shows up in
	// API responses, rather than omitempty dropping it.
	return json.Marshal(out)
}

// EffectivePoolIDs returns the pools this spec's outbounds merge into,
// applying the default-pool rule for specs created without any pool:
// PoolIDs with empty entries dropped, duplicates removed, order preserved.
func (p *ProviderSpec) EffectivePoolIDs() []string {
	out := make([]string, 0, len(p.PoolIDs)+1)
	seen := map[string]struct{}{}
	for _, id := range p.PoolIDs {
		if id == "" {
			id = DefaultPoolID
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	if len(out) == 0 {
		out = append(out, DefaultPoolID)
	}
	return out
}

// Store is the concurrency-safe live configuration store.
type Store struct {
	mu        sync.RWMutex
	engine    Engine
	inbounds  map[string]*Inbound
	outbounds map[string]*OutboundSpec
	pools     map[string]*Pool
	chains    map[string]*ChainSpec
	providers map[string]*ProviderSpec
	// managedOutbounds records outbound IDs owned by a provider, so
	// SetProviderOutbounds can merge a provider's fetch atomically (adding
	// new, retaining dropped) without touching user-configured static
	// outbounds. Keyed by provider ID.
	managedOutbounds map[string]map[string]struct{}
	// managedSeen records, per provider-fetched outbound ID, the last time it
	// appeared in one of its provider's fetches. A server present in a fetch
	// is refreshed to now; one that drops out keeps its frozen stamp. The
	// expiry sweep (ExpireProviderOutbounds) uses it to retain dropped servers
	// for ProviderOutboundRetention instead of deleting them on refetch.
	// Keyed by outbound ID (globally unique). Not persisted: managed outbounds
	// are regenerated from provider specs on restart.
	managedSeen map[string]time.Time
	// managedPools records pool IDs a provider feeds (created or adopted by
	// SetProviderOutbounds). It scopes SetProviderOutbounds' rebuild/delete
	// pool here is rebuilt from provider output and deleted when unfed. A
	// pool NOT here is the operator's — it may reference provider-owned
	// outbound IDs, but its membership is the operator's choice and a
	// provider poll must neither rewrite nor drop it.
	managedPools map[string]struct{}
	// version is bumped on every mutation; subscribers use it to detect
	// changes and reconcile.
	version uint64
	subs    []chan uint64

	// runtime records paths the binary alone knows: the persisted config
	// file and the metrics DB actually opened (the engine never reopens the
	// DB on config edits, so the live path — not the incoming config field —
	// is what a log.file collision check must protect). Not persisted.
	runtime RuntimePaths
}

// RuntimePaths are the process-known file locations guarded against log.file
// collisions. Zero values disable the corresponding check (embedded uses).
type RuntimePaths struct {
	// PersistPath is the config file the persister writes through.
	PersistPath string
	// LiveDB is the metrics database path the engine opened at startup.
	LiveDB string
}

// SetRuntimePaths records the binary-known protected locations. It does not
// bump the config version: nothing about the engine's behavior changes.
func (s *Store) SetRuntimePaths(p RuntimePaths) {
	s.mu.Lock()
	s.runtime = p
	s.mu.Unlock()
}

// RuntimePaths returns the recorded protected locations.
func (s *Store) RuntimePaths() RuntimePaths {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.runtime
}

// NewStore returns an empty store with sensible defaults.
func NewStore() *Store {
	// GOOSE_API_LISTEN overrides the default admin API address for
	// containerized runs: the built-in 127.0.0.1 default binds the
	// container's own loopback, unreachable through a published port.
	// An explicit config file still wins — loadConfig applies it after
	// NewStore and replaces the engine config wholesale.
	listen := "127.0.0.1:9090"
	if v := os.Getenv("GOOSE_API_LISTEN"); v != "" {
		listen = v
	}
	return &Store{
		engine:           Engine{Stack: "system", API: APIConfig{Listen: listen}, DB: "goose.db"},
		inbounds:         map[string]*Inbound{},
		outbounds:        map[string]*OutboundSpec{},
		pools:            map[string]*Pool{},
		chains:           map[string]*ChainSpec{},
		providers:        map[string]*ProviderSpec{},
		managedOutbounds: map[string]map[string]struct{}{},
		managedSeen:      map[string]time.Time{},
		managedPools:     map[string]struct{}{},
	}
}

// Engine returns the engine-level config snapshot.
func (s *Store) Engine() Engine {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine
}

// SetEngine replaces the engine-level config.
func (s *Store) SetEngine(e Engine) {
	s.mu.Lock()
	s.engine = e
	s.bumpLocked()
	s.mu.Unlock()
}

// --- Inbounds ---

func (s *Store) Inbounds() []*Inbound {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Inbound, 0, len(s.inbounds))
	for _, v := range s.inbounds {
		out = append(out, v)
	}
	return out
}
func (s *Store) Inbound(id string) (*Inbound, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.inbounds[id]
	return v, ok
}
func (s *Store) SetInbound(in *Inbound) {
	s.mu.Lock()
	s.inbounds[in.ID] = in
	s.bumpLocked()
	s.mu.Unlock()
}
func (s *Store) DeleteInbound(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.inbounds[id]; !ok {
		return false
	}
	delete(s.inbounds, id)
	s.bumpLocked()
	return true
}

// --- Outbounds ---

func (s *Store) Outbounds() []*OutboundSpec {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*OutboundSpec, 0, len(s.outbounds))
	for _, v := range s.outbounds {
		out = append(out, v)
	}
	return out
}
func (s *Store) Outbound(id string) (*OutboundSpec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.outbounds[id]
	return v, ok
}
func (s *Store) SetOutbound(o *OutboundSpec) {
	s.mu.Lock()
	s.outbounds[o.ID] = o
	// An operator write takes the ID over from any provider: drop the
	// ownership + retention stamp so a later fetch of the same ID by the
	// provider does not silently re-claim the operator's spec, and the expiry
	// sweep never touches an operator-owned outbound.
	s.releaseManagedIDLocked(o.ID)
	s.bumpLocked()
	s.mu.Unlock()
}
func (s *Store) DeleteOutbound(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.outbounds[id]; !ok {
		return false
	}
	delete(s.outbounds, id)
	s.releaseManagedIDLocked(id)
	s.bumpLocked()
	return true
}

// releaseManagedIDLocked drops id from every provider's owned set and its
// retention stamp, for when the operator takes an ID over (SetOutbound) or
// removes it outright (DeleteOutbound). Caller holds s.mu.
func (s *Store) releaseManagedIDLocked(id string) {
	for provID, owned := range s.managedOutbounds {
		if _, ok := owned[id]; ok {
			delete(owned, id)
			if len(owned) == 0 {
				delete(s.managedOutbounds, provID)
			}
		}
	}
	delete(s.managedSeen, id)
}

// --- Pools ---

func (s *Store) Pools() []*Pool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Pool, 0, len(s.pools))
	for _, v := range s.pools {
		out = append(out, v)
	}
	return out
}
func (s *Store) Pool(id string) (*Pool, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.pools[id]
	return v, ok
}
func (s *Store) SetPool(p *Pool) {
	s.mu.Lock()
	s.pools[p.ID] = p
	// An explicit operator write un-adopts the pool from provider
	// management, whatever created it: the operator owns its membership
	// now, so later provider polls rebuild around it rather than through
	// it. (The next poll that re-targets the pool from a provider spec
	// re-adopts it, as rebuildProviderPoolLocked records again.)
	delete(s.managedPools, p.ID)
	s.bumpLocked()
	s.mu.Unlock()
}
func (s *Store) DeletePool(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.pools[id]; !ok {
		return false
	}
	delete(s.pools, id)
	delete(s.managedPools, id)
	s.bumpLocked()
	return true
}

// --- Chains ---

func (s *Store) Chains() []*ChainSpec {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*ChainSpec, 0, len(s.chains))
	for _, v := range s.chains {
		out = append(out, v)
	}
	return out
}
func (s *Store) Chain(id string) (*ChainSpec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.chains[id]
	return v, ok
}
func (s *Store) SetChain(c *ChainSpec) {
	s.mu.Lock()
	s.chains[c.ID] = c
	s.bumpLocked()
	s.mu.Unlock()
}
func (s *Store) DeleteChain(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.chains[id]; !ok {
		return false
	}
	delete(s.chains, id)
	s.bumpLocked()
	return true
}

// --- Providers ---

func (s *Store) Providers() []*ProviderSpec {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*ProviderSpec, 0, len(s.providers))
	for _, v := range s.providers {
		out = append(out, v)
	}
	return out
}
func (s *Store) Provider(id string) (*ProviderSpec, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.providers[id]
	return v, ok
}
func (s *Store) SetProvider(p *ProviderSpec) {
	s.mu.Lock()
	s.providers[p.ID] = p
	s.bumpLocked()
	s.mu.Unlock()
}
func (s *Store) DeleteProvider(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	spec, ok := s.providers[id]
	if !ok {
		return false
	}
	delete(s.providers, id)
	// also drop any managed outbounds + pools this provider owned
	s.clearManagedLocked(id)
	// The managed pools are keyed by the spec's effective pool IDs, not the
	// provider id. A pool may also be fed by OTHER providers (shared pool):
	// only delete it when no remaining provider still targets it, and
	// rebuild the survivors' view instead of leaving stale outbound refs.
	for _, poolID := range spec.EffectivePoolIDs() {
		if !s.providerFeedsPoolLocked(poolID) {
			delete(s.pools, poolID)
			delete(s.managedPools, poolID)
			continue
		}
		s.rebuildProviderPoolLocked(poolID)
	}
	s.bumpLocked()
	return true
}

// SeedDefaultProvider adds spec when its ID is not already configured,
// leaving every existing provider untouched. It is the mechanism behind the
// zero-config default seeding a plugin declares through the registry
// (pkg/plugin.RegisterDefaultProvider): the entrypoint seeds each declared
// default whose plugin is not already present, so a fresh deployment gains
// every zero-config plugin and an existing one gains the newly-linked ones.
// The store stays plugin-agnostic — the per-plugin opt-out lives in the
// entrypoint's seeding policy. Idempotent by ID. Returns whether the spec was
// added.
func (s *Store) SeedDefaultProvider(spec *ProviderSpec) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.providers[spec.ID]; exists {
		return false
	}
	s.providers[spec.ID] = spec
	s.bumpLocked()
	return true
}

// providerFeedsPoolLocked reports whether any remaining provider targets
// poolID. Caller holds s.mu.
func (s *Store) providerFeedsPoolLocked(poolID string) bool {
	for _, spec := range s.providers {
		for _, id := range spec.EffectivePoolIDs() {
			if id == poolID {
				return true
			}
		}
	}
	return false
}

// SetProviderOutbounds merges the set of outbounds owned by providerID with
// specs, and (re)builds every managed pool the provider feeds to reference
// them. This is the "get proxy server config from plugin into pool" seam: the
// engine calls it with the result of Provider.Outbounds. It bumps the config
// version exactly once so the router rebuilds with the new pools.
//
// The provider's pools are its spec's effective pool IDs (multi-pool): the
// whole outbound set lands in EACH pool, merged with every other provider
// targeting the same pool. Outbounds whose IDs already exist (from any
// source) are overwritten; the provider takes ownership of the given IDs.
//
// Previously-owned IDs not present in specs are RETAINED, not deleted: a
// refetch must not drop the old fetched servers (a transient list churn would
// otherwise drain a working pool). Each retained server keeps its last-seen
// stamp and stays in the pool; Store.ExpireProviderOutbounds removes it only
// after ProviderOutboundRetention of going unseen/unreachable. Pools are
// created if missing. Pools the provider used to feed but no longer does (its
// pool list was edited) are rebuilt without it — or deleted when nothing else
// feeds them.
func (s *Store) SetProviderOutbounds(providerID string, specs []*OutboundSpec) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// A deleted provider's late poll result is dropped: the manager cancels
	// its poll loop on delete, but an in-flight Outbounds call can complete
	// after the delete already cleared the provider's outbounds and pools.
	// Merging then would resurrect them.
	provSpec, ok := s.providers[providerID]
	if !ok {
		return
	}
	poolIDs := provSpec.EffectivePoolIDs()

	prev := s.managedOutbounds[providerID]
	next := make(map[string]struct{}, len(specs))
	now := time.Now()

	// add/update each spec; a server present in this fetch is seen fresh.
	for _, spec := range specs {
		s.outbounds[spec.ID] = spec
		next[spec.ID] = struct{}{}
		s.managedSeen[spec.ID] = now
	}
	// Retain previously-owned outbounds absent from this fetch instead of
	// deleting them. They keep their frozen last-seen stamp and remain in the
	// owned set (and thus the pool) until the expiry sweep removes them.
	for id := range prev {
		if _, keep := next[id]; keep {
			continue
		}
		next[id] = struct{}{}
	}
	s.managedOutbounds[providerID] = next

	// (re)build every pool the spec targets. rebuildProviderPoolLocked
	// unions in every OTHER provider still aimed at the same pool, so two
	// providers sharing a pool (e.g. two subscriptions both landing in
	// "default") accumulate instead of clobbering each other on each poll.
	// Every pool built here becomes provider-managed: it is rebuilt from
	// provider output on later polls and deleted when no provider feeds it
	// anymore. A pre-existing operator pool targeted by a provider spec is
	// adopted (its filters/selector survive rebuildProviderPoolLocked).
	fed := make(map[string]struct{}, len(poolIDs))
	for _, poolID := range poolIDs {
		fed[poolID] = struct{}{}
		s.rebuildProviderPoolLocked(poolID)
	}
	// Pools that reference this provider's outbounds but are no longer in
	// its pool list: rebuild without it, or delete when unfed.
	// This walks the provider-managed pools only: fedPoolsLocked-style
	// membership (a pool references a managed outbound) is NOT ownership.
	// The operator may hand-build a pool pinning a provider-owned outbound
	// (e.g. one pool that pins a single per-server outbound of a provider);
	// a provider poll must leave such pools alone, or the outbound's pool
	// would vanish at the next poll and the policy referencing it would
	// silently degrade to the all-outbounds fallback.
	for poolID := range s.managedPools {
		if _, keep := fed[poolID]; keep {
			continue
		}
		delete(s.managedPools, poolID)
		if !s.providerFeedsPoolLocked(poolID) {
			delete(s.pools, poolID)
			continue
		}
		s.rebuildProviderPoolLocked(poolID)
	}

	s.bumpLocked()
}

// rebuildProviderPoolLocked recomputes pool poolID as the union of every
// provider's managed outbounds whose spec still targets it, preserving any
// user-configured Filters/Selector. Callers hold s.mu. The pool is
// replaced by a fresh *Pool rather than mutated in place: the store hands
// *Pool pointers to readers (Pool()/Pools()), which hold them beyond the
// lock — mutating pool.OutboundIDs in place races with those readers.
// Publishing a fresh Pool keeps every previously-returned pointer an
// immutable snapshot.
func (s *Store) rebuildProviderPoolLocked(poolID string) {
	ids := []string{}
	for providerID, owned := range s.managedOutbounds {
		// Only providers still aimed at this pool contribute; a provider
		// that moved to another pool leaves its old IDs behind.
		spec, ok := s.providers[providerID]
		if !ok {
			continue
		}
		targets := false
		for _, id := range spec.EffectivePoolIDs() {
			if id == poolID {
				targets = true
				break
			}
		}
		if !targets {
			continue
		}
		for id := range owned {
			spec, ok := s.outbounds[id]
			if !ok {
				continue
			}
			// Pin-only outbounds are advertised for explicit pinning, not
			// auto-selection: keep them out of provider-managed pool rotation.
			// An operator-built pool that names one explicitly still honors it —
			// this filter governs only auto-built membership.
			if spec.PinOnly() {
				continue
			}
			ids = append(ids, id)
		}
	}
	pool := &Pool{
		ID:          poolID,
		OutboundIDs: ids,
	}
	// The pool is provider-managed from here on: later polls rebuild it and
	// delete it when unfed. rebuildProviderPoolLocked runs only for pools a
	// provider feeds (its spec names the pool, or another provider's does),
	// so it never adopts an operator-built pool.
	s.managedPools[poolID] = struct{}{}
	if existing, ok := s.pools[poolID]; ok {
		// keep user-configured filters/selector/chain members; if the pool is
		// brand-new and has no selector, the router falls back to a
		// round-robin-style fallback selector.
		pool.Filters = existing.Filters
		pool.Selector = existing.Selector
		pool.ChainIDs = existing.ChainIDs
	}
	s.pools[poolID] = pool
}

// clearManagedLocked drops all outbounds owned by providerID. Caller holds s.mu.
func (s *Store) clearManagedLocked(providerID string) {
	for id := range s.managedOutbounds[providerID] {
		delete(s.outbounds, id)
		delete(s.managedSeen, id)
	}
	delete(s.managedOutbounds, providerID)
}

// ReachabilitySource supplies the latest measured local-reachability verdict
// for an outbound, the same view routing filters on. metrics.Store implements
// it (Reachability); the expiry sweep reads it so a server still measured
// reachable is never expired. nil disables the reachability exemption (every
// retained server then expires purely on its fetch absence).
type ReachabilitySource interface {
	Reachability(id string) (ok bool, at time.Time, measured bool)
}

// ExpireProviderOutbounds sweeps provider-fetched outbounds and removes those
// that have expired: absent from their provider's fetches for longer than
// ProviderOutboundRetention AND not currently measured reachable. A refetch
// retains dropped servers (SetProviderOutbounds), so this is the only place a
// retained server is finally removed — the "expire after 1 month" rule. It
// returns the removed IDs and bumps the config version once (only when
// something was removed) so the router rebuilds without them.
//
// A server still measured reachable (reach.ok) is exempt regardless of age:
// real traffic or a probe proves it works, so it must not be expired even if
// the provider's list no longer advertises it. reach may be nil, in which
// case expiry is decided on fetch absence alone.
func (s *Store) ExpireProviderOutbounds(now time.Time, reach ReachabilitySource) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	cutoff := now.Add(-ProviderOutboundRetention)
	var removed []string
	fedPools := map[string]struct{}{}
	for providerID, owned := range s.managedOutbounds {
		for id := range owned {
			seen, ok := s.managedSeen[id]
			if !ok || !seen.Before(cutoff) {
				// No stamp (should not happen for a fetched server) or still
				// within the retention window: keep it.
				continue
			}
			if reach != nil {
				if reachable, _, measured := reach.Reachability(id); measured && reachable {
					continue
				}
			}
			// Expired: drop the server, its ownership, and its stamp.
			delete(s.outbounds, id)
			delete(owned, id)
			delete(s.managedSeen, id)
			removed = append(removed, id)
		}
		if len(owned) == 0 {
			delete(s.managedOutbounds, providerID)
		}
		// Rebuild every pool this provider feeds so the removed servers leave
		// the membership; an unfed managed pool is dropped below.
		if spec, ok := s.providers[providerID]; ok {
			for _, poolID := range spec.EffectivePoolIDs() {
				fedPools[poolID] = struct{}{}
			}
		}
	}
	if len(removed) == 0 {
		return nil
	}
	for poolID := range fedPools {
		s.rebuildProviderPoolLocked(poolID)
	}
	// Drop any provider-managed pool left unfed by the sweep (mirrors
	// SetProviderOutbounds' unfed-pool cleanup); operator pools are untouched.
	for poolID := range s.managedPools {
		if _, fed := fedPools[poolID]; fed {
			continue
		}
		if !s.providerFeedsPoolLocked(poolID) {
			delete(s.pools, poolID)
			delete(s.managedPools, poolID)
		}
	}
	s.bumpLocked()
	return removed
}

// --- change subscription ---

// Subscribe returns a channel that receives the new version on every
// mutation. The channel is buffered(1); subscribers must drain promptly.
func (s *Store) Subscribe() <-chan uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan uint64, 1)
	s.subs = append(s.subs, ch)
	return ch
}

// Version returns the current config version.
func (s *Store) Version() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// bumpLocked notifies subscribers of a new version. Caller holds s.mu.
func (s *Store) bumpLocked() {
	s.version++
	ver := s.version
	for _, ch := range s.subs {
		select {
		case ch <- ver:
		default:
			// subscriber is slow; drop. It will see a later version.
		}
	}
}
