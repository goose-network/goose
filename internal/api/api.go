// Package api implements the RESTful admin server. It exposes endpoints to
// create/list/delete inbounds, outbounds, pools, and chains, import proxies,
// and query metrics — all backed by the live config store. The server
// optionally authenticates with a bearer token.
//
// The OpenAPI 2.0 (Swagger) document for this API is generated from the swag
// annotations below by `make openapi` and committed at
// internal/api/docs/openapi.json. It feeds the TypeScript SDK generator.
package api

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/goose-network/goose/internal/config"
	"github.com/goose-network/goose/internal/core"
	"github.com/goose-network/goose/internal/exitip"
	"github.com/goose-network/goose/internal/metrics"
	"github.com/goose-network/goose/internal/provider"
)

//	@title			goose admin API
//	@version		1.0
//	@description	Admin API of the goose proxy-pool engine: create and manage inbounds (http/socks5 listeners), outbounds (proxy plugins), pools and chains, and inspect request metrics.
//
//	@tag.name		engine
//	@tag.description	Engine-level configuration (network stack, API settings, DB path)
//	@tag.name		inbounds
//	@tag.description	Inbound listeners clients connect to
//	@tag.name		outbounds
//	@tag.description	Outbound proxy specs the engine can dial through
//	@tag.name		pools
//	@tag.description	Named outbound sets with filters + selection strategy
//	@tag.name		chains
//	@tag.description	Ordered proxy chains of pool layers
//	@tag.name		providers
//	@tag.description	Dynamic outbound providers (subscription links, tunnel-based sources) that populate managed pools
//	@tag.name		metrics
//	@tag.description	Recent outbound metric rows: proxied requests and reachability probes
//	@tag.name		exit-checks
//	@tag.description	Exit-IP check results (the public IP observed at each outbound's exit) and on-demand check triggers
//	@tag.name		probes
//	@tag.description	HTTP reachability probes: issue a real request toward targets through chosen routes and record the responses

// maxBodyBytes caps the size of an admin-API request body to prevent memory caps the size of an admin-API request body to prevent memory
// exhaustion from oversized POST/PUT payloads.
const maxBodyBytes = 1 << 20 // 1 MiB

// providerStatusSource supplies the merged provider observability view (the
// provider Manager implements it).
type providerStatusSource interface {
	Status() []provider.ProviderStatus
}

// exitRunner runs exit-IP check rounds on demand (the exitip Manager
// implements it). The returned channel delivers the round's records when it
// finishes; the send is buffered, so a caller that stops listening never
// blocks the round.
type exitRunner interface {
	CheckNow(spec *exitip.RunSpec) <-chan exitip.RunResult
}

// probeRunner runs HTTP reachability probes on demand (the router implements
// it). An empty route list in the spec means "every built outbound", expanded
// by the runner.
type probeRunner interface {
	RunHTTPProbes(ctx context.Context, spec core.HTTPProbeSpec) ([]core.HTTPProbe, error)
}

// stickySource serves and releases an inbound's sticky-session bindings
// (the router implements it). ReleaseSticky re-runs the distribution
// immediately, so the released scope lands on a different free member when
// one exists.
type stickySource interface {
	StickySessions(inboundID string) (core.StickyView, bool)
	ReleaseSticky(inboundID, user string) error
}

// Server is the admin API server.
type Server struct {
	cfg    *config.Store
	ms     *metrics.Store
	mux    *http.ServeMux
	checks exitRunner
	probes probeRunner
	full   fullProbeRunner
	pstats providerStatusSource
	sticky stickySource

	// writeMu serializes validate+commit across every config-writing
	// handler. The store locks each getter/setter individually, so the
	// cross-resource guards (chain-layer vs path-pool, hop existence, id
	// collisions) are check-then-write: without this mutex a concurrent
	// write landing between a guard's scan and its commit defeats the
	// write-time guarantee and leaves state rebuild must skip wholesale.
	// Admin writes are rare, so one coarse mutex is cheap; reads stay
	// unlocked. readJSON runs OUTSIDE the lock — a client dribbling a small
	// body would otherwise hold the mutex indefinitely (MaxBytesReader
	// bounds size, not time), stalling every other config write; the
	// server's ReadTimeout bounds that read instead. The lock spans
	// validate+commit only, and still spans them entirely. Each branch
	// defers Unlock; in a switch case the defer runs at handler exit,
	// immediately after the branch.
	writeMu sync.Mutex
}

// New builds an API server bound to the config store and metrics store.
func New(cfg *config.Store, ms *metrics.Store) *Server {
	s := &Server{cfg: cfg, ms: ms, mux: http.NewServeMux()}
	s.routes()
	return s
}

// SetExitRunner wires the on-demand exit-check trigger (the exitip Manager).
// Optional: without it, POST /api/exit-checks/run reports 503.
func (s *Server) SetExitRunner(r exitRunner) { s.checks = r }

// SetProbeRunner wires the on-demand HTTP probe runner (the router).
// Optional: without it, POST /api/probes/run reports 503.
func (s *Server) SetProbeRunner(p probeRunner) { s.probes = p }

// SetProviderStatusSource wires the merged provider observability view (the
// provider Manager). Optional: without it, GET /api/providers/status reports
// an empty list.
func (s *Server) SetProviderStatusSource(p providerStatusSource) { s.pstats = p }

// SetStickySource wires the sticky-session view/release seam (the router).
// Optional: without it, the /api/inbounds/{id}/sticky endpoints report 503.
func (s *Server) SetStickySource(p stickySource) { s.sticky = p }

// Handler returns the HTTP handler (for embedding in a custom server).
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("/api/inbounds", s.inbounds)
	s.mux.HandleFunc("/api/inbounds/", s.inbounds)
	s.mux.HandleFunc("/api/outbounds", s.outbounds)
	s.mux.HandleFunc("/api/outbounds/", s.outbounds)
	s.mux.HandleFunc("/api/pools", s.pools)
	s.mux.HandleFunc("/api/pools/", s.pools)
	s.mux.HandleFunc("/api/chains", s.chains)
	s.mux.HandleFunc("/api/chains/", s.chains)
	s.mux.HandleFunc("/api/providers", s.providers)
	s.mux.HandleFunc("/api/providers/", s.providers)
	// ServeMux prefers the more specific pattern, so this exact literal
	// wins over the /api/providers/ subtree; a provider spec whose ID is
	// literally "status" is still fully manageable — POST/PUT/DELETE and
	// its entry in the collection GET all work — only its single-item GET
	// shadows. Operators resolve that by renaming the spec.
	s.mux.HandleFunc("/api/providers/status", s.providerStatus)
	s.mux.HandleFunc("/api/metrics", s.metricsHandler)
	s.mux.HandleFunc("/api/engine", s.engine)
	s.mux.HandleFunc("/api/exit-checks", s.exitChecks)
	s.mux.HandleFunc("/api/exit-checks/run", s.exitChecksRun)
	s.mux.HandleFunc("/api/probes/run", s.probesRun)
	s.mux.HandleFunc("/api/probes/results", s.probeResults)
	s.mux.HandleFunc("/api/probes/full", s.fullProbes)
	s.mux.HandleFunc("/api/probes/full/", s.fullProbeItem)
}

// Auth wraps the handler with bearer-token auth if a token is configured.
// The token comparison is constant-time to avoid a timing side-channel that
// could leak the admin token byte-by-byte.
func (s *Server) Auth(token string) http.Handler {
	if token == "" {
		return s.mux
	}
	tok := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := r.Header.Get("Authorization")
		const prefix = "Bearer "
		// Constant-time prefix check: compare the first len(prefix) bytes,
		// then constant-time compare the remainder against the token.
		if len(h) <= len(prefix) ||
			subtle.ConstantTimeCompare([]byte(h[:len(prefix)]), []byte(prefix)) != 1 ||
			subtle.ConstantTimeCompare([]byte(h[len(prefix):]), tok) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		s.mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, v any, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeListJSON writes a large read: the history GETs (metrics, probe
// records, exit checks, full-probe results), the full-probe job snapshot and
// job list, the config collection GETs (inbounds/outbounds/pools/chains/
// providers — provider fleets grow those without a row cap), and the
// trigger endpoints' 200-complete responses (a probe round's records carry
// up to 1MiB of response body each; an exit-check round's records are
// uncapped by fleet size). Unlike the config writes and the triggers'
// 202/error responses, whose response is small and whose work is bounded,
// these bodies are bounded only by n × row-size: tens of MB is normal, and
// on a slow remote admin link it can take minutes to transfer. The server's
// flat WriteTimeout (engine.StartAPI) is armed at header-read end and covers
// the WHOLE response write, so it would sever a legitimate large read
// mid-body — truncated JSON, a UI error — even though the client is reading
// steadily. Push the write deadline out for these reads: a non-reading
// client is still bounded (the transfer stalls and the extended deadline
// eventually fires), but a steady reader gets the whole payload. The auth
// middleware passes the concrete ResponseWriter through unwrapped, so
// http.NewResponseController reaches the connection; on a writer that does
// not support deadlines the error is ignored and the flat timeout stands
// (still correct, just less generous). The config-write branches keep the
// flat WriteTimeout — that bound is what stops a non-reading client from
// pinning writeMu, and their responses are small.
func writeListJSON(w http.ResponseWriter, v any) {
	const listWriteTimeout = 10 * time.Minute
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(listWriteTimeout))
	writeJSON(w, v, http.StatusOK)
}

func readJSON(r *http.Request, v any) error {
	// Limit the body size to prevent memory-exhaustion DoS against the
	// admin API. http.MaxBytesReader also arranges for the server to close
	// the connection on overflow. It bounds SIZE, not time: a client
	// dribbling a body that stays under maxBodyBytes blocks in Decode until
	// the server's ReadTimeout fires (see engine.StartAPI) — callers must
	// not hold writeMu across this read.
	r.Body = http.MaxBytesReader(nil, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errors.New("missing or invalid request body")
		}
		return err
	}
	return nil
}

// resourceID extracts the resource id from a request path like
// "/api/inbounds" (collection, id=="") or "/api/inbounds/foo" (item, id=="foo").
// It tolerates a trailing slash on the collection path, which the net/http
// ServeMux redirects to and which would otherwise be misrouted.
func resourceID(path, prefix string) string {
	return strings.TrimPrefix(strings.TrimPrefix(path, prefix), "/")
}

// errResponse is the error body shape used by every endpoint that rejects a
// request (400 bad JSON / validation, 401 unauthorized, 404 missing, 405
// wrong method). Declared once so the OpenAPI document can reference it.
type errResponse struct {
	// Error is a short, human-readable reason for the rejection.
	Error string `json:"error" example:"missing id"`
}

// --- engine ---

// engine dispatches /api/engine by method. The GET and PUT operations are
// annotated on their own handlers below so swag emits both into the spec.
func (s *Server) engine(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.getEngine(w, r)
	case http.MethodPut, http.MethodPost:
		s.updateEngine(w, r)
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// getEngine godoc
//
//	@Summary      Get engine configuration
//	@Description  Returns the engine-level configuration as stored: network stack selection, admin API settings, metrics DB path, offline geo database settings and durable log settings (rotating file, per-file size and total storage budget). The stored log budget is returned verbatim; the effective total is clamped to a hard cap of 1 GB at apply time.
//	@Tags         engine
//	@Produce      json
//	@Success      200 {object} config.Engine
//	@Failure      401 {object} errResponse
//	@Router       /api/engine [get]
func (s *Server) getEngine(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.cfg.Engine(), http.StatusOK)
}

// updateEngine godoc
//
//	@Summary      Update engine configuration
//	@Description  Replaces the engine-level configuration (network stack, admin API settings, metrics DB path, geo database, log file settings). The stack must be one of "system" or "gvisor" (or empty). Log settings apply live: the rotating log writer reopens on the next config version bump, and the effective total log budget is clamped to a hard cap of 1000 MB (1 GB) regardless of what is sent. Negative log sizes and a log.file pointing at the metrics database or the persisted config file are rejected with 400. Changes are applied live: the engine reconciles listeners on the next config version bump.
//	@Tags         engine
//	@Accept       json
//	@Produce      json
//	@Param        engine body config.Engine true "Engine configuration"
//	@Success      200 {object} config.Engine
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/engine [put]
func (s *Server) updateEngine(w http.ResponseWriter, r *http.Request) {
	var e config.Engine
	if err := readJSON(r, &e); err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
		return
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if err := s.validateEngine(e); err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
		return
	}
	s.cfg.SetEngine(e)
	writeJSON(w, e, http.StatusOK)
}

// validateEngine sanity-checks an engine config before persisting it, so
// invalid values (e.g. an unknown stack type, an unparseable exit-check cron
// expression, or a probe target that is not a URL) are rejected at the API
// with a 400 rather than failing later during reconciliation or silently
// disabling the scheduler.
func (s *Server) validateEngine(e config.Engine) error {
	switch e.Stack {
	case "", "system", "gvisor":
	default:
		return errors.New("engine: stack must be one of system, gvisor")
	}
	if e.ExitChecks.Cron != "" {
		if _, err := exitip.ParseCron(e.ExitChecks.Cron); err != nil {
			return fmt.Errorf("engine: exit_checks.cron: %w", err)
		}
	}
	// A probe config with no targets is ignored rather than invalid (see
	// config.HTTPProbeConfig), so only a non-empty list is checked — with the
	// same rule the runner applies, so anything that validates also runs.
	if h := e.Probes.HTTP; h != nil && len(h.Targets) > 0 {
		if _, err := core.ValidProbeTargets(h.Targets); err != nil {
			return fmt.Errorf("engine: probes.http.targets: %w", err)
		}
	}
	// Log budgets are clamped, not rejected (anything above the 1 GB cap is
	// silently reduced); a negative size is a typo worth a 400.
	if e.Log.MaxSizeMB < 0 || e.Log.MaxTotalMB < 0 {
		return errors.New("engine: log sizes must not be negative")
	}
	// A log file pointed at the metrics database (or its sidecars) or at the
	// persisted config would be appended to and eventually pruned/renamed by
	// the log writer, corrupting durable state. Protect the LIVE locations
	// the binary recorded (the engine never reopens the DB on config edits,
	// so the incoming db field alone is not what needs protecting) as well as
	// the incoming db, which a restart would open.
	if f := e.Log.File; f != "" && f != "-" {
		rt := s.cfg.RuntimePaths()
		for _, db := range []string{rt.LiveDB, e.DB} {
			if db == "" {
				continue
			}
			if config.SamePath(f, db) || config.SamePath(f, db+"-wal") || config.SamePath(f, db+"-shm") {
				return errors.New("engine: log.file must not point at the metrics database")
			}
		}
		if rt.PersistPath != "" && config.SamePath(f, rt.PersistPath) {
			return errors.New("engine: log.file must not point at the persisted config file")
		}
	}
	return nil
}

// --- inbounds ---

// listInbounds godoc
//
//	@Summary      List inbounds
//	@Description  Returns all configured inbound listeners.
//	@Tags         inbounds
//	@Produce      json
//	@Success      200 {array} config.Inbound
//	@Failure      401 {object} errResponse
//	@Router       /api/inbounds [get]
//
// getInbound godoc
//
//	@Summary      Get an inbound
//	@Description  Returns the inbound listener with the given id.
//	@Tags         inbounds
//	@Produce      json
//	@Param        id path string true "Inbound id"
//	@Success      200 {object} config.Inbound
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/inbounds/{id} [get]
//
// createInbound godoc
//
//	@Summary      Create or replace an inbound
//	@Description  Creates (or replaces) an inbound listener. When the body carries no id, the id must be supplied in the URL path (/api/inbounds/{id}); when both are present they must match. The policy routes the inbound (or, via per-user policy overrides, each user) to a named chain (chain_id), one pinned outbound server (outbound_id), or a single pool (pool_id, optionally narrowed by filters) — in that order of preference; when none is set, any available outbound. A user policy that sets any route field replaces the inbound's route as a group, and user filters are the user's own (replacing the inbound-level ones). Filters narrow every layer of a named chain too. An optional pacing spec shapes the inbound's traffic for anti-scraping: a concurrency cap, a rate limit (requests/second, token bucket) and a Gaussian delay (mean/stddev milliseconds) applied at the LAST hop of the resolved route — the exit proxy's dial toward the actual target — with a separate budget per exit outbound, plus optional inbound-wide total budgets (total_concurrency, total_rate_per_second, total_burst) capping the aggregate across ALL exits combined and applied before the per-exit gate; probe and upstream dials are never paced. Negative pacing values are rejected with 400; over-cap values are clamped. Changes apply live: the engine starts/stops listeners on the next config version bump.
//	@Tags         inbounds
//	@Accept       json
//	@Produce      json
//	@Param        id path string false "Inbound id (ignored unless the body omits it)"
//	@Param        inbound body config.Inbound true "Inbound to create"
//	@Success      201 {object} config.Inbound
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/inbounds [post]
//
// deleteInbound godoc
//
//	@Summary      Delete an inbound
//	@Description  Removes the inbound listener with the given id and stops it.
//	@Tags         inbounds
//	@Param        id path string true "Inbound id"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/inbounds/{id} [delete]
func (s *Server) inbounds(w http.ResponseWriter, r *http.Request) {
	id := resourceID(r.URL.Path, "/api/inbounds")
	// Sticky-session subresource: /api/inbounds/{id}/sticky. Same
	// CutSuffix dispatch as the full-probe item handler; the username for
	// DELETE rides a query parameter (?user=), not a path segment, because
	// usernames may contain "/".
	if rest, ok := strings.CutSuffix(id, "/sticky"); ok && rest != "" {
		s.inboundSticky(w, r, rest)
		return
	}
	switch {
	case r.Method == http.MethodGet && id == "":
		writeListJSON(w, s.cfg.Inbounds())
	case r.Method == http.MethodGet:
		if in, ok := s.cfg.Inbound(id); ok {
			writeJSON(w, in, http.StatusOK)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	case r.Method == http.MethodPost || r.Method == http.MethodPut:
		var in config.Inbound
		if err := readJSON(r, &in); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if id != "" {
			// Item path: the URL identifies the resource; the body id (if
			// any) must match. This prevents POST /api/inbounds/foo from
			// silently creating/updating a different resource (/bar).
			if in.ID != "" && in.ID != id {
				writeJSON(w, errResponse{"id in body does not match URL"}, http.StatusBadRequest)
				return
			}
			in.ID = id
		}
		if in.ID == "" {
			writeJSON(w, errResponse{"missing id"}, http.StatusBadRequest)
			return
		}
		if err := validateInboundSession(&in); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		if err := validateInboundPacing(&in); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.cfg.SetInbound(&in)
		writeJSON(w, in, http.StatusCreated)
	case r.Method == http.MethodDelete && id != "":
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if s.cfg.DeleteInbound(id) {
			w.WriteHeader(http.StatusNoContent)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// validateInboundPacing enforces the pacing spec's shape at write time:
// negative knobs are typos worth a 400 (the router would normalize them to
// "off", silently ignoring what the operator asked for). Over-cap values are
// clamped by config.PacingSpec.Normalize, not rejected — same policy as the
// engine log budgets.
func validateInboundPacing(in *config.Inbound) error {
	p := in.Pacing
	if p == nil {
		return nil
	}
	switch {
	case p.Concurrency < 0:
		return errors.New("pacing.concurrency must not be negative")
	case p.RatePerSecond < 0:
		return errors.New("pacing.rate_per_second must not be negative")
	case p.Burst < 0:
		return errors.New("pacing.burst must not be negative")
	case p.TotalConcurrency < 0:
		return errors.New("pacing.total_concurrency must not be negative")
	case p.TotalRatePerSecond < 0:
		return errors.New("pacing.total_rate_per_second must not be negative")
	case p.TotalBurst < 0:
		return errors.New("pacing.total_burst must not be negative")
	case p.DelayMeanMs < 0 || p.DelayStddevMs < 0 || p.DelayMaxMs < 0:
		return errors.New("pacing delay parameters must not be negative")
	}
	return nil
}

// --- outbounds ---

// listOutbounds godoc
//
//	@Summary      List outbounds
//	@Description  Returns all configured outbound proxy specs (static and provider-managed).
//	@Tags         outbounds
//	@Produce      json
//	@Success      200 {array} config.OutboundSpec
//	@Failure      401 {object} errResponse
//	@Router       /api/outbounds [get]
//
// getOutbound godoc
//
//	@Summary      Get an outbound
//	@Description  Returns the outbound spec with the given id.
//	@Tags         outbounds
//	@Produce      json
//	@Param        id path string true "Outbound id"
//	@Success      200 {object} config.OutboundSpec
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/outbounds/{id} [get]
//
// createOutbound godoc
//
//	@Summary      Create or replace an outbound
//	@Description  Creates (or replaces) an outbound spec. The protocol names a registered outbound plugin (e.g. "direct", "http", "socks5", "psiphon"); config is the plugin-specific configuration map.
//	@Tags         outbounds
//	@Accept       json
//	@Produce      json
//	@Param        id path string false "Outbound id (ignored unless the body omits it)"
//	@Param        outbound body config.OutboundSpec true "Outbound to create"
//	@Success      201 {object} config.OutboundSpec
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/outbounds [post]
//
// deleteOutbound godoc
//
//	@Summary      Delete an outbound
//	@Description  Removes the outbound with the given id. Provider-managed outbounds are re-added by their provider on its next refresh.
//	@Tags         outbounds
//	@Param        id path string true "Outbound id"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/outbounds/{id} [delete]
func (s *Server) outbounds(w http.ResponseWriter, r *http.Request) {
	id := resourceID(r.URL.Path, "/api/outbounds")
	switch {
	case r.Method == http.MethodGet && id == "":
		writeListJSON(w, s.cfg.Outbounds())
	case r.Method == http.MethodGet:
		if o, ok := s.cfg.Outbound(id); ok {
			writeJSON(w, o, http.StatusOK)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	case r.Method == http.MethodPost || r.Method == http.MethodPut:
		var o config.OutboundSpec
		if err := readJSON(r, &o); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if id != "" {
			if o.ID != "" && o.ID != id {
				writeJSON(w, errResponse{"id in body does not match URL"}, http.StatusBadRequest)
				return
			}
			o.ID = id
		}
		if o.ID == "" {
			writeJSON(w, errResponse{"missing id"}, http.StatusBadRequest)
			return
		}
		s.cfg.SetOutbound(&o)
		writeJSON(w, o, http.StatusCreated)
	case r.Method == http.MethodDelete && id != "":
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if s.cfg.DeleteOutbound(id) {
			w.WriteHeader(http.StatusNoContent)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// listProviderStatus godoc
//
//	@Summary      List provider status
//	@Description  Returns the live observability view of every dynamic outbound provider the engine tracks: lifecycle state (starting/running/error/stopped), last poll times and result, outbound count, pools fed, and — when the plugin implements the optional StatusReporter contract — its own self-reported details (e.g. Psiphon tunnel establishment per server and server-list state). Stopped or failed-to-start providers appear here too, so an empty pool is explainable without reading engine logs.
//	@Tags         providers
//	@Produce      json
//	@Success      200 {array} provider.ProviderStatus
//	@Failure      401 {object} errResponse
//	@Router       /api/providers/status [get]
func (s *Server) providerStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	if s.pstats == nil {
		writeJSON(w, []provider.ProviderStatus{}, http.StatusOK)
		return
	}
	writeJSON(w, s.pstats.Status(), http.StatusOK)
}

// --- pools ---

// listPools godoc
//
//	@Summary      List pools
//	@Description  Returns all configured outbound pools (ordered outbound sets with filters + selection strategy).
//	@Tags         pools
//	@Produce      json
//	@Success      200 {array} config.Pool
//	@Failure      401 {object} errResponse
//	@Router       /api/pools [get]
//
// getPool godoc
//
//	@Summary      Get a pool
//	@Description  Returns the pool with the given id.
//	@Tags         pools
//	@Produce      json
//	@Param        id path string true "Pool id"
//	@Success      200 {object} config.Pool
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/pools/{id} [get]
//
// createPool godoc
//
//	@Summary      Create or replace a pool
//	@Description  Creates (or replaces) a pool: an ordered set of outbound ids plus the filters and selection strategy applied when picking from it. chain_ids adds whole chains as members (selected as one unit, dialed as their pinned hops); every named chain must exist and consist solely of outbound layers that exist and are not shadowed by a pool of the same name (including the pool being written — a member layer naming the pool itself would self-shadow), and member ids must be distinct across outbound_ids and chain_ids. A pool with chain members may not be referenced as a chain layer: the write is refused if an existing chain already references the pool id as a layer (plain pools without chain members remain legal chain layers).
//	@Tags         pools
//	@Accept       json
//	@Produce      json
//	@Param        id path string false "Pool id (ignored unless the body omits it)"
//	@Param        pool body config.Pool true "Pool to create"
//	@Success      201 {object} config.Pool
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/pools [post]
//
// deletePool godoc
//
//	@Summary      Delete a pool
//	@Description  Removes the pool with the given id.
//	@Tags         pools
//	@Param        id path string true "Pool id"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/pools/{id} [delete]
func (s *Server) pools(w http.ResponseWriter, r *http.Request) {
	id := resourceID(r.URL.Path, "/api/pools")
	switch {
	case r.Method == http.MethodGet && id == "":
		writeListJSON(w, s.cfg.Pools())
	case r.Method == http.MethodGet:
		if p, ok := s.cfg.Pool(id); ok {
			writeJSON(w, p, http.StatusOK)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	case r.Method == http.MethodPost || r.Method == http.MethodPut:
		var p config.Pool
		if err := readJSON(r, &p); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if id != "" {
			if p.ID != "" && p.ID != id {
				writeJSON(w, errResponse{"id in body does not match URL"}, http.StatusBadRequest)
				return
			}
			p.ID = id
		}
		if p.ID == "" {
			writeJSON(w, errResponse{"missing id"}, http.StatusBadRequest)
			return
		}
		if err := s.validatePoolMembers(&p); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.cfg.SetPool(&p)
		writeJSON(w, p, http.StatusCreated)
	case r.Method == http.MethodDelete && id != "":
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if s.cfg.DeletePool(id) {
			w.WriteHeader(http.StatusNoContent)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// validatePoolMembers enforces the chain-member rules on a pool write: member
// IDs are distinct across outbound_ids and chain_ids, and every chain member
// names an existing chain whose layers are ALL pinned outbounds that exist
// and are not pool-shadowed — exactly the shape the router can expand at
// selection time (expansion depth stays 1; a member with a pool layer would
// nest selection). The pool's own ID may not appear as a member layer (the
// write itself would create the shadow), and no existing chain may already
// reference the pool as a layer (the write would turn that chain's layer into
// a path-pool traversal, which rebuild skips wholesale).
func (s *Server) validatePoolMembers(p *config.Pool) error {
	if len(p.ChainIDs) == 0 {
		// Plain pools keep their pre-existing acceptance: no member checks,
		// and plain pools ARE legal chain layers, so no reverse scan either.
		return nil
	}
	seen := map[string]bool{}
	for _, id := range p.OutboundIDs {
		if seen[id] {
			return fmt.Errorf("duplicate pool member id %q", id)
		}
		seen[id] = true
	}
	for _, id := range p.ChainIDs {
		if seen[id] {
			return fmt.Errorf("duplicate pool member id %q", id)
		}
		seen[id] = true
		ch, ok := s.cfg.Chain(id)
		if !ok || len(ch.Layers) == 0 {
			return fmt.Errorf("chain member %q: no such chain (or it is empty)", id)
		}
		for _, ref := range ch.Layers {
			// Self-shadow: routing resolves pools before outbounds, so a
			// member layer named like the pool itself would resolve to the
			// pool (nested selection) once this write lands — and rebuild
			// would drop the member. Check before the generic pool lookup so
			// a replace write reports the self-reference, not "is a pool".
			if ref == p.ID {
				return fmt.Errorf("chain member %q: layer %q is the pool itself; routing would resolve the pool and shadow the member hop — rename the pool or the hop", id, ref)
			}
			if _, ok := s.cfg.Pool(ref); ok {
				return fmt.Errorf("chain member %q: layer %q is a pool; member chains must consist solely of pinned outbound layers", id, ref)
			}
			if _, ok := s.cfg.Outbound(ref); !ok {
				return fmt.Errorf("chain member %q: layer %q is not an existing outbound", id, ref)
			}
		}
	}
	// Reverse reference scan: the chains-write guard only fires on chain
	// writes, so converting an already-referenced PLAIN pool into a path-pool
	// would otherwise slip through ordering (pool write after chain write).
	// Rebuild skips any chain traversing a path-pool whole — resolveRoute
	// goes nil and live traffic silently falls back — so refuse the write.
	if ref, ok := s.chainLayerReferencer(p.ID); ok {
		return fmt.Errorf("pool %q is referenced as a layer by chain %q; a pool with chain members cannot be a chain layer — remove that reference first", p.ID, ref)
	}
	return nil
}

// chainLayerReferencer reports the first existing chain that references id as
// a layer, if any. Shared by the pools write guard and the pool-mode apply so
// both directions of the "no chain layer may traverse a path-pool" rule are
// enforced at write time, before the router's rebuild backstop has to skip a
// live chain.
func (s *Server) chainLayerReferencer(id string) (string, bool) {
	for _, ch := range s.cfg.Chains() {
		for _, ref := range ch.Layers {
			if ref == id {
				return ch.ID, true
			}
		}
	}
	return "", false
}

// --- chains ---

// listChains godoc
//
//	@Summary      List chains
//	@Description  Returns all configured proxy chains (ordered lists of pool layers).
//	@Tags         chains
//	@Produce      json
//	@Success      200 {array} config.ChainSpec
//	@Failure      401 {object} errResponse
//	@Router       /api/chains [get]
//
// getChain godoc
//
//	@Summary      Get a chain
//	@Description  Returns the chain with the given id.
//	@Tags         chains
//	@Produce      json
//	@Param        id path string true "Chain id"
//	@Success      200 {object} config.ChainSpec
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/chains/{id} [get]
//
// createChain godoc
//
//	@Summary      Create or replace a chain
//	@Description  Creates (or replaces) a proxy chain: an ordered list of layers, each referencing a pool (which carries its own filters + selector) or a single outbound server (pinned for that hop; when an id matches both, the pool wins). Layer 0 is the first hop; each subsequent layer is dialed through the previous. A layer may not reference a pool that has chain members (path-pool).
//	@Tags         chains
//	@Accept       json
//	@Produce      json
//	@Param        id path string false "Chain id (ignored unless the body omits it)"
//	@Param        chain body config.ChainSpec true "Chain to create"
//	@Success      201 {object} config.ChainSpec
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/chains [post]
//
// deleteChain godoc
//
//	@Summary      Delete a chain
//	@Description  Removes the chain with the given id. Inbounds whose policy still references it will fail to resolve until reconfigured.
//	@Tags         chains
//	@Param        id path string true "Chain id"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/chains/{id} [delete]
func (s *Server) chains(w http.ResponseWriter, r *http.Request) {
	id := resourceID(r.URL.Path, "/api/chains")
	switch {
	case r.Method == http.MethodGet && id == "":
		writeListJSON(w, s.cfg.Chains())
	case r.Method == http.MethodGet:
		if c, ok := s.cfg.Chain(id); ok {
			writeJSON(w, c, http.StatusOK)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	case r.Method == http.MethodPost || r.Method == http.MethodPut:
		var c config.ChainSpec
		if err := readJSON(r, &c); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if id != "" {
			if c.ID != "" && c.ID != id {
				writeJSON(w, errResponse{"id in body does not match URL"}, http.StatusBadRequest)
				return
			}
			c.ID = id
		}
		if c.ID == "" {
			writeJSON(w, errResponse{"missing id"}, http.StatusBadRequest)
			return
		}
		// A chain layer may not reference a path-pool (a pool with chain
		// members): member chains expand at selection time, and a chain
		// traversing one would nest that expansion. The router's rebuild
		// backstop skips such chains wholesale; refuse the write instead.
		for _, ref := range c.Layers {
			if p, ok := s.cfg.Pool(ref); ok && len(p.ChainIDs) > 0 {
				writeJSON(w, errResponse{fmt.Sprintf("layer %q is a pool with chain members; chains may not traverse path-pools", ref)}, http.StatusBadRequest)
				return
			}
		}
		s.cfg.SetChain(&c)
		writeJSON(w, c, http.StatusCreated)
	case r.Method == http.MethodDelete && id != "":
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if s.cfg.DeleteChain(id) {
			w.WriteHeader(http.StatusNoContent)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}

// --- metrics ---

// listMetrics godoc
//
//	@Summary      List recent outbound metrics
//	@Description  Returns up to n recent outbound metric rows, newest first, each carrying the path that produced it: a proxied request's chain, or a reachability probe row whose chain starts with "local" (the engine's own network dialing an outbound's server). Failed rows carry a reason slug classifying the failure (dns_timeout, connect_refused, proxy_auth, proxy_timeout, tunnel_unavailable, tls_handshake, tls_cert, header_timeout, body_timeout, timeout, reset_eof, unknown, ...) alongside the full error string; rows recorded before classification existed have none. Rows recorded by an engine that observes the path also carry "path": the network path the request actually took, as an adjacency list. Node ids are "local" (the engine host), "proxy:<outboundID>" for each proxy server dialed ("proxy:<outboundID>#<n>" for the n-th failover attempt), "server:<host:port>" — kind "proxy", no outboundID — for a server reached with no outbound behind it (an upstream route resolving to direct), and "target" (the destination). A proxy node's address carries its addressSource: "socket" for the peer read off the connection the leg itself produced, "configured" for the address the config claims (a proxy may sit in front of it); a server whose dial failed keeps the configured one. Edges are the observed legs with their own outcome and, on failure, phase and reason. "observed" is true on every leg an engine recorded — false is reserved for a producer outside the engine that synthesizes a path from configuration; "collapsed" marks a chained hop that threw the previous tunnel away and re-dialed from the engine host; a leg that was not separately timed omits "duration" entirely (the key is absent — it never serializes as 0), which is not the same as instantaneous. Graph-level honesty: "partial" means legs may be missing (a plugin dialed where the engine could not see) and "dropped" counts the nodes a cap cut. Per-attempt edges appear only where a pool failover loop actually runs — an outbound's upstream_proxy pool route, or a probe's pool route; chain-layer dispatch, which most request rows ride, picks one member per layer and does not fail over. The "path" key is absent on rows an engine that predates path observation recorded. n defaults to 100; values above 10000 are capped; invalid values fall back to the default.
//	@Tags         metrics
//	@Produce      json
//	@Param        n query int false "Number of records to return (default 100, max 10000)" default(100) maximum(10000)
//	@Success      200 {array} core.RequestMetric
//	@Failure      401 {object} errResponse
//	@Failure      500 {object} errResponse
//	@Router       /api/metrics [get]
func (s *Server) metricsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	n := 100
	if v := r.URL.Query().Get("n"); v != "" {
		if parsed, err := parseInt(v); err == nil && parsed > 0 {
			n = parsed
		}
	}
	// Cap n to a sane maximum so a huge ?n= cannot make Recent allocate a
	// slice that exhausts memory (and so a wrapped-to-huge value from a
	// very large but valid input is bounded).
	if n > maxMetricsRows {
		n = maxMetricsRows
	}
	// The explicit type keeps the core import resolvable for the swag
	// annotation above (@Success {array} core.RequestMetric).
	var rec []core.RequestMetric
	var err error
	rec, err = s.ms.Recent(n)
	if err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusInternalServerError)
		return
	}
	writeListJSON(w, rec)
}

// maxMetricsRows caps the number of metric rows a single API call can return.
const maxMetricsRows = 10000

// --- exit checks ---

// listExitChecks godoc
//
//	@Summary      List recent exit-IP check results
//	@Description  Returns up to n recent exit-IP check records, newest first: for each checked outbound, the site it was asked, the public IP observed at the proxy's exit, latency, and time. Optionally filtered to one outbound. A proxy's connect address is not its exit address, and the exit can vary by site and over time — history makes both visible. Scheduling is configured on the engine resource (exit_checks.enabled / cron / interval_seconds / sites / timeout_seconds / concurrency).
//	@Tags         exit-checks
//	@Produce      json
//	@Param        n query int false "Number of records to return (default 100, max 10000)" default(100) maximum(10000)
//	@Param        outbound_id query string false "Only results for this outbound"
//	@Success      200 {array} core.ExitCheck
//	@Failure      401 {object} errResponse
//	@Failure      500 {object} errResponse
//	@Router       /api/exit-checks [get]
func (s *Server) exitChecks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	n := 100
	if v := r.URL.Query().Get("n"); v != "" {
		if parsed, err := parseInt(v); err == nil && parsed > 0 {
			n = parsed
		}
	}
	if n > maxMetricsRows {
		n = maxMetricsRows
	}
	out := r.URL.Query().Get("outbound_id")
	rec, err := s.ms.RecentExitChecks(n, out)
	if err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusInternalServerError)
		return
	}
	writeListJSON(w, rec)
}

// exitRunWait bounds how long POST /api/exit-checks/run waits for a round to
// finish before answering 202 with the round still running. A single-run task
// wants its results in the response, but a round over hundreds of outbounds
// must not hold an HTTP request open for minutes. A var so tests can shorten
// it instead of waiting out the real budget.
var exitRunWait = 25 * time.Second

// exitRunResponse is the body of POST /api/exit-checks/run.
type exitRunResponse struct {
	// Status is "complete" when the round finished within the wait window —
	// checks then holds its records — or "accepted" when it is still running
	// and its results will land in GET /api/exit-checks.
	Status string `json:"status" example:"complete"`
	// Checks are the round's records, present only when status is complete.
	Checks []core.ExitCheck `json:"checks,omitempty"`
	// Message explains an accepted round.
	Message string `json:"message,omitempty"`
}

// runExitChecks godoc
//
//	@Summary      Run an exit-IP check round now
//	@Description  Runs one exit-IP check round immediately and returns its records, without touching the cron schedule — a single-run task needs no schedule enabled. The body is optional and overrides the engine's exit-check config per field: sites (check-site URLs), outbounds (restrict the round to these ids), timeout_seconds and concurrency. An empty body runs the configured round. Answers 200 with the records when the round finishes within 25s, else 202 while it completes in the background (results then appear in GET /api/exit-checks).
//	@Tags         exit-checks
//	@Accept       json
//	@Produce      json
//	@Param        spec body exitip.RunSpec false "Overrides for this run; omit to use the engine's exit-check config"
//	@Success      200 {object} exitRunResponse
//	@Success      202 {object} exitRunResponse
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Failure      405 {object} errResponse
//	@Failure      503 {object} errResponse
//	@Router       /api/exit-checks/run [post]
func (s *Server) exitChecksRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	if s.checks == nil {
		writeJSON(w, errResponse{"exit checks not wired"}, http.StatusServiceUnavailable)
		return
	}
	spec, err := readOptionalSpec[exitip.RunSpec](r)
	if err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
		return
	}
	results := s.checks.CheckNow(spec)
	wait := time.NewTimer(exitRunWait)
	defer wait.Stop()
	select {
	case res := <-results:
		// A complete round's records are uncapped by fleet size (one row per
		// address-bearing outbound, each asked one round-robin site) — the
		// same n × row-size class as GET /api/exit-checks, and the wait
		// window above has already spent part of the flat write budget. The
		// response is the round's history, so it gets the extended write
		// deadline; no writeMu is held here.
		writeListJSON(w, exitRunResponse{Status: "complete", Checks: res.Checks})
	case <-wait.C:
		writeJSON(w, exitRunResponse{
			Status:  "accepted",
			Message: "exit-IP check round still running; results appear in GET /api/exit-checks",
		}, http.StatusAccepted)
	case <-r.Context().Done():
		// The client hung up. The round is detached (its context is not the
		// request's), so it finishes and its records land in the history.
	}
}

// readOptionalSpec decodes a request body that may be absent. It returns
// (nil, nil) for an empty body — readJSON rejects one, but the trigger
// endpoints take their parameters from the engine config unless the caller
// overrides them, so "no body" is a valid request rather than a 400.
func readOptionalSpec[T any](r *http.Request) (*T, error) {
	body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, maxBodyBytes))
	if err != nil {
		return nil, errors.New("could not read request body")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, nil
	}
	var v T
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("invalid request body: %w", err)
	}
	return &v, nil
}

// --- probes ---

// probeRunRequest is the body of POST /api/probes/run: one HTTP reachability
// probe round. It mirrors core.HTTPProbeSpec with JSON field names, so a
// caller describes the request once and the engine runs it as given.
type probeRunRequest struct {
	// Targets are the absolute http(s) URLs to request. Required.
	Targets []string `json:"targets"`
	// Method is the HTTP method; empty means GET.
	Method string `json:"method,omitempty"`
	// Headers are added to every request. Host and Content-Length are the
	// transport's to set; a User-Agent is supplied when none is given.
	Headers map[string]string `json:"headers,omitempty"`
	// Body is the request body, sent verbatim.
	Body string `json:"body,omitempty"`
	// Routes are the route references to probe through ("outbound:<id>",
	// "pool:<id>", "chain:<id>", a bare id, or "direct"); empty probes every
	// built outbound.
	Routes []string `json:"routes,omitempty"`
	// TimeoutSec bounds one request. Default 15; capped at 300.
	TimeoutSec int `json:"timeout_seconds,omitempty"`
	// MaxBodyBytes caps how much of each response body is kept. Default 4096;
	// capped at 1 MiB.
	MaxBodyBytes int `json:"max_body_bytes,omitempty"`
}

// probeRunWait bounds how long POST /api/probes/run waits for a round to finish
// before answering 202 with the round still running. A small round wants its
// results in the response, but a round over a whole fleet must not hold an HTTP
// request open past a front proxy's read timeout. A var so tests can shorten it
// instead of waiting out the real budget.
var probeRunWait = 25 * time.Second

// probeRunAccepted is the 202 body of POST /api/probes/run when the round is
// still running past the wait window. The round runs detached and records each
// result as it completes, so the caller polls GET /api/probes/results for them.
type probeRunAccepted struct {
	// Status is "accepted": the round is still running in the background.
	Status string `json:"status" example:"accepted"`
	// Message points the caller at the results view.
	Message string `json:"message,omitempty"`
}

// runProbes godoc
//
//	@Summary      Run an HTTP reachability probe round now
//	@Description  Issues one HTTP request toward each target through each route and returns every response (status, headers, body, latency), one record per (target, route) pair. A TCP dial probe only proves a proxy server answers; this proves the route actually proxies. Routes take the same reference forms as upstream_proxy and chain layers — "outbound:<id>", "pool:<id>", "chain:<id>", a bare id, or "direct" — and an empty list probes every built outbound. Per-request failures are results, not errors: an undialable route is exactly what a probe is for. Failed results classify the failure: phase names the leg that failed ("dns"/"connect" = local→proxy-server, "proxy" = the proxy's handshake, "tls"/"headers"/"body" = proxy→target) and reason is a stable slug (dns_timeout, connect_refused, proxy_auth, header_timeout, body_timeout, ...); the phase timings routeDial/dns/connect/tls/ttfb show where the time went, and dialAddr/dialVia report the first-hop address and the outbound a pool or chain route picked. Each result also carries "path": the network path the probe actually took as an adjacency list. Node ids are "local" (the engine host), "proxy:<outboundID>" for each proxy server dialed ("proxy:<outboundID>#<n>" for the n-th failover attempt), "server:<host:port>" — kind "proxy", no outboundID — for a server reached with no outbound behind it (an upstream route resolving to direct), and "target" (the destination). A proxy node's address carries its addressSource: "socket" for the peer read off the connection the leg itself produced, "configured" for the address the config claims (a proxy may sit in front of it); a server whose dial failed keeps the configured one. Edges are the observed legs with their own outcome and, on failure, phase and reason. "observed" is true on every leg an engine recorded — false is reserved for a producer outside the engine that synthesizes a path from configuration; "collapsed" marks a chained hop that threw the previous tunnel away and re-dialed from the engine host; a leg that was not separately timed omits "duration" entirely (the key is absent — it never serializes as 0), which is not the same as instantaneous. Graph-level honesty: "partial" means legs may be missing (a plugin dialed where the engine could not see) and "dropped" counts the nodes a cap cut. A direct route's path is a single stack leg local→target; a "pool:" route runs a real failover loop and records one edge per attempt, keeping each failed member's error, with the winner marked by the edge that succeeded onward to the target. Each result is also persisted (GET /api/probes/results) and recorded as a metric row whose chain starts with "probe". Results feed the reachability verdicts routing filters on with a leg-aware rule: a success marks the route's entry hop locally reachable, and only a failure of the local→server leg itself (phase dns/connect with a network reason) marks it unreachable — a target-side or proxy-handshake failure never demotes a healthy route. Verdicts are durable in the metrics DB, so they keep filtering pools and chains across a restart. Answers 200 with the records when the round finishes within 25s, else 202 while it completes in the background (results then appear in GET /api/probes/results); the round runs detached, so a front proxy's read timeout or a client hangup never cancels it mid-flight.
//	@Tags         probes
//	@Accept       json
//	@Produce      json
//	@Param        spec body probeRunRequest true "The probe round to run"
//	@Success      200 {array} core.HTTPProbe
//	@Success      202 {object} probeRunAccepted
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Failure      405 {object} errResponse
//	@Failure      503 {object} errResponse
//	@Router       /api/probes/run [post]
func (s *Server) probesRun(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	if s.probes == nil {
		writeJSON(w, errResponse{"probes not wired"}, http.StatusServiceUnavailable)
		return
	}
	req, err := readOptionalSpec[probeRunRequest](r)
	if err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
		return
	}
	if req == nil || len(req.Targets) == 0 {
		writeJSON(w, errResponse{"probes: targets is required"}, http.StatusBadRequest)
		return
	}
	spec := core.HTTPProbeSpec{
		Targets:      req.Targets,
		Method:       req.Method,
		Headers:      req.Headers,
		Body:         req.Body,
		Routes:       req.Routes,
		Timeout:      time.Duration(req.TimeoutSec) * time.Second,
		MaxBodyBytes: req.MaxBodyBytes,
	}
	// Run the round detached from the request: a front proxy's read timeout (or
	// a client hangup) must not cancel a fleet-sized round mid-flight and drop
	// the jobs still queued. The round's own budget governs its lifetime; the
	// handler answers within probeRunWait either way. An error from the runner
	// is always a spec the round cannot run at all (a non-URL target, a fan-out
	// beyond the limit, no routes to probe) — validation that runs before any
	// dial — so it is the caller's mistake: 400, and it arrives well inside the
	// wait window.
	type probeRunResult struct {
		out []core.HTTPProbe
		err error
	}
	done := make(chan probeRunResult, 1)
	go func() {
		out, err := s.probes.RunHTTPProbes(context.WithoutCancel(r.Context()), spec)
		done <- probeRunResult{out, err}
	}()
	wait := time.NewTimer(probeRunWait)
	defer wait.Stop()
	select {
	case res := <-done:
		if res.err != nil {
			writeJSON(w, errResponse{res.err.Error()}, http.StatusBadRequest)
			return
		}
		out := res.out
		if out == nil {
			out = []core.HTTPProbe{}
		}
		// A complete round's records are the same rows GET /api/probes/results
		// serves — up to maxProbeFanout rows, each carrying up to 1MiB of
		// response body — and the wait window above has already spent part of
		// the flat write budget. The response is the round's history, so it
		// gets the extended write deadline; no writeMu is held here. The 202
		// branch below and the error branches above stay on writeJSON and
		// the flat bound.
		writeListJSON(w, out)
	case <-wait.C:
		writeJSON(w, probeRunAccepted{
			Status:  "accepted",
			Message: "probe round still running; results appear in GET /api/probes/results",
		}, http.StatusAccepted)
	case <-r.Context().Done():
		// The client hung up. The round is detached (its context is not the
		// request's), so it finishes and its records land in the history.
	}
}

// listProbeResults godoc
//
//	@Summary      List recent HTTP probe results
//	@Description  Returns up to n recent HTTP probe records, newest first: for each (target, route) pair the response status, headers, body (capped, with truncated set when it was), latency, and time. Failed records also carry phase and reason: phase says which leg failed — "dns"/"connect" are the local→proxy-server leg, "proxy" is the proxy's handshake, "tls"/"headers"/"body" are beyond the proxy toward the target — and reason is a stable slug (dns_timeout, connect_refused, proxy_auth, proxy_timeout, tunnel_unavailable, tls_handshake, tls_cert, header_timeout, body_timeout, reset_eof, ...). dialAddr is the address the first hop actually connected to (the proxy server for a proxy route), dialVia the outbound a pool or chain route picked, and routeDial/dns/connect/tls/ttfb the per-phase timings (zero where a phase was not observable, e.g. under gvisor or a tunnel protocol). Each record also carries "path": the observed network path as an adjacency list. Node ids are "local" (the engine host), "proxy:<outboundID>" for each proxy server dialed ("proxy:<outboundID>#<n>" for the n-th failover attempt), "server:<host:port>" — kind "proxy", no outboundID — for a server reached with no outbound behind it (an upstream route resolving to direct), and "target" (the destination). A proxy node's address carries its addressSource: "socket" for the peer read off the connection the leg itself produced, "configured" for the address the config claims (a proxy may sit in front of it); a server whose dial failed keeps the configured one. Edges are the observed legs with their own outcome and, on failure, phase and reason. "observed" is true on every leg an engine recorded — false is reserved for a producer outside the engine that synthesizes a path from configuration; "collapsed" marks a chained hop that threw the previous tunnel away and re-dialed from the engine host; a leg that was not separately timed omits "duration" entirely (the key is absent — it never serializes as 0), which is not the same as instantaneous. Graph-level honesty: "partial" means legs may be missing (a plugin dialed where the engine could not see) and "dropped" counts the nodes a cap cut. A "pool:" route runs a real failover loop and records one edge per attempt, keeping each failed member's error and classification, with the winner marked by the edge that succeeded onward to the target. The "path" key is absent on records an engine that predates path observation recorded. Both manual runs and scheduled rounds land here. Optionally filtered to one route reference.
//	@Tags         probes
//	@Produce      json
//	@Param        n query int false "Number of records to return (default 100, max 10000)" default(100) maximum(10000)
//	@Param        route query string false "Only results for this route reference (e.g. outbound:us-1, pool:default)"
//	@Success      200 {array} core.HTTPProbe
//	@Failure      401 {object} errResponse
//	@Failure      405 {object} errResponse
//	@Failure      500 {object} errResponse
//	@Router       /api/probes/results [get]
func (s *Server) probeResults(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
		return
	}
	n := 100
	if v := r.URL.Query().Get("n"); v != "" {
		if parsed, err := parseInt(v); err == nil && parsed > 0 {
			n = parsed
		}
	}
	if n > maxMetricsRows {
		n = maxMetricsRows
	}
	rec, err := s.ms.RecentHTTPProbes(n, r.URL.Query().Get("route"))
	if err != nil {
		writeJSON(w, errResponse{err.Error()}, http.StatusInternalServerError)
		return
	}
	writeListJSON(w, rec)
}

func parseInt(s string) (int, error) {
	var n int
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, errBadInt
		}
		// Guard against integer overflow: stop accumulating once we would
		// exceed the positive int range, so a multi-gigabyte ?n= value
		// cannot wrap to a huge positive int and crash the server with
		// "makeslice: cap out of range".
		if n > (maxInt-int(c-'0'))/10 {
			return 0, errBadInt
		}
		n = n*10 + int(c-'0')
	}
	return n, nil
}

const maxInt = int(^uint(0) >> 1)

var errBadInt = &errString{"bad integer"}

type errString struct{ s string }

func (e *errString) Error() string { return e.s }

// --- providers ---

// listProviders godoc
//
//	@Summary      List providers
//	@Description  Returns all configured dynamic outbound providers. Each provider feeds one or more managed pools (pool_ids) with the outbounds it fetches; providers created without a pool_ids list report the default pool "default".
//	@Tags         providers
//	@Produce      json
//	@Success      200 {array} config.ProviderSpec
//	@Failure      401 {object} errResponse
//	@Router       /api/providers [get]
//
// getProvider godoc
//
//	@Summary      Get a provider
//	@Description  Returns the provider spec with the given id.
//	@Tags         providers
//	@Produce      json
//	@Param        id path string true "Provider id"
//	@Success      200 {object} config.ProviderSpec
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/providers/{id} [get]
//
// createProvider godoc
//
//	@Summary      Create or replace a provider
//	@Description  Creates (or replaces) a dynamic outbound provider. The provider names a registered provider plugin (e.g. "psiphon", "subscription", "mihomo", "singbox"); pool_ids lists the managed pools its outbounds are merged into — every pool in the list receives the provider's full outbound set — and defaults to ["default"] when omitted (the legacy singular pool_id is still accepted as a one-entry list); config is plugin-specific. Changes apply live: the engine starts, restarts, or stops the provider's poll loop on the next config version bump.
//	@Tags         providers
//	@Accept       json
//	@Produce      json
//	@Param        id path string false "Provider id (ignored unless the body omits it)"
//	@Param        provider body config.ProviderSpec true "Provider to create"
//	@Success      201 {object} config.ProviderSpec
//	@Failure      400 {object} errResponse
//	@Failure      401 {object} errResponse
//	@Router       /api/providers [post]
//
// deleteProvider godoc
//
//	@Summary      Delete a provider
//	@Description  Removes the provider with the given id, stops its poll loop, and drops its managed outbounds and every pool it exclusively fed.
//	@Tags         providers
//	@Param        id path string true "Provider id"
//	@Success      204 "No content"
//	@Failure      401 {object} errResponse
//	@Failure      404 {object} errResponse
//	@Router       /api/providers/{id} [delete]
func (s *Server) providers(w http.ResponseWriter, r *http.Request) {
	id := resourceID(r.URL.Path, "/api/providers")
	switch {
	case r.Method == http.MethodGet && id == "":
		writeListJSON(w, s.cfg.Providers())
	case r.Method == http.MethodGet:
		if p, ok := s.cfg.Provider(id); ok {
			writeJSON(w, p, http.StatusOK)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	case r.Method == http.MethodPost || r.Method == http.MethodPut:
		var p config.ProviderSpec
		if err := readJSON(r, &p); err != nil {
			writeJSON(w, errResponse{err.Error()}, http.StatusBadRequest)
			return
		}
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if id != "" {
			if p.ID != "" && p.ID != id {
				writeJSON(w, errResponse{"id in body does not match URL"}, http.StatusBadRequest)
				return
			}
			p.ID = id
		}
		if p.ID == "" {
			writeJSON(w, errResponse{"missing id"}, http.StatusBadRequest)
			return
		}
		// An omitted pool list means the default pool, so a provider can be
		// created with just a plugin + config (the common case: paste a
		// subscription URL, land in "default"). A provider may name several
		// pools (pool_ids); the whole outbound set lands in each.
		if len(p.PoolIDs) == 0 {
			p.PoolIDs = []string{config.DefaultPoolID}
		}
		s.cfg.SetProvider(&p)
		writeJSON(w, p, http.StatusCreated)
	case r.Method == http.MethodDelete && id != "":
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if s.cfg.DeleteProvider(id) {
			w.WriteHeader(http.StatusNoContent)
		} else {
			writeJSON(w, errResponse{"not found"}, http.StatusNotFound)
		}
	default:
		writeJSON(w, errResponse{"method not allowed"}, http.StatusMethodNotAllowed)
	}
}
