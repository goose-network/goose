# Goose — Proxy Pool Universal Engine

Goose is a universal proxy-pool engine. It accepts inbound HTTP/SOCKS5
connections (multiple ports, multiple users per port, all managed via a
RESTful API), selects an outbound proxy from an imported pool using a
configurable load-balancing strategy, optionally chains several outbounds
together, and persists per-request metrics to a local database.

## Goals (from the design brief)

1. **Inbound** — HTTP and SOCKS5 proxy with auth. Multiple listen ports and
   multiple users per port, all created/managed through a RESTful API.
2. **Import & geo-locate** — import proxies; auto-identify location using an
   offline IP database (nali-style: MMDB / qqwry / zxinc).
3. **Load balancing** — session stickiness by destination domain, random,
   round-robin, least-latency, etc.
4. **Per-inbound policy** — each inbound (port + auth) can set its own
   load-balance method and filter rules.
5. **Filter dimensions** — location, historical performance (latency),
   outbound protocol whitelist/blacklist.
6. **Metrics persistence** — local DB (bbolt) stores per-request metrics:
   inbound, outbound, target, success/failure, latency, timestamp.
7. **Proxy chains** — API to create an inbound whose traffic traverses a
   chain of outbounds, each layer with its own filters.
8. **Pluggable outbounds** — outbound protocols are plugins living in other
   repos; the engine defines the plugin interface and loads them. Together
   the mihomo and sing-box plugins register every dialable protocol their
   upstream projects offer (mihomo's full set; sing-box's socks, http,
   shadowsocks, vmess, vless, trojan, snell, ssh, anytls, shadowtls, tor,
   plus hysteria/hysteria2/tuic behind the with_quic build tag, which the
   engine's builds enable by default).
9. **System stack or gvisor** — the engine can run on the host network stack
   or on a userspace gvisor netstack for layer 2/3/4 functions.
10. **Dynamic providers** — a plugin can act as a *provider*: a dynamic source
    of outbound configs that the engine polls and merges into a managed pool.
    This is how a plugin that discovers its own proxy servers (e.g. Psiphon,
    which fetches and refreshes a remote server list) feeds those servers into
    the engine's pool without static config.

## Architecture

```
                       ┌─────────────── RESTful API (admin) ───────────────┐
                       │   /inbounds  /pools  /outbounds  /chains  /metrics │
                       └───────────────────────┬───────────────────────────┘
                                               │ config (live, hot-reload)
   client ──HTTP/SOCKS5──▶ ┌──────── Inbound Listener ────────┐
                            │  port + auth → InboundPolicy     │
                            └───────────────┬──────────────────┘
                                            │ conn + target (Metadata)
                            ┌───────────────▼──────────────────┐
                            │           Router / Chain          │
                            │  filter → selector(LB) → dial     │
                            └───────────────┬──────────────────┘
                                            │ DialContext(target)
                            ┌───────────────▼──────────────────┐
                            │        Outbound (plugin)          │
                            │  direct / http / socks5 / ...     │
                            └───────────────┬──────────────────┘
                                            │
                            ┌───────────────▼──────────────────┐
                            │   Stack: system net or gvisor     │
                            └───────────────┬──────────────────┘
                                            │
                            ┌───────────────▼──────────────────┐
                            │        Metrics Recorder           │──▶ bbolt DB
                            └───────────────────────────────────┘
```

Outbounds enter the pool two ways: **static** outbounds declared in config,
and **dynamic** outbounds contributed by a *provider* plugin. A provider
(e.g. the Psiphon plugin) runs a background goroutine that discovers proxy
servers and calls into the config store, which merges the result into a
managed pool and bumps the config version so the router rebuilds:

```
   provider plugin ──Outbounds()──▶ ┌──────── Provider Manager ───────┐
                                    │  poll + Watch() coalesce         │
                                    └───────────────┬──────────────────┘
                                                    │ SetProviderOutbounds(id, pool, specs)
                                    ┌───────────────▼──────────────────┐
                                    │        Config Store              │
                                    │  merge managed outbounds + pool  │
                                    │  bump version                    │
                                    └───────────────┬──────────────────┘
                                                    │ version signal
                                    ┌───────────────▼──────────────────┐
                                    │        Router (rebuild)          │
                                    └──────────────────────────────────┘
```

## Package layout

```
goose/
├── go.mod
├── cmd/goose/              # main entrypoint
├── internal/
│   ├── config/             # config schema + live store (SetProviderOutbounds)
│   ├── core/               # core interfaces: Outbound, Inbound, Metadata, PathRecorder
│   ├── plugin/             # plugin registry + loader (outbound protocols)
│   ├── provider/           # dynamic provider manager (poll + Watch loop)
│   ├── inbound/            # http, socks5 listeners + auth + multi-user
│   ├── router/             # chain execution, filter, selector dispatch
│   ├── selector/           # LB strategies: random, roundrobin, sticky, leastlatency
│   ├── filter/             # location, latency, protocol whitelist/blacklist
│   ├── geo/                # offline IP db (mmdb/qqwry) lookup
│   ├── metrics/            # bbolt-backed request metrics store
│   ├── stack/              # system stack + gvisor netstack adapter
│   └── api/                # RESTful admin server
├── pkg/                    # public, importable by plugin repos
│   └── plugin/             # compatibility shim re-exporting goose-plugin-api
├── include/                # blank-imports that register built-in + bundled plugins
└── plugins/                # built-in outbound plugins (direct, http, socks5)
    ├── direct/
    ├── http/
    └── socks5/
```

### Plugin contract and the import boundary

The plugin contract lives in a **separate, dependency-free module**,
[`goose-plugin-api`](../goose-plugin-api) (`github.com/goose-network/goose-plugin-api`).
It owns the `Outbound` / `OutboundFactory` / `Provider` / `ProviderFactory`
types and the `Register` / `RegisterProvider` registries. Both goose and
external plugin repositories import it; **a plugin never imports goose**.
This keeps the dependency graph acyclic: goose may depend on a plugin
(blank-import it to trigger its `init()` registration) without creating a
cycle, because the plugin's only goose-facing dependency is the neutral
`goose-plugin-api` module.

`pkg/plugin` is a thin compatibility shim that re-exports the
`goose-plugin-api` types and delegates the registry calls, so existing
internal callers and built-in plugins keep importing
`github.com/goose-network/goose/pkg/plugin` unchanged. `internal/core`
type-aliases the plugin-facing types (`Outbound`, `OutboundFactory`,
`Network`, `Location`, `LatencySample`, `OutboundStats`) from
`goose-plugin-api` so engine-internal code keeps using `core.Outbound` etc.

Built-in plugins live under `plugins/` and register via `init()`. External
plugins (e.g. `goose-plugin-psiphon`) are pulled in by a `require` + a
blank import in `include/register.go`.

## Key interfaces (see internal/core)

- `Metadata` — who is asking, for what target, over which inbound.
- `Outbound` — `DialContext(ctx, target) (net.Conn, error)` + metadata
  (protocol, location, latency history).
- `Selector` — `Pick(pool, meta) (Outbound, error)` for a given LB strategy.
- `Filter` — `Allow(outbound, meta) bool` predicate composing the filter
  dimensions.
- `Chain` — ordered list of (filter, selector) layers executed left-to-right.
- `Provider` — a dynamic source of outbound configs. `Outbounds(ctx)` returns
  the current set of proxy servers; `Watch()` returns a channel signaled when
  that set may have changed (e.g. after a remote server-list refresh). The
  engine's `internal/provider.Manager` polls each provider, merges the result
  into the config store via `SetProviderOutbounds`, and rebuilds the managed
  pool. Defined in `goose-plugin-api`; see `internal/provider/manager.go`.

## Testing

- **Unit** — per-package `_test.go` covering selectors, filters, geo lookup,
  metrics store, auth, config store.
- **Integration** — `test/integration` exercises inbound→router→outbound
  with real loopback listeners and a stub upstream.
- **E2E** — `test/e2e` boots the full engine from config, drives an HTTP
  client through the SOCKS5/HTTP inbound, and asserts the request lands on a
  recorded upstream and is persisted in the metrics DB.
- **Provider** — `internal/provider/manager_test.go` covers the merge loop:
  a fake provider's `Outbounds` result lands in a managed pool, a `Watch`
  signal triggers a refresh that adds/removes outbounds, and a provider
  error does not drain the pool or crash the manager.

## Inbound policy and routing

An `InboundPolicy` binds a route to an inbound or to one user of an inbound.
The route is one of, in resolution order (an unresolvable reference falls
through to the next):

1. `chain_id` — a named chain from the chain store;
2. `outbound_id` — one specific outbound server, pinned;
3. `pool_id` — a single pool layer;
4. none set — any available outbound (shared fallback selector).

`filters` are not part of the route choice: they narrow whichever route
resolved — on top of a pool's own filters, and on *every* layer of a named
chain.

**Per-user policies.** Each user on a port can carry their own policy. Route
fields are replaced *as a group*: a user policy that sets any of
`chain_id` / `outbound_id` / `pool_id` ignores the inbound's route entirely;
one that sets none inherits it. Filters are the user's own either way — a
user policy with filters replaces the inbound-level filters (per-user
narrowing), while other users keep theirs. Routes are resolved into
dialable chains at rebuild time, so dispatch is a map lookup.

**Chain layers.** A chain layer references either a pool (which carries its
own filters + selector) or a single outbound server, pinned for that hop —
so a chain can mix pool hops and fixed servers. When a layer id matches
both a pool and an outbound, the pool wins.

**Sticky sessions (`session`).** An inbound whose policy routes through a
pool — or through a named chain whose LAST layer is a pool — may declare a
`SessionSpec`, turning that exit pool into a per-user distributor: every
user whose effective route resolves to such a pool (including users with no
policy of their own, and per-user pool/chain overrides) is bound to ONE
member, and the no-auth scope of a userless listener is bound the same way.
For a chain route only the last hop is pinned — the hop that dials the
actual target — while the prefix layers keep their normal per-request
selection, so one account keeps a stable exit IP behind rotating relays.
The mechanism is rebuild-time pinning, not a runtime selector: the
allocator (`router/sticky.go`) runs inside rebuild, keeps every still-valid
persisted binding, places unassigned scopes on the free members with jump
consistent hash (sorted scopes + sorted filter-admissible candidates →
deterministic), and replaces each participating route's exit with a
single-member pinned layer — the same shape an explicit `outbound_id`
resolves to, with the chain's prefix cloned ahead of it. Dispatch is
unchanged; isolation is structural because the exit layer literally
contains only the user's proxy. Bindings persist in the metrics store
(`sessions` bucket) and are seeded at router construction, so they survive
provider-poll rebuilds and engine restarts. `exclusive: true` makes the
distribution one-to-one: assigned members (and explicit operator pins —
`outbound_id` routes and fixed-exit chains — that are pool members) are
removed from the free set, and a scope that finds no free member gets a
whole-route deny chain — its requests fail closed with the session reason
before any dial, instead of leaking onto another user's proxy.
Reassignment triggers are pool departure, operator release
(`DELETE /api/inbounds/{id}/sticky?user=`), and — under `exclusive` — an
operator's static pin (an `outbound_id` route or a fixed-exit chain) taking
an already-bound member: the reserved/used sets evict that binding in phase
1, exactly as a departure would. A measured-unreachable assigned
proxy does NOT reassign. For pool routes and single-layer chains the pin IS
layer 0, so it fails at the layer-0 reachability gate; for a multi-layer
chain the exit rides behind the prefix, where local reachability says
nothing, so it fails at the final-hop dial instead — either way the
account's exit identity is preserved. (Request metric rows project onto
`Chain[0]`, so chain-scope traffic feeds the prefix hop's stats; the pinned
exit's health comes from probes/full-probes.) The same no-move rule holds
for a member that turns filter-excluded (e.g. latency past the operator's
max): the pin stays and fails closed at dispatch; only NEW placements draw
from the filter-admissible candidate set, so an assigned scope's pin always
passes its own filters. Users with a resolved `outbound_id` route, or a
chain whose last built layer is a fixed outbound pin, are static by the
operator's own choice and are left alone (their exits are reserved under
`exclusive`); a user whose route resolves to nothing on a
sticky inbound fails closed rather than falling through to the shared
route. `GET /api/inbounds/{id}/sticky` serves the live view (bindings +
unassigned users) through the router seam.

**Anti-scraping pacing (`pacing`).** An inbound may declare a `PacingSpec`
that shapes the traffic it dispatches toward the target: per-exit
concurrency caps, rate limits and a Gaussian delay, plus inbound-wide total
concurrency/rate budgets, applied at the LAST hop of the resolved route —
the exit proxy's dial toward the actual target — so the target site sees a
slow, jittery, human-like connection pattern instead of a scraper's burst.
Per-exit gates are keyed per (inbound, exit outbound): each exit OUTBOUND
gets its OWN budget (two outbound entries pointing at one server/IP each
get a full budget), so a pool of exits spreads load while every individual
exit still looks like a low-rate client (with sticky sessions, each
account's bound exit carries its own budget; accounts sharing an exit share
its budget unless `exclusive` makes the bindings one-to-one). The Total*
knobs add ONE gate per inbound — the aggregate ceiling the target fleet
sees from this inbound no matter how many exits it rides — acquired BEFORE
the per-exit gate; the Gaussian delay stays per-exit only. The knobs apply
in order — total slot, total token, exit slot, exit token (`x/time/rate`,
burst defaults to 1 for smooth spacing), Gaussian delay (`N(mean, stddev)`
milliseconds, clamped to `[0, delay_max_ms]`, default max = mean +
4×stddev) — and only the final hop's dial is gated; earlier hops toward
proxy servers are untouched. Only dispatch is paced: the gate is looked up
by `meta.InboundID`, which real inbound listeners alone set, so probe,
full-probe, exit-check and proxy-server (upstream) dials ride unpaced and
keep measuring the true path. A request holds its slots at both levels from
admission through the waits, the dial and the whole bridged transfer;
acquire returns ONE composed idempotent release closure freeing both
levels, and `dialHops` wraps the final conn in a `pacedConn` whose Close
fires it (Bridge's teardown, the idle timer and dial-error paths all fire
it exactly once). Live gates survive rebuilds when the normalized spec is
unchanged (`router/pacing.go`), so provider churn never resets a spent
token bucket or in-flight slot counts — the total gate included; per-exit
gates whose exit outbound leaves the fleet are pruned, while the total gate
is never pruned. A wait whose context ends first fails the request with the
`pacing_canceled` / `pacing_timeout` reason slug. The API rejects negative
knobs with 400; `Normalize` clamps over-cap values (concurrency and total
concurrency 16384, rate and total rate 10000/s, delay parameters 600000 ms;
burst sizes have no upper clamp) so a config loaded from disk still yields
a sane gate.

## Dynamic providers

A *provider* is a plugin that sources its own proxy servers and feeds them
into the engine's pool, instead of being statically configured. Config
declares a provider under `providers`:

```json
{
  "providers": [
    {
      "id": "psiphon-prov",
      "provider": "psiphon",
      "pool_id": "psiphon-pool",
      "config": { "config_path": "/path/to/psiphon.config", "...": "..." }
    }
  ]
}
```

The engine instantiates the `"psiphon"` provider via its registered factory,
runs a manager goroutine that calls `Outbounds` immediately (bootstrap), on
each `Watch()` signal (provider-driven refresh), and on a 2-minute poll
fallback. Each result is merged into the store as managed outbounds plus a
pool named `pool_id`, bumping the config version so the router rebuilds.
Stale outbounds (present last poll, absent this poll) are removed. On
`Outbounds` error the existing pool is kept (no drain, no crash).

A provider spec may also set `upstream_proxy`, routing the provider's
proxy-server-list fetches — the subscription download, the server-list/roster
fetch, and the control-plane connections that are part of fetching it
(broker auth/RPC, authority directory fetches) — through an engine-managed
route instead of the engine host's local network. Fetches only: the outbounds
the provider emits never ride the provider route; their tunnel, relay, and
exit dials use the engine stack dialer. Outbound specs accept the same field
as a separate, explicit feature: an outbound whose own proxy server must
itself be reached through another proxy names its route there. The forms are:

- `""` / `"direct"` — no route;
- `"outbound:<id>"` — one specific proxy server, pinned;
- `"pool:<id>"` — the pool's selector with member failover; members the
  local network cannot reach are dropped by the measured reachability
  verdicts;
- `"chain:<id>"` — a real multi-hop chain, layer by layer;
- a bare id — a pool of that name, else an outbound.

The router resolves the reference against live config **at dial time** and
injects the resolved dialer into the plugin's config map under
`pkg/plugin.UpstreamDialerKey`. Resolutions may compose (a route dialing an
outbound that itself has a route), and a context-bounded depth guard caps
that recursion at 8 so cycles fail loudly instead of looping. Edits to pools
apply to the next dial without restarting anything; editing the field
restarts the provider.

Together with the always-injected `pkg/plugin.StackDialerKey` dialer (the
engine's layer-2/3/4 stack — system kernel or gvisor netstack), this is the
plugin transport contract: **a plugin's own networking rides the engine
stack, and the upstream proxy it needs comes from a goose route** — never a
plugin-private raw address where the engine provides a dialer. Which
connections a route carries depends on the spec level:

- **Provider specs — fetches only.** The injected route (and a plugin-config
  raw `upstream_proxy` URL, e.g. psiphon's SOCKS URL or tor's SOCKS5 address)
  carries the proxy-server-list fetches and the control-plane connections
  that are part of them; the precedence for those fetches is route > stack >
  the plugin's own raw fetch proxy or the system dialer. The outbounds the
  provider emits dial their servers — tunnel, relay, circuit, exit dials —
  through the stack dialer, or directly when none was injected; the provider
  route never carries them.
- **Outbound specs — the server dial.** An outbound plugin's own connection
  to its proxy server rides the route when the outbound spec names one
  (route > stack): the explicit per-outbound feature, independent of any
  provider's fetch route.

QUIC-based outbounds (hysteria, hysteria2, tuic) ride neither a stack detour
nor a route — their UDP transport cannot tunnel through a TCP route — and
dial their own sockets.

When the config store holds no providers at startup, the engine seeds the
**default provider a plugin declared** through the plugin contract
(`RegisterDefaultProvider`; the registry panics when two plugins declare
one). This keeps the engine generic — it never learns *which* plugin is the
default — while a zero-config deployment (the docker image run with no
config file) still comes up with a working provider. Seeding is an
entrypoint concern (`cmd/goose`), not `engine.New`: libraries and tests
build engines directly and must not spontaneously start live tunnels. An
explicitly configured provider always wins, and `GOOSE_NO_DEFAULT_PROVIDER=1`
opts out entirely.

See the [Psiphon provider plugin](../goose-plugin-psiphon) for a real example: it starts
a tunnel-core tunnel with the background remote-server-list fetcher enabled
(so the server list auto-updates like the Psiphon Windows client) and emits
one in-memory `psiphon` outbound per server in the signed list — dials go
straight into tunnel-core's controller, with no local SOCKS listener in
between. The general tunnel (tunnel-core's own per-connection server
choice) keeps running underneath — it hosts the server-list fetcher and the
datastore, and hand-written general outbounds still dial through it — but
is deliberately not emitted as an outbound: no single address describes
where its traffic exits.

The [geph provider](../geph5-go/plugins/geph) is a second bundled example of
the same shape: it embeds the geph5-go client (a wire-compatible Go port of
the geph5 client core) and contributes the client's loopback SOCKS5 listener
as a single socks5 outbound — but only after the first tunnel to a geph5 exit
is live, since CONNECTs fail before that; readiness is reported via the
`Watch()` signal so the pool fills as soon as the tunnel comes up. It also
demonstrates the variant of plugin placement where the plugin lives inside
the embedded project's repo (to use its `internal/` packages), with goose
requiring it from the module proxy at its published tag. Its `embedded_exit` config option goes one
step further and boots the geph5 exit itself (a Go port of the Rust
`geph5-exit` serving path) inside the engine's process, pinned by an
auto-generated direct constraint — the fully standalone deployment where
goose + geph client + geph exit are one binary, verified in the default test
suite (`TestE2E_GephProviderStandalone`).

The [tor provider](../tor-go/plugins/tor) is a third example — a slow-boot
one. It embeds tor-go (a from-scratch Go Tor client) and contributes the
client's loopback SOCKS5 listener as a single socks5 outbound once the client
is serving; until then `Outbounds` stays empty and bootstrap failures are
retried with backoff inside the provider, so a dead network leaves the pool
empty rather than killing the provider. It demonstrates the *published*
placement variant: tor-go is tagged as its own versioned module
(`github.com/goose-network/tor-go`), so goose requires it directly from the
module proxy with no local `replace` — as every sibling plugin now is.

## Reachability metrics (probes)

Local networks reach only some proxy servers directly; an ISP may block the
rest. The config model carries no hidden relay pool for this — reachability
is measured and recorded in the outbound metrics, and routing filters by
those rows:

- **Prober** (router-internal loop, `internal/router/probe.go`), driven by
  `engine.probes` (disabled by default): each round dials every outbound's
  server through the engine stack and records the outcome as a metric row
  whose chain is `[core.HopLocal, outboundID]` and whose target is the
  server address — one row kind per measured path in the same table as
  single-hop and chain request rows (`GET /api/metrics`). Rounds run on the
  configured interval and are nudged on rebuild so new outbounds are probed
  promptly.
- **HTTP probes** (`internal/router/httpprobe.go`) — on-demand runs behind
  `POST /api/probes/run` (history: `GET /api/probes/results`; the web UI's
  Probes page) fetch a target URL through a route and attribute the outcome
  to a leg. Two layers of observation: a route-dial bracket around the
  transport's dial always measures the local→proxy hop (any stack, any
  protocol), and `httptrace` hooks add DNS / connect / TLS / first-byte
  phase timings when the dial goes through `net.Dialer` — under gvisor or
  an in-memory tunnel the hooks never fire and the record degrades to the
  route-dial total. Each result names the first-hop address dialed
  (`dialAddr`) and the outbound that served it (`dialVia`, e.g. the pool
  member picked at dial time); failures classify into a phase (`request`,
  `dns`, `connect`, `proxy`, `tls`, `headers`, `body`) plus a reason slug
  (`dns_timeout`, `connect_refused`, `proxy_timeout`, `body_timeout`, ...)
  — typed errors first (`net.DNSError`, x509, syscall errnos, timeouts),
  route and plugin error vocabularies as fallback. The single metrics row a
  probe records carries the same reason; probe rows stay informational and
  never feed the reachability verdicts.
- **Metrics store** (`internal/metrics`) derives a per-outbound
  reachability verdict from those rows: probe rows record both outcomes (a
  probe is a bare TCP dial, so a failure really means unreachable), and a
  successful request's first hop proves reachability too — real traffic
  revives an outbound a stale failed probe dropped, while a handshake-level
  request failure never marks a server unreachable.
- **Dispatch** narrows a chain's first layer — the only hop dialed from the
  local network — to candidates whose latest verdict is not a failure
  (fail-open before the first verdict). Later hops ride the previous
  tunnel, where local reachability says nothing.
- **Reaching a blocked server is explicit config**: a chain layer in front
  of it, or the outbound's own `upstream_proxy`. Per-hop dialing
  (`dialLayers`) selects every layer up front, so hop *i* CONNECTs toward
  hop *i+1*'s proxy-server address — real multi-hop semantics — and each
  hop's outcome lands in the metrics as a chain row.

## Observed network path

Every persisted record — a request metric row and an HTTP-probe result —
carries the network path it actually took, as an adjacency list
(`core.PathGraph`, JSON `path`): nodes are the engine host (`local`), each
proxy server dialed (`proxy:<outboundID>`, `#n`-suffixed per failover
attempt; `server:<host:port>` for a server reached with no outbound behind it
— an `upstream_proxy: direct` route — which carries kind `proxy` and no
`outboundID`), and the requested destination (`target`); edges are the
observed legs with their own duration, outcome, and on failure the same
phase/reason classification the probe records use
(`internal/router/pathclass.go` bounds a leg's phase to what that leg could
have reached). Two identities that share one physical address are two
vertices, not one: only a bare `server:<host:port>` node, which has no
outbound identity of its own, is upgraded in place when the config later
names its outbound; folding two outbounds (or two pool attempts) into one
vertex would publish the loser's failure on the winner.

Observation happens on the dispatch path itself — where the addresses are
real — not by looking up config at record time (`internal/core/path.go`,
`core.PathRecorder`):

- `core.Metadata.Path` carries the recorder from the inbound listener
  through `Router.Dial` / `dialLayers` / `dialOutbound`; the two seams that
  see no Metadata (`CheckDial` callers, `routeDialer.DialUpstream`) find it
  on the ctx via `core.WithPathRecorder`.
- A proxy node's address is adopted from the socket peer of the conn the leg
  itself produced (`addressSource: socket`) — never from a conn the leg was
  handed, and never when the leg's own call recorded legs inside it (a nested
  route's socket belongs to the member that dialed it); the config address
  only fills in what the socket could not show (`configured`) — a tunnel
  protocol's dial string (`geph://tunnel`, `tor-circuit`) is never an address,
  so it is validated before adoption.
- Where a pool failover loop actually runs — an outbound's `upstream_proxy:
  pool:` route, or an HTTP probe's `pool:` route — one edge is recorded per
  attempt: failed members keep their own error and classification, and the
  winner is the edge that succeeded onward to the target. Dispatching a
  request through a chain does not fail over (`dialLayers` selects every
  layer up front and returns on the first hop error), so those rows carry one
  proxy node per layer and no `attempt`.
- Honesty bounds: caps (32 nodes / 64 edges / 8 attempts) surface as
  `partial` / `dropped`; a leg that was not separately timed omits `duration`
  on the wire (`omitempty`), which means "untimed", never "instantaneous";
  every engine-recorded leg is `observed: true` — a leg the engine could not
  bracket is not emitted at all and `partial` says so — while `observed:
  false` is reserved for a producer outside the engine; `collapsed` marks a
  chained hop that threw the previous tunnel away and re-dialed from the
  engine host; a `direct` protocol hop gets no proxy node (there is no
  server); a reachability-probe row names no target node (its "target" *is*
  the probed server, already a proxy node); self-loops and unknown node
  references are dropped, not invented.
- The recorder seals at `Snapshot()`: the snapshot deep-copies nodes and
  edges, memoizes the result, and every mutator is a no-op afterwards —
  including the in-place address adoption an unsealed `AddProxy` would
  perform — so the pointer a row carries is immutable even though the store
  marshals rows on its writer goroutine long after dispatch returned; an
  HTTP probe's result record and its companion metric row share that one
  sealed snapshot.

## Exit-IP checks

The exit IP of a proxy differs from its connect address and varies by
target site and time, so `internal/exitip` records `(outbound, site, exit
IP, latency, time)` tuples:

- **Scheduler** — `engine.exit_checks` (disabled by default): cron (5-field
  Vixie semantics, DOM/DOW OR when both restricted — `internal/exitip/cron.go`)
  or a fixed interval; an immediate first round populates data without
  waiting out the schedule. Hot-reloads on config bumps without losing the
  cron phase; invalid cron is rejected at the API (400).
- **Checks dial through the outbound** via the router's dispatch dial path,
  then GET a plain-text "what is my IP" site with
  `curl`-ish UA and validate the response with `net.ParseIP`. Browsers
  cannot route `fetch()` through an arbitrary SOCKS5/HTTP proxy, so checks
  run engine-side; the frontend reads results through the admin API.
- **Load spreading** — rounds rotate round-robin across the site list, and
  within a round successive outbounds hit different sites, with a
  concurrency cap; a large batch therefore spreads over several sites
  instead of hammering one (rate limits / accidental DDoS). `sites: null`
  (or absent) selects the built-in defaults; an explicit empty list means
  every site was deleted — the web UI makes the defaults deletable — and
  switches the checks off. The scheduler compares nilness, not just
  contents, so deleting the last site restarts the loop into the off state.
- **Persistence** — the metrics store keeps results in the `exitchecks`
  bucket; `GET /api/exit-checks?n=&outbound_id=` lists them newest-first,
  `POST /api/exit-checks/run` triggers a round on demand, and the web UI's
  Exit IP page renders latest-per-outbound, history, and the scheduler.
