# ADR 0004: Load-aware sticky routing (model-group load balancing)

Status: accepted
Date: 2026-12-17

## Context

`select_provider_order` is deterministic: priority, then cost (10% band →
latency tiebreak), then optional version fallback. Every concurrent request
piles onto the top-ranked healthy backend; the rest of the group sits idle
unless the primary fails (circuit breaker, 429 cooldown, rate-limit skip).
There is no utilization signal — an in-flight streaming request on a busy
backend is invisible to routing.

Deployments fronting a pool of N equivalent LLM machines (one omp session with
parallel subagents being the driving case) need:

1. A busy backend (many in-flight requests, e.g. long streams) is avoided by
   the next request.
2. The request lands on a free backend and **stays pinned there** for the
   conversation's lifetime (prompt-cache locality, consistent context).
3. The pin breaks **only when the pinned backend dies** (health gate), after
   which the conversation re-pins to a free backend automatically.

The existing prefix→provider sticky mechanism (`StickyCache`,
`promote_sticky_provider`, `record_sticky_success`) already provides (2) and
the unstick-on-death semantics: promotion skips entries whose provider is not
in the health-gated candidate list, and `repin` moves the pin on failover
success. What is missing is (1): a load-aware selection for the *initial* pin
(and for re-selection after death), and sticky consult/record enabled for
groups that opt into load balancing without turning on cache-aware routing.

## Decision

1. **Config.** `ModelGroup.load_balancing: { enabled: bool, weights: {provider: f64} }`
   (`#[serde(default, deny_unknown_fields)]`). `enabled` defaults false;
   `weights` maps provider names to relative capacity (default 1.0); values
   must be finite and > 0 (validated at load/PUT, `InvalidRequest`).
   Admin panel parity: the Model Groups page gets an enable checkbox and a
   weights JSON field per group card.

2. **Load signal = the live request registry.** `ActiveRequestRegistry`
   (already held by `AppState`) tracks every in-flight request with its
   current `provider` target, set at attempt start and cleared when the
   request completes — including streaming relays, which record success and
   deregister only when the stream ends. New helper
   `ActiveRequestRegistry::in_flight_by_provider() -> HashMap<String, usize>`
   (single pass). The `Router` receives the same `Arc` via
   `set_active_requests` (wired in `GatewayServer::new`); when unwired (tests,
   builders) the load map is empty and LB degrades to the existing
   priority/cost/latency order.

   *Known limitation (documented, accepted):* the target is set at attempt
   start, not at selection. Truly simultaneous first requests can therefore
   double-book within the select→attempt window. Sequential arrivals — the
   operational case (a session goes busy, the next request avoids it) — are
   exact. No reservation machinery is added; the window is milliseconds and
   the consequence is one extra request on a backend, not a stall.

3. **Selection.** In `resolve_routed_providers`, for a group with
   `load_balancing.enabled`:
   - Sticky promotion runs first (pin wins; a healthy pin is served even if
     busier than alternatives — this is requirement (2)). `promote_sticky_provider`
     now returns whether it promoted.
   - If no healthy pin was promoted, candidates are stable-sorted by
     `in_flight(provider) / weight` ascending. Ties keep the existing
     priority/cost/latency order, so equal-load backends still prefer cheaper
     and faster. The failover chain is the remainder of this order.
   - Groups without LB keep today's behavior exactly.

4. **Sticky gating.** The sticky cache is built when
   `cache_aware_routing.enabled || reasoning-conversation-affinity || any
   group has load_balancing.enabled`, with TTL `stickiness_ttl_seconds`
   (unchanged knob, default 300). `StickyCache` gains `set_ttl` so
   `/admin/config/reload` can re-derive it without a restart
   (`apply_runtime_config_update` → `Router::sync_sticky_cache_ttl`).
   Promote/record take an explicit per-group `sticky` flag (cache-aware or
   LB), so enabling LB on one group never silently makes another group's
   routing sticky, and reasoning-compat affinity attribution is unchanged.
   Pins refresh their TTL on every successful turn (`insert`/`repin`), so an
   actively-used conversation is pinned until death; a conversation idle
   longer than the TTL re-selects on its next turn (load-aware, likely the
   same backend if it is still the least loaded).

5. **Unchanged machinery.** Health pre-filters (circuit breaker, cooldown,
   deprecation, slots), rate-limit admission (the LB-selected candidate is
   index 0 and keeps the bounded `rate_limit_max_wait_ms` wait), failover
   loops, smart routing (the tier group clone carries the LB config, so
   distribution applies within tier ordering; overflow appends after), and
   the buffered/streaming split. `first_provider_for_model` (Codex detection)
   keeps the plain order — it identifies providers, it does not load them.

## Consequences

- N backends in an LB group share concurrent sessions proportionally to
  weight; each conversation pins to one backend and keeps its prompt cache.
- A dead backend drains: health gate removes it from candidates, the pin is
  not promoted, load-aware selection re-pins survivors' new conversations to
  free backends. Recovery does not pull conversations back (pin stays on the
  survivor until a failover re-pin) — deliberate: yanking live conversations
  back is a cache miss for no load benefit.
- Operators who want pure cost/priority ordering simply do not enable LB;
  behavior without the flag is byte-identical to before.

## Invariants and guard tests

Do not regress these.

| Invariant | Test |
|---|---|
| Busy backend (in-flight registered) is skipped by the next LB selection; free backend chosen | `load_balancing_selects_least_in_flight_provider` (router.rs) |
| Weight scales capacity: a 2×-weighted backend carries ~2× the in-flight before being avoided | `load_balancing_weight_scales_effective_load` (router.rs) |
| Healthy pin is served even when busier than alternatives (stuck until death) | `load_balancing_pin_wins_over_load_order` (router.rs) |
| Dead pin (breaker open) is not promoted; selection re-pins a free backend | `load_balancing_unsticks_only_when_pinned_provider_unhealthy` (router.rs) |
| Non-LB groups keep priority/cost/latency order and cache-aware stickiness unchanged | existing sticky/routing tests + `load_balancing_disabled_keeps_priority_order` |
| Invalid weights (≤ 0, NaN, infinite) rejected at validation | `load_balancing_validation_rejects_invalid_weights` |