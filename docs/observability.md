# HTTP adapter observability

The adapter owns HTTP adaptation and diagnostics. It calls the scheduler protocol; it does not execute functions, resolve artifacts, inspect Worker capacity, or duplicate guest logs. The public invocation/private scheduler boundary in [ADR 0001](adr/0001-public-http-boundary.md) is unchanged.

## Operational probes

Configure `health_listen` as a top-level TOML socket address, before `[[routes]]`. Its default is `127.0.0.1:51054`. Only IPv4/IPv6 loopback is allowed; port `0` selects an ephemeral port. The management listener is independent of the invocation listener, so public invocation routes named `/healthz` or `/readyz` are neither reserved nor shadowed. Both listeners must bind successfully before startup completes. Changing either configured listener address requires restart; reload rejects such a change and retains the current configuration.

| Management request | Status | Body |
| --- | --- | --- |
| `GET /healthz` | 200 | `ok\n` |
| `GET /readyz`, initialized and accepting invocations | 200 | `ready\n` |
| `GET /readyz`, not accepting invocations | 503 | `not ready\n` |
| Known path with another method, including `HEAD` | 405 | Static safe response |
| Unknown or query-bearing request target | 404 | Static safe response |

Responses are small plain text. Probes do not consume request bodies, dispatch invocations, reserve Worker capacity, fetch/publish artifacts, or contact the scheduler. Handling is bounded independently of invocation limits: at most 64 concurrent connections, 32 headers, an 8 KiB parser buffer, a two-second absolute per-connection deadline including response writes, and no keepalive.

### Readiness is adapter-local

Readiness promises that a valid configuration and invocation listener are initialized and the adapter is accepting invocations. It **does not promise scheduler reachability or dispatch readiness**. An unavailable scheduler, a scheduler with no live Workers, and saturated Workers do not make the adapter unready or dead. Those conditions are observed through invocation outcomes and deployment-owned dependency monitoring. There is no dependency-check timeout, cache, or implicit cross-service health protocol.

A failed reload leaves readiness unchanged while the last valid snapshot remains usable. Shutdown atomically stops admission and revokes readiness before invocation draining. Management probes remain available during drain where possible: readiness is 503, liveness stays 200. Probe cleanup shares the original absolute shutdown deadline rather than adding another drain allowance. Startup failures terminate the process; the management listener is not an alternate partially initialized serving mode.

Remote status pages must use local agents or secured deployment-side proxies. Do not expose Core's loopback management listeners or the private scheduler protocol to make monitoring easier.

## Structured system diagnostics

The adapter emits one JSON-lines stream to stderr, with independent trusted `component="gateway"` and `log_kind="system"` fields. Common fields include numeric Unix `timestamp_ms`, uppercase `level`, a static `event`, and a process `run_id`. The run ID distinguishes process launches; it is not an invocation Trace ID.

Every invocation gets a fresh gateway-generated UUID v4. The same canonical ID appears in `Context.invocation_id`, the HTTP `x-invocation-id` response header, and every applicable gateway invocation record. Caller-provided IDs never replace it. Startup, reload, and shutdown events do not manufacture Invocation IDs.

Invocation records contain, as applicable:

- `invocation_id` and captured `config_generation`;
- selected `route_index`, the zero-based original TOML route ordinal, and normalized artifact `digest`;
- terminal `operation`, integer `duration_ms`, and `outcome`;
- observed `http_status`, a static safe `failure_category`, and gRPC code when applicable.

The startup snapshot has generation 1. Only a successfully published replacement increments generation; rejected and unchanged contents do not. Changed contents that validate and publish consume a generation even if semantically equivalent. In-flight invocations retain their captured generation and route reference. Generation plus route index identifies an invocation route only within its process run; it is not a stable route name across restarts or reordered configuration. Unknown fields such as selected Worker identity are omitted rather than fabricated. Worker selection is correlated through Core records using the Invocation ID.

Invocation observations consist of a start record, dispatch-start when dispatch actually occurs, and one terminal observation. Routing, header, and body failures use safe terminal categories. Terminal outcomes are `success`, `function_problem`, `failure`, `deadline`, and `observation_abandoned`.

### Observation is not remote cancellation

A terminal gateway event describes what its handler observed. Producing an HTTP response does not prove delivery to the client. A deadline or dropped handler does not prove that the scheduler or Worker stopped, that the function never ran, or that its side effects were undone. Report abandoned observation honestly; do not invent cancellation evidence. Dispatch remains single-attempt, with no automatic invocation retry.

### Privacy and trust

System diagnostics exclude request/response payloads, headers, context maps, raw paths/query/captures, credentials, raw configuration, function Problem details, and arbitrary upstream/Debug/error-chain text. Route patterns are not diagnostic identifiers. Reload and startup errors use safe static categories, not validator chains or filenames. Bound listener addresses in startup events are parsed socket addresses, not raw configured URLs.

Guest-controlled content cannot supply trusted record fields. The adapter does not execute guest code or relay guest logs; guest text remains data classified by its emitting runtime. Forwarding permitted request metadata to the function, as described in the [HTTP contract](http-adapter.md), does not permit copying it into system diagnostics.

### Backpressure and startup

Diagnostics retain the bounded 256-entry nonblocking queue and an independent one-entry startup lane. The first structured startup record reports actual bound invocation and management addresses, supporting ephemeral-port discovery without legacy text parsing. Producers do not wait for stderr progress. Records have a fixed size bound; full queues drop events rather than blocking requests, reload, or shutdown. Delivery is best effort, not a durable audit trail, and terminal observations may be lost under overload or process failure.

Clean shutdown attempts a flush only inside the original absolute deadline. Forced shutdown never waits for sink delivery. Startup failures are safe structured diagnostics as well; callers must not depend on raw error text.

## Test and qualification ownership

This repository tests the HTTP boundary against a fake scheduler. Its integration tests cover generated IDs, success and failure JSON, privacy sentinels, selected-route references, deadlines and interrupted observation, reload snapshots, local probe semantics, and stalled-stderr/bounded-shutdown behavior. Run local validation with:

```sh
nix develop -c cargo test --locked
nix develop -c cargo clippy --locked --all-targets -- -D warnings
nix develop -c cargo fmt --check
```

Real gateway → scheduler → Worker → artifact qualification belongs to [`noctiforge-e2e` issue #7](https://github.com/ow1lab/noctiforge-e2e/issues/7), not to a real-stack runner or Core build dependency in this repository. That issue carries the cold remote-cache-miss, warm/local-without-remote-access, safe failure, cross-process correlation, and reproducible revision/evidence requirements from [HTTP #21](https://github.com/ow1lab/noctiforge-http/issues/21) and [Core #24](https://github.com/ow1lab/NoctiForge/issues/24).

**Real-stack qualification is pending.** Local fake-scheduler tests and Core-only tests do not satisfy that acceptance criterion. The E2E evidence must identify exact rebuilt gateway/Core/SDK/harness revisions, the gateway's separately Cargo-locked protocol revision, guest hash/digest, reproducible commands, and captured HTTP/JSON results. At handoff the protocol lock resolves to Core `b69ed5fae38673b8f3da31a2f52372862a85d373`; inspect `Cargo.lock` for the revision actually under test. Core PR #42 was open at handoff: recheck its final merged/tested revision rather than calling an unmerged head released. No real-stack tested revision is claimed here.
