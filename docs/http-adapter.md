# HTTP adapter design

The adapter exposes selected NoctiForge artifacts over HTTP and forwards each invocation to one configured scheduler. It does not execute functions or fetch artifacts. It uses NoctiForge's existing `SchedulerService/Invoke` protocol through the upstream `noctiforge-protocol` crate, with its Git dependency resolved in `Cargo.lock`.

## Configuration and deployment

The process requires an explicit TOML configuration path (`--config <path>`). The configuration sets one invocation HTTP listener, one loopback management listener, one scheduler gRPC endpoint, request limits, and an array of invocation routes. A route has a method, path pattern, and fixed artifact digest:

```toml
listen = "127.0.0.1:8080"
health_listen = "127.0.0.1:51054"
scheduler_endpoint = "http://127.0.0.1:50051"

[[routes]]
path = "/api/users/{id}"
method = "GET"
artifact = "sha256:<digest>"
# Optional, additive, exact names for this invocation route only.
custom_allow_headers = ["x-client-format"]
```

The invocation listener defaults to `127.0.0.1:8080`. The independent management listener defaults to `127.0.0.1:51054`; `health_listen` accepts only IPv4/IPv6 loopback socket addresses, including port `0` for ephemeral allocation. Failure to bind either listener prevents startup. See [operational probes and diagnostics](observability.md) for the management contract. The default maximum request body is 1 MiB and the default request timeout is 30 seconds. Configure them with the positive-integer top-level TOML settings `max_body_bytes` (default `1048576`) and `request_timeout_ms` (default `30000`). The positive-integer top-level setting `shutdown_grace_period_ms` defaults to `30000` (30 seconds) and bounds shutdown as described below. Place these settings before any `[[routes]]` entries. The body limit is inclusive and enforced on streamed payload bytes, independent of transfer framing. The timeout begins when the parsed HTTP request reaches the handler and covers routing, body reading, and scheduler invocation with one shared budget; it excludes connection setup, header parsing, and response transmission. Timing out drops the pending invocation future but does not guarantee worker-side cancellation. The scheduler endpoint is not exposed as part of the public HTTP listener.

The locked Nix flake exposes `packages.<system>.default` (also `noctiforge-http`) and `apps.<system>.default` on x86_64-linux and aarch64-linux. Build with `nix build .#` or run `nix run .# -- --config /etc/noctiforge-http/adapter.toml`. Downstream flakes consume `adapter.packages.${system}.default`; their lockfiles pin the adapter revision. Nixpkgs pins Rust/protoc and Crane vendors the Cargo-locked upstream Git protocol dependency, preserving its unchanged workspace proto files and adjusting only vendored build paths. Package the executable, not deployment configuration: keep runtime TOML outside the Nix store for atomic replacements. See [build, consumption, and CI commands](../README.md#nix). CI builds the default package, verifies the CLI, runs the flake app with temporary TOML and real HTTP requests, and builds through a separate consuming flake.

Validate the complete file at startup; exit unsuccessfully if it is unreadable or invalid. Signal-handler setup failures are also startup errors, before readiness. Poll the configured path's contents every 100 ms, including atomic file replacement by CI/CD. On a valid change, atomically replace one immutable snapshot containing the routes/digests and header policies, scheduler connection, request-body/timeout limits, and shutdown grace period. New requests on existing keep-alive connections also select the current snapshot. On an unreadable or invalid replacement, emit a safe structured rejection category and keep the last valid configuration; try again on a subsequent change, including restoration after file removal. Unchanged contents/read errors do not repeatedly log. An in-flight request retains its original snapshot for body reading and invocation, not merely its selected route and digest. Both listeners remain bound at their startup addresses: reject a replacement that changes `listen` or `health_listen` in full with a safe restart-required category. Each published snapshot has a configuration generation, starting at 1 and incrementing on successful replacement only; an invocation keeps its captured generation and selected route index across reload.

Routes match only their configured HTTP method. A missing path returns 404; an existing path with an unconfigured method returns 405. There is no implicit `HEAD` or `OPTIONS` handler. A query string does not affect route selection, and a trailing slash distinguishes two paths. Within each method, literal path segments take priority over captures regardless of file order. Overlapping patterns need one consistent literal-over-capture winner; reject equivalent capture patterns such as `/users/{id}` and `/users/{name}`, and crossing specificity such as `/users/{id}/posts` and `/users/me/{section}`. Nonoverlapping patterns may share capture positions.

Captures occupy a whole segment and match one nonempty raw segment. Names start with an ASCII letter or underscore, contain only ASCII letters, digits, or underscores, and are unique within a pattern. Partial-segment and catch-all captures are not supported. Reject malformed path percent encoding. An encoded slash must not change path segmentation; captured values are percent-decoded exactly once after route matching, preserving literal `+` characters. Capture values must decode to valid UTF-8 for string invocation context; otherwise return 400. Literal segments match the raw encoded spelling and are not decoded.

## Shutdown contract

On Unix, the first `SIGINT` or `SIGTERM` starts shutdown; on non-Unix platforms, Ctrl-C starts shutdown. At that boundary, revoke readiness before draining, stop the invocation listener and admission of requests to the handler. Keep management probes available during drain where possible: `/readyz` returns 503 while `/healthz` remains live. Capture `shutdown_grace_period_ms` from the currently published configuration exactly once and establish one absolute deadline. Stop hot reload and discard any unpublished replacement candidates; later configuration changes cannot extend or shorten this shutdown.

A request is admitted only once it has entered the handler, not when its TCP connection was accepted. Admitted requests may finish body reading, scheduler invocation, and response transmission, subject to the shutdown deadline. Their existing snapshot and `request_timeout_ms` budget remain unchanged: the request timeout still excludes response transmission, but the shutdown deadline does not. Shutdown grants no fresh request-timeout budget. Partial headers, new requests on keep-alive connections, and pipelined requests that have not entered the handler are closed without invoking the scheduler. No particular HTTP shutdown error response is promised; a client may only observe a closed connection.

The single absolute grace deadline bounds the entire shutdown, including request draining, response transmission, cancellation/cleanup of local work, and runtime teardown. It is not a separate allowance for each phase. When the deadline expires, or a second shutdown signal arrives, force-close connections and cancel local tasks. A clean drain awaits all connection tasks and the cancelled reload watcher within that same bound. Forced shutdown requests task cancellation and reaps ready completions without waiting for remaining task destructors. Already-running blocking configuration validation or filesystem work cannot be interrupted and may be abandoned at process exit; it must not prolong runtime teardown beyond the deadline. This hard bound is subject to normal OS scheduling, not a real-time guarantee.

Both a clean drain and a forced shutdown exit successfully; forced shutdown emits best-effort warnings. Runtime diagnostics use a bounded, nonblocking queue and may be dropped when stderr is backpressured. A clean drain attempts to flush diagnostics only within the same deadline; forced exit never waits for their delivery. Cancelling a local scheduler-invocation future or closing its connection does not guarantee cancellation of remote scheduler/worker execution.

## Invocation contract

Forward the HTTP request body unchanged as invocation payload bytes. Create a fresh `context.invocation_id` for each request; do not trust a caller-provided ID. Put the following strings in `invocation.context.values` (not merely in gRPC transport metadata, which the worker does not expose to the guest):

- `http.method`: request method
- `http.path`: request path
- `http.query`: raw query string, preserving repeated query parameters
- `http.path.<name>`: decoded value of each named path capture

### Optional request-header extension

Forward only the five default headers `content-type`, `accept`, `accept-language`, `content-language`, and `content-encoding`, plus names explicitly added by the **selected invocation route's** `custom_allow_headers`. Omitted or empty custom arrays add nothing; they never replace defaults or affect another invocation route. Names use HTTP header-name syntax, are matched case-insensitively, normalized to lowercase, and deduplicated including overlap with defaults. Malformed names and wildcard syntax are configuration errors: only exact names are supported. These settings are validated at startup and follow the same atomic reload, last-valid-configuration, and in-flight snapshot semantics as routes and limits.

When at least one value survives filtering, set `invocation.context.values["http.headers"]` to **compact JSON text**. The decoded object maps lowercase names to nonempty arrays of strings, for example:

```json
{"accept":["application/json, text/plain;q=0.5","text/example"],"content-type":["application/json; charset=utf-8"],"x-client-format":["{\"format\":1}"]}
```

This is one string in the existing generic string context, not a protocol/schema change, typed HTTP context, or gRPC transport metadata. The exact key is `http.headers`, with no version suffix. Omit it entirely if no values survive; do not emit `{}` or empty arrays. Older consumers may ignore this optional entry. Future incompatible shape changes require an explicit compatibility decision rather than silently redefining this key.

Preserve each parsed HTTP field value as text, including media-type parameters, commas, and JSON-looking strings; do not parse, split, combine, deduplicate, or semantically interpret values. Preserve repeated occurrences in received order. JSON escaping does not change the decoded string. Valid text means valid UTF-8 bytes, without replacement or lossy conversion, not merely ASCII. Forwarding `content-encoding` does not decompress the unchanged body; forwarding `accept` does not implement response negotiation.

Everything outside the effective allowlist is excluded. In particular, credentials (`authorization`, cookies, API keys), caller identity/proxy headers, request IDs, tracing/baggage, and conditional/range headers are **excluded by default**. An operator can deliberately opt in an exact eligible name per invocation route, for example `custom_allow_headers = ["authorization", "x-client-format"]`. This exposes potentially sensitive, **untrusted** caller metadata to that function. It is not authentication, verified provenance, or a trusted-proxy mechanism. Forwarding a caller ID never replaces the adapter-generated invocation ID. Protect configuration write access and only expose metadata the selected function needs.

Custom configuration cannot enable these transport/framing fields; naming any of them (in any case) rejects the configuration:

- `connection`, `keep-alive`, `proxy-connection`
- `proxy-authenticate`, `proxy-authorization`
- `te`, `trailer`, `transfer-encoding`, `upgrade`, `content-length`

Also exclude every field nominated by the request's `Connection` options, matching case-insensitively across repeated fields and comma-separated options. This takes precedence over default and custom allowlists. Connection-specific fields never become application context. Excluded headers are neither copied into payload nor forwarded as gRPC transport metadata. The gRPC client still supplies its own independent transport fields.

Default and custom headers share fixed, inclusive limits: **16 values per header** and **8,192 UTF-8 bytes for the entire serialized JSON string**, including punctuation and escaping but excluding the context key and enclosing protocol serialization. Deterministic compact serialization makes accounting reproducible; JSON key ordering is not a consumer contract. Only values eligible after exclusions are validated and counted. Non-text, repeated, or large excluded values do not fail this forwarding validation; HTTP server parser limits still apply independently.

Validate before scheduler dispatch. Reject invalid UTF-8 in an eligible value with HTTP 400 and `{"error":"bad_request"}`. Reject either forwarding-limit violation with HTTP 431 and `{"error":"request_header_fields_too_large"}`. Never truncate or silently drop eligible metadata. These failures use the same minimal JSON error contract and fresh adapter-generated `X-Invocation-Id`, without invoking the scheduler. Adapter header-validation diagnostics contain no submitted header values or header-map/request debug dumps. Payload bytes, method/path/query/captures, artifact selection, and response behavior remain unchanged.

### Response contract

Successful function output is returned as HTTP 200 with its bytes unchanged and `Content-Type: application/octet-stream`. Return `X-Invocation-Id` on **every** HTTP response, including adapter-generated errors; do not duplicate it in the body. Public adapter errors have a stable, minimal JSON body such as `{"error":"service_unavailable"}`. In particular, map an unavailable scheduler/worker to 503, exhausted capacity to 429, timeout to 504, oversized body to 413, and a function-level `Problem` to a generic 500. Emit only safe diagnostic categories correlated by Invocation ID; do not expose stack traces or function `Problem.details` to callers or system diagnostics. Successful and failed invocation observations use the [structured diagnostics contract](observability.md); raw upstream errors and Problem contents are never a diagnostic escape hatch.

## Public boundary and deferred work

Anyone who can reach the HTTP listener can invoke configured routes. The first version does not implement authentication, TLS termination, rate limiting, or CORS; deployments can use a reverse proxy for those protections and for cross-origin browser clients. Keep the scheduler's unauthenticated gRPC endpoint on a private network. Do not mistake an unverified request header for a trusted user ID.

Custom function-selected response status and headers require an upstream protocol/SDK change: [NoctiForge #19](https://github.com/ow1lab/NoctiForge/issues/19). Function-selected content types are tracked in [noctiforge-http #2](https://github.com/ow1lab/noctiforge-http/issues/2). Built-in CORS and browser preflight handling, including exposure of `X-Invocation-Id` to cross-origin JavaScript, are tracked in [noctiforge-http #3](https://github.com/ow1lab/noctiforge-http/issues/3).
