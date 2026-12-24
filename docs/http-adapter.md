# HTTP adapter design

The adapter exposes selected NoctiForge artifacts over HTTP and forwards each invocation to one configured scheduler. It does not execute functions or fetch artifacts. It uses NoctiForge's existing `SchedulerService/Invoke` protocol through the upstream `noctiforge-protocol` crate, with its Git dependency resolved in `Cargo.lock`.

## Configuration and deployment

The process requires an explicit TOML configuration path (`--config <path>`). The configuration sets one HTTP listener, one scheduler gRPC endpoint, request limits, and an array of invocation routes. A route has a method, path pattern, and fixed artifact digest:

```toml
[[routes]]
path = "/api/users/{id}"
method = "GET"
artifact = "sha256:<digest>"
```

The listener defaults to loopback. The default maximum request body is 1 MiB and the default request timeout is 30 seconds. Configure them with the positive-integer top-level TOML settings `max_body_bytes` (default `1048576`) and `request_timeout_ms` (default `30000`). The body limit is inclusive and enforced on streamed payload bytes, independent of transfer framing. The timeout begins when the parsed HTTP request reaches the handler and covers routing, body reading, and scheduler invocation with one shared budget; it excludes connection setup, header parsing, and response transmission. Timing out drops the pending invocation future but does not guarantee worker-side cancellation. The scheduler endpoint is not exposed as part of the public HTTP listener.

The locked Nix flake exposes `packages.<system>.default` (also `noctiforge-http`) and `apps.<system>.default` on x86_64-linux and aarch64-linux. Build with `nix build .#` or run `nix run .# -- --config /etc/noctiforge-http/adapter.toml`. Downstream flakes consume `adapter.packages.${system}.default`; their lockfiles pin the adapter revision. Nixpkgs pins Rust/protoc and Crane vendors the Cargo-locked upstream Git protocol dependency, preserving its unchanged workspace proto files and adjusting only vendored build paths. Package the executable, not deployment configuration: keep runtime TOML outside the Nix store for atomic replacements. See [build, consumption, and CI commands](../README.md#nix). CI builds the default package, verifies the CLI, runs the flake app with temporary TOML and real HTTP requests, and builds through a separate consuming flake.

Validate the complete file at startup; exit unsuccessfully if it is unreadable or invalid. Poll the configured path's contents every 100 ms, including atomic file replacement by CI/CD. On a valid change, atomically replace one immutable snapshot containing the routes/digests, scheduler connection, and request-body/timeout limits. New requests on existing keep-alive connections also select the current snapshot. On an unreadable or invalid replacement, log the error and keep the last valid configuration; try again on a subsequent change, including restoration after file removal. Unchanged contents/read errors do not repeatedly log. An in-flight request retains its original snapshot for body reading and invocation, not merely its selected route and digest. The listener remains bound at its startup address: reject a replacement that changes `listen` in full with a restart-required diagnostic.

Routes match only their configured HTTP method. A missing path returns 404; an existing path with an unconfigured method returns 405. There is no implicit `HEAD` or `OPTIONS` handler. A query string does not affect route selection, and a trailing slash distinguishes two paths. Within each method, literal path segments take priority over captures regardless of file order. Overlapping patterns need one consistent literal-over-capture winner; reject equivalent capture patterns such as `/users/{id}` and `/users/{name}`, and crossing specificity such as `/users/{id}/posts` and `/users/me/{section}`. Nonoverlapping patterns may share capture positions.

Captures occupy a whole segment and match one nonempty raw segment. Names start with an ASCII letter or underscore, contain only ASCII letters, digits, or underscores, and are unique within a pattern. Partial-segment and catch-all captures are not supported. Reject malformed path percent encoding. An encoded slash must not change path segmentation; captured values are percent-decoded exactly once after route matching, preserving literal `+` characters. Capture values must decode to valid UTF-8 for string invocation context; otherwise return 400. Literal segments match the raw encoded spelling and are not decoded.

## Invocation contract

Forward the HTTP request body unchanged as invocation payload bytes. Create a fresh `context.invocation_id` for each request; do not trust a caller-provided ID. Put the following strings in `invocation.context.values` (not merely in gRPC transport metadata, which the worker does not expose to the guest):

- `http.method`: request method
- `http.path`: request path
- `http.query`: raw query string, preserving repeated query parameters
- `http.path.<name>`: decoded value of each named path capture

Do not forward arbitrary headers, cookies, or caller-provided identity to the function in the first version. The SDK can define higher-level HTTP accessors over this context contract later.

Successful function output is returned as HTTP 200 with its bytes unchanged and `Content-Type: application/octet-stream`. Return `X-Invocation-Id` on **every** HTTP response, including adapter-generated errors; do not duplicate it in the body. Public adapter errors have a stable, minimal JSON body such as `{"error":"service_unavailable"}`. In particular, map an unavailable scheduler/worker to 503, exhausted capacity to 429, timeout to 504, oversized body to 413, and a function-level `Problem` to a generic 500. Keep diagnostic details in logs correlated by invocation ID; do not expose stack traces or function `Problem.details` to callers.

## Public boundary and deferred work

Anyone who can reach the HTTP listener can invoke configured routes. The first version does not implement authentication, TLS termination, rate limiting, or CORS; deployments can use a reverse proxy for those protections and for cross-origin browser clients. Keep the scheduler's unauthenticated gRPC endpoint on a private network. Do not mistake an unverified request header for a trusted user ID.

Custom function-selected response status and headers require an upstream protocol/SDK change: [NoctiForge #19](https://github.com/ow1lab/NoctiForge/issues/19). Function-selected content types are tracked in [noctiforge-http #2](https://github.com/ow1lab/noctiforge-http/issues/2). Built-in CORS and browser preflight handling, including exposure of `X-Invocation-Id` to cross-origin JavaScript, are tracked in [noctiforge-http #3](https://github.com/ow1lab/noctiforge-http/issues/3).
