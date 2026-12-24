# NoctiForge HTTP adapter

A standalone Rust adapter that exposes fixed, configured NoctiForge artifacts over
ordinary HTTP. It forwards invocations to **one private scheduler** via the upstream
`noctiforge-protocol` Git dependency, pinned in `Cargo.lock`. The HTTP listener
uses Hyper directly (HTTP/1.1), not an Axum router. It does not execute functions,
fetch artifacts, or let callers select a scheduler or digest.

## Build and run

Install Rust (edition 2024), a C linker, and `protoc`, then:

```sh
cargo build --locked
cp examples/adapter.toml /tmp/adapter.toml
# Edit /tmp/adapter.toml: set your private scheduler endpoint and artifact digest.
cargo run --locked -- --config /tmp/adapter.toml
```

On Nix, the development commands can be run without installing those tools:

```sh
nix shell nixpkgs#cargo nixpkgs#rustc nixpkgs#protobuf nixpkgs#stdenv.cc \
  --command cargo run --locked -- --config /tmp/adapter.toml
```

A reachable scheduler with a worker and the configured artifact is required for a
successful invocation. With the example's `POST /invoke` route:

```sh
curl --include --request POST \
  --data-binary @payload.bin \
  'http://127.0.0.1:8080/invoke?key=one&key=two'
```

`--config <path>` is required; there is no implicit configuration file. Missing,
unreadable, or invalid configuration exits unsuccessfully before listening. The
listener defaults to `127.0.0.1:8080`. `listen` accepts a numeric IP and port;
`scheduler_endpoint` is an absolute plaintext `http://host:port` gRPC endpoint.
Unknown configuration fields are rejected.

Each `[[routes]]` entry requires an explicit case-sensitive HTTP `method`, an
absolute `path` pattern, and an `artifact` in `sha256:<64 hex digits>` form. Use the
artifact's **manifest digest**, not its blob digest. The adapter sends the digest
as bare lowercase hex, matching upstream's digest representation. Different
methods may share a path.

### Invocation route patterns

A path can be literal (`/users/me`) or contain named, whole-segment captures:

```toml
[[routes]]
method = "GET"
path = "/users/{id}"
artifact = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
```

A capture matches exactly one **nonempty raw segment**. Names must start with an
ASCII letter or underscore, contain only ASCII letters, digits, or underscores,
and be unique within the pattern. Partial-segment captures and catch-all captures
are not supported. Query strings, fragments, malformed percent escapes, and
malformed capture definitions are rejected in configured paths.

For each method, literal segments outrank captures regardless of file order:
`/users/me` wins over `/users/{id}`. Overlapping patterns must have one consistent
literal-over-capture winner. Duplicate method/pattern pairs, equivalent capture
patterns (`/users/{id}` and `/users/{name}`), and crossing specificity
(`/users/{id}/posts` and `/users/me/{section}`) are rejected before listening.
Nonoverlapping patterns may share capture positions.

## Invocation contract

- Route selection uses the exact method and raw path, ignoring the query string.
  Trailing slashes and percent-encoded paths remain distinct. There are no
  implicit `HEAD` or `OPTIONS` handlers. Unknown paths return 404; an unconfigured
  method on a known path returns 405. Malformed path percent escapes return 400.
  Captures are percent-decoded exactly once, **after** matching. `%2F` stays inside
  its raw segment during selection, then becomes `/` in the capture's context
  value. `+` stays `+`. Captures must decode to valid UTF-8; otherwise return 400.
  Literals are never decoded for matching (`/users/%6De` does not match the literal
  `/users/me`, but can match `/users/{id}`).
- HTTP body bytes become invocation payload bytes without rewriting. The current
  body limit is 1 MiB.
- A fresh UUID is sent in `context.invocation_id`. The string context values
  `http.method`, `http.path`, and `http.query` describe the request. The query is
  raw (without `?`), preserving repeated keys and encoding; absent queries yield
  an empty string. Each named capture becomes a string value `http.path.<name>`;
  for example, `/users/caf%C3%A9` supplies `http.path.id = "café"` for the pattern
  above, while `http.path` retains the raw encoded path. Arbitrary headers,
  cookies, caller IDs, and identity are not forwarded.
- Successful output bytes are returned unchanged with HTTP 200,
  `Content-Type: application/octet-stream`, and `X-Invocation-Id`. Adapter errors
  also carry that header and a minimal JSON error; internal diagnostics are logged.

### Errors and correlation

Public errors use `Content-Type: application/json` and contain only a stable code,
for example `{"error":"service_unavailable"}`. The generated `X-Invocation-Id`
header is present on both successes and errors; it is never duplicated in the
error body. As required by HTTP, HEAD responses carry headers but no body.

| Cause | HTTP status | Public error code |
| --- | --- | --- |
| Malformed path encoding, invalid capture UTF-8, or malformed request body | 400 | `bad_request` |
| No matching invocation route path | 404 | `not_found` |
| No configured method for a matching path | 405 | `method_not_allowed` |
| Body exceeds the current 1 MiB limit | 413 | `payload_too_large` |
| Scheduler/worker gRPC `ResourceExhausted` | 429 | `resource_exhausted` |
| Unreachable scheduler or gRPC `Unavailable` | 503 | `service_unavailable` |
| Upstream gRPC `DeadlineExceeded` | 504 | `gateway_timeout` |
| Function `Problem`, missing result, or any other gRPC failure | 500 | `internal_error` |

A backend `NotFound` or `InvalidArgument` is an internal invocation failure, not a
public routing/client error. Private gRPC messages/details, function problem
fields, and stack traces never appear in public error bodies.

Detailed failure causes go to **stderr**, correlated with the generated ID:

```text
invocation <generated UUID>: status=429 error=resource_exhausted cause=Status { ... }
```

Keep these logs private: function problem details and upstream diagnostics may be
sensitive. Diagnostic values are debug-escaped so embedded newlines stay on the
same log line. The adapter does not log request headers, cookies, or payloads.
Caller identity headers are not trusted, and a caller-supplied invocation ID is
ignored.
Routing failure logs include the request method and raw path, but not the query.
All application errors use the same response/logging helper, including routing
and body failures, so future limits can retain this contract.

**Security:** Anyone who can reach the HTTP listener can invoke configured routes.
Authentication, TLS termination, rate limiting, and CORS are not built in. Use a
reverse proxy where those protections are needed. Never expose the scheduler's
unauthenticated gRPC listener publicly. See the [public-boundary ADR](docs/adr/0001-public-http-boundary.md).

This implements literal and parameterized invocation routing and safe,
correlated errors from the [adapter design](docs/http-adapter.md). Configurable
body/timeout limits, hot reload, and reproducible Nix packaging are separate
follow-up tickets. An upstream deadline can already produce 504; the adapter does
not yet impose its own configurable invocation timeout.
Configuration is currently read only at startup; restart after edits.

## Tests

```sh
cargo check --locked --all-targets
cargo test --locked
```

Integration tests launch the compiled CLI with temporary TOML, make real HTTP
requests, and capture invocations using a local fake scheduler implementing the
real upstream protocol. Failure cases also capture stderr to verify private
causes are correlated with the public response ID, never leaked in public JSON.
No running NoctiForge cluster is needed for tests. The default-listener test
requires local port 8080 to be available.
