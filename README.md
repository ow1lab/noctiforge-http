# NoctiForge HTTP adapter

A standalone Rust adapter that exposes fixed, configured NoctiForge artifacts over
ordinary HTTP. It forwards invocations to **one private scheduler** via the upstream
`noctiforge-protocol` Git dependency, pinned in `Cargo.lock`. The HTTP listener
uses Hyper directly (HTTP/1.1), not an Axum router. It does not execute functions,
fetch artifacts, or let callers select a scheduler or digest.

## Build and run

### Nix

The locked flake supports **x86_64-linux** and **aarch64-linux**. Enable Nix's
`nix-command` and `flakes` experimental features, then run from this checkout:

```sh
nix build .# --no-update-lock-file
cp examples/adapter.toml /tmp/adapter.toml
# Edit the file: set your private scheduler endpoint and artifact manifest digest.
./result/bin/noctiforge-http --config /tmp/adapter.toml
# Or run the default flake app:
nix run .# --no-update-lock-file -- --config /tmp/adapter.toml
```

Both `packages.<system>.default` and `packages.<system>.noctiforge-http` expose the
adapter CLI; `apps.<system>.default` runs it. The package installs the executable,
not deployment-specific TOML. Keep the runtime file outside the Nix store (for
example `/etc/noctiforge-http/adapter.toml`) so CI/CD can atomically replace it
without rebuilding the package. Protect configuration write access and logs.

`flake.lock` pins Nixpkgs (including Rust and `protoc`) and Crane. Crane vendors
registry dependencies and the Git protocol revision resolved in `Cargo.lock`.
The protocol build expects workspace-level proto files; the vendor hook copies
those unchanged files from **that same locked checkout**, then changes only
build-script filesystem paths. There is no separate or divergent schema.

To run without a local checkout, use
`nix run github:ow1lab/noctiforge-http -- --config /etc/noctiforge-http/adapter.toml`.
Pin the adapter's Git revision in that URL, or consume it through a downstream
lockfile, when you need a fixed adapter version as well as locked dependencies.

#### Consume from another flake

```nix
{
  inputs.adapter.url = "github:ow1lab/noctiforge-http";

  outputs = { adapter, ... }: {
    packages.x86_64-linux.default = adapter.packages.x86_64-linux.default;
  };
}
```

Run `nix flake lock` in the consuming project and commit its `flake.lock`, then
`nix build` or `nix run .# -- --config /etc/noctiforge-http/adapter.toml`.
Use `aarch64-linux` instead on ARM64 Linux. An existing deployment flake can also
use `adapter.packages.${system}.default` in its package list or service command;
pass the deployment's config path as a runtime argument, not a build input.

The listener defaults to loopback. Binding it publicly is intentionally
**unauthenticated**: anyone who can reach it can invoke configured invocation
routes. Keep the scheduler's gRPC listener on a private network. Use a reverse
proxy for authentication, TLS, rate limiting, or CORS; Nix packaging does not add
these protections. See the [public-boundary ADR](docs/adr/0001-public-http-boundary.md).

### Cargo

Install Rust (edition 2024), a C linker, and `protoc`, then:

```sh
cargo build --locked
cp examples/adapter.toml /tmp/adapter.toml
# Edit /tmp/adapter.toml: set your private scheduler endpoint and artifact digest.
cargo run --locked -- --config /tmp/adapter.toml
```

For locked development tools, run `nix develop` before the Cargo commands. The
shell also includes Python, jq, ShellCheck, and nixfmt for the packaging checks.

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
Unknown configuration fields are rejected. A separate loopback-only management
listener defaults to `127.0.0.1:51054`; set top-level `health_listen` to change it
(or use port `0` for an ephemeral port). Both listeners must bind successfully.

Each `[[routes]]` entry requires an explicit case-sensitive HTTP `method`, an
absolute `path` pattern, and an `artifact` in `sha256:<64 hex digits>` form. Use the
artifact's **manifest digest**, not its blob digest. The adapter sends the digest
as bare lowercase hex, matching upstream's digest representation. Different
methods may share a path. Optional per-invocation-route `custom_allow_headers`
adds exact request-header names to the safe defaults; see
[header forwarding](#request-header-forwarding).

### Configuration reload

The adapter polls the explicitly configured path's contents every 100 ms. It
follows the path rather than a previously opened file, so atomic replacement,
removal/recreation, and temporary read failures do not detach the watcher.
Relative `--config` paths are anchored to the startup working directory.

Deploy a complete file by writing a replacement **on the same filesystem**, then
renaming it over the configured path:

```sh
# The running CLI was started with --config /path/to/adapter.toml
cp deployment.toml /path/to/adapter.toml.next
mv /path/to/adapter.toml.next /path/to/adapter.toml
```

A changed file is parsed and its complete invocation route table, scheduler
endpoint, and limits validated before activation. Valid routes, artifact digests,
scheduler connection, per-invocation-route header policies, request limits, and
shutdown grace period are published as one immutable snapshot. New requests,
including requests on existing keep-alive connections, use the new snapshot. An
in-flight request retains its original route, digest, scheduler, body/timeout
budget, and header policy until it finishes.

Invalid TOML, ambiguous routes, invalid settings, and missing/unreadable files
produce a safe structured stderr diagnostic while the last valid snapshot keeps
serving. The watcher remains eligible for subsequent changes, including restoration
of identical known-good bytes after a read failure. Unchanged contents/read errors
are not repeatedly logged. Reload diagnostics contain static categories, not raw
configuration, filenames, or error chains. Scheduler connectivity is not a
configuration-validation check: a valid
new endpoint activates even if it is temporarily unavailable, then invocations
return the normal safe 503 error.

`listen` and `health_listen` are fixed for the process. A replacement that changes
either is rejected in full with a restart-required diagnostic; restart the CLI to
move a listener. Other changes do not require a restart. Prefer atomic replacement to avoid
publishing a valid but unintended intermediate file during an in-place edit.

### Shutdown

The positive-integer top-level TOML setting `shutdown_grace_period_ms` defaults
to `30000` (30 seconds) and reloads atomically with the other settings. Place it
before any `[[routes]]` entries. Zero, negative, non-integer, and out-of-range
values reject startup or the entire replacement configuration.

The first `SIGINT` or `SIGTERM` on Unix (Ctrl-C on non-Unix platforms) stops the
listener and handler admission, captures the currently published shutdown grace
period once, and stops hot reload, discarding unpublished candidates. Only
requests that have entered the handler may finish body reading, invocation, and
response transmission. Their original request timeout is unchanged; shutdown
does not reset it. Partial headers and unadmitted keep-alive or pipelined requests
are closed without invocation, with no promised HTTP shutdown error response.

One absolute deadline covers the entire shutdown, including response
transmission, local cleanup, and runtime teardown. Deadline expiry or a second
shutdown signal force-closes connections and cancels local tasks. Cooperative
reload work is cancelled and its watcher awaited on a clean drain, together with
connection tasks. Forced shutdown requests cancellation and reaps ready task
completions without waiting for remaining task destructors. Already-running
blocking validation or filesystem work cannot be interrupted and may be abandoned
at process exit rather than prolonging runtime teardown. The bound is subject to
normal OS scheduling, not a real-time guarantee. Both clean and forced shutdown
exit successfully, with best-effort warnings on forced shutdown. Runtime diagnostics
use a bounded, nonblocking queue: a slow stderr sink can cause messages to be
dropped, and forced exit never waits for their delivery. A clean drain attempts to
flush diagnostics only within the same shutdown deadline. Local cancellation does
not guarantee remote scheduler/worker cancellation. Signal-handler setup failures
are startup errors before readiness. See the
[full shutdown contract](docs/http-adapter.md#shutdown-contract).

### Request limits

Optional top-level TOML settings (place them before any `[[routes]]` entries):

| Setting | Default | Meaning |
| --- | --- | --- |
| `max_body_bytes` | `1048576` (1 MiB) | Maximum HTTP request body bytes, inclusive |
| `request_timeout_ms` | `30000` (30 seconds) | Shared body-reading and scheduler-invocation budget, in milliseconds |

Both must be positive integers; zero, negative, non-integer, and out-of-range
values fail startup validation. For example, to allow a 2 MiB body and 45 seconds:

```toml
max_body_bytes = 2097152
request_timeout_ms = 45000
```

The body limit counts payload bytes, not chunked-transfer framing, and is enforced
while reading, even without `Content-Length`. Oversized bodies return 413 without
invoking the scheduler. Allowed body bytes are never rewritten.

The timeout starts when the parsed HTTP request reaches the handler and covers
routing, body reading, and waiting for the scheduler together. Reading the body
does **not** reset the scheduler's budget. A stalled upload or invocation returns
504 with the same safe error/ID contract. Connection setup, header parsing, and
sending the response to a slow client are outside this handler timeout.

On timeout the pending invocation future is dropped; this is not a guarantee of
worker-side execution cancellation. Scheduler/worker deadlines and gRPC message
limits still apply independently when adapter limits are raised.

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
- HTTP body bytes become invocation payload bytes without rewriting. The body
  limit is configured by `max_body_bytes` and defaults to 1 MiB.
- A fresh UUID is sent in `context.invocation_id`. The string context values
  `http.method`, `http.path`, and `http.query` describe the request. The query is
  raw (without `?`), preserving repeated keys and encoding; absent queries yield
  an empty string. Each named capture becomes a string value `http.path.<name>`;
  for example, `/users/caf%C3%A9` supplies `http.path.id = "café"` for the pattern
  above, while `http.path` retains the raw encoded path. Optional `http.headers`
  supplies only allowlisted request metadata as described below.
- Successful output bytes are returned unchanged with HTTP 200,
  `Content-Type: application/octet-stream`, and `X-Invocation-Id`. Adapter errors
  also carry that header and a minimal JSON error; internal diagnostics are logged.

### Request-header forwarding

Every invocation route forwards `content-type`, `accept`, `accept-language`,
`content-language`, and `content-encoding` when present. Add exact names for one
invocation route (not globally) with an optional array:

```toml
[[routes]]
method = "POST"
path = "/invoke"
artifact = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
custom_allow_headers = ["X-Client-Format", "x-client-language"]
```

An omitted or empty array adds nothing; custom names never replace defaults.
Names are validated as HTTP header names, normalized to lowercase, and
case-insensitively deduplicated, including overlap with defaults. Wildcards and
malformed names reject startup/reload. Header policies follow atomic reload and
per-request snapshot behavior, including retention of the last valid policy.

`invocation.context.values["http.headers"]` is an optional **string containing
compact JSON**, whose decoded object maps lowercase names to arrays of unchanged
text values, for example:

```json
{"accept":["application/json, text/plain","text/example"],"content-type":["application/json; charset=utf-8"],"x-client-format":["{\"format\":1}"]}
```

Repeated values retain their received order. Values are not comma-joined, split,
deduplicated, parsed as JSON, or interpreted. Only normal JSON escaping is
applied. The key is omitted when no eligible values remain (no empty object or
arrays). The generic context schema is unchanged and its values remain strings;
older consumers can ignore this extension. The exact key has no version suffix;
future incompatible shapes need an explicit compatibility decision.

Credentials, cookies, API keys, caller identity/proxy headers, request IDs,
tracing/baggage, and conditional/range fields are excluded by default. Deliberate
route-scoped exact-name opt-in (e.g. `custom_allow_headers = ["authorization"]`)
exposes potentially sensitive, **untrusted** metadata to that function, never
verified identity or authentication. Caller IDs cannot replace the generated
invocation ID. Protect configuration and restrict additions to what each function
needs.

Transport/framing names are prohibited even in custom configuration:
`connection`, `keep-alive`, `proxy-connection`, `proxy-authenticate`,
`proxy-authorization`, `te`, `trailer`, `transfer-encoding`, `upgrade`, and
`content-length`. Configuring any of them rejects the entire configuration.
Every field nominated by any repeated/comma-separated `Connection` option is
also excluded case-insensitively, overriding both default and custom allowlists.
Excluded headers are not copied into payload or gRPC transport metadata; gRPC
supplies its own independent transport fields.

Default and custom values share an inclusive **16 values per header** limit and
an inclusive **8,192 UTF-8-byte** budget for the complete deterministic compact
JSON string (including punctuation/escaping, excluding the context key and outer
protocol). Only eligible values are validated/counted. Excluded non-text or large
values do not trigger forwarding failures; server parser limits still apply.
Invalid UTF-8 in a forwarded value returns 400 `bad_request`; exceeding either
limit returns 431 `request_header_fields_too_large`, without scheduler dispatch
or truncation. These errors retain the generated `X-Invocation-Id` and minimal
JSON body, and adapter validation logs never contain header values.

Body bytes and existing HTTP context remain unchanged: `content-encoding` does
not decompress the body, and `accept` does not implement response negotiation.
See the [full extension contract](docs/http-adapter.md#optional-request-header-extension).

### Errors and correlation

Public errors use `Content-Type: application/json` and contain only a stable code,
for example `{"error":"service_unavailable"}`. The generated `X-Invocation-Id`
header is present on both successes and errors; it is never duplicated in the
error body. As required by HTTP, HEAD responses carry headers but no body.

| Cause | HTTP status | Public error code |
| --- | --- | --- |
| Malformed path encoding, invalid capture/forwarded-header UTF-8, or malformed request body | 400 | `bad_request` |
| No matching invocation route path | 404 | `not_found` |
| No configured method for a matching path | 405 | `method_not_allowed` |
| Body exceeds `max_body_bytes` | 413 | `payload_too_large` |
| Scheduler/worker gRPC `ResourceExhausted` | 429 | `resource_exhausted` |
| Forwarded headers exceed 16 values per name or 8,192 serialized bytes | 431 | `request_header_fields_too_large` |
| Unreachable scheduler or gRPC `Unavailable` | 503 | `service_unavailable` |
| Handler exceeds `request_timeout_ms`, or upstream gRPC `DeadlineExceeded` | 504 | `gateway_timeout` |
| Function `Problem`, missing result, or any other gRPC failure | 500 | `internal_error` |

A backend `NotFound` or `InvalidArgument` is an internal invocation failure, not a
public routing/client error. Private gRPC messages/details, function problem
fields, and stack traces never appear in public error bodies.

Safe structured JSON events go to **stderr**, correlated with the generated
`invocation_id`. Trusted fields identify `component="gateway"` and
`log_kind="system"`. Terminal observations include duration, outcome, HTTP status,
and safe failure category/gRPC code when applicable. Selected invocation routes
use configuration generation and route index—not raw path patterns. Raw upstream
errors, function Problem details, payloads, headers, paths, queries, and context
maps are never system diagnostics. Caller identity headers are not trusted, and a
caller-supplied invocation ID is ignored.

A terminal observation describes the handler's result, not proof of response
delivery or remote cancellation. Diagnostics are bounded, nonblocking, and
best-effort under overload. Startup discovery is a JSON `gateway_started` event
containing the actual bound invocation and management addresses.

### Operational probes

The separate management listener serves `GET /healthz` for liveness and
`GET /readyz` for **adapter-local readiness**. Readiness means valid configuration
and accepting invocations; it does not promise scheduler reachability or live
Workers. A failed reload retains readiness while the last valid snapshot remains
usable. Shutdown revokes readiness before draining. Probes never dispatch an
invocation or contact the scheduler, and public invocation routes with these paths
are unaffected. See [observability and probe contracts](docs/observability.md) for
response semantics, limits, event fields, and qualification ownership.

**Security:** Anyone who can reach the HTTP listener can invoke configured routes.
Authentication, TLS termination, rate limiting, and CORS are not built in. Use a
reverse proxy where those protections are needed. Never expose the scheduler's
unauthenticated gRPC listener publicly. See the [public-boundary ADR](docs/adr/0001-public-http-boundary.md).

This implements invocation routing, safe correlated errors, configurable request
limits, safe request-header forwarding, atomic configuration reload, and locked
Nix packaging from the [adapter design](docs/http-adapter.md).

## Tests

From the repository root, reproduce CI's package/app/consumer checks:

```sh
nix flake check --all-systems --no-build --no-update-lock-file
bash tests/nix/package.sh
nix develop --no-update-lock-file --command python3 tests/nix/app.py
nix develop --no-update-lock-file --command bash tests/nix/consumer.sh
nix flake check --no-update-lock-file --print-build-logs
nix develop --no-update-lock-file --command shellcheck tests/nix/*.sh
nix fmt --no-update-lock-file -- --check flake.nix tests/nix/consumer/flake.nix
```

CI performs native builds on both supported Linux architectures. Packaging checks
observe the installed CLI, the real flake app with temporary runtime TOML and
HTTP requests, and a separate consuming flake. They do not assert internal
Nix derivation layout. The downstream smoke test freezes the current Git-filtered
checkout as an immutable flake source, so it also works with staged new files.

`nix flake check` runs Rust formatting, Clippy with warnings denied, and the full
Rust test suite in the build sandbox. Alternatively, in `nix develop`:

```sh
cargo check --locked --all-targets
cargo test --locked
```

Integration tests launch the compiled CLI with temporary TOML, make real HTTP
requests, and capture invocations using a local fake scheduler implementing the
real upstream protocol. Failure cases also capture stderr to verify private
causes are correlated with the public response ID, never leaked in public JSON.
No running NoctiForge cluster is needed for tests. The default-listener test
requires local port 8080 to be available. The default-timeout test uses real
wall-clock time (about 32 seconds) to verify the 30-second default and a raised
budget concurrently. Reload tests atomically replace temporary TOML, switch
schedulers and limits, retain in-flight calls, and recover after invalid, missing,
and unreadable replacements without restarting the CLI. Header contract tests
include raw HTTP for non-UTF-8 values, Connection filtering, sensitive-header
exclusion/explicit route opt-in, exact serialized-byte/repetition boundaries,
and reload policy isolation. This proves HTTP-to-scheduler behavior, not
worker/guest end-to-end execution.
