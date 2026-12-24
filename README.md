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

Each `[[routes]]` entry requires an explicit case-sensitive HTTP `method`, a
literal absolute `path`, and an `artifact` in `sha256:<64 hex digits>` form. Use the
artifact's **manifest digest**, not its blob digest. The adapter sends the digest
as bare lowercase hex, matching upstream's digest representation. Duplicate
method/path pairs, malformed percent escapes, query strings, fragments, and
`{capture}` patterns in configured paths are rejected. Only literal routes are
implemented at present. Different methods may share a path.

## Invocation contract

- Route selection uses the exact method and raw path, ignoring the query string.
  Trailing slashes and percent-encoded paths remain distinct. There are no
  implicit `HEAD` or `OPTIONS` handlers. Unknown paths return 404; an unconfigured
  method on a known path returns 405. Malformed path percent escapes return 400.
- HTTP body bytes become invocation payload bytes without rewriting. The current
  body limit is 1 MiB.
- A fresh UUID is sent in `context.invocation_id`. The string context values
  `http.method`, `http.path`, and `http.query` describe the request. The query is
  raw (without `?`), preserving repeated keys and encoding; absent queries yield
  an empty string. Arbitrary headers, cookies, caller IDs, and identity are not
  forwarded.
- Successful output bytes are returned unchanged with HTTP 200,
  `Content-Type: application/octet-stream`, and `X-Invocation-Id`. Adapter errors
  also carry that header and a minimal JSON error; internal diagnostics are logged.

**Security:** Anyone who can reach the HTTP listener can invoke configured routes.
Authentication, TLS termination, rate limiting, and CORS are not built in. Use a
reverse proxy where those protections are needed. Never expose the scheduler's
unauthenticated gRPC listener publicly. See the [public-boundary ADR](docs/adr/0001-public-http-boundary.md).

This implements the literal-invocation slice of the [adapter design](docs/http-adapter.md).
Parameterized routes, complete failure-status mapping, configurable body/timeout
limits, hot reload, and reproducible Nix packaging are separate follow-up tickets.
Configuration is currently read only at startup; restart after edits.

## Tests

```sh
cargo check --locked --all-targets
cargo test --locked
```

Integration tests launch the compiled CLI with temporary TOML, make real HTTP
requests, and capture invocations using a local fake scheduler implementing the
real upstream protocol. No running NoctiForge cluster is needed for tests. The
default-listener test requires local port 8080 to be available.
