use std::{
    process::{Child, Command, Stdio},
    time::Duration,
};

use noctiforge_protocol::{
    invocation::{InvokeResponse, invoke_response::Result as InvocationResult},
    scheduler::{
        self,
        scheduler_service_server::{SchedulerService, SchedulerServiceServer},
    },
};
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::mpsc};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OUTPUT: &[u8] = b"\x00function output\xff\r\n";

// Expected method, raw path, wire digest, and decoded captures.
type InvocationCase<'a> = (&'a str, &'a str, &'a str, &'a [(&'a str, &'a str)]);

struct FakeScheduler(mpsc::UnboundedSender<scheduler::InvokeRequest>);

#[tonic::async_trait]
impl SchedulerService for FakeScheduler {
    async fn register_worker(
        &self,
        _: Request<scheduler::RegisterWorkerRequest>,
    ) -> Result<Response<scheduler::RegisterWorkerResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
    async fn heartbeat(
        &self,
        _: Request<scheduler::HeartbeatRequest>,
    ) -> Result<Response<scheduler::HeartbeatResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
    async fn unregister_worker(
        &self,
        _: Request<scheduler::UnregisterWorkerRequest>,
    ) -> Result<Response<scheduler::UnregisterWorkerResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
    async fn invoke(
        &self,
        request: Request<scheduler::InvokeRequest>,
    ) -> Result<Response<InvokeResponse>, Status> {
        self.0.send(request.into_inner()).unwrap();
        Ok(Response::new(InvokeResponse {
            result: Some(InvocationResult::Output(OUTPUT.to_vec())),
        }))
    }
}

struct Adapter {
    child: Child,
    _config: TempDir,
    url: String,
}

impl Drop for Adapter {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Adapter {
    async fn start(scheduler: &str) -> Self {
        Self::with_routes(
            scheduler,
            &format!(
                r#"
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
"#
            ),
        )
        .await
    }

    async fn with_routes(scheduler: &str, routes: &str) -> Self {
        let config = tempfile::tempdir().unwrap();
        // Reserve an ephemeral port until just before spawning the child.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let path = config.path().join("adapter.toml");
        std::fs::write(
            &path,
            format!(
                r#"
listen = "{address}"
scheduler_endpoint = "{scheduler}"
{routes}
"#
            ),
        )
        .unwrap();
        drop(listener);
        let child = Command::new(env!("CARGO_BIN_EXE_noctiforge-http"))
            .arg("--config")
            .arg(path)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut adapter = Self {
            child,
            _config: config,
            url: format!("http://{address}"),
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(
                    adapter.child.try_wait().unwrap().is_none(),
                    "adapter exited before listening"
                );
                if tokio::net::TcpStream::connect(address).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("adapter did not listen");
        adapter
    }
}

struct TestScheduler {
    endpoint: String,
    invocations: mpsc::UnboundedReceiver<scheduler::InvokeRequest>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl TestScheduler {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (tx, invocations) = mpsc::unbounded_channel();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(SchedulerServiceServer::new(FakeScheduler(tx)))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Self {
            endpoint,
            invocations,
            server,
        }
    }

    async fn receive(&mut self) -> scheduler::InvokeRequest {
        tokio::time::timeout(Duration::from_secs(2), self.invocations.recv())
            .await
            .unwrap()
            .unwrap()
    }
}

impl Drop for TestScheduler {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test]
async fn named_capture_is_decoded_into_invocation_context_without_rewriting_request() {
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        r#"
[[routes]]
method = "POST"
path = "/users/{{id}}"
artifact = "{DIGEST}"
"#
    );
    let adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let response = reqwest::Client::new()
        .post(format!(
            "{}/users/caf%C3%A9+team?key=one&key=two&raw=%2F+%20",
            adapter.url
        ))
        .body(b"\x00original\xff\r\n".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let id = response.headers()["x-invocation-id"]
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        response.headers()["content-type"],
        "application/octet-stream"
    );
    assert_eq!(response.bytes().await.unwrap().as_ref(), OUTPUT);
    let captured = scheduler.receive().await;
    assert_eq!(
        captured.digest,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    );
    let invocation = captured.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00original\xff\r\n");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(context.values.len(), 4);
    assert_eq!(context.values["http.method"], "POST");
    assert_eq!(context.values["http.path"], "/users/caf%C3%A9+team");
    assert_eq!(context.values["http.query"], "key=one&key=two&raw=%2F+%20");
    assert_eq!(context.values["http.path.id"], "café+team");
}

#[tokio::test]
async fn literal_invocation_preserves_bytes_and_supplies_fresh_http_context() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (tx, mut invocations) = mpsc::unbounded_channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SchedulerServiceServer::new(FakeScheduler(tx)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let adapter = Adapter::start(&endpoint).await;
    let client = reqwest::Client::new();
    let mut previous_id = String::new();
    for query in ["?key=one&key=two&raw=%2F+%20", ""] {
        let response = client
            .post(format!("{}/invoke{query}", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .header("Authorization", "Bearer secret")
            .body(b"\x00original\xff\r\n".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.headers()["content-type"],
            "application/octet-stream"
        );
        let id = response.headers()["x-invocation-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(!id.is_empty());
        assert_ne!(id, "caller-controlled");
        assert_ne!(id, previous_id);
        uuid::Uuid::parse_str(&id).unwrap();
        assert_eq!(response.bytes().await.unwrap().as_ref(), OUTPUT);
        let captured = tokio::time::timeout(Duration::from_secs(2), invocations.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            captured.digest,
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        let invocation = captured.invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00original\xff\r\n");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, id);
        assert_eq!(context.values.len(), 3);
        assert_eq!(context.values["http.method"], "POST");
        assert_eq!(context.values["http.path"], "/invoke");
        assert_eq!(
            context.values["http.query"],
            query.strip_prefix('?').unwrap_or("")
        );
        previous_id = id;
    }
    server.abort();
}

#[tokio::test]
async fn literal_segments_win_over_captures_in_either_configuration_order() {
    let mut scheduler = TestScheduler::start().await;
    let base = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let broad = "1111111111111111111111111111111111111111111111111111111111111111";
    let middle = "2222222222222222222222222222222222222222222222222222222222222222";
    let literal = "3333333333333333333333333333333333333333333333333333333333333333";
    let mut routes = [
        route("POST", "/users/{id}/{topic}", broad),
        route("POST", "/users/{id}/posts", middle),
        route("POST", "/users/me/posts", literal),
        route("POST", "/users/{id}", base),
        route("POST", "/users/me", literal),
        route("GET", "/users/{name}", middle),
        // Shared captures with disjoint suffixes do not create an ambiguity.
        route("POST", "/other/{id}/tail", base),
        route("POST", "/other/{name}/different", middle),
    ];
    let client = reqwest::Client::new();
    for _ in 0..2 {
        let adapter = Adapter::with_routes(&scheduler.endpoint, &routes.concat()).await;
        let cases: &[InvocationCase<'_>] = &[
            ("POST", "/users/me/posts", literal, &[]),
            ("POST", "/users/alice/posts", middle, &[("id", "alice")]),
            (
                "POST",
                "/users/alice/comments",
                broad,
                &[("id", "alice"), ("topic", "comments")],
            ),
            ("POST", "/users/me", literal, &[]),
            ("POST", "/users/bob", base, &[("id", "bob")]),
            ("POST", "/users/%6De", base, &[("id", "me")]),
            ("GET", "/users/me", middle, &[("name", "me")]),
            ("POST", "/other/alice/tail", base, &[("id", "alice")]),
            (
                "POST",
                "/other/alice/different",
                middle,
                &[("name", "alice")],
            ),
        ];
        for (method, path, digest, captures) in cases {
            let response = client
                .request(
                    method.parse().unwrap(),
                    format!("{}{path}?x=1&x=2", adapter.url),
                )
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{method} {path}");
            assert_eq!(response.bytes().await.unwrap().as_ref(), OUTPUT);
            let invocation = scheduler.receive().await;
            assert_eq!(&invocation.digest, digest, "{method} {path}");
            let values = invocation.invocation.unwrap().context.unwrap().values;
            assert_eq!(values.len(), 3 + captures.len());
            assert_eq!(&values["http.method"], method);
            assert_eq!(&values["http.path"], path);
            assert_eq!(values["http.query"], "x=1&x=2");
            for (name, value) in *captures {
                assert_eq!(&values[&format!("http.path.{name}")], value);
            }
        }
        routes.reverse();
    }
}

#[tokio::test]
async fn encoded_captures_preserve_segments_and_routes_require_explicit_methods() {
    let mut scheduler = TestScheduler::start().await;
    let capture_digest = "1111111111111111111111111111111111111111111111111111111111111111";
    let trailing_digest = "2222222222222222222222222222222222222222222222222222222222222222";
    let literal_digest = "3333333333333333333333333333333333333333333333333333333333333333";
    let routes = [
        route("POST", "/files/{name}", capture_digest),
        route("POST", "/files/{name}/", trailing_digest),
        route("POST", "/files/a/b", literal_digest),
        route("GET", "/get/{id}", capture_digest),
        route("HEAD", "/explicit/{id}", capture_digest),
        route("OPTIONS", "/explicit/{id}", capture_digest),
    ]
    .concat();
    let adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let client = reqwest::Client::new();
    let cases: &[InvocationCase<'_>] = &[
        ("POST", "/files/a%2Fb", capture_digest, &[("name", "a/b")]),
        ("POST", "/files/a%2fb", capture_digest, &[("name", "a/b")]),
        (
            "POST",
            "/files/a%252Fb",
            capture_digest,
            &[("name", "a%2Fb")],
        ),
        (
            "POST",
            "/files/a%3Fb%23c%25",
            capture_digest,
            &[("name", "a?b#c%")],
        ),
        ("POST", "/files/a+b", capture_digest, &[("name", "a+b")]),
        ("POST", "/files/a/b", literal_digest, &[]),
        ("POST", "/files/a/", trailing_digest, &[("name", "a")]),
        ("POST", "/files/%2F/", trailing_digest, &[("name", "/")]),
        ("GET", "/get/alice", capture_digest, &[("id", "alice")]),
        (
            "HEAD",
            "/explicit/alice",
            capture_digest,
            &[("id", "alice")],
        ),
        (
            "OPTIONS",
            "/explicit/alice",
            capture_digest,
            &[("id", "alice")],
        ),
    ];
    for (method, path, digest, captures) in cases {
        let response = client
            .request(
                method.parse().unwrap(),
                format!("{}{path}?x=1&x=2", adapter.url),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{method} {path}");
        let id = response.headers()["x-invocation-id"]
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            response.headers()["content-type"],
            "application/octet-stream"
        );
        let body = response.bytes().await.unwrap();
        assert_eq!(body.as_ref(), if *method == "HEAD" { b"" } else { OUTPUT });
        let invocation = scheduler.receive().await;
        assert_eq!(&invocation.digest, digest);
        let context = invocation.invocation.unwrap().context.unwrap();
        assert_eq!(context.invocation_id, id);
        assert_eq!(&context.values["http.method"], method);
        assert_eq!(&context.values["http.path"], path);
        assert_eq!(context.values["http.query"], "x=1&x=2");
        assert_eq!(context.values.len(), 3 + captures.len());
        for (name, value) in *captures {
            assert_eq!(&context.values[&format!("http.path.{name}")], value);
        }
    }
    for (method, path, status, code) in [
        ("POST", "/files", 404, "not_found"),
        ("POST", "/files/", 404, "not_found"),
        ("POST", "/files//", 404, "not_found"),
        ("POST", "/files/a//", 404, "not_found"),
        ("POST", "/missing/alice", 404, "not_found"),
        ("GET", "/files/alice?x=1&x=2", 405, "method_not_allowed"),
        ("HEAD", "/get/alice", 405, "method_not_allowed"),
        ("OPTIONS", "/get/alice", 405, "method_not_allowed"),
        ("POST", "/files/%", 400, "bad_request"),
        ("POST", "/files/%2", 400, "bad_request"),
        ("POST", "/files/%GG", 400, "bad_request"),
        ("POST", "/missing/%GG", 400, "bad_request"),
        ("POST", "/files/%FF", 400, "bad_request"),
        ("POST", "/files/%C3%28", 400, "bad_request"),
    ] {
        let response = client
            .request(method.parse().unwrap(), format!("{}{path}", adapter.url))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {path}");
        uuid::Uuid::parse_str(response.headers()["x-invocation-id"].to_str().unwrap()).unwrap();
        let body = response.text().await.unwrap();
        if method == "HEAD" {
            assert!(body.is_empty());
        } else {
            assert_eq!(body, format!(r#"{{"error":"{code}"}}"#));
        }
        assert!(
            matches!(
                scheduler.invocations.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "route rejection must not invoke the scheduler"
        );
    }
}

fn route(method: &str, path: &str, digest: &str) -> String {
    format!(
        "\n[[routes]]\nmethod = \"{method}\"\npath = \"{path}\"\nartifact = \"sha256:{digest}\"\n"
    )
}

#[tokio::test]
async fn literal_routes_require_exact_paths_and_explicit_methods() {
    // Route misses must not depend on scheduler availability.
    let adapter = Adapter::start("http://127.0.0.1:1").await;
    let client = reqwest::Client::new();
    let mut ids = std::collections::HashSet::new();
    for (method, path, status, code) in [
        ("POST", "/missing", 404, "not_found"),
        ("POST", "/invoke/", 404, "not_found"),
        ("POST", "/inv%6fke", 404, "not_found"),
        ("GET", "/invoke?x=1", 405, "method_not_allowed"),
        ("HEAD", "/invoke", 405, "method_not_allowed"),
        ("OPTIONS", "/invoke", 405, "method_not_allowed"),
        ("POST", "/invoke%ZZ", 400, "bad_request"),
        ("POST", "/invoke%", 400, "bad_request"),
    ] {
        let response = client
            .request(method.parse().unwrap(), format!("{}{path}", adapter.url))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {path}");
        assert_eq!(response.headers()["content-type"], "application/json");
        let id = response.headers()["x-invocation-id"]
            .to_str()
            .unwrap()
            .to_owned();
        uuid::Uuid::parse_str(&id).unwrap();
        assert!(ids.insert(id));
        let body = response.text().await.unwrap();
        if method == "HEAD" {
            assert!(body.is_empty());
        } else {
            assert_eq!(body, format!(r#"{{"error":"{code}"}}"#));
        }
    }
}
