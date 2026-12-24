use std::{
    io::{BufRead, BufReader, Read, Write},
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
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const OUTPUT: &[u8] = b"\x00function output\xff\r\n";

// Expected method, raw path, wire digest, and decoded captures.
type InvocationCase<'a> = (&'a str, &'a str, &'a str, &'a [(&'a str, &'a str)]);

struct FakeScheduler {
    invocations: mpsc::UnboundedSender<Request<scheduler::InvokeRequest>>,
    reply: Result<InvokeResponse, Status>,
}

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
        self.invocations.send(request).unwrap();
        self.reply.clone().map(Response::new)
    }
}

struct Adapter {
    child: Child,
    _config: TempDir,
    url: String,
    logs: mpsc::UnboundedReceiver<String>,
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
        let path = config.path().join("adapter.toml");
        std::fs::write(
            &path,
            format!(
                r#"
listen = "127.0.0.1:0"
scheduler_endpoint = "{scheduler}"
{routes}
"#
            ),
        )
        .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_noctiforge-http"))
            .arg("--config")
            .arg(path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (log_lines, logs) = mpsc::unbounded_channel();
        let mut adapter = Self {
            child,
            _config: config,
            url: String::new(),
            logs,
        };
        let stderr = adapter.child.stderr.take().unwrap();
        let (ready, readiness) = oneshot::channel();
        std::thread::spawn(move || {
            let mut lines = BufReader::new(stderr).lines();
            let _ = ready.send(lines.next().transpose());
            for line in lines {
                let line = line.unwrap();
                eprintln!("{line}");
                let _ = log_lines.send(line);
            }
        });
        let line = tokio::time::timeout(Duration::from_secs(10), readiness)
            .await
            .expect("adapter did not report readiness")
            .expect("readiness reader stopped")
            .expect("reading adapter stderr")
            .expect("adapter exited before listening");
        let address: std::net::SocketAddr = line
            .strip_prefix("listening on ")
            .unwrap_or_else(|| panic!("adapter did not listen: {line}"))
            .parse()
            .unwrap();
        assert!(address.ip().is_loopback());
        assert_ne!(address.port(), 0);
        assert!(adapter.child.try_wait().unwrap().is_none());
        adapter.url = format!("http://{address}");
        adapter
    }

    async fn failure_log(&mut self, id: &str) -> String {
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(line) = self.logs.recv().await {
                if line.contains(id) {
                    return line;
                }
            }
            panic!("adapter closed stderr before logging invocation {id}");
        })
        .await
        .expect("adapter did not log the correlated failure")
    }
}

struct TestScheduler {
    endpoint: String,
    invocations: mpsc::UnboundedReceiver<Request<scheduler::InvokeRequest>>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl TestScheduler {
    async fn start() -> Self {
        Self::with_reply(Ok(InvokeResponse {
            result: Some(InvocationResult::Output(OUTPUT.to_vec())),
        }))
        .await
    }

    async fn with_reply(reply: Result<InvokeResponse, Status>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (tx, invocations) = mpsc::unbounded_channel();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(SchedulerServiceServer::new(FakeScheduler {
                    invocations: tx,
                    reply,
                }))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Self {
            endpoint,
            invocations,
            server,
        }
    }

    async fn receive(&mut self) -> scheduler::InvokeRequest {
        self.receive_rpc().await.into_inner()
    }

    async fn receive_rpc(&mut self) -> Request<scheduler::InvokeRequest> {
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
async fn scheduler_failures_return_safe_correlated_errors_without_forwarding_identity() {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let caller_id = "21c6de50-94c5-494c-afbb-bad0ab68a345";
    let mut ids = std::collections::HashSet::new();
    for (code, status, public_error) in [
        (tonic::Code::ResourceExhausted, 429, "resource_exhausted"),
        (tonic::Code::Unavailable, 503, "service_unavailable"),
        (tonic::Code::DeadlineExceeded, 504, "gateway_timeout"),
        (tonic::Code::Internal, 500, "internal_error"),
        (tonic::Code::Unknown, 500, "internal_error"),
        (tonic::Code::InvalidArgument, 500, "internal_error"),
        (tonic::Code::NotFound, 500, "internal_error"),
        (tonic::Code::FailedPrecondition, 500, "internal_error"),
        (tonic::Code::PermissionDenied, 500, "internal_error"),
        (tonic::Code::Unauthenticated, 500, "internal_error"),
        (tonic::Code::Cancelled, 500, "internal_error"),
        (tonic::Code::Aborted, 500, "internal_error"),
        (tonic::Code::OutOfRange, 500, "internal_error"),
        (tonic::Code::Unimplemented, 500, "internal_error"),
        (tonic::Code::DataLoss, 500, "internal_error"),
        (tonic::Code::AlreadyExists, 500, "internal_error"),
    ] {
        let diagnostic = format!("private scheduler/worker diagnostic for {code:?}");
        let failure = Status::with_details(
            code,
            diagnostic.clone(),
            bytes::Bytes::from_static(b"private-grpc-details"),
        );
        let mut scheduler = TestScheduler::with_reply(Err(failure)).await;
        let mut adapter = Adapter::start(&scheduler.endpoint).await;
        let response = client
            .post(format!("{}/invoke?key=one&key=two", adapter.url))
            .header("X-Invocation-Id", caller_id)
            .header("X-User-Id", "administrator")
            .header("Authorization", "Bearer caller-secret")
            .header("Cookie", "session=caller-cookie")
            .header("X-Arbitrary", "must-not-be-forwarded")
            .body(b"\x00request\xff".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "gRPC {code:?}");
        assert_eq!(response.headers()["content-type"], "application/json");
        let id = response.headers()["x-invocation-id"]
            .to_str()
            .unwrap()
            .to_owned();
        uuid::Uuid::parse_str(&id).unwrap();
        assert_ne!(id, caller_id);
        assert!(ids.insert(id.clone()));
        assert_eq!(
            response.text().await.unwrap(),
            format!(r#"{{"error":"{public_error}"}}"#)
        );
        let captured = scheduler.receive_rpc().await;
        for header in [
            "x-invocation-id",
            "x-user-id",
            "authorization",
            "cookie",
            "x-arbitrary",
        ] {
            assert!(
                captured.metadata().get(header).is_none(),
                "forwarded caller header {header}"
            );
        }
        let invocation = captured.into_inner().invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00request\xff");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, id);
        assert_eq!(context.values.len(), 3);
        assert_eq!(context.values["http.method"], "POST");
        assert_eq!(context.values["http.path"], "/invoke");
        assert_eq!(context.values["http.query"], "key=one&key=two");
        let log = adapter.failure_log(&id).await;
        assert!(log.contains(&diagnostic), "missing internal cause: {log}");
        assert!(
            log.contains("private-grpc-details"),
            "missing gRPC error details: {log}"
        );
        for secret in [
            caller_id,
            "caller-secret",
            "caller-cookie",
            "must-not-be-forwarded",
        ] {
            assert!(
                !log.contains(secret),
                "caller data should not be logged: {log}"
            );
        }
    }
}

#[tokio::test]
async fn unreachable_scheduler_returns_safe_correlated_service_unavailable() {
    // Reserve a TCP port without listening, so it remains predictably unavailable.
    let unavailable = tokio::net::TcpSocket::new_v4().unwrap();
    unavailable.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = format!("http://{}", unavailable.local_addr().unwrap());
    let mut adapter = Adapter::start(&endpoint).await;
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
        .post(format!("{}/invoke", adapter.url))
        .header("X-Invocation-Id", "caller-controlled")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["content-type"], "application/json");
    let id = response.headers()["x-invocation-id"]
        .to_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&id).unwrap();
    assert_eq!(
        response.text().await.unwrap(),
        r#"{"error":"service_unavailable"}"#
    );
    let log = adapter.failure_log(&id).await;
    assert!(
        log.contains("Unavailable"),
        "missing gRPC failure classification: {log}"
    );
    assert!(
        log.contains("ConnectionRefused"),
        "missing transport failure cause: {log}"
    );
    assert!(!log.contains("caller-controlled"));
}

#[tokio::test]
async fn function_problems_and_missing_results_return_generic_correlated_internal_errors() {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let problem = noctiforge_protocol::invocation::Problem {
        r#type: "private-function-problem-type".to_owned(),
        details: "private function details\nprivate_stack_frame at /private/function.rs:42"
            .to_owned(),
    };
    for (result, diagnostics) in [
        (
            Some(InvocationResult::Problem(problem)),
            vec![
                "private-function-problem-type",
                "private function details",
                "private_stack_frame",
                "\\n",
            ],
        ),
        (None, vec!["missing result"]),
    ] {
        let mut scheduler = TestScheduler::with_reply(Ok(InvokeResponse { result })).await;
        let mut adapter = Adapter::start(&scheduler.endpoint).await;
        let response = client
            .post(format!("{}/invoke", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 500);
        assert_eq!(response.headers()["content-type"], "application/json");
        let id = response.headers()["x-invocation-id"]
            .to_str()
            .unwrap()
            .to_owned();
        uuid::Uuid::parse_str(&id).unwrap();
        assert_eq!(
            response.text().await.unwrap(),
            r#"{"error":"internal_error"}"#
        );
        assert_eq!(
            scheduler
                .receive()
                .await
                .invocation
                .unwrap()
                .context
                .unwrap()
                .invocation_id,
            id
        );
        let log = adapter.failure_log(&id).await;
        for diagnostic in diagnostics {
            assert!(
                log.contains(diagnostic),
                "missing private diagnostic {diagnostic:?}: {log}"
            );
        }
        assert!(!log.contains("caller-controlled"));
    }
}

#[tokio::test]
async fn adapter_errors_return_safe_json_and_log_the_generated_id_without_invoking_scheduler() {
    let mut scheduler = TestScheduler::start().await;
    let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let routes = [
        route("POST", "/invoke", digest),
        route("POST", "/users/{id}", digest),
    ]
    .concat();
    let mut adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut ids = std::collections::HashSet::new();
    for (method, path, body, status, code) in [
        ("POST", "/missing", Vec::new(), 404, "not_found"),
        ("GET", "/invoke", Vec::new(), 405, "method_not_allowed"),
        ("HEAD", "/invoke", Vec::new(), 405, "method_not_allowed"),
        ("OPTIONS", "/invoke", Vec::new(), 405, "method_not_allowed"),
        ("POST", "/invoke%GG", Vec::new(), 400, "bad_request"),
        ("POST", "/users/%FF", Vec::new(), 400, "bad_request"),
        (
            "POST",
            "/invoke",
            vec![b'x'; 1024 * 1024 + 1],
            413,
            "payload_too_large",
        ),
    ] {
        let response = client
            .request(method.parse().unwrap(), format!("{}{path}", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .header("Cookie", "session=caller-cookie")
            .body(body)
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
        assert!(ids.insert(id.clone()));
        let body = response.text().await.unwrap();
        if method == "HEAD" {
            assert!(body.is_empty());
        } else {
            assert_eq!(body, format!(r#"{{"error":"{code}"}}"#));
        }
        let log = adapter.failure_log(&id).await;
        assert!(log.contains(code), "missing error classification: {log}");
        if status == 413 {
            assert!(
                log.to_ascii_lowercase().contains("length"),
                "missing body-limit cause: {log}"
            );
        } else {
            assert!(log.contains(method), "missing request method: {log}");
            assert!(log.contains(path), "missing route-error path: {log}");
        }
        assert!(!log.contains("caller-controlled"));
        assert!(!log.contains("caller-cookie"));
        assert!(matches!(
            scheduler.invocations.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn malformed_request_body_returns_correlated_bad_request_not_payload_too_large() {
    let mut scheduler = TestScheduler::start().await;
    let mut adapter = Adapter::start(&scheduler.endpoint).await;
    let address = adapter.url.strip_prefix("http://").unwrap().to_owned();
    let response = tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.write_all(b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\nX-Invocation-Id: caller-controlled\r\n\r\nZ\r\ninvalid chunk\r\n").unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response");
    assert!(headers.starts_with("HTTP/1.1 400 "), "{response}");
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("content-type: application/json")
    );
    let id = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("x-invocation-id"))
        .expect("invocation ID on malformed-body response")
        .1
        .trim();
    uuid::Uuid::parse_str(id).unwrap();
    assert_eq!(body, r#"{"error":"bad_request"}"#);
    let log = adapter.failure_log(id).await;
    assert!(log.contains("bad_request"));
    assert!(
        log.to_ascii_lowercase().contains("body"),
        "missing body-read diagnostic: {log}"
    );
    assert!(!log.contains("caller-controlled"));
    assert!(matches!(
        scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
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
    let mut scheduler = TestScheduler::start().await;
    let adapter = Adapter::start(&scheduler.endpoint).await;
    let client = reqwest::Client::new();
    let mut previous_id = String::new();
    for query in ["?key=one&key=two&raw=%2F+%20", ""] {
        let response = client
            .post(format!("{}/invoke{query}", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .header("Authorization", "Bearer secret")
            .header("Cookie", "session=caller-cookie")
            .header("X-User-Id", "administrator")
            .header("X-Arbitrary", "must-not-be-forwarded")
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
        let captured = scheduler.receive().await;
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
