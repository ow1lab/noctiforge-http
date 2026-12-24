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
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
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
