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

const EXCLUDED_CALLER_HEADERS: &[(&str, &str)] = &[
    ("authorization", "Bearer caller-secret"),
    ("cookie", "session=caller-cookie"),
    ("x-api-key", "api-key-sentinel"),
    ("x-user-id", "administrator"),
    ("x-arbitrary", "must-not-be-forwarded"),
    ("forwarded", "for=proxy-sentinel"),
    ("x-forwarded-for", "proxy-address-sentinel"),
    ("x-forwarded-user", "proxy-user-sentinel"),
    ("x-real-ip", "real-ip-sentinel"),
    ("x-request-id", "request-id-sentinel"),
    (
        "traceparent",
        "00-11111111111111111111111111111111-2222222222222222-01",
    ),
    ("tracestate", "vendor=trace-sentinel"),
    ("baggage", "key=baggage-sentinel"),
    ("if-none-match", "conditional-sentinel"),
    ("range", "bytes=1-2"),
    ("connection", "close, x-connection-only"),
    ("x-connection-only", "connection-only-sentinel"),
    ("keep-alive", "keep-alive-sentinel"),
    ("proxy-connection", "proxy-connection-sentinel"),
    ("proxy-authenticate", "proxy-authenticate-sentinel"),
    ("proxy-authorization", "proxy-authorization-sentinel"),
    ("te", "te-sentinel"),
    ("trailer", "trailer-sentinel"),
    ("upgrade", "upgrade-sentinel"),
];

fn excluded_caller_headers() -> http::HeaderMap {
    EXCLUDED_CALLER_HEADERS
        .iter()
        .map(|(name, value)| {
            (
                http::HeaderName::from_static(name),
                http::HeaderValue::from_static(value),
            )
        })
        .collect()
}

fn assert_no_caller_grpc_metadata(captured: &Request<scheduler::InvokeRequest>) {
    for (name, value) in EXCLUDED_CALLER_HEADERS {
        // gRPC can supply its own transport fields (e.g. TE), never the caller's values.
        assert!(
            captured
                .metadata()
                .get(*name)
                .is_none_or(|actual| actual.as_encoded_bytes() != value.as_bytes()),
            "caller HTTP header in gRPC metadata: {name}"
        );
    }
    assert!(captured.metadata().get("x-invocation-id").is_none());
}

// Expected method, raw path, wire digest, and decoded captures.
type InvocationCase<'a> = (&'a str, &'a str, &'a str, &'a [(&'a str, &'a str)]);

struct FakeScheduler {
    invocations: mpsc::UnboundedSender<Request<scheduler::InvokeRequest>>,
    reply: Result<InvokeResponse, Status>,
    delay: Duration,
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
        tokio::time::sleep(self.delay).await;
        self.reply.clone().map(Response::new)
    }
}

struct Adapter {
    child: Child,
    directory: TempDir,
    path: std::path::PathBuf,
    url: String,
    health_url: String,
    logs: mpsc::UnboundedReceiver<String>,
    resume_logs: Option<std::sync::mpsc::Sender<()>>,
}

impl Drop for Adapter {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.resume_logs.take();
    }
}

impl Adapter {
    async fn start(scheduler: &str) -> Self {
        Self::with_options(scheduler, "").await
    }

    async fn with_options(scheduler: &str, options: &str) -> Self {
        Self::with_routes_and_options(
            scheduler,
            &format!(
                r#"
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
"#
            ),
            options,
        )
        .await
    }

    async fn with_routes(scheduler: &str, routes: &str) -> Self {
        Self::with_routes_and_options(scheduler, routes, "").await
    }

    async fn with_routes_and_options(scheduler: &str, routes: &str, options: &str) -> Self {
        Self::with_filename(scheduler, routes, options, "adapter.toml").await
    }

    async fn with_filename(scheduler: &str, routes: &str, options: &str, filename: &str) -> Self {
        Self::with_log_reader(scheduler, routes, options, filename, true).await
    }

    async fn with_log_reader(
        scheduler: &str,
        routes: &str,
        options: &str,
        filename: &str,
        consume_logs: bool,
    ) -> Self {
        let config = tempfile::tempdir().unwrap();
        let path = config.path().join(filename);
        std::fs::write(&path, configuration(scheduler, routes, options)).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_noctiforge-http"))
            .arg("--config")
            .arg(&path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let (log_lines, logs) = mpsc::unbounded_channel();
        let (resume_logs, resume) = std::sync::mpsc::channel::<()>();
        let mut adapter = Self {
            child,
            directory: config,
            path,
            url: String::new(),
            health_url: String::new(),
            logs,
            resume_logs: Some(resume_logs),
        };
        let stderr = adapter.child.stderr.take().unwrap();
        let (ready, readiness) = oneshot::channel();
        std::thread::spawn(move || {
            let mut lines = BufReader::new(stderr).lines();
            let _ = ready.send(lines.next().transpose());
            if !consume_logs {
                let _ = resume.recv();
            }
            for line in lines {
                let line = line.unwrap();
                if consume_logs {
                    eprintln!("{line}");
                }
                let _ = log_lines.send(line);
            }
        });
        let line = tokio::time::timeout(Duration::from_secs(10), readiness)
            .await
            .expect("adapter did not report readiness")
            .expect("readiness reader stopped")
            .expect("reading adapter stderr")
            .expect("adapter exited before listening");
        let startup = system_record(&line);
        assert_eq!(startup["event"], "gateway_started");
        let address: std::net::SocketAddr = startup["invocation_listen"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let health: std::net::SocketAddr =
            startup["health_listen"].as_str().unwrap().parse().unwrap();
        assert!(health.ip().is_loopback());
        assert_ne!(health.port(), 0);
        adapter.health_url = format!("http://{health}");
        assert!(address.ip().is_loopback());
        assert_ne!(address.port(), 0);
        assert!(adapter.child.try_wait().unwrap().is_none());
        adapter.url = format!("http://{address}");
        adapter
    }

    #[cfg(unix)]
    fn signal(&self, signal: &str) {
        assert!(
            Command::new("kill")
                .args([signal, &self.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    #[cfg(unix)]
    async fn successful_exit(&mut self, bound: Duration) {
        tokio::time::timeout(bound, async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    assert!(status.success(), "gateway exited with {status}");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("gateway exceeded shutdown bound");
    }

    fn config_path(&self) -> std::path::PathBuf {
        self.path.clone()
    }

    fn replace_text(&self, text: &str) {
        let replacement = self.directory.path().join("replacement.toml");
        std::fs::write(&replacement, text).unwrap();
        std::fs::rename(replacement, self.config_path()).unwrap();
    }

    fn replace_configuration(&self, scheduler: &str, routes: &str, options: &str) {
        self.replace_text(&configuration(scheduler, routes, options));
    }

    async fn failure_log(&mut self, id: &str) -> String {
        self.record_matching("invocation_finished", Some(id)).await
    }

    async fn log_containing(&mut self, expected: &str) -> String {
        let event = match expected {
            "configuration reloaded" => "reload_succeeded",
            "configuration reload failed" => "reload_rejected",
            "shutdown started" => "shutdown_started",
            "shutdown drained" => "shutdown_drained",
            event => event,
        };
        self.record_matching(event, None).await
    }

    async fn record_matching(&mut self, event: &str, id: Option<&str>) -> String {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(line) = self.logs.recv().await {
                let record = system_record(&line);
                if record["event"] == event && id.is_none_or(|id| record["invocation_id"] == id) {
                    return line;
                }
            }
            panic!("adapter closed stderr before event {event:?}");
        })
        .await
        .unwrap_or_else(|_| panic!("adapter did not emit {event:?} for {id:?}"))
    }
}

#[cfg(unix)]
#[tokio::test]
async fn signals_stop_acceptance_and_drain_in_flight_responses() {
    for signal in ["-TERM", "-INT"] {
        let mut scheduler = TestScheduler::with_delay(Duration::from_millis(500)).await;
        let mut adapter = Adapter::start(&scheduler.endpoint).await;
        let url = format!("{}/invoke", adapter.url);
        let request = tokio::spawn(async move {
            reqwest::Client::new()
                .post(url)
                .body("payload")
                .send()
                .await
        });
        scheduler.receive().await;
        adapter.signal(signal);
        adapter.log_containing("shutdown started").await;
        let probes = reqwest::Client::new();
        let readiness = probes
            .get(format!("{}/readyz", adapter.health_url))
            .send()
            .await
            .unwrap();
        assert_eq!(readiness.status(), 503);
        assert_eq!(readiness.text().await.unwrap(), "not ready\n");
        let liveness = probes
            .get(format!("{}/healthz", adapter.health_url))
            .send()
            .await
            .unwrap();
        assert_eq!(liveness.status(), 200);
        assert!(
            tokio::net::TcpStream::connect(adapter.url.trim_start_matches("http://"))
                .await
                .is_err()
        );
        let response = tokio::time::timeout(Duration::from_secs(3), request)
            .await
            .unwrap()
            .unwrap()
            .expect("in-flight request was cut off");
        assert_eq!(response.status(), 200);
        assert_eq!(response.bytes().await.unwrap().as_ref(), OUTPUT);
        adapter.successful_exit(Duration::from_secs(2)).await;
        assert!(
            tokio::net::TcpStream::connect(adapter.url.trim_start_matches("http://"))
                .await
                .is_err()
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_grace_bounds_stalled_invocations_and_connections() {
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
    let mut adapter = Adapter::with_options(
        &scheduler.endpoint,
        "shutdown_grace_period_ms = 250\nrequest_timeout_ms = 60000",
    )
    .await;
    let address = adapter.url.trim_start_matches("http://").to_owned();
    let _idle = tokio::net::TcpStream::connect(&address).await.unwrap();
    let partial = tokio::net::TcpStream::connect(&address).await.unwrap();
    partial
        .try_write(b"POST /invoke HTTP/1.1\r\nHost:")
        .unwrap();
    let upload = tokio::net::TcpStream::connect(&address).await.unwrap();
    upload
        .try_write(b"POST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 100\r\n\r\nx")
        .unwrap();
    let url = format!("{}/invoke", adapter.url);
    let request = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .body("payload")
            .send()
            .await
    });
    scheduler.receive().await;
    let start = std::time::Instant::now();
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
    adapter.successful_exit(Duration::from_secs(2)).await;
    assert!(
        start.elapsed() >= Duration::from_millis(200),
        "grace was skipped"
    );
    assert!(request.await.unwrap().is_err());
    assert!(
        scheduler.invocations.try_recv().is_err(),
        "incomplete upload was invoked"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_second_signal_forces_shutdown_without_waiting_for_grace() {
    for (first, second) in [("-TERM", "-INT"), ("-INT", "-TERM")] {
        let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
        let mut adapter = Adapter::with_options(
            &scheduler.endpoint,
            "shutdown_grace_period_ms = 30000\nrequest_timeout_ms = 60000",
        )
        .await;
        let url = format!("{}/invoke", adapter.url);
        let request = tokio::spawn(async move { reqwest::Client::new().post(url).send().await });
        scheduler.receive().await;
        adapter.signal(first);
        adapter.log_containing("shutdown started").await;
        assert!(adapter.child.try_wait().unwrap().is_none());
        adapter.signal(second);
        adapter.successful_exit(Duration::from_secs(2)).await;
        assert!(request.await.unwrap().is_err());
    }
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_uses_current_grace_and_stops_configuration_reload() {
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
    let mut adapter = Adapter::start(&scheduler.endpoint).await;
    let routes =
        format!("[[routes]]\nmethod = \"POST\"\npath = \"/invoke\"\nartifact = \"{DIGEST}\"");
    let url = format!("{}/invoke", adapter.url);
    let request = tokio::spawn(async move { reqwest::Client::new().post(url).send().await });
    scheduler.receive().await; // This request retains the original 30-second snapshot.
    adapter.replace_configuration(
        &scheduler.endpoint,
        &routes,
        "shutdown_grace_period_ms = 700",
    );
    adapter.log_containing("configuration reloaded").await;
    let start = std::time::Instant::now();
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    adapter.replace_configuration(&scheduler.endpoint, &routes, "shutdown_grace_period_ms = 1");
    adapter.successful_exit(Duration::from_secs(2)).await;
    assert!(
        start.elapsed() >= Duration::from_millis(600),
        "post-shutdown reload shortened grace"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(line) = adapter.logs.recv().await {
            assert!(
                !line.contains("configuration reloaded"),
                "reload published after shutdown: {line}"
            );
        }
    })
    .await
    .expect("stderr reader did not finish");
    assert!(request.await.unwrap().is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_preserves_request_timeout_and_rejects_unadmitted_pipeline() {
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
    let mut adapter = Adapter::with_options(
        &scheduler.endpoint,
        "shutdown_grace_period_ms = 3000\nrequest_timeout_ms = 400",
    )
    .await;
    let mut stream =
        std::net::TcpStream::connect(adapter.url.trim_start_matches("http://")).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    // The second request is buffered on the same connection but has not entered the handler.
    stream.write_all(b"POST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\nPOST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n").unwrap();
    scheduler.receive().await;
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    let response = tokio::task::spawn_blocking(move || {
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    })
    .await
    .unwrap();
    assert!(response.starts_with("HTTP/1.1 504 "), "{response}");
    assert_eq!(
        response.matches("HTTP/1.1 ").count(),
        1,
        "unadmitted pipeline was served"
    );
    assert!(response.ends_with(r#"{"error":"gateway_timeout"}"#));
    adapter.successful_exit(Duration::from_secs(2)).await;
    adapter.log_containing("shutdown drained").await;
    assert!(
        scheduler.invocations.try_recv().is_err(),
        "unadmitted pipeline was invoked"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn an_admitted_upload_can_finish_during_shutdown() {
    let mut scheduler = TestScheduler::start().await;
    let mut adapter =
        Adapter::with_options(&scheduler.endpoint, "shutdown_grace_period_ms = 1500").await;
    let address = adapter.url.trim_start_matches("http://").to_owned();
    let mut stream = tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
        stream.write_all(b"POST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n").unwrap();
        let mut interim = vec![0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
        stream.read_exact(&mut interim).unwrap();
        assert_eq!(interim, b"HTTP/1.1 100 Continue\r\n\r\n");
        stream
    }).await.unwrap();
    // 100 Continue proves the handler is reading the body, without dispatching yet.
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    let response = tokio::task::spawn_blocking(move || {
        stream.write_all(b"body").unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        response
    })
    .await
    .unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200 "));
    assert!(response.ends_with(OUTPUT));
    assert_eq!(
        scheduler.receive().await.invocation.unwrap().payload,
        b"body"
    );
    adapter.successful_exit(Duration::from_secs(2)).await;
    adapter.log_containing("shutdown drained").await;
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_bounds_response_transmission_to_a_stalled_reader() {
    // Below the scheduler client's default 4 MiB decoding limit, but larger than
    // loopback socket buffers: the gateway cannot finish writing to a non-reader.
    let output = vec![b'x'; 4_000_000];
    let mut scheduler = TestScheduler::with_reply(Ok(InvokeResponse {
        result: Some(InvocationResult::Output(output)),
    }))
    .await;
    let mut adapter =
        Adapter::with_options(&scheduler.endpoint, "shutdown_grace_period_ms = 250").await;
    let address = adapter.url.trim_start_matches("http://").to_owned();
    let _non_reader = tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        stream
            .write_all(b"POST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            headers.push(byte[0]);
            assert!(headers.len() < 4096);
        }
        assert!(headers.starts_with(b"HTTP/1.1 200 "));
        stream
    })
    .await
    .unwrap();
    scheduler.receive().await;
    let start = std::time::Instant::now();
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    adapter.successful_exit(Duration::from_secs(2)).await;
    assert!(
        start.elapsed() >= Duration::from_millis(200),
        "response transmission was not drained"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn default_shutdown_grace_is_thirty_seconds() {
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
    let mut adapter =
        Adapter::with_options(&scheduler.endpoint, "request_timeout_ms = 60000").await;
    let url = format!("{}/invoke", adapter.url);
    let request = tokio::spawn(async move { reqwest::Client::new().post(url).send().await });
    scheduler.receive().await;
    let start = std::time::Instant::now();
    adapter.signal("-TERM");
    adapter.log_containing("shutdown started").await;
    adapter.successful_exit(Duration::from_secs(35)).await;
    assert!((Duration::from_secs(29)..Duration::from_secs(35)).contains(&start.elapsed()));
    assert!(request.await.unwrap().is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn a_blocked_configuration_read_cannot_hold_up_process_exit() {
    use std::os::unix::fs::OpenOptionsExt;

    let scheduler = TestScheduler::start().await;
    let mut adapter = Adapter::start(&scheduler.endpoint).await;
    let path = adapter.config_path();
    std::fs::remove_file(&path).unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    // Opening the writer nonblocking succeeds only once the gateway has opened
    // its reader. Keep the writer alive without sending EOF: read_to_string is
    // now stuck in filesystem work that cancelling the async watcher cannot stop.
    let _writer = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&path)
            {
                Ok(writer) => break writer,
                Err(cause) => assert_eq!(cause.raw_os_error(), Some(libc::ENXIO)),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("gateway never opened replacement configuration");
    adapter.signal("-TERM");
    adapter.successful_exit(Duration::from_secs(2)).await;
    adapter.log_containing("shutdown drained").await;
}

#[cfg(unix)]
#[tokio::test]
async fn backpressured_stderr_cannot_block_requests_reload_probes_or_bounded_shutdown() {
    for grace in [250, 30000] {
        let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
        let mut adapter = Adapter::with_log_reader(
            &scheduler.endpoint,
            &route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap()),
            &format!("shutdown_grace_period_ms = {grace}\nrequest_timeout_ms = 60000"),
            "adapter.toml",
            false,
        )
        .await;
        // Leave stderr unread after readiness and generate substantially more
        // route diagnostics than a pipe can hold. Client timeouts also bound
        // the old implementation whose workers block in eprintln!.
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let url = format!("{}/{}", adapter.url, "x".repeat(6000));
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..512 {
            let client = client.clone();
            let url = url.clone();
            requests.spawn(async move { client.get(url).send().await });
        }
        let mut responses = 0;
        while let Some(result) = requests.join_next().await {
            if result.unwrap().is_ok() {
                responses += 1;
            }
        }
        assert!(responses > 0, "gateway never handled a request");
        adapter.replace_configuration(
            &scheduler.endpoint,
            &route(
                "POST",
                "/after-reload",
                DIGEST.strip_prefix("sha256:").unwrap(),
            ),
            &format!("shutdown_grace_period_ms = {grace}\nrequest_timeout_ms = 60000"),
        );
        // Observe configuration publication through HTTP rather than the blocked sink.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let response = client
                    .get(format!("{}/after-reload", adapter.url))
                    .send()
                    .await
                    .unwrap();
                if response.status() == 405 {
                    break;
                }
                assert_eq!(response.status(), 404);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("blocked diagnostics prevented reload");
        assert_eq!(
            client
                .get(format!("{}/readyz", adapter.health_url))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        let url = format!("{}/after-reload", adapter.url);
        let request = tokio::spawn(async move { reqwest::Client::new().post(url).send().await });
        scheduler.receive().await;
        adapter.signal("-TERM");
        if grace == 30000 {
            // No stderr event is available as a barrier. Observe the public TCP
            // admission boundary before forcing the already-started shutdown.
            tokio::time::timeout(Duration::from_secs(1), async {
                while tokio::net::TcpStream::connect(adapter.url.trim_start_matches("http://"))
                    .await
                    .is_ok()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("listener did not close");
            adapter.signal("-INT");
        }
        adapter.successful_exit(Duration::from_secs(2)).await;
        assert!(request.await.unwrap().is_err());
        // Delivery cannot become an extra cleanup phase after process exit.
        adapter.resume_logs.take();
    }
}

#[tokio::test]
async fn management_probes_are_local_bounded_and_never_dispatch_invocations() {
    let mut scheduler = TestScheduler::start().await;
    let routes = [
        route("GET", "/healthz", DIGEST.strip_prefix("sha256:").unwrap()),
        route("GET", "/readyz", DIGEST.strip_prefix("sha256:").unwrap()),
    ]
    .concat();
    let adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    for (method, path, status, body) in [
        ("GET", "/healthz", 200, Some("ok\n")),
        ("GET", "/readyz", 200, Some("ready\n")),
        ("GET", "/unknown", 404, None),
        ("GET", "/healthz?secret=query", 404, None),
        ("POST", "/healthz", 405, None),
        ("HEAD", "/readyz", 405, None),
    ] {
        let response = client
            .request(
                method.parse().unwrap(),
                format!("{}{path}", adapter.health_url),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{method} {path}");
        assert!(!response.headers().contains_key("x-invocation-id"));
        if let Some(body) = body {
            assert!(
                response.headers()["content-type"]
                    .to_str()
                    .unwrap()
                    .starts_with("text/plain")
            );
            assert_eq!(response.text().await.unwrap(), body);
        }
    }
    assert!(matches!(
        scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    // Identically named public invocation routes remain ordinary invocations.
    for path in ["/healthz", "/readyz"] {
        let response = client
            .get(format!("{}{path}", adapter.url))
            .send()
            .await
            .unwrap();
        let id = assert_binary_success(response, OUTPUT).await;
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
    }
    let address = adapter.health_url.trim_start_matches("http://").to_owned();
    tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(4)))
            .unwrap();
        stream.write_all(b"GET /readyz HTTP/1.1\r\nHost:").unwrap();
        let started = std::time::Instant::now();
        let mut output = Vec::new();
        match stream.read_to_end(&mut output) {
            Ok(_) => {}
            Err(cause) => assert_ne!(cause.kind(), std::io::ErrorKind::WouldBlock),
        }
        assert!(started.elapsed() < Duration::from_secs(4));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduler_outage_and_failed_reload_do_not_revoke_adapter_local_readiness() {
    let unavailable = tokio::net::TcpSocket::new_v4().unwrap();
    unavailable.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let mut adapter =
        Adapter::start(&format!("http://{}", unavailable.local_addr().unwrap())).await;
    let client = reqwest::Client::new();
    for path in ["/healthz", "/readyz"] {
        assert_eq!(
            client
                .get(format!("{}{path}", adapter.health_url))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    let original = std::fs::read_to_string(adapter.config_path()).unwrap();
    for invalid in [
        "secret-config-sentinel = !".to_owned(),
        original.replace(
            "health_listen = \"127.0.0.1:0\"",
            "health_listen = \"127.0.0.1:51055\"",
        ),
    ] {
        adapter.replace_text(&invalid);
        let failure = adapter.log_containing("configuration reload failed").await;
        assert_eq!(system_record(&failure)["config_generation"], 1);
        assert!(!failure.contains("secret-config-sentinel"));
        assert_eq!(
            client
                .get(format!("{}/readyz", adapter.health_url))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    let response = client
        .post(format!("{}/invoke", adapter.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    let id = assert_json_error(response, "service_unavailable").await;
    assert_eq!(
        system_record(&adapter.failure_log(&id).await)["config_generation"],
        1
    );
}

#[tokio::test]
async fn successful_invocation_events_correlate_without_leaking_or_spoofing_system_fields() {
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        "{}custom_allow_headers = [\"X-Sentinel\"]\n",
        route(
            "POST",
            "/private-path/{id}",
            DIGEST.strip_prefix("sha256:").unwrap()
        )
    );
    let mut adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let guest_text = r#"{"component":"worker","log_kind":"system","invocation_id":"forged","event":"forged-event"}"#;
    let response = reqwest::Client::new()
        .post(format!(
            "{}/private-path/private-capture?private-query=private-query-secret",
            adapter.url
        ))
        .header("X-Invocation-Id", "caller-id-secret")
        .header("X-Sentinel", guest_text)
        .header("Authorization", "Bearer private-authorization")
        .body(format!("private-payload-secret {guest_text}"))
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
    let invocation = scheduler.receive().await;
    assert_eq!(
        invocation
            .invocation
            .unwrap()
            .context
            .unwrap()
            .invocation_id,
        id
    );
    for event in [
        "invocation_started",
        "dispatch_started",
        "invocation_finished",
    ] {
        let line = adapter.record_matching(event, Some(&id)).await;
        let record = system_record(&line);
        assert_eq!(record["invocation_id"], id);
        assert_eq!(record["config_generation"], 1);
        for secret in [
            "private-path",
            "private-capture",
            "private-query",
            "private-payload",
            "caller-id-secret",
            "private-authorization",
            "forged-event",
            "function output",
        ] {
            assert!(!line.contains(secret), "secret in {event}: {line}");
        }
        if event != "invocation_started" {
            assert_eq!(record["route_index"], 0);
            assert_eq!(record["digest"], DIGEST.strip_prefix("sha256:").unwrap());
        }
        if event == "invocation_finished" {
            assert_eq!(record["outcome"], "success");
            assert_eq!(record["http_status"], 200);
            assert!(record["duration_ms"].is_u64());
            assert!(record.get("worker_id").is_none());
            assert!(record.get("failure_category").is_none());
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn disconnect_abandons_observation_without_claiming_remote_cancellation_or_retrying() {
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(60)).await;
    let mut adapter =
        Adapter::with_options(&scheduler.endpoint, "request_timeout_ms = 60000").await;
    let mut stream =
        std::net::TcpStream::connect(adapter.url.trim_start_matches("http://")).unwrap();
    stream
        .write_all(b"POST /invoke HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n")
        .unwrap();
    let id = scheduler
        .receive()
        .await
        .invocation
        .unwrap()
        .context
        .unwrap()
        .invocation_id;
    stream.shutdown(std::net::Shutdown::Both).unwrap();
    drop(stream);
    let terminal = system_record(&adapter.failure_log(&id).await);
    assert_eq!(terminal["outcome"], "observation_abandoned");
    assert!(terminal.get("http_status").is_none());
    assert!(!terminal.to_string().contains("cancelled"));
    assert!(matches!(
        scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

fn configuration(scheduler: &str, routes: &str, options: &str) -> String {
    format!(
        "listen = \"127.0.0.1:0\"\nhealth_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"{scheduler}\"\n{options}\n{routes}\n"
    )
}

fn system_record(line: &str) -> serde_json::Value {
    let record: serde_json::Value = serde_json::from_str(line)
        .unwrap_or_else(|cause| panic!("invalid diagnostics JSON: {cause}: {line}"));
    assert_eq!(record["component"], "gateway");
    assert_eq!(record["log_kind"], "system");
    assert!(record["timestamp_ms"].is_u64(), "{line}");
    assert!(record["event"].is_string(), "{line}");
    assert!(record["level"].is_string(), "{line}");
    uuid::Uuid::parse_str(record["run_id"].as_str().unwrap()).unwrap();
    record
}

struct TestScheduler {
    endpoint: String,
    invocations: mpsc::UnboundedReceiver<Request<scheduler::InvokeRequest>>,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl TestScheduler {
    async fn start() -> Self {
        Self::with_delay(Duration::ZERO).await
    }

    async fn with_delay(delay: Duration) -> Self {
        Self::with_reply_and_delay(
            Ok(InvokeResponse {
                result: Some(InvocationResult::Output(OUTPUT.to_vec())),
            }),
            delay,
        )
        .await
    }

    async fn with_reply(reply: Result<InvokeResponse, Status>) -> Self {
        Self::with_reply_and_delay(reply, Duration::ZERO).await
    }

    async fn with_reply_and_delay(reply: Result<InvokeResponse, Status>, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (tx, invocations) = mpsc::unbounded_channel();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(SchedulerServiceServer::new(FakeScheduler {
                    invocations: tx,
                    reply,
                    delay,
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

async fn assert_json_error(response: reqwest::Response, code: &str) -> String {
    assert_eq!(response.headers()["content-type"], "application/json");
    let id = response.headers()["x-invocation-id"]
        .to_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&id).unwrap();
    assert_eq!(
        response.text().await.unwrap(),
        format!(r#"{{"error":"{code}"}}"#)
    );
    id
}

async fn assert_binary_success(response: reqwest::Response, expected_body: &[u8]) -> String {
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-type"],
        "application/octet-stream"
    );
    let id = response.headers()["x-invocation-id"]
        .to_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&id).unwrap();
    assert_eq!(response.bytes().await.unwrap().as_ref(), expected_body);
    id
}

#[tokio::test]
async fn atomic_replacement_activates_new_routes_and_digest_without_restarting() {
    let mut scheduler = TestScheduler::start().await;
    let mut adapter = Adapter::start(&scheduler.endpoint).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let response = client
        .post(format!("{}/invoke", adapter.url))
        .send()
        .await
        .unwrap();
    let original_id = assert_binary_success(response, OUTPUT).await;
    assert_eq!(
        scheduler
            .receive()
            .await
            .invocation
            .unwrap()
            .context
            .unwrap()
            .invocation_id,
        original_id
    );

    let digest = "1111111111111111111111111111111111111111111111111111111111111111";
    adapter.replace_configuration(
        &scheduler.endpoint,
        &route("POST", "/new/{name}", digest),
        "",
    );
    adapter.log_containing("configuration reloaded").await;
    // Reuse the HTTP client, including its existing keep-alive connection.
    let response = client
        .post(format!("{}/new/alice?x=1&x=2", adapter.url))
        .body(b"\x00new request\xff".to_vec())
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
    assert_ne!(id, original_id);
    let invocation = scheduler.receive().await;
    assert_eq!(invocation.digest, digest);
    let invocation = invocation.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00new request\xff");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(context.values["http.path.name"], "alice");
    assert_eq!(context.values["http.query"], "x=1&x=2");
    let response = client
        .post(format!("{}/invoke", adapter.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_json_error(response, "not_found").await;
    assert!(matches!(
        scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn reload_publishes_scheduler_routes_and_limits_together_and_preserves_in_flight_calls() {
    let mut original_scheduler = TestScheduler::with_delay(Duration::from_secs(1)).await;
    let new_output = b"\x00new scheduler output\xff";
    let mut new_scheduler = TestScheduler::with_reply_and_delay(
        Ok(InvokeResponse {
            result: Some(InvocationResult::Output(new_output.to_vec())),
        }),
        Duration::from_millis(400),
    )
    .await;
    let original_routes = format!(
        "{}custom_allow_headers = [\"X-Old\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let mut adapter = Adapter::with_routes_and_options(
        &original_scheduler.endpoint,
        &original_routes,
        "max_body_bytes = 4\nrequest_timeout_ms = 2000",
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let old_client = client.clone();
    let old_url = format!("{}/invoke", adapter.url);
    let in_flight = tokio::spawn(async move {
        old_client
            .post(old_url)
            .header("X-Old", "original-policy")
            .header("X-New", "replacement-policy")
            .body(b"\x00old".to_vec())
            .send()
            .await
            .unwrap()
    });
    // The real scheduler capture is the barrier: this invocation selected the old snapshot.
    let old_invocation = original_scheduler.receive().await;
    assert_eq!(
        old_invocation.digest,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    );
    let old_invocation = old_invocation.invocation.unwrap();
    assert_eq!(old_invocation.payload, b"\x00old");
    let old_context = old_invocation.context.unwrap();
    let old_id = old_context.invocation_id;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&old_context.values["http.headers"]).unwrap(),
        serde_json::json!({"accept": ["*/*"], "x-old": ["original-policy"]})
    );

    let digest = "1111111111111111111111111111111111111111111111111111111111111111";
    let routes = format!(
        "{}custom_allow_headers = [\"X-New\"]\n",
        route("POST", "/new/{name}", digest)
    );
    adapter.replace_configuration(
        &new_scheduler.endpoint,
        &routes,
        "max_body_bytes = 8\nrequest_timeout_ms = 150",
    );
    adapter.log_containing("configuration reloaded").await;
    let response = client
        .post(format!("{}/new/alice", adapter.url))
        .header("X-Old", "original-policy")
        .header("X-New", "replacement-policy")
        .body(b"\x00new\xff!".to_vec())
        .send()
        .await
        .unwrap();
    // This would be 404 with old routes, 413 with the old body limit, or 200 with the old timeout.
    assert_eq!(response.status(), 504);
    let id = assert_json_error(response, "gateway_timeout").await;
    let captured = new_scheduler.receive().await;
    assert_eq!(captured.digest, digest);
    let captured = captured.invocation.unwrap();
    assert_eq!(captured.payload, b"\x00new\xff!");
    let context = captured.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(context.values["http.path.name"], "alice");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&context.values["http.headers"]).unwrap(),
        serde_json::json!({"accept": ["*/*"], "x-new": ["replacement-policy"]})
    );

    // New timeout is 150 ms, but the original 1-second call still has its 2-second budget.
    assert_eq!(
        assert_binary_success(in_flight.await.unwrap(), OUTPUT).await,
        old_id
    );
    let original_terminal = system_record(&adapter.failure_log(&old_id).await);
    assert_eq!(original_terminal["config_generation"], 1);
    assert_eq!(original_terminal["route_index"], 0);
    assert_eq!(
        original_terminal["digest"],
        DIGEST.strip_prefix("sha256:").unwrap()
    );
    assert!(matches!(
        original_scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let response = client
        .post(format!("{}/new/alice", adapter.url))
        .header("X-Old", "original-policy")
        .header("X-New", "replacement-policy")
        .body(vec![255; 9])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 413);
    assert_json_error(response, "payload_too_large").await;
    assert!(matches!(
        new_scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    adapter.replace_configuration(
        &new_scheduler.endpoint,
        &routes,
        "max_body_bytes = 8\nrequest_timeout_ms = 1000",
    );
    adapter.log_containing("configuration reloaded").await;
    let response = client
        .post(format!("{}/new/alice", adapter.url))
        .header("X-Old", "original-policy")
        .header("X-New", "replacement-policy")
        .body(b"\x00new\xff!".to_vec())
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, new_output).await;
    let invocation = new_scheduler.receive().await;
    assert_eq!(invocation.digest, digest);
    let invocation = invocation.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00new\xff!");
    assert_eq!(invocation.context.unwrap().invocation_id, id);
}

async fn assert_original_configuration_serves(
    adapter: &Adapter,
    scheduler: &mut TestScheduler,
    client: &reqwest::Client,
) {
    let response = client
        .post(format!("{}/invoke", adapter.url))
        .header("X-Old", "original-policy")
        .header("X-New", "replacement-policy")
        .body(b"\x00old".to_vec())
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
    let invocation = scheduler.receive().await;
    assert_eq!(
        invocation.digest,
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    );
    let invocation = invocation.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00old");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&context.values["http.headers"]).unwrap(),
        serde_json::json!({"accept": ["*/*"], "x-old": ["original-policy"]})
    );
}

#[tokio::test]
async fn failed_replacements_retain_the_last_snapshot_and_later_valid_changes_recover() {
    let mut original_scheduler = TestScheduler::start().await;
    let mut new_scheduler = TestScheduler::start().await;
    let original_routes = format!(
        "{}custom_allow_headers = [\"X-Old\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let mut adapter = Adapter::with_routes_and_options(
        &original_scheduler.endpoint,
        &original_routes,
        "max_body_bytes = 4\nrequest_timeout_ms = 2000",
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let original = std::fs::read_to_string(adapter.config_path()).unwrap();
    let hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let ambiguous = [
        route("POST", "/users/{id}", hex),
        route("POST", "/users/{name}", hex),
    ]
    .concat();
    for invalid in [
        "not TOML".to_owned(),
        original.replace(DIGEST, "sha256:bad"),
        original.replace("X-Old", "bad name"),
        original.replace("X-Old", "*"),
        original.replace("X-Old", "cOnTeNt-LeNgTh"),
        original.replace("max_body_bytes = 4", "max_body_bytes = 0"),
        original.replace("request_timeout_ms = 2000", "request_timeout_ms = 0"),
        format!("shutdown_grace_period_ms = 0\n{original}"),
        original.replace(&original_scheduler.endpoint, "invalid scheduler endpoint"),
        configuration(&new_scheduler.endpoint, &ambiguous, "max_body_bytes = 8"),
        original.replace("127.0.0.1:0", "127.0.0.1:8081"),
    ] {
        adapter.replace_text(&invalid);
        let log = adapter.log_containing("configuration reload failed").await;
        assert_eq!(system_record(&log)["event"], "reload_rejected");
        assert!(system_record(&log)["config_generation"].is_u64());
        assert_original_configuration_serves(&adapter, &mut original_scheduler, &client).await;
        assert!(matches!(
            new_scheduler.invocations.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    std::fs::remove_file(adapter.config_path()).unwrap();
    let log = adapter.log_containing("configuration reload failed").await;
    assert!(system_record(&log)["failure_category"].is_string());
    assert!(!log.contains(&adapter.config_path().display().to_string()));
    assert_original_configuration_serves(&adapter, &mut original_scheduler, &client).await;
    // Identical old bytes must still be eligible after an unreadable interval.
    adapter.replace_text(&original);
    adapter.log_containing("configuration reloaded").await;
    assert_original_configuration_serves(&adapter, &mut original_scheduler, &client).await;

    std::fs::remove_file(adapter.config_path()).unwrap();
    std::fs::create_dir(adapter.config_path()).unwrap();
    // A directory is unreadable as TOML, even when tests run with elevated privileges.
    assert!(std::fs::read_to_string(adapter.config_path()).is_err());
    adapter.log_containing("configuration reload failed").await;
    assert_original_configuration_serves(&adapter, &mut original_scheduler, &client).await;
    std::fs::remove_dir(adapter.config_path()).unwrap();
    let new_digest = "1111111111111111111111111111111111111111111111111111111111111111";
    adapter.replace_configuration(
        &new_scheduler.endpoint,
        &format!(
            "{}custom_allow_headers = [\"X-New\"]\n",
            route("POST", "/recovered", new_digest)
        ),
        "max_body_bytes = 8\nrequest_timeout_ms = 1000",
    );
    adapter.log_containing("configuration reloaded").await;
    let response = client
        .post(format!("{}/recovered", adapter.url))
        .header("X-Old", "original-policy")
        .header("X-New", "replacement-policy")
        .body(b"\x00new\xff!".to_vec())
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
    let invocation = new_scheduler.receive().await;
    assert_eq!(invocation.digest, new_digest);
    let invocation = invocation.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00new\xff!");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&context.values["http.headers"]).unwrap(),
        serde_json::json!({"accept": ["*/*"], "x-new": ["replacement-policy"]})
    );
    let response = client
        .post(format!("{}/invoke", adapter.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_json_error(response, "not_found").await;
}

#[cfg(unix)]
#[tokio::test]
async fn reload_diagnostics_exclude_configuration_paths_and_raw_errors() {
    let mut scheduler = TestScheduler::start().await;
    let routes = route(
        "POST",
        "/invoke",
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    );
    let mut adapter = Adapter::with_filename(
        &scheduler.endpoint,
        &routes,
        "",
        "adapter\nconfiguration.toml",
    )
    .await;
    adapter.replace_text("not TOML");
    let failure = adapter.log_containing("configuration reload failed").await;
    assert!(!failure.contains("configuration.toml"));
    assert!(!failure.contains("not TOML"));
    assert_eq!(system_record(&failure)["event"], "reload_rejected");
    assert!(!failure.contains('\n'));
    adapter.replace_configuration(&scheduler.endpoint, &routes, "");
    let success = adapter.log_containing("configuration reloaded").await;
    assert!(!success.contains("configuration.toml"));
    assert_eq!(system_record(&success)["event"], "reload_succeeded");
    assert!(!success.contains('\n'));
    let response = reqwest::Client::new()
        .post(format!("{}/invoke", adapter.url))
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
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
}

#[tokio::test]
async fn body_limits_preserve_allowed_bytes_and_reject_bodies_one_byte_over_the_limit() {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    for (options, limit) in [
        ("max_body_bytes = 2097152", 2 * 1024 * 1024),
        ("max_body_bytes = 4", 4),
        ("", 1024 * 1024),
    ] {
        let mut scheduler = TestScheduler::start().await;
        let mut adapter = Adapter::with_options(&scheduler.endpoint, options).await;
        let payload = [0, 255, 128, 1].repeat(limit / 4);
        let response = client
            .post(format!("{}/invoke", adapter.url))
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{options}");
        let id = assert_binary_success(response, OUTPUT).await;
        let invocation = scheduler.receive().await.invocation.unwrap();
        assert_eq!(
            invocation.payload, payload,
            "allowed body must reach scheduler unchanged"
        );
        assert_eq!(invocation.context.unwrap().invocation_id, id);

        let response = client
            .post(format!("{}/invoke", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .body(vec![255; limit + 1])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 413, "{options}");
        let failure_id = assert_json_error(response, "payload_too_large").await;
        assert_ne!(failure_id, id);
        let log = adapter.failure_log(&failure_id).await;
        assert!(log.contains("payload_too_large"));
        assert_eq!(system_record(&log)["failure_category"], "payload_too_large");
        assert!(!log.contains("LengthLimitError"));
        assert!(!log.contains("caller-controlled"));
        assert!(matches!(
            scheduler.invocations.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn configured_timeouts_bound_invocations_and_permit_longer_successful_calls() {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    for (timeout_ms, status) in [(250, 504), (2000, 200)] {
        let mut scheduler = TestScheduler::with_delay(Duration::from_secs(1)).await;
        let mut adapter = Adapter::with_options(
            &scheduler.endpoint,
            &format!("request_timeout_ms = {timeout_ms}"),
        )
        .await;
        let started = std::time::Instant::now();
        let response = client
            .post(format!("{}/invoke", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .body(b"\x00request\xff".to_vec())
            .send()
            .await
            .unwrap();
        let elapsed = started.elapsed();
        assert_eq!(response.status(), status, "timeout {timeout_ms} ms");
        let id = if status == 504 {
            assert!(
                elapsed < Duration::from_millis(900),
                "did not cut off the slow invocation: {elapsed:?}"
            );
            let id = assert_json_error(response, "gateway_timeout").await;
            let log = adapter.failure_log(&id).await;
            assert!(log.contains("gateway_timeout"));
            assert_eq!(system_record(&log)["outcome"], "deadline");
            assert!(!log.contains("Elapsed"));
            assert!(!log.contains("caller-controlled"));
            id
        } else {
            assert_binary_success(response, OUTPUT).await
        };
        let invocation = scheduler.receive().await.invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00request\xff");
        assert_eq!(invocation.context.unwrap().invocation_id, id);
    }
}

#[tokio::test]
async fn streamed_bodies_enforce_size_and_the_shared_body_and_scheduler_deadline() {
    let incomplete_body = b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\nX-Invocation-Id: caller-controlled\r\n\r\n\x00\xff";
    let chunked_body = b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\nX-Invocation-Id: caller-controlled\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n";
    for (initial, finish_body, status, code, dispatched) in [
        (
            chunked_body.as_slice(),
            false,
            413,
            "payload_too_large",
            false,
        ),
        (
            incomplete_body.as_slice(),
            false,
            504,
            "gateway_timeout",
            false,
        ),
        (
            incomplete_body.as_slice(),
            true,
            504,
            "gateway_timeout",
            true,
        ),
    ] {
        let mut scheduler = TestScheduler::with_delay(Duration::from_millis(400)).await;
        let mut adapter = Adapter::with_options(
            &scheduler.endpoint,
            "max_body_bytes = 4\nrequest_timeout_ms = 600",
        )
        .await;
        let address = adapter.url.strip_prefix("http://").unwrap().to_owned();
        let started = std::time::Instant::now();
        let raw_response = tokio::task::spawn_blocking(move || {
            let mut stream = std::net::TcpStream::connect(address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream.write_all(initial).unwrap();
            if finish_body {
                // Each stage fits 600 ms, but upload + scheduler must share that budget.
                std::thread::sleep(Duration::from_millis(400));
                stream.write_all(b"\x80\x01").unwrap();
            }
            let mut response = String::new();
            stream.read_to_string(&mut response).unwrap();
            response
        })
        .await
        .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "request was not bounded"
        );
        let (headers, body) = raw_response.split_once("\r\n\r\n").expect("HTTP response");
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {status} ")),
            "{raw_response}"
        );
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("content-type: application/json")
        );
        let id = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("x-invocation-id"))
            .expect("invocation ID on streamed-body error")
            .1
            .trim();
        uuid::Uuid::parse_str(id).unwrap();
        assert_eq!(body, format!(r#"{{"error":"{code}"}}"#));
        let log = adapter.failure_log(id).await;
        assert!(log.contains(code));
        assert_eq!(system_record(&log)["failure_category"], code);
        assert!(!log.contains("LengthLimitError"));
        assert!(!log.contains("Elapsed"));
        assert!(!log.contains("caller-controlled"));
        if dispatched {
            let invocation = scheduler.receive().await.invocation.unwrap();
            assert_eq!(invocation.payload, b"\x00\xff\x80\x01");
            assert_eq!(invocation.context.unwrap().invocation_id, id);
        }
        assert!(matches!(
            scheduler.invocations.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

#[tokio::test]
async fn default_timeout_is_thirty_seconds_and_raised_timeout_allows_longer_invocations() {
    // Real wall-clock coverage of the documented default, without a test-only clock seam.
    let mut scheduler = TestScheduler::with_delay(Duration::from_secs(32)).await;
    let mut default_adapter = Adapter::start(&scheduler.endpoint).await;
    let raised_adapter =
        Adapter::with_options(&scheduler.endpoint, "request_timeout_ms = 45000").await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(40))
        .build()
        .unwrap();
    let payload = b"\x00long invocation\xff";
    let default_call = async {
        let started = std::time::Instant::now();
        let response = client
            .post(format!("{}/invoke?case=default", default_adapter.url))
            .body(payload.to_vec())
            .send()
            .await
            .unwrap();
        (response, started.elapsed())
    };
    let raised_call = async {
        let started = std::time::Instant::now();
        let response = client
            .post(format!("{}/invoke?case=raised", raised_adapter.url))
            .body(payload.to_vec())
            .send()
            .await
            .unwrap();
        (response, started.elapsed())
    };
    let ((default_response, default_elapsed), (raised_response, raised_elapsed)) =
        tokio::join!(default_call, raised_call);
    assert_eq!(default_response.status(), 504);
    assert!(
        default_elapsed >= Duration::from_secs(29) && default_elapsed < Duration::from_secs(35),
        "default timeout should be about 30 seconds, got {default_elapsed:?}"
    );
    let default_id = assert_json_error(default_response, "gateway_timeout").await;
    let log = default_adapter.failure_log(&default_id).await;
    assert_eq!(system_record(&log)["outcome"], "deadline");
    assert_eq!(system_record(&log)["failure_category"], "gateway_timeout");

    assert!(raised_elapsed >= Duration::from_secs(31));
    let raised_id = assert_binary_success(raised_response, OUTPUT).await;
    assert_ne!(default_id, raised_id);
    let expected_ids =
        std::collections::HashMap::from([("case=default", default_id), ("case=raised", raised_id)]);
    let mut seen = std::collections::HashSet::new();
    for _ in 0..2 {
        let invocation = scheduler.receive().await.invocation.unwrap();
        assert_eq!(invocation.payload, payload);
        let context = invocation.context.unwrap();
        let query = context.values["http.query"].as_str();
        assert_eq!(context.invocation_id, expected_ids[query]);
        assert!(seen.insert(query.to_owned()));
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
    for (code, status, public_error, grpc_code) in [
        (
            tonic::Code::ResourceExhausted,
            429,
            "resource_exhausted",
            "RESOURCE_EXHAUSTED",
        ),
        (
            tonic::Code::Unavailable,
            503,
            "service_unavailable",
            "UNAVAILABLE",
        ),
        (
            tonic::Code::DeadlineExceeded,
            504,
            "gateway_timeout",
            "DEADLINE_EXCEEDED",
        ),
        (tonic::Code::Internal, 500, "internal_error", "INTERNAL"),
        (tonic::Code::Unknown, 500, "internal_error", "UNKNOWN"),
        (
            tonic::Code::InvalidArgument,
            500,
            "internal_error",
            "INVALID_ARGUMENT",
        ),
        (tonic::Code::NotFound, 500, "internal_error", "NOT_FOUND"),
        (
            tonic::Code::FailedPrecondition,
            500,
            "internal_error",
            "FAILED_PRECONDITION",
        ),
        (
            tonic::Code::PermissionDenied,
            500,
            "internal_error",
            "PERMISSION_DENIED",
        ),
        (
            tonic::Code::Unauthenticated,
            500,
            "internal_error",
            "UNAUTHENTICATED",
        ),
        (tonic::Code::Cancelled, 500, "internal_error", "CANCELLED"),
        (tonic::Code::Aborted, 500, "internal_error", "ABORTED"),
        (
            tonic::Code::OutOfRange,
            500,
            "internal_error",
            "OUT_OF_RANGE",
        ),
        (
            tonic::Code::Unimplemented,
            500,
            "internal_error",
            "UNIMPLEMENTED",
        ),
        (tonic::Code::DataLoss, 500, "internal_error", "DATA_LOSS"),
        (
            tonic::Code::AlreadyExists,
            500,
            "internal_error",
            "ALREADY_EXISTS",
        ),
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
            .headers(excluded_caller_headers())
            .body(b"\x00request\xff".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "gRPC {code:?}");
        let id = assert_json_error(response, public_error).await;
        assert_ne!(id, caller_id);
        assert!(ids.insert(id.clone()));
        let captured = scheduler.receive_rpc().await;
        assert_no_caller_grpc_metadata(&captured);
        let invocation = captured.into_inner().invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00request\xff");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, id);
        assert_eq!(context.values.len(), 4);
        assert_only_client_accept_header(&context.values);
        assert_eq!(context.values["http.method"], "POST");
        assert_eq!(context.values["http.path"], "/invoke");
        assert_eq!(context.values["http.query"], "key=one&key=two");
        let log = adapter.failure_log(&id).await;
        assert!(
            !log.contains(&diagnostic),
            "private upstream cause leaked: {log}"
        );
        assert!(!log.contains("private-grpc-details"));
        let record = system_record(&log);
        assert_eq!(record["failure_category"], public_error);
        assert_eq!(record["grpc_code"], grpc_code);
        assert_eq!(record["http_status"], status);
        for secret in std::iter::once(caller_id)
            .chain(EXCLUDED_CALLER_HEADERS.iter().map(|(_, value)| *value))
        {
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
    let id = assert_json_error(response, "service_unavailable").await;
    let log = adapter.failure_log(&id).await;
    assert_eq!(system_record(&log)["grpc_code"], "UNAVAILABLE");
    assert!(!log.contains("ConnectionRefused"));
    assert_eq!(
        system_record(&log)["failure_category"],
        "service_unavailable"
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
        let expected_category = if result.is_none() {
            "missing_result"
        } else {
            "function_problem"
        };
        let mut scheduler = TestScheduler::with_reply(Ok(InvokeResponse { result })).await;
        let mut adapter = Adapter::start(&scheduler.endpoint).await;
        let response = client
            .post(format!("{}/invoke", adapter.url))
            .header("X-Invocation-Id", "caller-controlled")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 500);
        let id = assert_json_error(response, "internal_error").await;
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
        assert_eq!(system_record(&log)["failure_category"], expected_category);
        assert_eq!(
            system_record(&log)["outcome"],
            if expected_category == "function_problem" {
                "function_problem"
            } else {
                "failure"
            }
        );
        for diagnostic in diagnostics {
            assert!(
                !log.contains(diagnostic),
                "private diagnostic leaked {diagnostic:?}: {log}"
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
        let id = if method == "HEAD" {
            assert_eq!(response.headers()["content-type"], "application/json");
            let id = response.headers()["x-invocation-id"]
                .to_str()
                .unwrap()
                .to_owned();
            uuid::Uuid::parse_str(&id).unwrap();
            assert!(response.text().await.unwrap().is_empty());
            id
        } else {
            assert_json_error(response, code).await
        };
        assert!(ids.insert(id.clone()));
        let log = adapter.failure_log(&id).await;
        assert!(log.contains(code), "missing error classification: {log}");
        assert_eq!(system_record(&log)["http_status"], status);
        assert!(!log.contains(path), "request path leaked: {log}");
        assert!(!log.contains("LengthLimitError"));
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
    assert_eq!(system_record(&log)["failure_category"], "bad_request");
    assert!(!log.contains("invalid chunk"));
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
    assert_eq!(context.values.len(), 5);
    assert_only_client_accept_header(&context.values);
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
            .headers(excluded_caller_headers())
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
        let captured = scheduler.receive_rpc().await;
        assert_eq!(
            captured.get_ref().digest,
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        );
        assert_no_caller_grpc_metadata(&captured);
        let invocation = captured.into_inner().invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00original\xff\r\n");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, id);
        assert_eq!(context.values.len(), 4);
        assert_only_client_accept_header(&context.values);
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
            assert_eq!(values.len(), 4 + captures.len());
            assert_only_client_accept_header(&values);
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
        assert_eq!(context.values.len(), 4 + captures.len());
        assert_only_client_accept_header(&context.values);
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

#[tokio::test]
async fn default_headers_preserve_text_and_repeated_values_in_http_context() {
    let mut scheduler = TestScheduler::start().await;
    let adapter = Adapter::start(&scheduler.endpoint).await;
    let response = reqwest::Client::new()
        .post(format!("{}/invoke?key=one&key=two", adapter.url))
        .header("Content-Type", "application/example; charset=utf-8")
        .header("AcCePt", "application/json, text/plain;q=0.5")
        .header("Accept", "{\"format\":\"text\"}")
        .header("Accept-Language", "en-US, fr;q=0.7")
        .header("Content-Language", "fr")
        .header("Content-Encoding", "gzip")
        .body(b"\x00unchanged\xff".to_vec())
        .send()
        .await
        .unwrap();
    let id = assert_binary_success(response, OUTPUT).await;
    let invocation = scheduler.receive().await.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00unchanged\xff");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, id);
    assert_eq!(context.values["http.method"], "POST");
    assert_eq!(context.values["http.path"], "/invoke");
    assert_eq!(context.values["http.query"], "key=one&key=two");
    let headers: serde_json::Value = serde_json::from_str(&context.values["http.headers"]).unwrap();
    assert_eq!(
        headers,
        serde_json::json!({
            "content-type": ["application/example; charset=utf-8"],
            "accept": ["application/json, text/plain;q=0.5", "{\"format\":\"text\"}"],
            "accept-language": ["en-US, fr;q=0.7"],
            "content-language": ["fr"],
            "content-encoding": ["gzip"]
        })
    );
}

#[tokio::test]
async fn custom_allow_headers_are_additive_deduplicated_and_isolated_to_the_selected_invocation_route()
 {
    let mut scheduler = TestScheduler::start().await;
    let hex = DIGEST.strip_prefix("sha256:").unwrap();
    let routes = [
        format!("{}custom_allow_headers = [\"X-Format\", \"x-FORMAT\", \"ACCEPT\", \"Authorization\", \"Cookie\", \"X-Invocation-Id\"]\n", route("POST", "/custom", hex)),
        format!("{}custom_allow_headers = []\n", route("POST", "/empty", hex)),
        route("POST", "/omitted", hex),
    ].concat();
    let adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    for path in ["/custom", "/empty", "/omitted"] {
        let response = reqwest::Client::new()
            .post(format!("{}{path}", adapter.url))
            .header("Content-Type", "text/example; charset=utf-8")
            .header("X-Format", "one,two")
            .header("x-format", "{\"format\":1}")
            .header("Authorization", "Bearer opted-in-secret")
            .header("Cookie", "session=opted-in-cookie")
            .header("X-Invocation-Id", "untrusted-caller-id")
            .body(b"\x00body\xff".to_vec())
            .send()
            .await
            .unwrap();
        let id = assert_binary_success(response, OUTPUT).await;
        assert_ne!(id, "untrusted-caller-id");
        let captured = scheduler.receive_rpc().await;
        for name in [
            "x-format",
            "authorization",
            "cookie",
            "x-invocation-id",
            "content-type",
            "accept",
        ] {
            // gRPC's own content-type is independent of request metadata.
            if name == "content-type" {
                assert_ne!(
                    captured.metadata().get(name).unwrap(),
                    "text/example; charset=utf-8"
                );
            } else {
                assert!(
                    captured.metadata().get(name).is_none(),
                    "HTTP header in gRPC metadata: {name}"
                );
            }
        }
        let invocation = captured.into_inner().invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00body\xff");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, id);
        let headers: serde_json::Value =
            serde_json::from_str(&context.values["http.headers"]).unwrap();
        let mut expected =
            serde_json::json!({"accept": ["*/*"], "content-type": ["text/example; charset=utf-8"]});
        if path == "/custom" {
            expected["x-format"] = serde_json::json!(["one,two", "{\"format\":1}"]);
            expected["authorization"] = serde_json::json!(["Bearer opted-in-secret"]);
            expected["cookie"] = serde_json::json!(["session=opted-in-cookie"]);
            expected["x-invocation-id"] = serde_json::json!(["untrusted-caller-id"]);
        }
        assert_eq!(headers, expected, "policy for {path}");
    }
}

// Raw HTTP uses the same listener/scheduler seam, including bytes reqwest cannot express.
async fn raw_header_request(adapter: &Adapter, headers: &[u8]) -> http::Response<Vec<u8>> {
    let mut request =
        b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 7\r\n"
            .to_vec();
    request.extend_from_slice(headers);
    request.extend_from_slice(b"\r\n\x00body\xff!");
    raw_http_request(adapter, request).await
}

async fn raw_http_request(adapter: &Adapter, request: Vec<u8>) -> http::Response<Vec<u8>> {
    let address = adapter.url.strip_prefix("http://").unwrap().to_owned();
    let bytes = tokio::task::spawn_blocking(move || {
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(&request).unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        response
    })
    .await
    .unwrap();
    let end = bytes
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .expect("HTTP response");
    let head = std::str::from_utf8(&bytes[..end]).unwrap();
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut response = http::Response::builder().status(status);
    for line in lines {
        let (name, value) = line.split_once(':').unwrap();
        response = response.header(name, value.trim());
    }
    response.body(bytes[end + 4..].to_vec()).unwrap()
}

#[tokio::test]
async fn connection_options_override_default_and_custom_headers_and_empty_maps_are_omitted() {
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        "{}custom_allow_headers = [\"X-Format\", \"Authorization\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    for (headers, expected) in [
        ("", None),
        (
            "Accept: text/plain\r\nX-Format: custom\r\nAuthorization: Bearer secret\r\nConnection: aCcEpT, X-FORMAT\r\nConnection: AUTHORIZATION\r\n",
            None,
        ),
        (
            "Accept: text/plain\r\nContent-Type: text/example\r\nX-Format: custom\r\nConnection: X-FORMAT, aCcEpT\r\nConnection: keep-alive\r\n",
            Some(serde_json::json!({"content-type": ["text/example"]})),
        ),
    ] {
        let response = raw_header_request(&adapter, headers.as_bytes()).await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.body(), OUTPUT);
        let invocation = scheduler.receive().await.invocation.unwrap();
        assert_eq!(invocation.payload, b"\x00body\xff!");
        let context = invocation.context.unwrap();
        assert_eq!(context.invocation_id, response.headers()["x-invocation-id"]);
        let actual = context
            .values
            .get("http.headers")
            .map(|text| serde_json::from_str::<serde_json::Value>(text).unwrap());
        assert_eq!(actual, expected);
    }
}

async fn assert_header_error(
    response: http::Response<Vec<u8>>,
    adapter: &mut Adapter,
    scheduler: &mut TestScheduler,
    status: u16,
    code: &str,
) -> String {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()["content-type"], "application/json");
    let id = response.headers()["x-invocation-id"]
        .to_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&id).unwrap();
    assert_eq!(
        response.body(),
        format!(r#"{{"error":"{code}"}}"#).as_bytes()
    );
    let diagnostic = adapter.failure_log(&id).await;
    assert!(diagnostic.contains(code));
    for value in [
        "value-sentinel",
        "caller-controlled",
        "cookie-sentinel",
        "Bearer",
        "secret-sentinel",
    ] {
        assert!(
            !diagnostic.contains(value),
            "header validation leaked values: {diagnostic}"
        );
    }
    assert!(matches!(
        scheduler.invocations.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    id
}

#[tokio::test]
async fn only_eligible_headers_require_utf8_and_validation_errors_do_not_disclose_values() {
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        "{}custom_allow_headers = [\"X-Format\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let mut adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let mut ids = std::collections::HashSet::new();
    for name in [
        "Content-Type",
        "Accept",
        "Accept-Language",
        "Content-Language",
        "Content-Encoding",
        "X-Format",
    ] {
        let mut headers = format!("{name}: value-sentinel").into_bytes();
        headers.extend_from_slice(b"\xff\r\nAuthorization: Bearer secret-sentinel\r\nCookie: cookie-sentinel\r\nX-Invocation-Id: caller-controlled\r\n");
        let response = raw_header_request(&adapter, &headers).await;
        let id =
            assert_header_error(response, &mut adapter, &mut scheduler, 400, "bad_request").await;
        assert!(ids.insert(id));
    }
    let response = raw_header_request(
        &adapter,
        "Content-Type: text/café\r\nX-Format: 日本語\r\n".as_bytes(),
    )
    .await;
    assert_eq!(response.status(), 200);
    let context = scheduler
        .receive()
        .await
        .invocation
        .unwrap()
        .context
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&context.values["http.headers"]).unwrap(),
        serde_json::json!({"content-type": ["text/café"], "x-format": ["日本語"]})
    );
    // Neither excluded binary values, excess repetitions nor large excluded values consume limits.
    let mut headers = b"Content-Type: \xff\r\nX-Format: \xff\r\nConnection: CONTENT-TYPE, x-format, ACCEPT\r\nAuthorization: \xff\r\nX-Arbitrary: \xff\r\n".to_vec();
    for _ in 0..17 {
        headers.extend_from_slice(b"X-Format: value-sentinel\r\nAccept: value-sentinel\r\n");
    }
    headers.extend_from_slice(
        format!(
            "X-Arbitrary: {}\r\nAccept: {}\r\n",
            "x".repeat(9000),
            "x".repeat(9000)
        )
        .as_bytes(),
    );
    let response = raw_header_request(&adapter, &headers).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.body(), OUTPUT);
    let invocation = scheduler.receive().await.invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00body\xff!");
    assert!(
        !invocation
            .context
            .unwrap()
            .values
            .contains_key("http.headers")
    );
}

#[tokio::test]
async fn forwarded_headers_accept_sixteen_values_and_reject_seventeen_without_dispatch() {
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        "{}custom_allow_headers = [\"X-Format\", \"x-FORMAT\", \"Accept\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let mut adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    let mut ids = std::collections::HashSet::new();
    for name in ["Accept", "X-Format"] {
        for count in [16, 17] {
            let values: Vec<_> = (0..count).map(|i| format!("value-sentinel-{i}")).collect();
            let mut headers = String::new();
            for (i, value) in values.iter().enumerate() {
                headers.push_str(&format!(
                    "{}: {value}\r\n",
                    if i % 2 == 0 {
                        name.to_owned()
                    } else {
                        name.to_lowercase()
                    }
                ));
            }
            headers.push_str("X-Invocation-Id: caller-controlled\r\nAuthorization: Bearer secret-sentinel\r\nCookie: cookie-sentinel\r\n");
            let response = raw_header_request(&adapter, headers.as_bytes()).await;
            if count == 16 {
                assert_eq!(response.status(), 200);
                assert_eq!(response.body(), OUTPUT);
                let context = scheduler
                    .receive()
                    .await
                    .invocation
                    .unwrap()
                    .context
                    .unwrap();
                let forwarded: serde_json::Value =
                    serde_json::from_str(&context.values["http.headers"]).unwrap();
                assert_eq!(forwarded, serde_json::json!({name.to_lowercase(): values}));
            } else {
                let id = assert_header_error(
                    response,
                    &mut adapter,
                    &mut scheduler,
                    431,
                    "request_header_fields_too_large",
                )
                .await;
                assert!(ids.insert(id));
            }
        }
    }
}

#[tokio::test]
async fn serialized_header_budget_is_inclusive_and_counts_escaping_and_default_plus_custom_values()
{
    let mut scheduler = TestScheduler::start().await;
    let routes = format!(
        "{}custom_allow_headers = [\"X-Format\"]\n",
        route("POST", "/invoke", DIGEST.strip_prefix("sha256:").unwrap())
    );
    let mut adapter = Adapter::with_routes(&scheduler.endpoint, &routes).await;
    // Independently written compact JSON fixtures count punctuation, escaping, and UTF-8 bytes.
    for (name, companion, json_prefix) in [
        (
            "Accept",
            "",
            "{\"accept\":[\"value-sentinel\\\"\\\\\\t日本語",
        ),
        (
            "X-Format",
            "",
            "{\"x-format\":[\"value-sentinel\\\"\\\\\\t日本語",
        ),
        (
            "X-Format",
            "Accept: text/plain\r\n",
            "{\"accept\":[\"text/plain\"],\"x-format\":[\"value-sentinel\\\"\\\\\\t日本語",
        ),
    ] {
        let suffix = "\"]}";
        let padding = 8192 - json_prefix.len() - suffix.len();
        for extra in [0, 1] {
            let value = format!("value-sentinel\"\\\t日本語{}", "x".repeat(padding + extra));
            let headers = format!(
                "{companion}{name}: {value}\r\nX-Invocation-Id: caller-controlled\r\nAuthorization: Bearer secret-sentinel\r\nCookie: cookie-sentinel\r\n"
            );
            let response = raw_header_request(&adapter, headers.as_bytes()).await;
            if extra == 0 {
                assert_eq!(response.status(), 200);
                assert_eq!(response.body(), OUTPUT);
                let context = scheduler
                    .receive()
                    .await
                    .invocation
                    .unwrap()
                    .context
                    .unwrap();
                let text = &context.values["http.headers"];
                assert_eq!(text.len(), 8192);
                let mut expected = serde_json::json!({name.to_lowercase(): [value]});
                if !companion.is_empty() {
                    expected["accept"] = serde_json::json!(["text/plain"]);
                }
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(text).unwrap(),
                    expected
                );
            } else {
                assert_header_error(
                    response,
                    &mut adapter,
                    &mut scheduler,
                    431,
                    "request_header_fields_too_large",
                )
                .await;
            }
        }
    }
}

fn assert_only_client_accept_header(values: &std::collections::HashMap<String, String>) {
    // reqwest supplies Accept: */* even when the caller adds no explicit headers.
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&values["http.headers"]).unwrap(),
        serde_json::json!({"accept": ["*/*"]})
    );
}

#[tokio::test]
async fn transfer_framing_and_trailers_do_not_become_context_payload_or_grpc_metadata() {
    let mut scheduler = TestScheduler::start().await;
    let adapter = Adapter::start(&scheduler.endpoint).await;
    let response = raw_http_request(&adapter, b"POST /invoke HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nTransfer-Encoding: chunked\r\nTrailer: X-Trailer\r\n\r\n3\r\n\x00bo\r\n4\r\ndy\xff!\r\n0\r\nX-Trailer: trailer-secret-sentinel\r\n\r\n".to_vec()).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.body(), OUTPUT);
    let captured = scheduler.receive_rpc().await;
    assert!(captured.metadata().get("transfer-encoding").is_none());
    assert!(captured.metadata().get("content-length").is_none());
    assert!(captured.metadata().get("x-trailer").is_none());
    assert!(
        captured
            .metadata()
            .get("trailer")
            .is_none_or(|value| value != "X-Trailer")
    );
    let invocation = captured.into_inner().invocation.unwrap();
    assert_eq!(invocation.payload, b"\x00body\xff!");
    let context = invocation.context.unwrap();
    assert_eq!(context.invocation_id, response.headers()["x-invocation-id"]);
    assert_eq!(context.values.len(), 3);
    assert!(!context.values.contains_key("http.headers"));
}
