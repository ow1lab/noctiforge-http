use std::{
    io::Read,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn assert_rejected(args: &[&std::ffi::OsStr]) -> String {
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_noctiforge-http"))
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let start = Instant::now();
    let status = loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "invalid startup configuration did not terminate"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(!status.success());
    let mut stderr = String::new();
    process
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        !stderr.contains("gateway_started"),
        "invalid configuration opened a listener: {stderr}"
    );
    assert!(
        !stderr.is_empty(),
        "startup failure should explain its cause"
    );
    stderr
}

#[test]
fn startup_failures_are_safe_json_and_management_bind_failure_prevents_readiness() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("private-config-path-secret.toml");
    let args = [std::ffi::OsStr::new("--config"), path.as_os_str()];
    let valid = format!(
        "listen = \"127.0.0.1:0\"\nhealth_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"http://127.0.0.1:50051\"\n[[routes]]\nmethod = \"POST\"\npath = \"/private-route-secret\"\nartifact = \"{DIGEST}\"\n"
    );
    std::fs::write(
        &path,
        valid.replace(
            "http://127.0.0.1:50051",
            "http://private-user:private-password-secret@127.0.0.1:50051",
        ),
    )
    .unwrap();
    let stderr = assert_rejected(&args);
    let failure: serde_json::Value = serde_json::from_str(stderr.trim()).unwrap();
    assert_eq!(failure["event"], "startup_failed");
    assert_eq!(failure["component"], "gateway");
    assert_eq!(failure["log_kind"], "system");
    assert!(failure.get("invocation_id").is_none());
    for secret in [
        "private-config-path",
        "private-user",
        "private-password",
        "private-route",
    ] {
        assert!(!stderr.contains(secret), "startup secret leaked: {stderr}");
    }
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std::fs::write(
        &path,
        valid.replace(
            "health_listen = \"127.0.0.1:0\"",
            &format!("health_listen = \"{}\"", occupied.local_addr().unwrap()),
        ),
    )
    .unwrap();
    let stderr = assert_rejected(&args);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(stderr.trim()).unwrap()["event"],
        "startup_failed"
    );
}

#[test]
fn startup_requires_an_explicit_readable_valid_configuration() {
    assert_rejected(&[]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let args = [std::ffi::OsStr::new("--config"), path.as_os_str()];
    assert_rejected(&args); // Missing file.
    std::fs::create_dir(&path).unwrap();
    assert_rejected(&args); // A directory cannot be read as configuration.
    std::fs::remove_dir(&path).unwrap();
    let valid = format!(
        r#"
listen = "127.0.0.1:0"
health_listen = "127.0.0.1:0"
scheduler_endpoint = "http://127.0.0.1:50051"
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
"#
    );
    let cases = [
        "not TOML".to_owned(),
        valid.replace(DIGEST, "sha256:bad"),
        valid.replace(DIGEST, &format!("sha256:{}", "g".repeat(64))),
        valid.replace("sha256:", "sha512:"),
        valid.replace("http://127.0.0.1:50051", "not an endpoint"),
        valid.replace("http://127.0.0.1:50051", "ftp://127.0.0.1:50051"),
        valid.replace("http://127.0.0.1:50051", "http://127.0.0.1:99999"),
        valid.replace("http://127.0.0.1:50051", "http://127.0.0.1:nonnumeric"),
        valid.replace("http://127.0.0.1:50051", "http://127.0.0.1:"),
        valid.replace("http://127.0.0.1:50051", "http://127.0.0.1"),
        valid.replace("http://127.0.0.1:50051", "http://:50051"),
        valid.replace("127.0.0.1:0", "invalid address"),
        valid.replace(
            "health_listen = \"127.0.0.1:0\"",
            "health_listen = \"0.0.0.0:0\"",
        ),
        valid.replace(
            "health_listen = \"127.0.0.1:0\"",
            "health_listen = \"[::]:0\"",
        ),
        valid.replace("method = \"POST\"", "method = \"BAD METHOD\""),
        valid.replace("/invoke", "relative"),
        valid.replace("/invoke", "/invoke?query"),
        valid.replace("/invoke", "/invoke#fragment"),
        valid.replace("/invoke", "/invoke/{"),
        valid.replace("/invoke", "/invoke/%ZZ"),
        valid.replace("artifact =", "unknown_key ="),
        format!(
            "{valid}\n[[routes]]\nmethod = \"POST\"\npath = \"/invoke\"\nartifact = \"{DIGEST}\"\n"
        ),
    ];
    for (index, invalid) in cases.iter().enumerate() {
        eprintln!("startup rejection case {index}");
        std::fs::write(&path, invalid).unwrap();
        assert_rejected(&args);
    }
}

#[test]
fn startup_rejects_invalid_body_timeout_and_shutdown_limits_before_listening() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let args = [std::ffi::OsStr::new("--config"), path.as_os_str()];
    for key in [
        "max_body_bytes",
        "request_timeout_ms",
        "shutdown_grace_period_ms",
    ] {
        for value in [
            "0",
            "-1",
            "1.5",
            "\"1000\"",
            "true",
            "[]",
            "{}",
            "18446744073709551616",
        ] {
            eprintln!("invalid limit: {key} = {value}");
            std::fs::write(
                &path,
                format!(
                    r#"
listen = "127.0.0.1:0"
health_listen = "127.0.0.1:0"
scheduler_endpoint = "http://127.0.0.1:50051"
{key} = {value}
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
"#
                ),
            )
            .unwrap();
            assert_rejected(&args);
        }
    }
}

#[test]
fn startup_rejects_malformed_and_ambiguous_invocation_routes_in_either_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let args = [std::ffi::OsStr::new("--config"), path.as_os_str()];
    let cases: &[&[&str]] = &[
        &["/users/{id}", "/users/{name}"],
        &["/users/{id}", "/users/{id}"],
        &["/users/{id}/posts", "/users/me/{section}"],
        &["/a/{x}/{y}", "/{x}/b/c"],
        &["/users/{}"],
        &["/users/{id"],
        &["/users/id}"],
        &["/users/{{id}}"],
        &["/users/{id}/posts/{id}"],
        &["/users/{first-name}"],
        &["/users/{1id}"],
        &["/users/{a.b}"],
        &["/users/{a b}"],
        &["/users/{id}suffix"],
        &["/users/prefix{id}"],
        &["/users/{*rest}"],
        &["/users/{id?}"],
        &["/users/{id}/%2"],
    ];
    for patterns in cases {
        for reverse in [false, true] {
            let mut patterns = patterns.to_vec();
            if reverse {
                patterns.reverse();
            }
            eprintln!("startup rejection patterns {patterns:?}");
            let mut config =
                "listen = \"127.0.0.1:0\"\nhealth_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"http://127.0.0.1:50051\"\n"
                    .to_owned();
            for pattern in patterns {
                config.push_str(&format!(
                    "[[routes]]\nmethod = \"POST\"\npath = \"{pattern}\"\nartifact = \"{DIGEST}\"\n"
                ));
            }
            std::fs::write(&path, config).unwrap();
            assert_rejected(&args);
        }
    }
}

#[test]
fn omitted_listener_defaults_to_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        format!(
            r#"
health_listen = "127.0.0.1:0"
scheduler_endpoint = "http://127.0.0.1:50051"
[[routes]]
method = "POST"
path = "/invoke"
artifact = "{DIGEST}"
"#
        ),
    )
    .unwrap();
    let mut process = Process(
        Command::new(env!("CARGO_BIN_EXE_noctiforge-http"))
            .arg("--config")
            .arg(path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    // Read readiness on another thread so a broken startup cannot hang this test.
    let stderr = process.0.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        let line = std::io::BufReader::new(stderr)
            .lines()
            .next()
            .unwrap()
            .unwrap();
        let _ = tx.send(line);
    });
    let startup: serde_json::Value =
        serde_json::from_str(&rx.recv_timeout(Duration::from_secs(5)).unwrap()).unwrap();
    assert_eq!(startup["event"], "gateway_started");
    assert_eq!(startup["component"], "gateway");
    assert_eq!(startup["log_kind"], "system");
    assert_eq!(startup["invocation_listen"], "127.0.0.1:8080");
    let health: std::net::SocketAddr = startup["health_listen"].as_str().unwrap().parse().unwrap();
    assert!(health.ip().is_loopback());
    assert_ne!(health.port(), 0);
    assert!(process.0.try_wait().unwrap().is_none());
}

#[test]
fn startup_rejects_malformed_wildcard_and_transport_custom_allow_headers() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("adapter.toml");
    let args = [std::ffi::OsStr::new("--config"), path.as_os_str()];
    for value in [
        "[\"*\"]",
        "[\"X-*\"]",
        "[\"\"]",
        "[\"bad name\"]",
        "[\"bad:name\"]",
        "[\"bad\\r\\nname\"]",
        "[\"café\"]",
        "[\" ACCEPT\"]",
        "[\"Accept \"]",
        "[\"Connection\"]",
        "[\"KEEP-ALIVE\"]",
        "[\"Proxy-Connection\"]",
        "[\"Proxy-Authenticate\"]",
        "[\"Proxy-Authorization\"]",
        "[\"TE\"]",
        "[\"Trailer\"]",
        "[\"Transfer-Encoding\"]",
        "[\"Upgrade\"]",
        "[\"Content-Length\"]",
        "\"accept\"",
        "[1]",
        "true",
        "{}",
    ] {
        eprintln!("invalid custom_allow_headers = {value}");
        std::fs::write(&path, format!(
            "listen = \"127.0.0.1:0\"\nhealth_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"http://127.0.0.1:50051\"\n[[routes]]\nmethod = \"POST\"\npath = \"/invoke\"\nartifact = \"{DIGEST}\"\ncustom_allow_headers = {value}\n"
        )).unwrap();
        assert_rejected(&args);
    }
}
