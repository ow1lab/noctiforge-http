use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Context;
use bytes::Bytes;
use http::{Method, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use tokio::{net::TcpListener, task::JoinHandle};

use crate::live_config::LiveConfig;

const MAX_CONNECTIONS: usize = 64;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(2);

/// Separate loopback-only management listener, retained through invocation drain.
/// Dropping the guard cancels the accept loop and its bounded connection set.
pub struct HealthServer {
    pub addr: SocketAddr,
    task: JoinHandle<()>,
}

impl HealthServer {
    pub async fn bind(active: Arc<LiveConfig>) -> anyhow::Result<Self> {
        let listener = TcpListener::bind(active.snapshot().config.health_listen)
            .await
            .context("binding management listener")?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = connections.join_next(), if !connections.is_empty() => {},
                    accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                        let Ok((stream, _)) = accepted else {
                            let mut record = crate::diagnostics::Record::new("management_accept_failed");
                            record.level = "WARN";
                            record.failure_category = Some("accept_failed");
                            crate::diagnostics::emit(record);
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        };
                        let active = Arc::clone(&active);
                        let deadline = tokio::time::Instant::now() + CONNECTION_TIMEOUT;
                        connections.spawn(async move {
                            let service = service_fn(move |request| {
                                let response = response(&request, active.is_ready());
                                async move { Ok::<_, Infallible>(response) }
                            });
                            let mut builder = http1::Builder::new();
                            builder.keep_alive(false).max_headers(32).max_buf_size(8192);
                            let connection = builder.serve_connection(TokioIo::new(stream), service);
                            let _ = tokio::time::timeout_at(deadline, connection).await;
                        });
                    }
                }
            }
        });
        Ok(Self { addr, task })
    }
}

impl Drop for HealthServer {
    fn drop(&mut self) {
        // Never introduce a second shutdown budget or wait on a stalled peer.
        self.task.abort();
    }
}

fn response(request: &http::Request<Incoming>, ready: bool) -> http::Response<Full<Bytes>> {
    probe_response(request.method(), request.uri(), ready)
}

fn probe_response(method: &Method, uri: &http::Uri, ready: bool) -> http::Response<Full<Bytes>> {
    let target = if uri.scheme().is_none() && uri.authority().is_none() {
        uri.path_and_query().map(|target| target.as_str())
    } else {
        None
    };
    let (status, body) = match target {
        Some("/healthz" | "/readyz") if method != Method::GET => {
            (StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n")
        }
        Some("/healthz") => (StatusCode::OK, "ok\n"),
        Some("/readyz") if ready => (StatusCode::OK, "ready\n"),
        Some("/readyz") => (StatusCode::SERVICE_UNAVAILABLE, "not ready\n"),
        _ => (StatusCode::NOT_FOUND, "not found\n"),
    };
    let mut response = http::Response::new(Full::new(Bytes::from_static(body.as_bytes())));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn exact_get_probes_have_static_bodies() {
        for (target, ready, status, expected) in [
            ("/healthz", false, 200, "ok\n"),
            ("/healthz", true, 200, "ok\n"),
            ("/readyz", false, 503, "not ready\n"),
            ("/readyz", true, 200, "ready\n"),
        ] {
            let response = probe_response(&Method::GET, &target.parse().unwrap(), ready);
            assert_eq!(response.status().as_u16(), status);
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn management_listener_serves_local_readiness_through_drain() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "health_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"http://127.0.0.1:1\"\nroutes = []\n",
        ).unwrap();
        let (active, watcher) = LiveConfig::start(file.path().to_owned()).await.unwrap();
        let health = HealthServer::bind(Arc::clone(&active)).await.unwrap();
        assert!(health.addr.ip().is_loopback());
        assert_ne!(health.addr.port(), 0);
        let client = reqwest::Client::new();
        let ready_url = format!("http://{}/readyz", health.addr);
        let live_url = format!("http://{}/healthz", health.addr);
        assert_eq!(client.get(&ready_url).send().await.unwrap().status(), 503);
        active.mark_ready();
        let response = client.get(&ready_url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "ready\n");
        active.stop();
        assert_eq!(client.get(&ready_url).send().await.unwrap().status(), 503);
        let response = client.get(&live_url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "ok\n");
        drop(health);
        watcher.await.unwrap();
    }

    #[tokio::test]
    async fn management_bind_failure_is_reported() {
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            format!(
                "health_listen = \"{}\"\nscheduler_endpoint = \"http://127.0.0.1:1\"\nroutes = []\n",
                occupied.local_addr().unwrap()
            ),
        ).unwrap();
        let (active, watcher) = LiveConfig::start(file.path().to_owned()).await.unwrap();
        assert!(HealthServer::bind(Arc::clone(&active)).await.is_err());
        assert!(!active.is_ready());
        active.stop();
        watcher.await.unwrap();
    }

    #[test]
    fn probes_reject_other_methods_and_targets() {
        for (method, target, status) in [
            (Method::HEAD, "/healthz", 405),
            (Method::POST, "/readyz", 405),
            (Method::GET, "/healthz?secret=value", 404),
            (Method::GET, "/readyz?", 404),
            (Method::GET, "/unknown", 404),
            (Method::GET, "http://example.test/healthz", 404),
            (Method::POST, "/unknown", 404),
        ] {
            assert_eq!(
                probe_response(&method, &target.parse().unwrap(), true)
                    .status()
                    .as_u16(),
                status
            );
        }
    }
}
