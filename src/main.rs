mod config;
mod diagnostics;
mod forwarded_headers;
mod live_config;
mod routing;
mod shutdown;

use std::{collections::HashMap, io, path::PathBuf, sync::Arc, time::Instant};

use anyhow::Context as _;
use bytes::Bytes;
use clap::Parser;
use http::{StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;

type Request = http::Request<Incoming>;
type Response = http::Response<Full<Bytes>>;
use live_config::{LiveConfig, Snapshot};
use noctiforge_protocol::{
    invocation::{self, invoke_response::Result as InvocationResult},
    scheduler,
};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about = "Expose configured NoctiForge artifacts over HTTP")]
struct Args {
    /// Explicit path to the deployment TOML configuration.
    #[arg(long)]
    config: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    diagnostics::init().context("starting diagnostics writer")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(args));
    // Cooperative tasks have drained or been aborted. Dropping a runtime would
    // still wait indefinitely for blocking reload validation/filesystem work;
    // do not let that work extend the deadline or delay a forced shutdown.
    runtime.shutdown_background();
    result
}

async fn run(args: Args) -> anyhow::Result<()> {
    let mut signals = shutdown::Signals::register().await?;
    let (active, mut reload) = LiveConfig::start(args.config).await?;
    let listener = tokio::net::TcpListener::bind(active.snapshot().config.listen)
        .await
        .context("binding HTTP listener")?;
    let mut connections = tokio::task::JoinSet::new();
    diagnostics::readiness(format!("listening on {}", listener.local_addr()?));
    let first_signal = loop {
        tokio::select! {
            biased;
            signal = signals.recv() => break signal?,
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, peer) = accepted.context("accepting HTTP connection")?;
                let active = Arc::clone(&active);
                let mut stopped = active.subscribe_stop();
                connections.spawn(async move {
                    let service = service_fn(move |request| {
                        // Admission and snapshot capture are atomic with stop and reload.
                        // Rejected keep-alive/pipelined requests close the connection.
                        let snapshot = active.admit();
                        async move {
                            match snapshot {
                                Some(snapshot) => Ok(handle(&snapshot, request).await),
                                None => Err(io::Error::other("HTTP admission stopped")),
                            }
                        }
                    });
                    let connection = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(connection);
                    let result = if *stopped.borrow_and_update() {
                        connection.as_mut().graceful_shutdown();
                        connection.await
                    } else {
                        tokio::select! {
                            biased;
                            _ = stopped.changed() => {
                                connection.as_mut().graceful_shutdown();
                                connection.await
                            }
                            result = &mut connection => result,
                        }
                    };
                    if let Err(cause) = result {
                        diagnostics::log(format!("HTTP connection {peer}: {cause}"));
                    }
                });
            }
        }
    };
    let deadline = active.stop();
    drop(listener);
    diagnostics::log(format!(
        "shutdown started: {first_signal}; draining HTTP connections"
    ));
    let mut drain = Box::pin(async {
        while connections.join_next().await.is_some() {}
        if let Err(cause) = (&mut reload).await {
            diagnostics::log(format!("configuration reload task: {cause}"));
        }
        diagnostics::log("shutdown drained: all HTTP connections completed".into());
        if let Some(flushed) = diagnostics::flush() {
            let _ = flushed.await;
        }
    });
    let forced = tokio::select! {
        biased;
        signal = signals.recv() => {
            diagnostics::log(format!("shutdown forced: second signal {}", signal?));
            true
        }
        _ = tokio::time::sleep_until(deadline.into()) => {
            diagnostics::log("shutdown grace expired; aborting HTTP connections".into());
            true
        }
        _ = &mut drain => false,
    };
    // Release the drain future's borrows before aborting and reaping owned tasks.
    drop(drain);
    if forced {
        connections.abort_all();
        reload.abort();
        // Aborted futures are reaped when ready; the runtime owns any remaining
        // cancellation and may not wait beyond the same absolute deadline.
        while connections.try_join_next().is_some() {}
    }
    Ok(())
}

async fn handle(app: &Snapshot, request: Request) -> Response {
    let id = Uuid::new_v4().to_string();
    let now = Instant::now();
    let deadline = now.checked_add(app.config.request_timeout).unwrap_or(now);
    let mut response =
        match tokio::time::timeout_at(deadline.into(), invoke(app, request, &id)).await {
            Ok(response) => response,
            Err(cause) => error(&id, StatusCode::GATEWAY_TIMEOUT, "gateway_timeout", cause),
        };
    response.headers_mut().insert(
        "x-invocation-id",
        id.parse().expect("UUID is a valid header"),
    );
    response
}

async fn invoke(app: &Snapshot, request: Request, id: &str) -> Response {
    let path = request.uri().path();
    let selected = match app.config.routes.select(request.method(), path) {
        Ok(selected) => selected,
        Err(cause) => {
            let (status, code) = match cause {
                routing::RouteError::BadRequest => (StatusCode::BAD_REQUEST, "bad_request"),
                routing::RouteError::NotFound => (StatusCode::NOT_FOUND, "not_found"),
                routing::RouteError::MethodNotAllowed => {
                    (StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed")
                }
            };
            return error(
                id,
                status,
                code,
                format!(
                    "route selection failed for {} {path:?}: {cause:?}",
                    request.method()
                ),
            );
        }
    };
    let mut values = HashMap::from([
        ("http.method".to_owned(), request.method().to_string()),
        ("http.path".to_owned(), path.to_owned()),
        (
            "http.query".to_owned(),
            request.uri().query().unwrap_or("").to_owned(),
        ),
    ]);
    values.extend(
        selected
            .captures
            .into_iter()
            .map(|(name, value)| (format!("http.path.{name}"), value)),
    );
    match selected.header_policy.serialize(request.headers()) {
        Ok(Some(headers)) => {
            values.insert("http.headers".to_owned(), headers);
        }
        Ok(None) => {}
        Err(cause) => {
            let (status, code) = match cause {
                forwarded_headers::HeaderError::InvalidText => {
                    (StatusCode::BAD_REQUEST, "bad_request")
                }
                forwarded_headers::HeaderError::TooManyValues
                | forwarded_headers::HeaderError::TooLarge => (
                    StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
                    "request_header_fields_too_large",
                ),
            };
            return error(id, status, code, cause);
        }
    }
    let body = match Limited::new(request.into_body(), app.config.max_body_bytes)
        .collect()
        .await
    {
        Ok(body) => body.to_bytes(),
        Err(cause) => {
            let (status, code) = if cause.is::<http_body_util::LengthLimitError>() {
                (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
            } else {
                (StatusCode::BAD_REQUEST, "bad_request")
            };
            return error(id, status, code, cause);
        }
    };
    let invocation = scheduler::InvokeRequest {
        digest: selected.artifact.to_owned(),
        invocation: Some(invocation::InvokeRequest {
            payload: body.to_vec(),
            context: Some(invocation::Context {
                invocation_id: id.to_owned(),
                values,
            }),
        }),
    };
    match app.scheduler.clone().invoke(invocation).await {
        Ok(reply) => match reply.into_inner().result {
            Some(InvocationResult::Output(output)) => {
                response(StatusCode::OK, "application/octet-stream", output)
            }
            Some(InvocationResult::Problem(problem)) => error(
                id,
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                problem,
            ),
            None => error(
                id,
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "scheduler response missing result",
            ),
        },
        Err(cause) => {
            let (status, code) = match cause.code() {
                tonic::Code::Unavailable => {
                    (StatusCode::SERVICE_UNAVAILABLE, "service_unavailable")
                }
                tonic::Code::ResourceExhausted => {
                    (StatusCode::TOO_MANY_REQUESTS, "resource_exhausted")
                }
                tonic::Code::DeadlineExceeded => (StatusCode::GATEWAY_TIMEOUT, "gateway_timeout"),
                _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
            };
            error(id, status, code, cause)
        }
    }
}

// All application failures go through this helper: diagnostics stay in logs,
// public JSON contains only the stable code, and handle() attaches the same ID.
fn error(
    id: &str,
    status: StatusCode,
    code: &'static str,
    cause: impl std::fmt::Debug,
) -> Response {
    diagnostics::log(format!(
        "invocation {id}: status={} error={code} cause={cause:?}",
        status.as_u16()
    ));
    response(
        status,
        "application/json",
        format!(r#"{{"error":"{code}"}}"#),
    )
}

fn response(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Response {
    let mut response = Response::new(Full::new(body.into()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static(content_type),
    );
    response
}
