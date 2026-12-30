mod config;
mod diagnostics;
mod forwarded_headers;
mod health;
mod live_config;
mod routing;
mod shutdown;

use std::{collections::HashMap, io, path::PathBuf, process::ExitCode, sync::Arc, time::Instant};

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

fn main() -> ExitCode {
    let args = Args::parse();
    if diagnostics::init().is_err() {
        return ExitCode::FAILURE;
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            startup_failed();
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(run(args));
    if result.is_err() {
        // Never allow anyhow's top-level Debug formatter to print configuration,
        // file paths or an upstream error chain. Reporting remains best-effort.
        startup_failed();
        runtime.block_on(async {
            if let Some(flushed) = diagnostics::flush() {
                let _ = tokio::time::timeout(std::time::Duration::from_millis(100), flushed).await;
            }
        });
    }
    // Blocking validation and stalled diagnostics must not extend shutdown.
    runtime.shutdown_background();
    if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn startup_failed() {
    let mut record = diagnostics::Record::new("startup_failed");
    record.level = "ERROR";
    record.failure_category = Some("startup_failed");
    diagnostics::startup(record);
}

async fn run(args: Args) -> anyhow::Result<()> {
    let mut signals = shutdown::Signals::register().await?;
    let (active, mut reload) = LiveConfig::start(args.config).await?;
    let listener = tokio::net::TcpListener::bind(active.snapshot().config.listen)
        .await
        .context("binding HTTP listener")?;
    let health = health::HealthServer::bind(Arc::clone(&active)).await?;
    let mut connections = tokio::task::JoinSet::new();
    active.mark_ready();
    let mut started = diagnostics::Record::new("gateway_started");
    started.invocation_listen = Some(listener.local_addr()?);
    started.health_listen = Some(health.addr);
    started.config_generation = Some(active.snapshot().generation);
    diagnostics::startup(started);
    let _first_signal = loop {
        tokio::select! {
            biased;
            signal = signals.recv() => break signal?,
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, _) = accepted.context("accepting HTTP connection")?;
                let active = Arc::clone(&active);
                let mut stopped = active.subscribe_stop();
                connections.spawn(async move {
                    let service = service_fn(move |request| {
                        // Admission and snapshot capture are atomic with stop and reload.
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
                    // Connection errors are not invocation errors: Hyper cannot
                    // attribute them to one request, and raw errors are unsafe.
                    let _ = if *stopped.borrow_and_update() {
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
                });
            }
        }
    };
    let deadline = active.stop();
    drop(listener);
    diagnostics::emit(diagnostics::Record::new("shutdown_started"));
    let mut drain = Box::pin(async {
        while connections.join_next().await.is_some() {}
        if (&mut reload).await.is_err() {
            let mut record = diagnostics::Record::new("reload_task_failed");
            record.failure_category = Some("task_failed");
            record.level = "ERROR";
            diagnostics::emit(record);
        }
        diagnostics::emit(diagnostics::Record::new("shutdown_drained"));
        if let Some(flushed) = diagnostics::flush() {
            let _ = flushed.await;
        }
    });
    let forced = tokio::select! {
        biased;
        signal = signals.recv() => {
            let _ = signal?;
            diagnostics::emit(diagnostics::Record::new("shutdown_forced"));
            true
        }
        _ = tokio::time::sleep_until(deadline.into()) => {
            diagnostics::emit(diagnostics::Record::new("shutdown_grace_expired"));
            true
        }
        _ = &mut drain => false,
    };
    drop(drain);
    if forced {
        connections.abort_all();
        reload.abort();
        while connections.try_join_next().is_some() {}
    }
    // Aborts management work without a second drain budget.
    drop(health);
    Ok(())
}

/// One best-effort terminal record for the handler's observation. Dropping this
/// guard proves only loss of observation, never cancellation of remote work.
struct Observation {
    id: String,
    generation: u64,
    route_index: Option<usize>,
    digest: Option<String>,
    started: Instant,
    outcome: &'static str,
    status: Option<u16>,
    category: Option<&'static str>,
    grpc_code: Option<&'static str>,
}

impl Observation {
    fn new(generation: u64) -> Self {
        let observation = Self {
            id: Uuid::new_v4().to_string(),
            generation,
            route_index: None,
            digest: None,
            started: Instant::now(),
            outcome: "observation_abandoned",
            status: None,
            category: None,
            grpc_code: None,
        };
        diagnostics::emit(observation.record("invocation_started"));
        observation
    }

    fn record(&self, event: &'static str) -> diagnostics::Record {
        let mut record = diagnostics::Record::new(event);
        record.operation = Some("http_invoke");
        record.invocation_id = Some(self.id.clone());
        record.config_generation = Some(self.generation);
        record.route_index = self.route_index;
        record.digest = self.digest.clone();
        record
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        let mut record = self.record("invocation_finished");
        record.duration_ms = Some(self.started.elapsed().as_millis().min(u64::MAX as u128) as u64);
        record.outcome = Some(self.outcome);
        record.http_status = self.status;
        record.failure_category = self.category;
        record.grpc_code = self.grpc_code;
        if self.category.is_some() {
            record.level = "WARN";
        }
        diagnostics::emit(record);
    }
}

async fn handle(app: &Snapshot, request: Request) -> Response {
    let mut observation = Observation::new(app.generation);
    let now = observation.started;
    let deadline = now.checked_add(app.config.request_timeout).unwrap_or(now);
    let mut response = match tokio::time::timeout_at(
        deadline.into(),
        invoke(app, request, &mut observation),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => error(
            &mut observation,
            StatusCode::GATEWAY_TIMEOUT,
            "gateway_timeout",
        ),
    };
    observation.status = Some(response.status().as_u16());
    response.headers_mut().insert(
        "x-invocation-id",
        observation.id.parse().expect("UUID is a valid header"),
    );
    response
}

async fn invoke(app: &Snapshot, request: Request, observation: &mut Observation) -> Response {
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
            return error(observation, status, code);
        }
    };
    observation.route_index = Some(selected.route_index);
    observation.digest = Some(selected.artifact.to_owned());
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
            return error(observation, status, code);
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
            return error(observation, status, code);
        }
    };
    let invocation = scheduler::InvokeRequest {
        digest: selected.artifact.to_owned(),
        invocation: Some(invocation::InvokeRequest {
            payload: body.to_vec(),
            context: Some(invocation::Context {
                invocation_id: observation.id.clone(),
                values,
            }),
        }),
    };
    diagnostics::emit(observation.record("dispatch_started"));
    match app.scheduler.clone().invoke(invocation).await {
        Ok(reply) => match reply.into_inner().result {
            Some(InvocationResult::Output(output)) => {
                observation.outcome = "success";
                response(StatusCode::OK, "application/octet-stream", output)
            }
            Some(InvocationResult::Problem(_)) => {
                let response = error(
                    observation,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                );
                observation.outcome = "function_problem";
                observation.category = Some("function_problem");
                response
            }
            None => {
                let response = error(
                    observation,
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                );
                observation.category = Some("missing_result");
                response
            }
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
            observation.grpc_code = Some(grpc_code(cause.code()));
            error(observation, status, code)
        }
    }
}

fn grpc_code(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "CANCELLED",
        tonic::Code::Unknown => "UNKNOWN",
        tonic::Code::InvalidArgument => "INVALID_ARGUMENT",
        tonic::Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        tonic::Code::NotFound => "NOT_FOUND",
        tonic::Code::AlreadyExists => "ALREADY_EXISTS",
        tonic::Code::PermissionDenied => "PERMISSION_DENIED",
        tonic::Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        tonic::Code::FailedPrecondition => "FAILED_PRECONDITION",
        tonic::Code::Aborted => "ABORTED",
        tonic::Code::OutOfRange => "OUT_OF_RANGE",
        tonic::Code::Unimplemented => "UNIMPLEMENTED",
        tonic::Code::Internal => "INTERNAL",
        tonic::Code::Unavailable => "UNAVAILABLE",
        tonic::Code::DataLoss => "DATA_LOSS",
        tonic::Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

// Public errors remain stable; only static categories enter diagnostics.
fn error(observation: &mut Observation, status: StatusCode, code: &'static str) -> Response {
    observation.outcome = if status == StatusCode::GATEWAY_TIMEOUT {
        "deadline"
    } else {
        "failure"
    };
    observation.category = Some(code);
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
