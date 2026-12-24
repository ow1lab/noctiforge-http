mod config;
mod routing;

use std::{collections::HashMap, convert::Infallible, path::PathBuf, sync::Arc};

use anyhow::Context as _;
use bytes::Bytes;
use clap::Parser;
use http::{StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;

type Request = http::Request<Incoming>;
type Response = http::Response<Full<Bytes>>;
use noctiforge_protocol::{
    invocation::{self, invoke_response::Result as InvocationResult},
    scheduler::{self, scheduler_service_client::SchedulerServiceClient},
};
use tonic::transport::Channel;
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about = "Expose configured NoctiForge artifacts over HTTP")]
struct Args {
    /// Explicit path to the deployment TOML configuration.
    #[arg(long)]
    config: PathBuf,
}

struct App {
    config: config::Config,
    scheduler: SchedulerServiceClient<Channel>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = config::Config::load(&args.config)?;
    let endpoint = tonic::transport::Endpoint::from_shared(config.scheduler_endpoint.clone())?;
    let scheduler = SchedulerServiceClient::new(endpoint.connect_lazy());
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .context("binding HTTP listener")?;
    eprintln!("listening on {}", listener.local_addr()?);
    let app = Arc::new(App { config, scheduler });
    loop {
        let (stream, peer) = listener
            .accept()
            .await
            .context("accepting HTTP connection")?;
        let app = Arc::clone(&app);
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let app = Arc::clone(&app);
                async move { Ok::<_, Infallible>(handle(&app, request).await) }
            });
            if let Err(cause) = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                eprintln!("HTTP connection {peer}: {cause}");
            }
        });
    }
}

async fn handle(app: &App, request: Request) -> Response {
    let id = Uuid::new_v4().to_string();
    let mut response =
        match tokio::time::timeout(app.config.request_timeout, invoke(app, request, &id)).await {
            Ok(response) => response,
            Err(cause) => error(&id, StatusCode::GATEWAY_TIMEOUT, "gateway_timeout", cause),
        };
    response.headers_mut().insert(
        "x-invocation-id",
        id.parse().expect("UUID is a valid header"),
    );
    response
}

async fn invoke(app: &App, request: Request, id: &str) -> Response {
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
    eprintln!(
        "invocation {id}: status={} error={code} cause={cause:?}",
        status.as_u16()
    );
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
