mod config;

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use anyhow::Context as _;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use clap::Parser;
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
    let app = Router::new()
        .fallback(handle)
        .with_state(Arc::new(App { config, scheduler }));
    axum::serve(listener, app).await.context("serving HTTP")
}

async fn handle(State(app): State<Arc<App>>, request: Request) -> Response {
    let id = Uuid::new_v4().to_string();
    let mut response = invoke(&app, request, &id).await;
    response.headers_mut().insert(
        "x-invocation-id",
        id.parse().expect("UUID is a valid header"),
    );
    response
}

async fn invoke(app: &App, request: Request, id: &str) -> Response {
    let path = request.uri().path();
    if !config::valid_percent_encoding(path) {
        return error(StatusCode::BAD_REQUEST, "bad_request");
    }
    let Some(route) = app
        .config
        .routes
        .iter()
        .find(|route| route.path == path && route.method == request.method().as_str())
    else {
        return if app.config.routes.iter().any(|route| route.path == path) {
            error(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed")
        } else {
            error(StatusCode::NOT_FOUND, "not_found")
        };
    };
    let values = HashMap::from([
        ("http.method".to_owned(), request.method().to_string()),
        ("http.path".to_owned(), path.to_owned()),
        (
            "http.query".to_owned(),
            request.uri().query().unwrap_or("").to_owned(),
        ),
    ]);
    let body = match to_bytes(request.into_body(), 1024 * 1024).await {
        Ok(body) => body,
        Err(_) => return error(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
    };
    let invocation = scheduler::InvokeRequest {
        digest: route.artifact.clone(),
        invocation: Some(invocation::InvokeRequest {
            payload: body.to_vec(),
            context: Some(invocation::Context {
                invocation_id: id.to_owned(),
                values,
            }),
        }),
    };
    match app.scheduler.clone().invoke(invocation).await {
        Ok(response) => match response.into_inner().result {
            Some(InvocationResult::Output(output)) => (
                [(header::CONTENT_TYPE, "application/octet-stream")],
                Body::from(output),
            )
                .into_response(),
            problem => {
                eprintln!("invocation {id}: unexpected scheduler result: {problem:?}");
                error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
            }
        },
        Err(cause) => {
            eprintln!("invocation {id}: {cause}");
            error(StatusCode::SERVICE_UNAVAILABLE, "service_unavailable")
        }
    }
}

fn error(status: StatusCode, code: &str) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        format!(r#"{{"error":"{code}"}}"#),
    )
        .into_response()
}
