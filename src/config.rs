use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use serde::Deserialize;

use crate::routing::{InvocationRoute, InvocationRoutes};

pub struct Config {
    pub listen: SocketAddr,
    pub scheduler_endpoint: String,
    pub routes: InvocationRoutes,
    pub max_body_bytes: usize,
    pub request_timeout: Duration,
    pub shutdown_grace_period: Duration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    #[serde(default = "default_listen")]
    listen: SocketAddr,
    scheduler_endpoint: String,
    routes: Vec<InvocationRoute>,
    #[serde(default = "default_max_body_bytes")]
    max_body_bytes: usize,
    #[serde(default = "default_request_timeout_ms")]
    request_timeout_ms: u64,
    #[serde(default = "default_shutdown_grace_period_ms")]
    shutdown_grace_period_ms: u64,
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}

fn default_max_body_bytes() -> usize {
    1024 * 1024
}

fn default_request_timeout_ms() -> u64 {
    30_000
}

fn default_shutdown_grace_period_ms() -> u64 {
    30_000
}

fn positive_duration(milliseconds: u64, name: &str) -> anyhow::Result<Duration> {
    ensure!(milliseconds > 0, "{name} must be a positive integer");
    let duration = Duration::from_millis(milliseconds);
    ensure!(
        Instant::now().checked_add(duration).is_some(),
        "{name} exceeds the supported deadline range"
    );
    Ok(duration)
}

impl Config {
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let file: FileConfig = toml::from_str(text).context("parsing configuration")?;
        Self::validate(file).context("validating configuration")
    }

    fn validate(file: FileConfig) -> anyhow::Result<Self> {
        let uri: http::Uri = file
            .scheduler_endpoint
            .parse()
            .context("invalid scheduler endpoint")?;
        ensure!(
            uri.scheme_str() == Some("http")
                && uri.host().is_some_and(|host| !host.is_empty())
                && uri.port_u16().is_some()
                && !uri
                    .authority()
                    .is_some_and(|authority| authority.as_str().contains('@'))
                && uri.path() == "/"
                && uri.query().is_none(),
            "scheduler_endpoint must be an absolute http://host:port endpoint"
        );
        ensure!(
            file.max_body_bytes > 0,
            "max_body_bytes must be a positive integer"
        );
        let request_timeout = positive_duration(file.request_timeout_ms, "request_timeout_ms")?;
        let shutdown_grace_period =
            positive_duration(file.shutdown_grace_period_ms, "shutdown_grace_period_ms")?;
        Ok(Self {
            listen: file.listen,
            scheduler_endpoint: file.scheduler_endpoint,
            routes: InvocationRoutes::new(file.routes)?,
            max_body_bytes: file.max_body_bytes,
            request_timeout,
            shutdown_grace_period,
        })
    }
}
