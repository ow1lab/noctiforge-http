use std::{net::SocketAddr, path::Path, time::Duration};

use anyhow::{Context, ensure};
use serde::Deserialize;

use crate::routing::{InvocationRoute, InvocationRoutes};

pub struct Config {
    pub listen: SocketAddr,
    pub scheduler_endpoint: String,
    pub routes: InvocationRoutes,
    pub max_body_bytes: usize,
    pub request_timeout: Duration,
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

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading configuration {}", path.display()))?;
        let file: FileConfig = toml::from_str(&text)
            .with_context(|| format!("parsing configuration {}", path.display()))?;
        Self::validate(file).with_context(|| format!("validating configuration {}", path.display()))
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
        ensure!(
            file.request_timeout_ms > 0,
            "request_timeout_ms must be a positive integer"
        );
        Ok(Self {
            listen: file.listen,
            scheduler_endpoint: file.scheduler_endpoint,
            routes: InvocationRoutes::new(file.routes)?,
            max_body_bytes: file.max_body_bytes,
            request_timeout: Duration::from_millis(file.request_timeout_ms),
        })
    }
}
