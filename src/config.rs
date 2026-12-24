use std::{collections::HashSet, net::SocketAddr, path::Path};

use anyhow::{Context, ensure};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    pub scheduler_endpoint: String,
    pub routes: Vec<InvocationRoute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvocationRoute {
    pub method: String,
    pub path: String,
    pub artifact: String,
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8080))
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading configuration {}", path.display()))?;
        let mut config: Self = toml::from_str(&text)
            .with_context(|| format!("parsing configuration {}", path.display()))?;
        config
            .validate()
            .with_context(|| format!("validating configuration {}", path.display()))?;
        Ok(config)
    }

    fn validate(&mut self) -> anyhow::Result<()> {
        let uri: http::Uri = self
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
        let mut routes = HashSet::new();
        for route in &mut self.routes {
            http::Method::from_bytes(route.method.as_bytes())
                .context("invalid invocation route method")?;
            let path: http::uri::PathAndQuery = route
                .path
                .parse()
                .context("invalid invocation route path")?;
            ensure!(
                route.path.starts_with('/')
                    && !route.path.contains(['?', '#', '{', '}'])
                    && path.path() == route.path
                    && valid_percent_encoding(&route.path),
                "invocation route path must be a literal absolute path without query, fragment, or captures"
            );
            ensure!(
                routes.insert((route.method.clone(), route.path.clone())),
                "duplicate invocation route"
            );
            let hex = route
                .artifact
                .strip_prefix("sha256:")
                .context("artifact must use sha256:<64 hex digits>")?;
            ensure!(
                hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "artifact must use sha256:<64 hex digits>"
            );
            // Upstream artifact_core::Digest displays and parses bare, lowercase hex.
            route.artifact = hex.to_ascii_lowercase();
        }
        Ok(())
    }
}

pub fn valid_percent_encoding(path: &str) -> bool {
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%'
            && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
        {
            return false;
        }
    }
    true
}
