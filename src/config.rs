use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};

use anyhow::{Context, ensure};
use serde::Deserialize;

use crate::routing::{InvocationRoute, InvocationRoutes};

pub struct Config {
    pub listen: SocketAddr,
    pub health_listen: SocketAddr,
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
    #[serde(default = "default_health_listen")]
    health_listen: SocketAddr,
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

fn default_health_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 51054))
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
        ensure!(
            file.health_listen.ip().is_loopback(),
            "health_listen must be a loopback address"
        );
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
            health_listen: file.health_listen,
            scheduler_endpoint: file.scheduler_endpoint,
            routes: InvocationRoutes::new(file.routes)?,
            max_body_bytes: file.max_body_bytes,
            request_timeout,
            shutdown_grace_period,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(health: &str) -> String {
        format!("{health}\nscheduler_endpoint = \"http://127.0.0.1:50053\"\nroutes = []\n")
    }

    #[test]
    fn management_listener_defaults_to_loopback() {
        let config = Config::parse(&config("")).unwrap();
        assert_eq!(config.health_listen, "127.0.0.1:51054".parse().unwrap());
    }

    #[test]
    fn management_listener_accepts_loopback_and_ephemeral_ports() {
        for address in ["127.0.0.1:0", "127.42.0.1:51054", "[::1]:0"] {
            let config = Config::parse(&config(&format!("health_listen = \"{address}\""))).unwrap();
            assert_eq!(config.health_listen, address.parse().unwrap());
        }
    }

    #[test]
    fn management_listener_rejects_non_loopback_addresses() {
        for address in [
            "0.0.0.0:51054",
            "192.0.2.1:51054",
            "[::]:51054",
            "[2001:db8::1]:51054",
        ] {
            assert!(Config::parse(&config(&format!("health_listen = \"{address}\""))).is_err());
        }
    }
}
