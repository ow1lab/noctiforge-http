use std::{
    io::ErrorKind,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Weak},
    time::Duration,
};

use anyhow::{Context, ensure};
use arc_swap::ArcSwap;
use noctiforge_protocol::scheduler::scheduler_service_client::SchedulerServiceClient;
use tokio::time::{Instant, MissedTickBehavior};
use tonic::transport::{Channel, Endpoint};

use crate::config::Config;

const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// One validated generation. Requests retain this Arc through body reading and invocation.
pub struct Snapshot {
    pub config: Config,
    pub scheduler: SchedulerServiceClient<Channel>,
}

impl Snapshot {
    fn new(config: Config) -> anyhow::Result<Self> {
        let endpoint = Endpoint::from_shared(config.scheduler_endpoint.clone())?;
        Ok(Self {
            config,
            scheduler: SchedulerServiceClient::new(endpoint.connect_lazy()),
        })
    }
}

pub struct LiveConfig {
    current: ArcSwap<Snapshot>,
}

impl LiveConfig {
    pub async fn start(path: PathBuf) -> anyhow::Result<Arc<Self>> {
        // Anchor relative paths without resolving away the configured file or symlink.
        let path = std::path::absolute(path).context("resolving configuration path")?;
        let text = tokio::fs::read_to_string(&path)
            .await
            .with_context(|| format!("reading configuration {}", path.display()))?;
        let initial = Snapshot::new(Config::parse(&text)?)
            .with_context(|| format!("loading configuration {}", path.display()))?;
        let listen = initial.config.listen;
        let active = Arc::new(Self {
            current: ArcSwap::from_pointee(initial),
        });
        tokio::spawn(watch(path, text, listen, Arc::downgrade(&active)));
        Ok(active)
    }

    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.current.load_full()
    }
}

#[derive(PartialEq, Eq)]
enum Source {
    Text(String),
    Unreadable(ErrorKind, String),
}

async fn watch(path: PathBuf, initial_text: String, listen: SocketAddr, active: Weak<LiveConfig>) {
    let mut previous = Source::Text(initial_text);
    let mut ticks = tokio::time::interval_at(Instant::now() + POLL_INTERVAL, POLL_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let Some(active) = active.upgrade() else {
            return;
        };
        let source = match tokio::fs::read_to_string(&path).await {
            Ok(text) => Source::Text(text),
            Err(cause) => Source::Unreadable(cause.kind(), cause.to_string()),
        };
        if source == previous {
            continue;
        }
        previous = source;
        let candidate = match &previous {
            Source::Text(text) => prepare(text.clone(), listen).await,
            Source::Unreadable(kind, message) => Err(anyhow::anyhow!(
                "reading configuration: {kind:?}: {message}"
            )),
        };
        match candidate {
            Ok(snapshot) => {
                // Publish routes, channel, and limits with a single pointer swap.
                active.current.store(Arc::new(snapshot));
                eprintln!("configuration reloaded from {}", path.display());
            }
            Err(cause) => {
                let diagnostic = format!("{cause:#}");
                eprintln!(
                    "configuration reload failed for {}: cause={diagnostic:?}; retaining last valid snapshot",
                    path.display()
                );
            }
        }
    }
}

async fn prepare(text: String, listen: SocketAddr) -> anyhow::Result<Snapshot> {
    // Route-table validation can be expensive; never run it on a request's task.
    let config = tokio::task::spawn_blocking(move || Config::parse(&text))
        .await
        .context("validating replacement configuration")??;
    ensure!(config.listen == listen, "listen changes require a restart");
    Snapshot::new(config)
}
