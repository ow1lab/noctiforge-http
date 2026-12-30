use std::{
    io::ErrorKind,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use anyhow::Context;
use arc_swap::ArcSwap;
use noctiforge_protocol::scheduler::scheduler_service_client::SchedulerServiceClient;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};
use tonic::transport::{Channel, Endpoint};

use crate::{config::Config, diagnostics};

const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// One validated generation. Requests retain this Arc through body reading and invocation.
pub struct Snapshot {
    pub generation: u64,
    pub config: Config,
    pub scheduler: SchedulerServiceClient<Channel>,
}

impl Snapshot {
    fn new(config: Config, generation: u64) -> anyhow::Result<Self> {
        let endpoint = Endpoint::from_shared(config.scheduler_endpoint.clone())?;
        Ok(Self {
            generation,
            config,
            scheduler: SchedulerServiceClient::new(endpoint.connect_lazy()),
        })
    }
}

#[derive(Default)]
struct Lifecycle {
    stopping: bool,
    ready: bool,
}

pub struct LiveConfig {
    current: ArcSwap<Snapshot>,
    // Admission, publication, readiness, and stop/capture share a short critical section.
    lifecycle: Mutex<Lifecycle>,
    stop: watch::Sender<bool>,
}

impl LiveConfig {
    pub async fn start(path: PathBuf) -> anyhow::Result<(Arc<Self>, JoinHandle<()>)> {
        // Anchor relative paths without resolving away the configured file or symlink.
        let path = std::path::absolute(path).context("resolving configuration path")?;
        let text = tokio::fs::read_to_string(&path)
            .await
            .with_context(|| format!("reading configuration {}", path.display()))?;
        let initial = Snapshot::new(Config::parse(&text)?, 1)
            .with_context(|| format!("loading configuration {}", path.display()))?;
        let listen = initial.config.listen;
        let health_listen = initial.config.health_listen;
        let (stop, mut stopped) = watch::channel(false);
        let active = Arc::new(Self {
            current: ArcSwap::from_pointee(initial),
            lifecycle: Mutex::new(Lifecycle::default()),
            stop,
        });
        let weak = Arc::downgrade(&active);
        let reload = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stopped.changed() => {},
                _ = watch(path, text, listen, health_listen, weak) => {},
            }
        });
        Ok((active, reload))
    }

    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.current.load_full()
    }

    pub fn admit(&self) -> Option<Arc<Snapshot>> {
        let lifecycle = self.lifecycle.lock().expect("lifecycle lock poisoned");
        if lifecycle.stopping {
            None
        } else {
            Some(self.snapshot())
        }
    }

    /// Called only after both listeners have successfully bound.
    pub fn mark_ready(&self) {
        let mut lifecycle = self.lifecycle.lock().expect("lifecycle lock poisoned");
        if !lifecycle.stopping {
            lifecycle.ready = true;
        }
    }

    pub fn is_ready(&self) -> bool {
        let lifecycle = self.lifecycle.lock().expect("lifecycle lock poisoned");
        lifecycle.ready && !lifecycle.stopping
    }

    pub fn subscribe_stop(&self) -> watch::Receiver<bool> {
        self.stop.subscribe()
    }

    pub fn stop(&self) -> std::time::Instant {
        let mut lifecycle = self.lifecycle.lock().expect("lifecycle lock poisoned");
        lifecycle.stopping = true;
        lifecycle.ready = false;
        let now = std::time::Instant::now();
        // Validation checks representability; fail closed if the clock has since
        // moved too close to the platform's Instant limit.
        let deadline = now
            .checked_add(self.snapshot().config.shutdown_grace_period)
            .unwrap_or(now);
        self.stop.send_replace(true);
        deadline
    }
}

#[derive(PartialEq, Eq)]
enum Source {
    Text(String),
    Unreadable(ErrorKind),
}

async fn watch(
    path: PathBuf,
    initial_text: String,
    listen: SocketAddr,
    health_listen: SocketAddr,
    active: Weak<LiveConfig>,
) {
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
            Err(cause) => Source::Unreadable(cause.kind()),
        };
        if source == previous {
            continue;
        }
        previous = source;
        let candidate = match &previous {
            Source::Text(text) => prepare(text.clone(), listen, health_listen).await,
            Source::Unreadable(_) => Err("config_unreadable"),
        };
        let lifecycle = active.lifecycle.lock().expect("lifecycle lock poisoned");
        if lifecycle.stopping {
            return;
        }
        let current_generation = active.snapshot().generation;
        let candidate = candidate.and_then(|mut snapshot| {
            snapshot.generation = current_generation
                .checked_add(1)
                .ok_or("generation_exhausted")?;
            Ok(snapshot)
        });
        match candidate {
            Ok(snapshot) => {
                let generation = snapshot.generation;
                // The lifecycle lock prevents publication after shutdown and
                // assigns the generation at the same atomic admission boundary.
                active.current.store(Arc::new(snapshot));
                drop(lifecycle);
                let mut record = diagnostics::Record::new("reload_succeeded");
                record.config_generation = Some(generation);
                diagnostics::emit(record);
            }
            Err(category) => {
                drop(lifecycle);
                let mut record = diagnostics::Record::new("reload_rejected");
                record.level = "WARN";
                record.failure_category = Some(category);
                record.config_generation = Some(current_generation);
                diagnostics::emit(record);
            }
        }
    }
}

async fn prepare(
    text: String,
    listen: SocketAddr,
    health_listen: SocketAddr,
) -> Result<Snapshot, &'static str> {
    // Route-table validation can be expensive; never run it on a request's task.
    let config = tokio::task::spawn_blocking(move || Config::parse(&text))
        .await
        .map_err(|_| "validation_failed")?
        .map_err(|_| "config_invalid")?;
    if config.listen != listen || config.health_listen != health_listen {
        return Err("listener_restart_required");
    }
    // The generation is assigned only when publishing, not while validating.
    Snapshot::new(config, 0).map_err(|_| "scheduler_endpoint_invalid")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(limit: usize) -> String {
        format!(
            "listen = \"127.0.0.1:0\"\nhealth_listen = \"127.0.0.1:0\"\nscheduler_endpoint = \"http://127.0.0.1:1\"\nmax_body_bytes = {limit}\nroutes = []\n"
        )
    }

    async fn start() -> (tempfile::NamedTempFile, Arc<LiveConfig>, JoinHandle<()>) {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), config(1024)).unwrap();
        let (active, watcher) = LiveConfig::start(file.path().to_owned()).await.unwrap();
        (file, active, watcher)
    }

    #[tokio::test]
    async fn readiness_is_local_and_stop_cannot_be_reversed() {
        let (_file, active, watcher) = start().await;
        assert!(!active.is_ready());
        assert_eq!(active.snapshot().generation, 1);
        active.mark_ready();
        // Endpoint is unavailable; readiness makes no scheduler promise.
        assert!(active.is_ready());
        active.stop();
        assert!(!active.is_ready());
        assert!(active.admit().is_none());
        active.mark_ready();
        assert!(!active.is_ready());
        watcher.await.unwrap();
    }

    #[tokio::test]
    async fn replacement_rejects_changes_to_either_listener() {
        let listen = "127.0.0.1:0".parse().unwrap();
        for field in ["listen", "health_listen"] {
            let changed = config(1024).replace(
                &format!("{field} = \"127.0.0.1:0\""),
                &format!("{field} = \"127.0.0.1:1\""),
            );
            assert_eq!(
                prepare(changed, listen, listen).await.err(),
                Some("listener_restart_required")
            );
        }
        assert_eq!(
            prepare("invalid".into(), listen, listen).await.err(),
            Some("config_invalid")
        );
    }

    #[tokio::test]
    async fn generations_advance_only_when_replacements_publish() {
        let (file, active, watcher) = start().await;
        active.mark_ready();
        let captured = active.admit().unwrap();
        // Confirm rejection through the source watcher without relying on its logs.
        std::fs::write(file.path(), "invalid = true").unwrap();
        tokio::time::sleep(POLL_INTERVAL * 3).await;
        assert_eq!(active.snapshot().generation, 1);
        assert!(active.is_ready());
        std::fs::write(file.path(), config(2048)).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while active.snapshot().generation == 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(active.snapshot().generation, 2);
        assert_eq!(active.snapshot().config.max_body_bytes, 2048);
        assert_eq!(captured.generation, 1);
        assert_eq!(captured.config.max_body_bytes, 1024);
        // Identical contents do not publish another generation.
        std::fs::write(file.path(), config(2048)).unwrap();
        tokio::time::sleep(POLL_INTERVAL * 3).await;
        assert_eq!(active.snapshot().generation, 2);
        active.stop();
        watcher.await.unwrap();
    }
}
