use anyhow::Context as _;

/// Register before readiness, then retain the same signal streams during drain.
#[cfg(unix)]
pub struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    pub async fn register() -> anyhow::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt()).context("registering SIGINT")?,
            terminate: signal(SignalKind::terminate()).context("registering SIGTERM")?,
        })
    }

    pub async fn recv(&mut self) -> anyhow::Result<&'static str> {
        tokio::select! {
            signal = self.interrupt.recv() => {
                signal.context("SIGINT stream closed")?;
                Ok("SIGINT")
            }
            signal = self.terminate.recv() => {
                signal.context("SIGTERM stream closed")?;
                Ok("SIGTERM")
            }
        }
    }
}

#[cfg(windows)]
pub struct Signals {
    interrupt: tokio::signal::windows::CtrlC,
}

#[cfg(windows)]
impl Signals {
    pub async fn register() -> anyhow::Result<Self> {
        Ok(Self {
            interrupt: tokio::signal::windows::ctrl_c().context("registering Ctrl-C")?,
        })
    }

    pub async fn recv(&mut self) -> anyhow::Result<&'static str> {
        self.interrupt
            .recv()
            .await
            .context("Ctrl-C stream closed")?;
        Ok("Ctrl-C")
    }
}

// Tokio's signal feature supports Unix and Windows only.
#[cfg(not(any(unix, windows)))]
compile_error!("shutdown signals require Unix or Windows");
