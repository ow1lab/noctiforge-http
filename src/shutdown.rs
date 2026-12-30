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

#[cfg(not(unix))]
pub struct Signals {
    interrupt: std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>,
    pending: Option<std::io::Result<()>>,
}

#[cfg(not(unix))]
impl Signals {
    pub async fn register() -> anyhow::Result<Self> {
        use std::{future::poll_fn, task::Poll};
        let mut interrupt = Box::pin(tokio::signal::ctrl_c());
        // ctrl_c installs its OS handler on its first poll, not on construction.
        let pending = poll_fn(|cx| {
            Poll::Ready(match interrupt.as_mut().poll(cx) {
                Poll::Ready(result) => Some(result),
                Poll::Pending => None,
            })
        })
        .await;
        if let Some(Err(cause)) = &pending {
            return Err(anyhow::anyhow!("registering Ctrl-C: {cause}"));
        }
        Ok(Self { interrupt, pending })
    }

    pub async fn recv(&mut self) -> anyhow::Result<&'static str> {
        if let Some(result) = self.pending.take() {
            result.context("receiving Ctrl-C")?;
        } else {
            (&mut self.interrupt).await.context("receiving Ctrl-C")?;
        }
        self.interrupt = Box::pin(tokio::signal::ctrl_c());
        Ok("Ctrl-C")
    }
}
