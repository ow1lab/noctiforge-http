use std::{
    io::{self, Write},
    sync::{OnceLock, mpsc},
};

use tokio::sync::oneshot;

const CAPACITY: usize = 256;

struct Diagnostics {
    events: mpsc::SyncSender<Event>,
    readiness: mpsc::SyncSender<String>,
}

enum Event {
    Line(String),
    Flush(oneshot::Sender<()>),
}

static DIAGNOSTICS: OnceLock<Diagnostics> = OnceLock::new();

/// The detached writer is never joined: a stalled stderr must not delay exit.
pub fn init() -> io::Result<()> {
    let (events, receiver) = mpsc::sync_channel(CAPACITY);
    let (readiness, ready) = mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("diagnostics".into())
        .spawn(move || {
            // Reloads may already be queued, but readiness must be the first line.
            let Ok(line) = ready.recv() else {
                return;
            };
            let _ = writeln!(io::stderr(), "{line}");
            while let Ok(event) = receiver.recv() {
                match event {
                    Event::Line(line) => {
                        let _ = writeln!(io::stderr(), "{line}");
                    }
                    Event::Flush(done) => {
                        let _ = io::stderr().flush();
                        let _ = done.send(());
                    }
                }
            }
        })?;
    assert!(DIAGNOSTICS.set(Diagnostics { events, readiness }).is_ok());
    Ok(())
}

pub fn readiness(line: String) {
    if let Some(diagnostics) = DIAGNOSTICS.get() {
        let _ = diagnostics.readiness.try_send(line);
    }
}

/// Drop diagnostics rather than blocking any runtime thread on a full sink.
pub fn log(line: String) {
    if let Some(diagnostics) = DIAGNOSTICS.get() {
        let _ = diagnostics.events.try_send(Event::Line(line));
    }
}

/// A caller may await this barrier only within the original shutdown deadline.
pub fn flush() -> Option<oneshot::Receiver<()>> {
    let (done, flushed) = oneshot::channel();
    DIAGNOSTICS
        .get()?
        .events
        .try_send(Event::Flush(done))
        .ok()?;
    Some(flushed)
}
