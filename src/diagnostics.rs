use std::{
    io::{self, Write},
    net::SocketAddr,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use tokio::sync::oneshot;
use uuid::Uuid;

const CAPACITY: usize = 256;
const MAX_RECORD_BYTES: usize = 4096;

/// Only explicitly selected, safe metadata belongs here. In particular there is
/// intentionally no arbitrary message, error, HTTP path or context-map field.
#[derive(Serialize)]
pub struct Record {
    pub event: &'static str,
    pub level: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_index: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_category: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grpc_code: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invocation_listen: Option<SocketAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health_listen: Option<SocketAddr>,
}

impl Record {
    pub fn new(event: &'static str) -> Self {
        Self {
            event,
            level: "INFO",
            operation: None,
            invocation_id: None,
            config_generation: None,
            route_index: None,
            digest: None,
            duration_ms: None,
            outcome: None,
            http_status: None,
            failure_category: None,
            grpc_code: None,
            invocation_listen: None,
            health_listen: None,
        }
    }
}

#[derive(Serialize)]
struct Envelope<'a> {
    timestamp_ms: u64,
    component: &'static str,
    log_kind: &'static str,
    target: &'static str,
    run_id: &'a str,
    #[serde(flatten)]
    record: &'a Record,
}

struct Diagnostics {
    events: mpsc::SyncSender<Event>,
    startup: mpsc::SyncSender<String>,
    run_id: String,
    startup_sent: AtomicBool,
}

enum Event {
    Line(String),
    Flush(oneshot::Sender<()>),
}

static DIAGNOSTICS: OnceLock<Diagnostics> = OnceLock::new();

/// The detached writer is never joined: a stalled stderr must not delay exit.
pub fn init() -> io::Result<()> {
    let (events, receiver) = mpsc::sync_channel(CAPACITY);
    let (startup, first) = mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("diagnostics".into())
        .spawn(move || {
            // Reloads may already be queued, but startup discovery is first.
            let Ok(line) = first.recv() else { return };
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
    assert!(
        DIAGNOSTICS
            .set(Diagnostics {
                events,
                startup,
                run_id: Uuid::new_v4().to_string(),
                startup_sent: AtomicBool::new(false),
            })
            .is_ok()
    );
    Ok(())
}

fn encode(record: &Record, run_id: &str) -> Option<String> {
    // These are the only owned strings in a record. Reject oversized metadata
    // before serialization as well as bounding the final queued representation.
    if record
        .invocation_id
        .as_ref()
        .is_some_and(|id| id.len() > 36)
        || record
            .digest
            .as_ref()
            .is_some_and(|digest| digest.len() > 64)
    {
        return None;
    }
    let envelope = Envelope {
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u64::MAX as u128) as u64,
        component: "gateway",
        log_kind: "system",
        target: "noctiforge_http",
        run_id,
        record,
    };
    let line = serde_json::to_string(&envelope).ok()?;
    (line.len() <= MAX_RECORD_BYTES).then_some(line)
}

/// Protected first event; never waits for the writer or a working sink.
pub fn startup(mut record: Record) {
    if let Some(diagnostics) = DIAGNOSTICS.get() {
        if diagnostics.startup_sent.swap(true, Ordering::Relaxed) {
            // Errors after listener startup belong to the ordinary stream, not
            // the one-shot discovery lane the writer has already consumed.
            if record.event == "startup_failed" {
                record.event = "gateway_failed";
                record.failure_category = Some("runtime_failed");
            }
            emit(record);
        } else if let Some(line) = encode(&record, &diagnostics.run_id) {
            let _ = diagnostics.startup.try_send(line);
        }
    }
}

/// Drop diagnostics rather than blocking any runtime thread on a full sink.
pub fn emit(record: Record) {
    if let Some(diagnostics) = DIAGNOSTICS.get()
        && let Some(line) = encode(&record, &diagnostics.run_id)
    {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_envelope_has_independent_trusted_fields() {
        let mut record = Record::new("invocation_finished");
        record.invocation_id = Some(Uuid::new_v4().to_string());
        let line = encode(&record, "process").unwrap();
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["component"], "gateway");
        assert_eq!(value["log_kind"], "system");
        assert_eq!(value["event"], "invocation_finished");
        assert!(value.get("message").is_none());
        assert!(!line.contains('\n'));
    }

    #[test]
    fn oversized_metadata_is_not_queued() {
        let mut record = Record::new("invocation_finished");
        record.digest = Some("x".repeat(MAX_RECORD_BYTES));
        assert!(encode(&record, "process").is_none());
    }
}
