//! Best-effort telemetry for native generation POSTs, separate from the durable
//! session journal. Only the transport knows when a physical send is attempted.
use crate::{ModelError, ModelErrorCause, ModelErrorKind};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

#[derive(Clone, Copy, Debug, Default)]
pub struct PhaseTimeouts {
    pub connect: Option<Duration>,
    /// Time from attempt start until the first decoded model event, including headers.
    pub first_event: Option<Duration>,
    /// Maximum silence between decoded events. Keepalives do not reset the timer.
    pub stream_idle: Option<Duration>,
}
impl PhaseTimeouts {
    pub(crate) fn valid(self, total: Duration) -> bool {
        [self.connect, self.first_event, self.stream_idle]
            .into_iter()
            .flatten()
            .all(|d| !d.is_zero() && d <= total)
    }
}

#[derive(Clone, Debug)]
pub enum AttemptStage {
    Send,
    Response {
        status: u16,
        retry_after: Option<Duration>,
        request_id: Option<String>,
    },
    Finished {
        error: Option<ModelErrorKind>,
        cause: Option<ModelErrorCause>,
        emitted: bool,
    },
    /// The operation future was dropped (deadline or cancellation); not evidence of success.
    Abandoned,
}
#[derive(Clone, Debug)]
pub struct AttemptEvent {
    pub target: String,
    pub operation: u64,
    pub attempt: u32,
    pub elapsed: Duration,
    pub stage: AttemptStage,
}
/// A full or closed channel drops diagnostics, never backpressures generation.
#[derive(Clone)]
pub struct AttemptTap {
    alias: String,
    tx: mpsc::Sender<AttemptEvent>,
}
impl AttemptTap {
    pub fn new(
        alias: impl Into<String>,
        tx: mpsc::Sender<AttemptEvent>,
    ) -> Result<Self, ModelError> {
        let alias = alias.into();
        if alias.is_empty()
            || alias.len() > 128
            || !alias
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(crate::invalid("invalid attempt target label"));
        }
        Ok(Self { alias, tx })
    }
}
static NEXT: AtomicU64 = AtomicU64::new(1);
pub(crate) fn operation_id() -> u64 {
    NEXT.fetch_add(1, Ordering::Relaxed)
}
pub(crate) struct Attempt<'a> {
    tap: Option<&'a AttemptTap>,
    operation: u64,
    ordinal: u32,
    started: Instant,
    sent: bool,
    finished: bool,
    pub(crate) first: Option<Instant>,
}
impl<'a> Attempt<'a> {
    pub(crate) fn new(
        tap: Option<&'a AttemptTap>,
        operation: u64,
        ordinal: u32,
        first: Option<Duration>,
    ) -> Self {
        let started = Instant::now();
        Self {
            tap,
            operation,
            ordinal,
            started,
            sent: false,
            finished: false,
            first: first.and_then(|d| started.checked_add(d)),
        }
    }
    fn report(&self, stage: AttemptStage) {
        if let Some(t) = self.tap {
            let _ = t.tx.try_send(AttemptEvent {
                target: t.alias.clone(),
                operation: self.operation,
                attempt: self.ordinal,
                elapsed: self.started.elapsed(),
                stage,
            });
        }
    }
    pub(crate) fn sent_ordinal(&self) -> Option<u32> {
        self.sent.then_some(self.ordinal)
    }
    pub(crate) fn sending(&mut self) {
        self.sent = true;
        self.report(AttemptStage::Send);
    }
    pub(crate) fn response(&self, status: u16, retry_after: Option<Duration>, id: Option<&str>) {
        self.report(AttemptStage::Response {
            status,
            retry_after,
            request_id: id.map(str::to_owned),
        });
    }
    pub(crate) fn finish(&mut self, error: Option<&ModelError>, emitted: bool) {
        self.finished = true;
        if self.sent {
            self.report(AttemptStage::Finished {
                error: error.map(|e| e.kind),
                cause: error.and_then(|e| e.cause),
                emitted,
            });
        }
    }
}
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if self.sent && !self.finished {
            self.report(AttemptStage::Abandoned);
        }
    }
}
pub(crate) fn timeout_error(cause: ModelErrorCause) -> ModelError {
    ModelError::new(
        ModelErrorKind::Network,
        match cause {
            ModelErrorCause::Deadline => "provider operation timed out",
            ModelErrorCause::ConnectTimeout => "provider connection timed out",
            ModelErrorCause::IdleTimeout => "provider event stream stalled",
            _ => "provider first event timed out",
        },
        cause != ModelErrorCause::Deadline,
    )
    .with_cause(cause)
}
pub(crate) async fn bounded<F: std::future::Future>(
    until: Option<Instant>,
    cause: ModelErrorCause,
    f: F,
) -> Result<F::Output, ModelError> {
    match until {
        Some(d) => tokio::time::timeout_at(d, f)
            .await
            .map_err(|_| timeout_error(cause)),
        None => Ok(f.await),
    }
}
