//! Durable limits for requests waiting to start. A queue deadline never cancels a running turn.
use super::*;

/// Limits for a production session's persisted waiting line. Byte limits count
/// the serialized input, not the eventual provider request or database overhead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionLimits {
    pub max_input_bytes: usize,
    pub max_pending_bytes: usize,
    pub max_pending: usize,
    pub queue_timeout_ms: u64,
    /// Keep these IDs for the life of the session so a delayed retry cannot
    /// start expired work. When full, use a new logical session for new work.
    pub max_never_started: usize,
}

impl Default for AdmissionLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 8 * 1024 * 1024,
            max_pending_bytes: 24 * 1024 * 1024,
            max_pending: 8,
            queue_timeout_ms: 5 * 60 * 1_000,
            max_never_started: 1_024,
        }
    }
}

impl AdmissionLimits {
    pub fn validate(&self) -> Result<(), AdmissionError> {
        if self.max_input_bytes == 0
            || self.max_input_bytes > self.max_pending_bytes
            || self.max_pending_bytes > 64 * 1024 * 1024
            || !(1..=128).contains(&self.max_pending)
            || !(1..=24 * 60 * 60 * 1_000).contains(&self.queue_timeout_ms)
            || self.max_never_started < self.max_pending
            || self.max_never_started > 16_384
        {
            return Err(AdmissionError::InvalidLimits);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum NeverStartedReason {
    #[error("request expired before execution")]
    Expired,
    #[error("session execution closed before the request started")]
    ExecutionClosed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionError {
    #[error("invalid admission limits")]
    InvalidLimits,
    #[error("input exceeds the configured request byte limit")]
    InputTooLarge,
    #[error("session waiting line is full")]
    QueueFull,
    #[error("session has no space for more request IDs; use a new logical session")]
    RetiredIdLimit,
    #[error("the session execution is not ready to receive this request")]
    ExecutionNotReady,
    #[error(transparent)]
    NeverStarted(#[from] NeverStartedReason),
    #[error("workspace could not be prepared before execution")]
    WorkspaceUnavailable,
}

/// Queue evidence in one coherent storage read. An overdue waiting entry is
/// not terminal until a writer atomically retires it or admits it.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedRequest {
    Waiting { expires_at_ms: Option<u64> },
    NeverStarted(NeverStartedReason),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Pending {
    input: StagedInput,
    expires_at_ms: u64,
    bytes: usize,
    timeout_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RequestQueue {
    limits: AdmissionLimits,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pending: BTreeMap<String, Pending>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired: BTreeMap<String, NeverStartedReason>,
}

impl RequestQueue {
    pub(super) fn new(limits: AdmissionLimits) -> Self {
        Self {
            limits,
            pending: BTreeMap::new(),
            retired: BTreeMap::new(),
        }
    }

    pub(super) fn limits(&self) -> AdmissionLimits {
        self.limits
    }

    pub(super) fn status(&self, request: &str) -> Option<QueuedRequest> {
        if let Some(reason) = self.retired.get(request) {
            Some(QueuedRequest::NeverStarted(*reason))
        } else {
            self.pending.get(request).map(|p| QueuedRequest::Waiting {
                expires_at_ms: Some(p.expires_at_ms),
            })
        }
    }

    pub(super) fn stage(
        &mut self,
        request: &str,
        input: &StagedInput,
        now_ms: u64,
        timeout_ms: u64,
    ) -> StorageResult<()> {
        if let Some(reason) = self.retired.get(request) {
            return Err(AdmissionError::NeverStarted(*reason).into());
        }
        if let Some(old) = self.pending.get(request) {
            if &old.input != input || old.timeout_ms != timeout_ms {
                return Err(StorageError::Conflict("request payload or deadline changed".into()));
            }
            if now_ms >= old.expires_at_ms {
                self.retire(request, NeverStartedReason::Expired);
            }
            return Ok(());
        }
        // Reserve a retirement slot before accepting any payload. Never evict an
        // ID merely to make room: an old update may still arrive after a restart.
        if self.retired.len() + self.pending.len() >= self.limits.max_never_started {
            return Err(AdmissionError::RetiredIdLimit.into());
        }
        let bytes = encoded_size(input, self.limits.max_input_bytes)?;
        let (count, used) = self
            .pending
            .values()
            .filter(|p| now_ms < p.expires_at_ms)
            .fold((0usize, 0usize), |(n, used), p| (n + 1, used.saturating_add(p.bytes)));
        if count >= self.limits.max_pending || bytes > self.limits.max_pending_bytes.saturating_sub(used) {
            return Err(AdmissionError::QueueFull.into());
        }
        let expires_at_ms = now_ms.checked_add(self.limits.queue_timeout_ms)
            .ok_or(AdmissionError::InvalidLimits)?;
        self.expire(now_ms);
        self.pending.insert(request.into(), Pending { input: input.clone(), expires_at_ms, bytes, timeout_ms });
        Ok(())
    }

    pub(super) fn begin(
        &mut self,
        request: &str,
        now_ms: u64,
        timeout_ms: u64,
    ) -> StorageResult<Option<StagedInput>> {
        if self.retired.contains_key(request) {
            return Ok(None);
        }
        let pending = self.pending.get(request).ok_or(StorageError::NotFound)?;
        if now_ms >= pending.expires_at_ms {
            self.retire(request, NeverStartedReason::Expired);
            return Ok(None);
        }
        if pending.timeout_ms != timeout_ms {
            return Err(StorageError::Conflict("request execution deadline changed".into()));
        }
        Ok(Some(pending.input.clone()))
    }

    pub(super) fn remove(&mut self, request: &str) {
        self.pending.remove(request);
    }

    fn retire(&mut self, request: &str, reason: NeverStartedReason) {
        if self.pending.remove(request).is_some() {
            self.retired.insert(request.into(), reason);
        }
    }

    pub(super) fn expire(&mut self, now_ms: u64) {
        self.pending.retain(|id, p| {
            if now_ms >= p.expires_at_ms {
                self.retired.insert(id.clone(), NeverStartedReason::Expired);
                false
            } else {
                true
            }
        });
    }

    pub(super) fn close(&mut self) {
        self.retired.extend(std::mem::take(&mut self.pending).into_keys().map(|id| (id, NeverStartedReason::ExecutionClosed)));
    }
}

fn encoded_size(input: &StagedInput, limit: usize) -> Result<usize, AdmissionError> {
    struct Counter { size: usize, limit: usize }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit - self.size {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            self.size += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let mut counter = Counter { size: 0, limit };
    serde_json::to_writer(&mut counter, input).map_err(|_| AdmissionError::InputTooLarge)?;
    Ok(counter.size)
}

impl StoredSession {
    /// Set immutable queue limits on a new reference-runtime session record.
    #[doc(hidden)]
    pub fn configure_admission(&mut self, limits: AdmissionLimits) -> StorageResult<()> {
        limits.validate()?;
        if self.request_queue.is_some() || self.runtime_revision.is_none() || self.owner_run.is_some() {
            return Err(StorageError::Conflict("queue limits require a new runtime session".into()));
        }
        self.request_queue = Some(RequestQueue::new(limits));
        Ok(())
    }

    pub fn admission_limits(&self) -> Option<AdmissionLimits> {
        self.request_queue.as_ref().map(RequestQueue::limits)
    }

    #[doc(hidden)]
    pub fn queued_request(&self, request: &str) -> Option<QueuedRequest> {
        self.request_queue.as_ref().and_then(|q| q.status(request)).or_else(|| {
            self.staged_inputs.contains_key(request).then_some(QueuedRequest::Waiting { expires_at_ms: None })
        })
    }
}
