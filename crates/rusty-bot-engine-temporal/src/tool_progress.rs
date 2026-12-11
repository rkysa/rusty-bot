//! Best-effort worker progress. Nothing here is an acknowledgment of a tool effect.
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rusty_bot_workspace::{OutputCallback, OutputChunk, OutputStream};
use tokio::sync::watch;

use crate::MAX_SESSION_EVENT_PREVIEW_BYTES;

pub(crate) const PROGRESS_INTERVAL: Duration = Duration::from_millis(250);
const MAX_RAW_CHUNK_BYTES: usize = 4 * 1024;
type Sanitizer = dyn Fn(&str, OutputStream, &[u8]) -> Option<String> + Send + Sync;

/// Worker-local policy for both durable tool previews and local observers.
/// It is independent of model/result middleware and cannot affect receipts.
#[derive(Clone, Default)]
pub struct ToolProgressPolicy(Option<Arc<Sanitizer>>);

impl ToolProgressPolicy {
    /// Suppress progress even on legacy executions.
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Opt in to filtered progress. The callback receives the tool name, stream,
    /// and one untrusted (possibly partial) chunk of at most 4 KiB. Return `None`
    /// unless you can produce safe display text. Prefer allowlisted messages to
    /// substring redaction (secrets can span chunks). Keep the callback fast and
    /// bounded; do not log its input. The host drops oversized chunks and panics,
    /// samples at most four chunks per second per invocation, and strips control
    /// characters and caps output before either preview or observer sees it.
    pub fn sanitized(
        filter: impl Fn(&str, OutputStream, &[u8]) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        Self(Some(Arc::new(filter)))
    }

    pub(crate) fn callback(
        &self,
        tool: &str,
        observer: Option<OutputCallback>,
        preview: Option<watch::Sender<Option<String>>>,
    ) -> Option<OutputCallback> {
        let sanitize = self.0.clone()?;
        if observer.is_none() && preview.is_none() {
            return None;
        }
        let tool = tool.to_owned();
        let last_sample = Mutex::new(None::<Instant>);
        Some(Arc::new(move |chunk: OutputChunk| {
            if chunk.bytes.len() > MAX_RAW_CHUNK_BYTES {
                return;
            }
            // Do not queue a backlog or hold the lock across application code.
            {
                let Ok(mut last) = last_sample.try_lock() else {
                    return;
                };
                let now = Instant::now();
                if last.is_some_and(|last| now.duration_since(last) < PROGRESS_INTERVAL) {
                    return;
                }
                *last = Some(now);
            }
            let Ok(Some(text)) = catch_unwind(AssertUnwindSafe(|| {
                sanitize(&tool, chunk.stream, &chunk.bytes)
            })) else {
                return;
            };
            let mut end = text.len().min(MAX_SESSION_EVENT_PREVIEW_BYTES);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            let text: String = text[..end].chars().filter(|c| !c.is_control()).collect();
            if text.is_empty() {
                return;
            }
            if let Some(preview) = &preview {
                preview.send_replace(Some(text.clone()));
            }
            if let Some(observer) = &observer {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    observer(OutputChunk {
                        stream: chunk.stream,
                        bytes: text.into_bytes(),
                    })
                }));
            }
        }))
    }
}

/// Compatibility path used only if no policy was configured for an unguarded
/// workflow without result middleware. This is not a sanitizer.
pub(crate) fn legacy_callback(
    observer: Option<OutputCallback>,
    preview: Option<watch::Sender<Option<String>>>,
) -> Option<OutputCallback> {
    let Some(preview) = preview else {
        return observer;
    };
    Some(Arc::new(move |chunk: OutputChunk| {
        let limit = chunk.bytes.len().min(MAX_SESSION_EVENT_PREVIEW_BYTES + 1);
        preview.send_replace(Some(
            String::from_utf8_lossy(&chunk.bytes[..limit]).into_owned(),
        ));
        if let Some(observer) = &observer {
            observer(chunk);
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn filters_before_both_sinks_and_caps_rate_and_bytes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let policy = ToolProgressPolicy::sanitized(move |tool, stream, bytes| {
            assert_eq!(
                (tool, stream, bytes),
                ("fixture", OutputStream::Stderr, &b"secret"[..])
            );
            count.fetch_add(1, Ordering::Relaxed);
            Some(format!(
                "\x1b{}",
                "🟢".repeat(MAX_SESSION_EVENT_PREVIEW_BYTES)
            ))
        });
        let output = Arc::new(Mutex::new(Vec::new()));
        let capture = output.clone();
        let (tx, rx) = watch::channel(None);
        let cb = policy
            .callback(
                "fixture",
                Some(Arc::new(move |chunk| capture.lock().unwrap().push(chunk))),
                Some(tx),
            )
            .unwrap();
        cb(OutputChunk {
            stream: OutputStream::Stderr,
            bytes: vec![b'a'; MAX_RAW_CHUNK_BYTES + 1],
        });
        for _ in 0..100 {
            cb(OutputChunk {
                stream: OutputStream::Stderr,
                bytes: b"secret".to_vec(),
            });
        }
        let text = rx.borrow();
        let text = text.as_ref().unwrap();
        assert_eq!(
            text,
            &"🟢".repeat((MAX_SESSION_EVENT_PREVIEW_BYTES - 1) / 4)
        );
        assert_eq!(output.lock().unwrap()[0].bytes, text.as_bytes());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn absent_or_failing_sanitizer_emits_nothing() {
        let (tx, rx) = watch::channel(None);
        assert!(
            ToolProgressPolicy::disabled()
                .callback("tool", None, Some(tx.clone()))
                .is_none()
        );
        for policy in [
            ToolProgressPolicy::sanitized(|_, _, _| None),
            ToolProgressPolicy::sanitized(|_, _, _| panic!("sanitizer fault")),
        ] {
            let cb = policy.callback("tool", None, Some(tx.clone())).unwrap();
            cb(OutputChunk {
                stream: OutputStream::Stdout,
                bytes: b"do not display".to_vec(),
            });
            assert!(rx.borrow().is_none());
        }
    }
}
