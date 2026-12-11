//! Private I/O helpers for application-provided project context.
use futures::FutureExt;
use std::{future::Future, io::ErrorKind, panic::AssertUnwindSafe, path::Path, time::Duration};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

pub(crate) enum LoadFailure {
    Timeout,
    Panicked,
}

pub(crate) async fn bounded_load<T, F: Future<Output = T>>(
    timeout: Duration,
    load: impl FnOnce(CancellationToken) -> F,
) -> Result<T, LoadFailure> {
    let cancel = CancellationToken::new();
    let _cancel_on_exit = cancel.clone().drop_guard();
    tokio::time::timeout(
        timeout,
        AssertUnwindSafe(async { load(cancel).await }).catch_unwind(),
    )
    .await
    .map_err(|_| LoadFailure::Timeout)?
    .map_err(|_| LoadFailure::Panicked)
}

pub(crate) enum LocalFileError {
    NotFound,
    Unreadable,
    NotRegular,
    InvalidUtf8,
}

fn file_error(error: std::io::Error) -> LocalFileError {
    match error.kind() {
        ErrorKind::NotFound => LocalFileError::NotFound,
        _ => LocalFileError::Unreadable,
    }
}

pub(crate) async fn read_local_text(path: &Path) -> Result<String, LocalFileError> {
    // These paths are trusted application configuration, not a confinement
    // boundary. Check both the final entry and the opened file.
    let metadata = tokio::fs::symlink_metadata(path)
        .await
        .map_err(file_error)?;
    if !metadata.is_file() {
        return Err(LocalFileError::NotRegular);
    }
    let mut file = tokio::fs::File::open(path).await.map_err(file_error)?;
    if !file.metadata().await.map_err(file_error)?.is_file() {
        return Err(LocalFileError::NotRegular);
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).await.map_err(file_error)?;
    String::from_utf8(bytes).map_err(|_| LocalFileError::InvalidUtf8)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    #[tokio::test]
    async fn timeout_cancels_a_pending_loader() {
        let mut token = None;
        let result = bounded_load(Duration::from_millis(5), |cancel| {
            token = Some(cancel);
            pending::<()>()
        })
        .await;
        assert!(matches!(result, Err(LoadFailure::Timeout)));
        assert!(token.unwrap().is_cancelled());
    }

    #[tokio::test]
    async fn dropping_a_load_also_cancels_its_token() {
        let (send, receive) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(bounded_load(Duration::from_secs(10), |cancel| async {
            send.send(cancel).unwrap();
            pending::<()>().await;
        }));
        let token = receive.await.unwrap();
        assert!(!token.is_cancelled());
        task.abort();
        assert!(task.await.err().unwrap().is_cancelled());
        assert!(token.is_cancelled());
    }
}
