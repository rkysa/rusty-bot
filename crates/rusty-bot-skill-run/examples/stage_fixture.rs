//! Stream the shared fixture exactly as the SDK's `skills.stage_bundle` does.
#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use rusty_bot_skills::{stage_bundle, LocalSkillSource, SkillCatalog, MAX_ARCHIVE_BYTES};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;
    use tokio_util::sync::CancellationToken;

    let mut args = std::env::args_os().skip(1);
    let destination = args.next().ok_or("pass the archive path")?;
    let root = args.next().unwrap_or_else(|| {
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/skills").into()
    });
    let mut assets = vec!["assets/label.txt".into()];
    for arg in args {
        assets.push(arg.into_string().map_err(|_| "asset must be UTF-8")?);
    }
    let source = LocalSkillSource::new(root)?;
    let cancel = CancellationToken::new();
    let catalog = SkillCatalog::load(Arc::new(source), cancel.clone()).await?;
    let bundle = catalog.get("row-count")?;
    let mut staged = stage_bundle(&bundle, &assets, MAX_ARCHIVE_BYTES, cancel)?;
    let digest = staged.digest();
    let mut file = tokio::fs::File::create(destination).await?;
    while let Some(chunk) = std::future::poll_fn(|cx| staged.chunks.as_mut().poll_next(cx)).await {
        file.write_all(&chunk?).await?;
    }
    file.flush().await?;
    println!("{}", digest.finished()?);
    Ok(())
}

#[cfg(not(unix))]
fn main() {
    eprintln!("The local fixture source requires a Unix host");
    std::process::exit(1);
}
