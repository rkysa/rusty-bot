#[cfg(not(unix))]
compile_error!("skill-run requires a Unix host");

mod args;
mod paths;

use args::{Args, Invocation};
use paths::{Inputs, OutputSet};
use rusty_bot_object_eval::{SkillRunPolicy, WasmSkillRunner};
use rusty_bot_skills::{
    file_stream, open_staged_bundle, RunSpec, SkillRunner, MAX_RUN_FILE_BYTES, RUNNER_PROTOCOL,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::PathBuf,
};
use tokio_util::sync::CancellationToken;

const EMBEDDED_GUEST: Option<&[u8]> = include!(concat!(env!("OUT_DIR"), "/guest.rs"));

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let result = match args::parse(std::env::args_os().skip(1)) {
        Ok(Args::Help) => writeln!(io::stdout().lock(), "{}", args::USAGE).map_err(Into::into),
        Ok(Args::Version) => writeln!(
            io::stdout().lock(),
            "skill-run {}",
            env!("CARGO_PKG_VERSION")
        )
        .map_err(Into::into),
        Ok(Args::Protocol) => load_runner()
            .and_then(|_| writeln!(io::stdout().lock(), "{RUNNER_PROTOCOL}").map_err(Into::into)),
        Ok(Args::Run(invocation)) => execute(invocation).await,
        Err(error) => Err(error.into()),
    };
    if let Err(error) = result {
        eprintln!("skill-run: {error}");
        std::process::exit(1);
    }
}

fn load_runner() -> Result<WasmSkillRunner, Box<dyn std::error::Error>> {
    // Development builds may point at a locally built, trusted guest. A
    // published runner uses its embedded guest and ignores this variable.
    if let Some(bytes) = EMBEDDED_GUEST {
        return Ok(WasmSkillRunner::new(bytes, SkillRunPolicy::default())?);
    }
    let path = std::env::var_os("RUSTY_BOT_SKILL_GUEST")
        .ok_or("this development build requires RUSTY_BOT_SKILL_GUEST")?;
    let bytes = paths::read_limited(std::path::Path::new(&path), 2 * 1024 * 1024)?;
    Ok(WasmSkillRunner::new(&bytes, SkillRunPolicy::default())?)
}

async fn execute(invocation: Invocation) -> Result<(), Box<dyn std::error::Error>> {
    let Invocation {
        bundle,
        digest,
        entry,
        input_json,
        inputs,
        outputs,
    } = invocation;
    let input: Value = serde_json::from_str(&input_json)?;
    let mut output = OutputSet::new(outputs)?;
    let runner = load_runner()?;
    let cancel = CancellationToken::new();
    let signals = paths::cancel_on_signal(cancel.clone())?;
    let bundle = open_staged_bundle(paths::regular_file(&bundle)?, &digest, cancel.clone()).await?;
    let inputs = input_streams(inputs, &cancel)?;
    let result = runner
        .run(
            bundle,
            RunSpec {
                entry,
                input,
                inputs,
                outputs: output.names(),
            },
            cancel.clone(),
        )
        .await?;
    output.stage(result.files, &cancel).await?;
    let summary = json!({"value":result.value,"files":output.references()});
    let mut bytes = serde_json::to_vec(&summary)?;
    bytes.push(b'\n');
    // Keep rollback active until stdout has acknowledged the complete result.
    output.install(&cancel)?;
    let mut stdout = io::stdout().lock();
    stdout.write_all(&bytes)?;
    stdout.flush()?;
    output.finish();
    signals.abort();
    Ok(())
}

fn input_streams(
    bindings: Vec<(String, PathBuf)>,
    cancel: &CancellationToken,
) -> Result<Inputs, Box<dyn std::error::Error>> {
    let mut inputs = BTreeMap::new();
    let mut total = 0;
    for (name, path) in bindings {
        let file = paths::regular_file(&path)?;
        let size = file.metadata()?.len();
        total += size.min(MAX_RUN_FILE_BYTES + 1);
        if total > MAX_RUN_FILE_BYTES {
            return Err("input files exceed the invocation limit".into());
        }
        let stream = file_stream(tokio::fs::File::from_std(file), size, cancel.clone());
        if inputs.insert(name, stream).is_some() {
            return Err("duplicate input binding".into());
        }
    }
    Ok(inputs)
}
