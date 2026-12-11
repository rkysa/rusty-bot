use rusty_bot_skills::{is_script, valid_binding, MAX_BINDINGS, MAX_CONTROL_BYTES};
use std::{collections::BTreeSet, ffi::OsString, path::PathBuf};

pub(crate) const USAGE: &str = "Usage: skill-run --help | --version | --protocol-version\n       skill-run run --bundle FILE --digest SHA256 --entry MODULE\n                     [--input-json JSON] [--input NAME=FILE]... [--output NAME=FILE]...\n\nOutputs must be new files with existing parent directories.\nReturn a small JSON value and file references on stdout; file contents stay on disk.";

pub(crate) enum Args {
    Help,
    Version,
    Protocol,
    Run(Invocation),
}

pub(crate) struct Invocation {
    pub bundle: PathBuf,
    pub digest: String,
    pub entry: String,
    pub input_json: String,
    pub inputs: Vec<(String, PathBuf)>,
    pub outputs: Vec<(String, PathBuf)>,
}

pub(crate) fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Args, &'static str> {
    let mut args = args.into_iter();
    let head = args
        .next()
        .ok_or("choose `run` or `--protocol-version`; see --help")?;
    if head != "run" {
        if args.next().is_some() {
            return Err("unexpected arguments; see --help");
        }
        return match head.to_str() {
            Some("--help" | "-h") => Ok(Args::Help),
            Some("--version") => Ok(Args::Version),
            Some("--protocol-version") => Ok(Args::Protocol),
            _ => Err("unknown command; see --help"),
        };
    }
    let (mut bundle, mut digest, mut entry, mut input_json) = (None, None, None, None);
    let (mut inputs, mut outputs) = (Vec::new(), Vec::new());
    let mut seen = BTreeSet::new();
    while let Some(flag) = args.next() {
        if flag == "--help"
            && seen.is_empty()
            && inputs.is_empty()
            && outputs.is_empty()
            && args.next().is_none()
        {
            return Ok(Args::Help);
        }
        let value = args
            .next()
            .and_then(|value| value.into_string().ok())
            .ok_or("expected a UTF-8 value after each option")?;
        match flag.to_str() {
            Some("--input") => push_binding(&mut inputs, &value)?,
            Some("--output") => push_binding(&mut outputs, &value)?,
            flag => {
                let flag = flag.ok_or("unknown option; see --help")?;
                if !seen.insert(flag.to_owned()) {
                    return Err("duplicate option");
                }
                match flag {
                    "--bundle" => bundle = Some(path(&value)?),
                    "--digest" => digest = Some(value),
                    "--entry" => entry = Some(value),
                    "--input-json" => input_json = Some(value),
                    _ => return Err("unknown option; see --help"),
                }
            }
        }
    }
    let digest = digest.ok_or("missing --digest")?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err("--digest must be a lowercase SHA-256 digest");
    }
    let entry = entry.ok_or("missing --entry")?;
    if !is_script(&entry) {
        return Err("--entry must be a relative .js or .mjs bundle path");
    }
    let input_json = input_json.unwrap_or_else(|| "null".into());
    if input_json.len() > MAX_CONTROL_BYTES {
        return Err("JSON input exceeds its limit");
    }
    Ok(Args::Run(Invocation {
        bundle: bundle.ok_or("missing --bundle")?,
        digest,
        entry,
        input_json,
        inputs,
        outputs,
    }))
}

fn path(value: &str) -> Result<PathBuf, &'static str> {
    if value.is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        return Err("invalid file path");
    }
    Ok(value.into())
}

fn push_binding(bindings: &mut Vec<(String, PathBuf)>, raw: &str) -> Result<(), &'static str> {
    let (name, file) = raw.split_once('=').ok_or("expected NAME=FILE")?;
    if !valid_binding(name) || bindings.len() == MAX_BINDINGS {
        return Err("invalid binding name or too many bindings");
    }
    if bindings.iter().any(|(other, _)| other == name) {
        return Err("duplicate binding");
    }
    bindings.push((name.into(), path(file)?));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_and_output_may_share_a_name_but_not_repeat_it() {
        let digest = "0".repeat(64);
        let common = [
            "run",
            "--digest",
            &digest,
            "--entry",
            "scripts/copy.mjs",
            "--bundle",
            "bundle.rbsk",
        ];
        let extra = ["--input", "data=a=b.txt", "--output", "data=out.txt"];
        let args = || common.into_iter().chain(extra);
        let Args::Run(run) = parse(args().map(OsString::from)).unwrap() else {
            panic!("expected run")
        };
        assert_eq!(run.inputs, [("data".into(), "a=b.txt".into())]);
        assert_eq!(run.outputs, [("data".into(), "out.txt".into())]);
        assert!(parse(args().chain(["--input", "data=again"]).map(OsString::from)).is_err());
        assert!(parse(args().chain(["--bundle", "again"]).map(OsString::from)).is_err());
    }
}
