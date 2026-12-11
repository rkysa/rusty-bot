# Package and run Agent Skills

A skill bundle is a directory with a `SKILL.md` entry point and optional `references/`, `assets/`, and `scripts/`. Use the [Agent Skills format](https://agentskills.io/specification). The app selects the discovery root. The YAML `name` must match the directory name and use lowercase alphanumerics and single hyphens. An instruction-only bundle can consist of just this file:

```markdown
---
name: report-review
description: Review totals and cite source rows.
---
# Report review

Check the totals before replying.
```

## Register and retain a catalog

Load a `SkillCatalog` over an application-supplied `SkillSource`. The catalog retains a metadata index, not a copy of the bundle contents. File versions, paths, sizes and skill metadata determine the revision. Sessions pin it. Deploy equivalent configuration to every worker serving those sessions and retain the underlying revision; a mismatch fails instead of reading the latest files.

- `LocalSkillSource` scans the configured tree without loading every asset. No symlinks or path escapes; nested bundles are discovered separately. Keep the tree immutable. A recopy to another filesystem is not the same local revision.
- `ObjectSkillSource` uses scoped `ObjectStorage` and a `SkillIndex` (by default `skill-index.json`). Publish files first, then the index with exact paths, sizes and opaque versions from storage. Use immutable keys or revision prefixes. A version check does not recover a prior version from an overwritten key.
- `MemorySkillSource::new` accepts a map of skill name → relative path → `bytes::Bytes`. Use `Bytes::from_static` with inline Rust byte strings or `include_bytes!` to ship a small bundle without a mounted directory. Include `SKILL.md`, the runnable entry, and any imports as separate map entries, then call `into_catalog()`. The host must supply the same bytes after a restart; this source is not persistent storage.
- A custom source implements the `SkillSource` interface. `open_file` streams raw bytes; `read` provides a bounded text page; `list_skills` and `browse` use the metadata index by default.

```rust,no_run
use std::sync::Arc;
use rusty_bot_engine_temporal::Engine;
use rusty_bot_object_eval::{SkillRunPolicy, WasmSkillRunner};
use rusty_bot_skills::{LocalSkillSource, SkillCatalog};
use tokio_util::sync::CancellationToken;

async fn configure(engine: Engine, guest: &[u8]) -> Result<Engine, Box<dyn std::error::Error>> {
    let source = LocalSkillSource::new("skills")?;
    let catalog = Arc::new(SkillCatalog::load(Arc::new(source), CancellationToken::new()).await?);
    let runner = Arc::new(WasmSkillRunner::new(guest, SkillRunPolicy::default())?);
    Ok(engine.with_skill_bundles(catalog, Some(runner), None)?)
}
```

`guest` is trusted application data built as in [object eval](eval.md#install-the-trusted-guest). Pass `None` for the runner to disable standalone execution. The third argument optionally configures an installed shell runner. Duplicate skill names or a pre-registered tool named `skills` are rejected. Start new sessions when migrating a legacy Markdown-only registration. Do not switch the pin on open sessions.

## Skills tool actions

The single `skills` tool uses ordinary tool registration and authorization.

| `action` | Arguments and result |
|---|---|
| `list` | Optional `offset`, `limit`; return skill descriptors and revisions. |
| `browse` | `skill`, optional `directory`, `offset`, `limit`; return paths and sizes. |
| `read` | `skill`, optional `path` (defaults to `SKILL.md`), `offset`, `limit`; return a bounded UTF-8 page. |
| `copy_to_workspace` | `skill`, `paths`, `destination` directory; stream exact bytes and return file references. |
| `run` | `skill`, `entry`, optional `input`, `inputs`, `outputs`; run the pinned module without a copy step. |
| `stage_bundle` | `skill`, archive `destination`, optional `assets`; stage an archive for the shell runner and return its digest and reference. Does not run it. |

Offsets are 1-based; use `next_offset` to continue. List and browse allow 20 items per page. Read allows up to 500 lines with a 16 KiB page limit; the default reader scans at most 32 MiB. Adaptive context can preserve successful `SKILL.md` pages from the active turn, not all skill files. Copies require a streaming destination and are limited to 1 GiB per file or the backend's lower limit. A failed multi-file transfer can leave earlier copies in place.

## Write a runnable module

```js
export async function run({ input, files }) {
  let bytes = 0;
  for await (const chunk of files.readInput('source')) bytes += chunk.length;
  const report = await files.createOutput('report');
  await report.write(encodeUtf8(JSON.stringify({ label: input.label, bytes })));
  await report.close();
  return { bytes };
}
```

Use a `.js` or `.mjs` entry; static and dynamic relative imports must stay inside the pinned bundle. `files.readInput(name)` opens an explicitly bound file once; `files.readResource(path)` streams a read-only bundle resource on demand. Raw binary assets need not be loaded as modules. Open, write, and close every declared output. Use `encodeUtf8` and `decodeUtf8` for byte conversion. Input JSON and return JSON each have a 16 KiB limit; pass files by reference for data.

Execution uses fresh QuickJS/Wasm state without host files, network, env, subprocesses, or npm resolution. Defaults: 4 MiB per loaded module, 16 MiB total modules, 256 modules, and 512 MiB each for combined inputs/resources and for output data, subject to backend limits. App policy sets bounded runtime, memory, concurrency and module limits. Failed runs discard staged outputs. External writes after successful execution are separate, not a multi-file transaction. Check storage before repeating an uncertain write.

## Run the same module three ways

1. **As a tool:** Call `skills` with `{"action":"run","skill":"report-review","entry":"scripts/run.mjs","input":{"label":"draft"},"inputs":{"source":"reports/input.csv"},"outputs":{"report":"reports/result.json"}}`. Bind an exact object revision with `{"path":"reports/input.csv","version":"…"}`. Use fresh output paths; object destinations are conditional creates. Keep returned file versions when exact reads are needed later.
2. **Inside [eval](eval.md):** Opt in with `JsEvaluator::with_skills(catalog, runner)`. Call `await skills.run({ skill, entry, input, inputs, outputs })` in the function body. Read its `value`/`files` and pass scratch files to the next step. Outputs stay in eval scratch unless separately published using enabled publication.
3. **In a Linux shell workspace:** Provision `skill-run` in your own image and set its absolute path in `with_skill_bundles`. Stage the code and desired assets with `stage_bundle`. Feed its returned `archive.path` and `sha256` to the installed runner; only grant the input/output bindings you need.

```sh
skill-run run --bundle scratch/report-review.rbsk --digest "$SHA256" \
  --entry scripts/run.mjs --input-json '{"label":"draft"}' \
  --input source=scratch/input.csv --output report=scratch/output.json
```

Use existing parent directories and fresh output paths. The runner verifies the digest and prints a small JSON receipt, not file bytes. The SDK checks `skill-run --protocol-version` (`rusty-bot-skill-run/2`) when staging and requires streaming sandbox uploads. The package in `packages/skill-run` can be built as an npm tarball with Linux x64 and arm64 binaries and an embedded guest. Install the tested artifact during image creation, e.g. `npm install --global --ignore-scripts ./rusty-bot-skill-run-0.1.0.tgz`. This does not assume a public registry release. Once installed the command does not use Node or download anything. The SDK does not install it at runtime or fall back to another runner.
