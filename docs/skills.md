# Agent Skills bundles

A bundle is a directory with a `SKILL.md` entry point and optional files, such
as `references/`, `assets/`, and `scripts/`. `SKILL.md` starts with YAML
frontmatter containing `name` (the directory name, lowercase alphanumerics and
single hyphens) and `description`, followed by Markdown instructions. See the
[Agent Skills format](https://agentskills.io/specification). The app explicitly
sets the discovery root. Nested skill directories are discovered independently;
files in one bundle don't include files owned by a nested skill. Symbolic links
and paths escaping the source are not supported. An instruction-only skill is
just a bundle with one file, for example `skills/report-review/SKILL.md`:

```markdown
---
name: report-review
description: Review totals and cite source rows.
---
# Report review

Check the totals before replying.
```

## Register a catalog

```rust,ignore
use std::sync::Arc;
use rusty_bot_engine_temporal::Engine;
use rusty_bot_object_eval::{EvalPolicy, JsEvaluator, SkillRunPolicy, WasmSkillRunner};
use rusty_bot_skills::{LocalSkillSource, SkillCatalog, SkillRunner};
use tokio_util::sync::CancellationToken;

# async fn configure(engine: Engine, guest: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
let source = LocalSkillSource::new("skills")?;
let catalog = Arc::new(SkillCatalog::load(Arc::new(source), CancellationToken::new()).await?);
let runner: Arc<dyn SkillRunner> = Arc::new(WasmSkillRunner::new(guest, SkillRunPolicy::default())?);
let engine = engine.with_skill_bundles(catalog.clone(), Some(runner.clone()), None)?;
// Register this evaluator through the app's existing object eval registration.
let evaluator = JsEvaluator::new(guest, EvalPolicy::default())?.with_skills(catalog, runner)?;
# Ok(())
# }
```

`guest` is the trusted QuickJS/Wasm guest built from `guests/object-eval`, not
supplied by a skill. Pass `None` for the worker runner to disable the standalone
`run` action. Duplicate skill names or a registered tool named `skills` are
rejected.

The catalog holds a source and a bounded metadata index, not bundle bytes.
Each revision covers the skill metadata, paths, sizes, and source file versions.
Sessions record the catalog revision. Keep the original source revision and
runner configuration available to all workers serving those sessions; an
unavailable revision is an error, not permission to read `latest`.

- **Local:** `LocalSkillSource` reads bounded `SKILL.md` files to discover
  metadata and records filesystem identities for the other files without
  reading their bodies. Expose a retained immutable tree to the worker. A
  file replaced or changed in place no longer matches the pin. A recopy to a
  different filesystem is not the same local revision; use a shared tree or an
  app-published object index for portable pins across workers.
- **Object storage (including MinIO):** use `ObjectSkillSource::new(storage,
  "configured-prefix")` with the application's scoped `ObjectStorage`.
  Publish a `SkillIndex` as `skill-index.json` (or choose a revision-specific
  key with `with_index_key`). Use the exact size and opaque version returned
  by `open_read`, such as an S3 ETag. Publish files before the index, use
  immutable object keys or prefixes, and retain those objects as long as an
  existing session needs them. The object adapter checks the opened version;
  it does not retrieve a historical version from an overwritten key.

For example, an object index might contain:

```json
{
  "skills": {
    "report-review": {
      "root": "releases/2026-12/report-review",
      "description": "Review totals and cite source rows.",
      "files": {
        "SKILL.md": { "bytes": 134, "version": "use-the-actual-opaque-version" }
      }
    }
  }
}
```

An app-owned `SkillSource` supplies `index`, `list_skills`, `browse`, `read`,
and `open_file`. The default list and browse use pinned metadata. The default
`read` streams a bounded line page; sources may override it to use a line
index. `open_file` is the raw byte stream used by execution and transfer.

If migrating a Markdown-only registration, use a `SKILL.md` as shown above.
Start new sessions for the revised protocol. Existing transcripts are not
rewritten; retain their original deployment if they still need to run.

## Browse and run from the agent

The `skills` tool is registered through the regular tool registry and subject
to the app's tool authorization. Actions:

| Action | Arguments | Result |
| --- | --- | --- |
| `list` | Optional `offset`, `limit` | Skill descriptors, including revisions |
| `browse` | `skill`, optional `directory`, `offset`, `limit` | Relative paths and sizes, not contents |
| `read` | `skill`, optional `path` (default `SKILL.md`), `offset`, `limit` | Bounded UTF-8 line page from the source |
| `copy_to_workspace` | `skill`, `paths`, `destination` directory | Copies exact bytes (including binary); returns file references and preserves paths |
| `run` | `skill`, `entry`, optional `input`, `inputs`, `outputs` | Runs without a copy step; returns small JSON, revision, and output references |
| `stage_bundle` | `skill`, `destination` archive path, optional `assets` | Stages code and the named assets for the shell runner; returns an archive reference and digest |

Offsets are 1-based; continue at `next_offset` when present. `list` and `browse`
accept up to 20 items per page; `read` accepts up to 500 lines, subject to the
16 KiB serialized page limit. A deep offset may require reading the earlier
lines; the default reader caps that scan at 32 MiB. Adaptive context preserves
successful `SKILL.md` pages when compacting the active turn, not other files or
failed reads.

`copy_to_workspace` requires a streaming destination. It refuses an unsupported
adapter or an oversized transfer instead of buffering a file in RAM. The tool
limits one transfer to 1 GiB and also honors the adapter's limit (currently
1 GiB per object on S3 and 20 MiB per sandbox upload on Daytona). A successful
copy returns only references. Treat a multi-file copy as separate commits; an
error can leave earlier files in place.

Top-level `run` maps input and output binding
names to workspace-relative paths. For an exact object input revision, set the
input value to `{ "path": "reports/input.csv", "version": "…" }`; the runner
rejects a mismatch. Save the `version` returned for durable object outputs if
a later turn needs to read them. Use fresh output paths. Object outputs are
conditional creates, while sandbox writes follow the attached adapter's file
write semantics. Keep sandbox data in the sandbox via `skill-run` when files
exceed the SDK's top-level sandbox transfer cap.

## Runnable modules

Use a `.js` or `.mjs` entry with `export async function run({ input, files })`.
Static imports and `await import('./helpers/extra.mjs')` resolve relative to the
importing file and must stay inside the pinned bundle. Only modules the runtime
loads count against the default limits: 4 MiB per module, 16 MiB total, and 256
modules per run. SDK apps can adjust those limits in `SkillRunPolicy`, up to
8 MiB per module, 32 MiB total, and 1,024 modules. The packaged command uses the
same defaults. There is no npm resolution, native code, network, environment,
subprocess, or ambient filesystem API.

`files.readInput(name)` yields `Uint8Array` chunks for one explicitly bound file;
each input can be opened once. `files.readResource(path)` opens a read-only
bundle resource only when the script uses it. Binary resources are raw bytes,
not modules. A run can stream up to 512 MiB of input and resource data combined,
and up to 512 MiB of output, subject to tighter backend and eval scratch limits.
`files.createOutput(name)`
creates a writer for a declared output; use `await writer.write(bytes)` and
`await writer.close()` on every declared output. `encodeUtf8` and `decodeUtf8`
convert between text and bytes. A simple runner module:

```js
import { count } from './helpers/count.mjs';

export async function run({ input, files }) {
  let records = 0;
  for await (const chunk of files.readInput('source')) records += count(chunk);
  const report = await files.createOutput('report');
  await report.write(encodeUtf8(JSON.stringify({ label: input.label, records })));
  await report.close();
  return { records };
}
```

For this example `count` counts newline bytes, so it also works over chunk
boundaries (the caller supplies newline-terminated records). The runtime uses
fresh QuickJS/Wasm state per invocation, with memory, instruction, elapsed-time,
and concurrency limits. Keep `input` and the script's returned JSON each at or
below 16 KiB; use files for data. The runner stages outputs privately and
releases them only after a successful return with every output closed. A script
error, cancellation or timeout does not publish its staged files. Destination
write errors after successful execution are separate: if an external adapter
may have applied a write, inspect it before retrying. Multiple workspace writes
are not a storage transaction.

### Inside eval

Only opt-in evaluators get `skills.run`. In this example the outer eval creates
`/scratch/filtered.csv` first and can continue processing the resulting file
before returning. Nothing is saved outside the eval unless the app enables and
the eval explicitly requests `publish`.

```js
const result = await skills.run({
  skill: 'report-review', entry: 'scripts/run.mjs', input: { label: 'draft' },
  inputs: { source: '/scratch/filtered.csv' },
  outputs: { report: '/scratch/report.json' },
});
return { ...result.value, report: result.files.report };
```

### Inside a Linux shell workspace

The app owner chooses and provisions the image, snapshot, or microVM root
filesystem; the SDK does not pick a provider or image and never installs a
runner at runtime. See [skill-run packaging](../packages/skill-run/README.md).
Configure the installed absolute command path as the third argument of
`with_skill_bundles`. Request `stage_bundle`, for example:

```json
{"action":"stage_bundle","skill":"report-review","destination":"scratch/report-review.rbsk","assets":["assets/label.txt"]}
```

All `.js`/`.mjs` files and `SKILL.md` are staged with their original paths so
static and dynamic imports can resolve locally. Other assets are included only
when explicitly named. The SDK checks `--protocol-version` first, requires a
streaming sandbox adapter, and writes a single archive without running the
skill. The runner verifies the returned SHA-256 digest before executing and
reads modules and resources from that archive on disk. No runtime installation
or execution fallback is attempted. Use the returned `command`, `archive.path`,
and `sha256` in a shell pipeline:

```sh
filter <report.csv >scratch/filtered.csv &&
  skill-run run --bundle scratch/report-review.rbsk --digest "$SHA256" \
    --entry scripts/run.mjs --input-json '{"label":"draft"}' \
    --input source=scratch/filtered.csv --output report=scratch/report.json
```

The CLI requires fresh output files. The shell, not the skill module, chooses
which files to pass from prior or subsequent stages. Bundle execution does not
depend on the workspace's language runtimes or package manager.
