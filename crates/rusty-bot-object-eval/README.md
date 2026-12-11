# Object `eval`

`JsEvaluator` runs a JavaScript function body against one scoped `Objects`
instance. QuickJS runs inside a fresh Wasm instance for every call. The host
compiles the trusted guest once; the agent supplies only source and JSON input.
No shell, host filesystem, network, environment, credentials, or other agent
tools are exposed. This is a bounded interpreter, not a general-purpose sandbox.

## Build and load the guest

From this repository's root:

```sh
rustup target add wasm32-wasip1
cargo build --manifest-path guests/object-eval/Cargo.toml \
  --target wasm32-wasip1 --release --locked
```

The guest build needs a native C compiler and a WASI C toolchain. Set `WASI_SDK`
to an existing WASI SDK installation or let the `rquickjs` build fetch it. The
build precompiles the trusted bindings with the same pinned QuickJS version
as the guest. Deploy the resulting
`guests/object-eval/target/wasm32-wasip1/release/rusty_bot_object_eval_guest.wasm`
as trusted application data. No guest is downloaded or compiled from model input
at runtime. Load the bytes with `JsEvaluator::new(bytes, EvalPolicy::default())`
and pass it to [`EvalTool`](../rusty-bot-object-tools/README.md) or call it from Rust.
Rebuild the guest when upgrading. The Wasm bytes, eval policy, and function
registrations determine the tool version.

## Script interface

`eval` takes `{source, input?}`. The function body receives `input` and
`objectFs` and returns a JSON value. `objectFs` is a Promise-based subset of
Node's `fs/promises`, not a mount or a Node module.

Paths are slash-separated strings relative to the workspace's logical root.
Stored objects are read-only and their folders are inferred from prefixes or
empty folder markers. `/scratch/` is reserved for this call's writable files
and folders. It is not backed by storage.

| Method | Supported arguments and result |
|---|---|
| `readdir(path[, options])` | Names, or `Dirent` objects with `withFileTypes: true`. `encoding: 'buffer'` returns Buffer names. |
| `opendir(path[, options])` | `Dir` with `path`, `read()` (one `Dirent` or `null`), `close()`, and async iteration. Fetches stored pages as needed. |
| `mkdir(path[, options])` | With `recursive: true`, returns the first path created or `undefined` if none. Otherwise returns `undefined`. |
| `rmdir(path)` / `rm(path[, options])` | Remove an empty folder, or remove a file or tree with `rm`. `rm` accepts `recursive` and `force`. |
| `stat(path[, options])` / `access(path[, mode])` | `Stats` has `size` and type predicates; `{bigint: true}` gives a bigint size. `access` returns `undefined` if present (`mode: 0` only). |
| `readFile(path[, options])` | `Buffer` with no encoding or `encoding: null`; a string with an encoding name or `{encoding}`. |
| `writeFile(path, data[, options])` / `appendFile(path, data[, options])` | Accept a string, Buffer, typed array, or DataView; return `undefined`. Flags `w`, `wx`, `a`, `ax` (defaults `w` and `a`, respectively). |
| `copyFile(src, dest[, mode])` | Copy into scratch. Default mode `0` replaces; `1` refuses an existing destination. |
| `rename(oldPath, newPath)` / `unlink(path)` | Move a file or folder within scratch; unlink a scratch file. |
| `open(path[, flags])` | `r` (default), `w`, `wx`, `a`, or `ax`. Returns a `FileHandle` with `read`, `write`, and `close`. |

Text encodings include UTF-8, UTF-16LE, Latin-1, ASCII, hex, base64, and
base64url. `Buffer` is a bundled JavaScript implementation, not a Node runtime.
For example, `(await objectFs.readFile(input.key)).subarray(0, 8).toString('hex')`
returns a file's first eight bytes as hex without treating them as text.

Handles accept `read(buffer, offset, length, position)` and options objects;
`read()` supplies a Buffer. `write` also accepts a string. The result is
`{bytesRead, buffer}` or `{bytesWritten, buffer}` with the original view or
string when supplied. A read may return fewer bytes than requested. I/O is sequential
(`position` omitted, `null`, or `-1`). A writer updates its scratch name only on
successful `close()`. Unfinished writers are discarded at the end of the call.

Unsupported options reject instead of silently changing modes. This subset
has no imports, symlinks, OS permissions or timestamps, watchers, Node streams,
or positional I/O. Paths cannot traverse `..`. Errors have a `code` such as
`ENOENT`, `EROFS`, or `ENOTSUP`.

```js
await objectFs.mkdir('/scratch/work', {recursive: true});
await objectFs.copyFile(input.key, '/scratch/work/input.txt');
const text = await objectFs.readFile('/scratch/work/input.txt', 'utf8');
await objectFs.writeFile('/scratch/work/output.txt', text.toUpperCase());
return {size: (await objectFs.stat('/scratch/work/output.txt')).size};
```

## Register eval functions

Implement `EvalFunction` in the SDK host and pass it to
`JsEvaluator::with_functions`. This replaces the registry for that evaluator.
The default registry is empty, so `functions` is absent. Model tools are never
added automatically.

```rust
use rusty_bot_object_eval::{
    EvalFunction, EvalFunctionContext, EvalFunctionError, EvalFunctionSpec,
    EvalPolicy, JsEvaluator,
};
use serde_json::{json, Value};
use std::sync::Arc;

struct UpperCopy;

#[async_trait::async_trait]
impl EvalFunction for UpperCopy {
    fn spec(&self) -> EvalFunctionSpec {
        EvalFunctionSpec {
            name: "upperCopy".into(),
            description: "Copy inputPath to scratchPath, uppercasing ASCII; return scratchPath".into(),
            revision: "1".into(),
        }
    }

    async fn call(
        &self,
        args: Vec<Value>,
        context: &mut EvalFunctionContext<'_>,
    ) -> Result<Value, EvalFunctionError> {
        let [Value::String(input), Value::String(output)] = args.as_slice() else {
            return Err(EvalFunctionError::InvalidArguments);
        };
        let mut bytes = context.read_file(input).await?;
        bytes.make_ascii_uppercase();
        context.write_scratch_file(output, &bytes).await?;
        Ok(json!(output))
    }
}

fn configure(guest: &[u8]) -> Result<JsEvaluator, Box<dyn std::error::Error>> {
    Ok(JsEvaluator::new(guest, EvalPolicy::default())?
        .with_functions(vec![Arc::new(UpperCopy)])?)
}
```

With that evaluator, a script can pass the returned path to another helper or
open it with `objectFs`:

```js
const path = await functions.upperCopy(input.key, '/scratch/upper.txt');
return await objectFs.readFile(path, 'utf8');
```

Functions take positional JSON arguments and return JSON. There is no argument
or registration count limit; use the transfer size below for individual
messages. `EvalTool` lists registered names and descriptions for the model.
Update a function's `revision` when its behavior changes, and deploy matching
registrations to the workers on a queue. A guest must advertise helper support
before you can register functions.

These callbacks are trusted Rust code, not Wasm. Their supplied context reads
scoped stored or scratch files and writes only to scratch, sharing the eval's
I/O, cancellation, and deadline. The context cannot publish. Keep callbacks
cooperative and free of external side effects: Wasm fuel does not preempt
native work or restrict ambient access used by host code.

## Publication and limits

Scratch expires at the end of the call. Only if `EvalPolicy::allow_publish` is
set, the script also receives a separate `publish(scratchPath, key, {ifVersion})`
function. It selects a closed scratch file for one conditional write *after*
a successful, in-limit result. Without `ifVersion`, it creates only; with a
caller-supplied version, it replaces only that revision. Later scratch changes
do not change the selected bytes. The result is `{value, published}`, with
`published: null` if there was no write. An uncertain outcome aborts the tool
call rather than being retried.

There is no default execution deadline, fuel quota, or cumulative limit on
bridge calls, bytes read, metadata requests, or pages. Set `EvalPolicy.wall_time`
or `.fuel` when you need an app limit. Without either, JS still yields between
instruction slices and observes cancellation. A Temporal caller remains subject
to its tool Activity and turn controls.

The v3 guest runs in a 256 MiB Wasm memory ceiling and supports up to 16 MiB
of encoded source/input, result, or individual helper message. File transfers
stream in 8 KiB bridge chunks and honor the 64 MiB single-object ceiling.
There are two concurrent evaluations by default, at most eight open handles
per evaluation, a 64 MiB/64-allocation scratch quota, and bounded directory
indexes. Old snapshots still count while a reader or publication retains them.
Use `opendir` to walk large directories without materializing the result in JS.
These are resource and transfer limits, not a limit on total work. The caller
must still restrict which objects the injected backend can access.

Rebuild for v3. Old v2 guests still load, but use their smaller source, input,
result, and per-message transfer limits. The updated host and tool spec are a
new tool revision; keep active executions on compatible workers.

## Local tests

With the guest built, run the interpreter and tool tests using process-local
object storage. The same compatibility fixtures run against native Node
(verified on v25.9.0) and the Wasm guest. No services or credentials are needed:

```sh
OBJECT_EVAL_GUEST="$PWD/guests/object-eval/target/wasm32-wasip1/release/rusty_bot_object_eval_guest.wasm" \
OBJECT_EVAL_NODE="$(command -v node)" \
  cargo test -p rusty-bot-object-eval -p rusty-bot-object-tools \
  --features rusty-bot-object-tools/eval --locked --offline -- --ignored --test-threads=1
```
