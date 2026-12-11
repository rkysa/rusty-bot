# Run object eval

Enable `eval` explicitly to process workspace objects with a JavaScript function body. Use it for small computations and streaming transformations without giving the model a shell. Each call gets a fresh QuickJS instance inside Wasm: no shell, ambient files, network, module imports, or other agent tools. It is not a general Node.js environment.

## Install the trusted guest

Build the guest from the same SDK source as your host runtime:

```sh
rustup target add wasm32-wasip1
cargo build --manifest-path guests/object-eval/Cargo.toml \
  --target wasm32-wasip1 --release --locked
```

This needs a native C compiler and a WASI C toolchain. Set `WASI_SDK` to an installed toolchain if you do not want the build dependency to fetch it. Deploy `guests/object-eval/target/wasm32-wasip1/release/rusty_bot_object_eval_guest.wasm` as trusted application data. Load it with `JsEvaluator::new(bytes, EvalPolicy::default())` and register `rusty_bot_object_tools::EvalTool::new(evaluator)`. An object workspace and the tool must both be configured. You can also call `JsEvaluator` from Rust without Temporal.

## Read and process files

Pass `{source, input?}`. Inside `source`, `input` is the supplied JSON and `objectFs` is a Promise-based subset of `fs/promises`. Stored objects are read-only. `/scratch/` is private to the call and expires on return.

```js
await objectFs.mkdir('/scratch/work', { recursive: true });
await objectFs.copyFile(input.key, '/scratch/work/input.txt');
const text = await objectFs.readFile('/scratch/work/input.txt', 'utf8');
await objectFs.writeFile('/scratch/work/output.txt', text.toUpperCase());
return { size: (await objectFs.stat('/scratch/work/output.txt')).size };
```

| API | Behavior |
|---|---|
| `readdir`, `opendir` | Return names/`Dirent`s or a paged async directory iterator. |
| `stat`, `access` | Return basic size/type or check existence (`mode: 0` only). |
| `readFile`, `writeFile`, `appendFile` | Use strings or binary buffers. Writes are scratch-only. |
| `open` and file handles | Sequential `read`, `write`, `close`; reads may be short. Closing a writer commits its new scratch content. |
| `mkdir`, `rmdir`, `rm`, `copyFile`, `rename`, `unlink` | Organize and transform scratch. `copyFile` can read a stored source. |

There are no symlinks, OS permissions, positional I/O, or Node streams. Unsupported operations fail instead of being silently emulated. Binary `Buffer` supports UTF-8, UTF-16LE, Latin-1, ASCII, hex, base64, and base64url encodings. For large files, use handles instead of materializing them in `readFile`.

## Add helpers or publish a result

`with_functions` installs app-owned, versioned `EvalFunction`s (none by default). They accept positional JSON and return JSON, and can use a scoped context to read objects and write scratch. They cannot publish through that context. A helper is trusted Rust, not confined or preempted by Wasm, so make it cancellation-aware and avoid ambient effects. With a [skill catalog and runner](skills.md), apps can additionally opt in to `await skills.run(...)`.

If you enable `EvalPolicy::allow_publish`, `publish(scratchPath, key, {ifVersion})` selects one closed scratch snapshot for a conditional write after successful evaluation. Omitting `ifVersion` means create-only. The call result is `{value, published}`; an uncertain commit aborts rather than retrying. Publication is **not** an atomic transaction with external effects or with conversation history.

Set `EvalPolicy.wall_time` or `.fuel` for a work limit; neither is set by default. The v3 guest has a 256 MiB Wasm ceiling, 16 MiB per source/input, result, or host-message envelope, and at most eight open handles per eval. Object transfers stream in chunks; the single-object ceiling and per-eval scratch byte quota are each 64 MiB. Default concurrency is two. These limits do not cap total I/O or work; also enforce caller scoping, cancellation, and tool/turn limits. A v2 guest still loads with lower transfer limits. Deploy guest, host policy, and function revisions together on compatible workers.
