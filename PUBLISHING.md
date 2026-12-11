# Publishing the standalone libraries

Only these two Rust libraries are prepared for standalone publication on crates.io:

1. `rusty-bot-messages`
2. `rusty-bot-providers` (depends on messages)

The legacy crates remain available for reference and compatibility. Do not run
`cargo publish --workspace`: that would select unrelated application and agent
packages. Both standalone crates link to the public source repository at
https://github.com/bejorock/rusty-bot.

## Before release

- Review and commit the intended release sources; tag the release commit.
- Confirm ownership/availability of both crate names on crates.io. Availability
  checks do not reserve names.
- Confirm the MIT license is appropriate for all included source and preserve
  any upstream attribution and license notices required by its provenance.
- Review the public API and version numbers. A published version cannot be
  overwritten; a correction requires a new version.
- Keep credentials outside packages. Publishing uses Cargo's credentials, not
  application API keys. Never copy the CLI `.env` into either library.
- Current manifests conservatively require Rust 1.98, the tested toolchain series.
  The earlier 1.85 declaration was not supported by the locked dependencies.
  Lowering the requirement needs a separate minimum-toolchain validation.

## Verification (does not upload)

From the workspace root, using Cargo 1.98 or later:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --all-targets --locked
cargo package -p rusty-bot-messages -p rusty-bot-providers --locked
cargo publish -p rusty-bot-messages -p rusty-bot-providers --dry-run --locked
```

Multi-package verification uses Cargo's local registry overlay, so messages does
not need to be publicly uploaded before providers can be verified. An active
network connection can be necessary for registry resolution and downloads; add
`--offline` only when dependencies and index entries are cached.

Inspect the generated `.crate` archives in `target/package/`, not only the source
tree. Both packages use an explicit include list: source, README, LICENSE, and
manifest (plus Cargo-generated package metadata). The manual paid-call probe is
not included. `--allow-dirty` is acceptable for local preflight while preparing a
release, but the release itself should be made from a reviewed clean commit.

## Publish later — only with explicit approval

After verification and credential setup, publish messages first, then providers:

```sh
cargo publish -p rusty-bot-messages --locked
cargo publish -p rusty-bot-providers --locked
```

Wait for messages to be available in the registry before publishing providers.
Do not publish the whole agent workspace. Once no active validation needs build
output, run `cargo clean` as required by `AGENTS.md`.

## `skill-run` Linux package

The npm distribution is independent of the two Rust libraries. Its tarball
contains prebuilt, statically linked Linux x64/arm64 commands with the matching
QuickJS/Wasm guest embedded, a launcher, and third-party notices. It has no
npm runtime dependencies or install scripts. It does not publish a container
image. The app owner installs a version-pinned package when building their own
image or snapshot; see the [skill guide](docs/skills.md).

On a build host with Rust 1.98+, the `wasm32-wasip1`,
`aarch64-unknown-linux-musl`, and `x86_64-unknown-linux-musl` targets, suitable
musl linkers, a WASI SDK for QuickJS, npm, and Python 3, run:

```sh
sh packages/skill-run/pack.sh OUTPUT_DIRECTORY
```

Use `CARGO_NET_OFFLINE=true` with a pre-provisioned toolchain and dependency
cache. The pack script builds in a temporary directory, removes that directory
on exit, and leaves only the tarball in the requested output directory. Verify
its file and license inventory, install the tarball with `--ignore-scripts` in
a clean Linux image, and run a pinned bundle on both architectures before
release. Confirm package name ownership, version, and notices. Publishing to
npm is a separate explicitly approved action, not part of this script.

The `rusty-bot-skill-run` crate is currently source-buildable from this workspace
but not publishable on crates.io. A registry-based Cargo install first requires
publishing its internal library dependencies and preparing a trusted guest
build for the crate. Do not remove `publish = false` to bypass that work.
