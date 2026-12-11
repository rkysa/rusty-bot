#!/bin/sh
# Build the trusted guest once, cross/native build both Linux runners with it,
# and pack a registry-ready tarball. This does not install or publish anything.
set -eu
if [ "$#" -ne 1 ]; then
    printf '%s\n' 'usage: sh packages/skill-run/pack.sh OUTPUT_DIRECTORY' >&2
    exit 2
fi
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
root=$(CDPATH= cd -- "$here/../.." && pwd)
mkdir -p -- "$1"
out=$(CDPATH= cd -- "$1" && pwd)
stage=$(mktemp -d "${TMPDIR:-/tmp}/rusty-bot-skill-pack.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 1' HUP INT TERM

# Use isolated output: no user or workspace build directory is removed.
export CARGO_TARGET_DIR="$stage/target"
cd "$root"
# A pre-provisioned build host can set CARGO_NET_OFFLINE=true to enforce a
# fully offline build, including the license metadata queries.
cargo build --release --locked --manifest-path guests/object-eval/Cargo.toml --target wasm32-wasip1
export RUSTY_BOT_SKILL_GUEST_EMBED="$CARGO_TARGET_DIR/wasm32-wasip1/release/rusty_bot_object_eval_guest.wasm"
cargo build --release --locked -p rusty-bot-skill-run --bin skill-run --target aarch64-unknown-linux-musl
cargo build --release --locked -p rusty-bot-skill-run --bin skill-run --target x86_64-unknown-linux-musl

package="$stage/package"
mkdir -p "$package/bin" "$package/runner/linux-arm64" "$package/runner/linux-x64" "$package/licenses"
cp "$here/package.json" "$here/README.md" "$package/"
cp "$root/crates/rusty-bot-messages/LICENSE" "$package/LICENSE"
install -m 755 "$here/bin/skill-run" "$package/bin/skill-run"
install -m 755 "$CARGO_TARGET_DIR/aarch64-unknown-linux-musl/release/skill-run" "$package/runner/linux-arm64/skill-run"
install -m 755 "$CARGO_TARGET_DIR/x86_64-unknown-linux-musl/release/skill-run" "$package/runner/linux-x64/skill-run"
# Include linked dependency and vendored source notices, not local paths.
python3 "$here/notices.py" "$root" "$package"
(cd "$package" && npm pack --ignore-scripts --offline --cache "$stage/npm-cache" --pack-destination "$out")
