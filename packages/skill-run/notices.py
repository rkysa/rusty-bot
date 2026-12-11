#!/usr/bin/env python3
"""Collect the locked runner and guest dependency notices into a package."""

import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys


def metadata(root, manifest, platform):
    output = subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform",
         platform, "--manifest-path", manifest], cwd=root,
    )
    return json.loads(output)


def dependencies(graph, name):
    packages = {package["id"]: package for package in graph["packages"]}
    nodes = {node["id"]: node for node in graph["resolve"]["nodes"]}
    (entry,) = (package["id"] for package in packages.values() if package["name"] == name)
    pending = [entry]
    seen = set()
    while pending:
        dependency = pending.pop()
        if dependency in seen:
            continue
        seen.add(dependency)
        package = packages[dependency]
        if package["source"]:
            yield package
        pending.extend(
            dep["pkg"] for dep in nodes[dependency]["deps"]
            if any(kind["kind"] is None for kind in dep["dep_kinds"])
        )


def pinned_notice(source, package):
    # These published .crate files omit their workspace-root license. Use
    # the MIT option from the exact upstream revision, not a generic license.
    name = package["name"]
    if (name in {"wasmi", "wasmi_collections", "wasmi_core", "wasmi_ir"}
            and package["version"] == "2.0.5"):
        version = "wasmi-2.0.5"
        revision = "b3e24c1ceb635df8248406784ff6970a550b8013"
        upstream = "https://github.com/wasmi-labs/wasmi"
    elif name == "wasmparser" and package["version"] == "0.228.0":
        version = "wasmparser-0.228.0"
        revision = "e66235859a6ec0502bf6f9dcc358953eda4cafcc"
        upstream = "https://github.com/bytecodealliance/wasm-tools"
    else:
        return None
    vcs = json.loads((source / ".cargo_vcs_info.json").read_text(encoding="utf-8"))
    if vcs["git"]["sha1"] != revision:
        raise SystemExit(f"license revision mismatch for {name}")
    license_path = Path(__file__).parent / "upstream-licenses" / version / "LICENSE-MIT"
    return license_path, f"MIT: {upstream}/blob/{revision}/LICENSE-MIT"


def notices_for(package, directory):
    source = Path(package["manifest_path"]).parent
    files = {path for path in source.iterdir() if path.is_file() and
             path.name.upper().startswith(("LICENSE", "LICENCE", "COPYING", "COPYRIGHT", "NOTICE", "UNLICENSE"))}
    if package["license_file"]:
        files.add(source / package["license_file"])
    if not files and package["name"].startswith("rquickjs-"):
        files = {source.parent / f"rquickjs-{package['version']}" / "LICENSE"}
    license_label = package["license"] or "see license file"
    if not files and (pinned := pinned_notice(source, package)):
        path, license_label = pinned
        files.add(path)
    if package["name"] == "rquickjs-sys":
        # QuickJS is linked into the Wasm guest by this Rust wrapper.
        files.add(source / "quickjs" / "LICENSE")
    if not files:
        raise SystemExit(f"missing license text for {package['name']} {package['version']}")
    directory.mkdir()
    for path in sorted(files):
        name = "quickjs-LICENSE" if path.parent.name == "quickjs" else path.name
        shutil.copyfile(path, directory / name)
    return license_label


def main(root, package):
    notices = package / "licenses"
    graph_inputs = [
        ("Cargo.toml", "aarch64-unknown-linux-musl", "rusty-bot-skill-run"),
        ("Cargo.toml", "x86_64-unknown-linux-musl", "rusty-bot-skill-run"),
        ("guests/object-eval/Cargo.toml", "wasm32-wasip1", "rusty-bot-object-eval-guest"),
    ]
    linked = {
        (dep["name"], dep["version"]): dep
        for manifest, platform, name in graph_inputs
        for dep in dependencies(metadata(root, manifest, platform), name)
    }
    index = ["License texts in this package cover the statically linked Linux runner",
             "and its embedded QuickJS/Wasm guest. See licenses/.", ""]
    for (name, version), dep in sorted(linked.items()):
        directory = f"{name}-{version}"
        license_label = notices_for(dep, notices / directory)
        index.append(f"{directory}: {license_label}")
    vendor_dir = notices / "vendored-js"
    vendor_dir.mkdir()
    for path in (root / "guests/object-eval/src/vendor").glob("*.LICENSE"):
        shutil.copyfile(path, vendor_dir / path.name)
    index += ["", "Vendored JS: Buffer, base64-js, and ieee754 (see licenses/vendored-js)."]
    rustc = shlex.split(os.environ.get("RUSTC", "rustc"))
    sysroot = Path(subprocess.check_output([*rustc, "--print", "sysroot"], text=True).strip())
    rust_docs = sysroot / "share/doc/rust"
    rust_licenses = notices / "rust-toolchain"
    shutil.copytree(rust_docs / "licenses", rust_licenses)
    for filename in ("COPYRIGHT.html", "COPYRIGHT-library.html"):
        shutil.copyfile(rust_docs / filename, rust_licenses / filename)
    index += ["Rust standard library and bundled native components: licenses/rust-toolchain."]
    (package / "THIRD_PARTY_NOTICES.txt").write_text("\n".join(index) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
