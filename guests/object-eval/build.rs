use rquickjs::{Context, Ctx, Module, Runtime, WriteOptions, WriteOptionsEndianness};
use std::{env, fs, path::PathBuf};

const BINDINGS: &str = concat!("export default ", include_str!("src/bindings.js"), ";\n");
const SKILL_FILES: &str = concat!("export default ", include_str!("src/skill_files.js"), ";\n");
const FILES: &str = concat!(
    include_str!("src/encoding.js"),
    "\n",
    include_str!("src/object_fs.js"),
    "\nexport default createObjectFs;\n",
);
const BUFFER_WRAPPER: &str = concat!(
    include_str!("src/encoding.js"),
    "\n",
    include_str!("src/buffer_compat.js"),
    "\nexport default function(encodeText, decodeText) {\n",
    // These are the only dependencies of the vendored Buffer. This private
    // shim never loads packages, executes dynamic imports or touches the OS.
    "function loadBase64Js() { const exports = {};\n",
    include_str!("src/vendor/base64-js.js"),
    "\nreturn exports; }\nfunction loadIeee754() { const exports = {};\n",
    include_str!("src/vendor/ieee754.js"),
    "\nreturn exports; }\nfunction require(name) {\n",
    "  if (name === 'base64-js') return loadBase64Js();\n",
    "  if (name === 'ieee754') return loadIeee754();\n",
    "  throw new Error('unknown Buffer dependency');\n}\nconst exports = {};\n",
);

fn buffer_source() -> String {
    let source = include_str!("src/vendor/buffer.js");
    // Use QuickJS's intrinsic instead of the upstream table of 256 eager
    // strings. Keep the original vendored source intact for provenance.
    let (prefix, rest) = source
        .split_once("function hexSlice (buf, start, end) {")
        .expect("pinned Buffer hex function");
    let (_, rest) = rest
        .split_once("function utf16leSlice (")
        .expect("pinned Buffer UTF-16 function");
    let (rest, table) = rest
        .split_once("// Create lookup table for `toString('hex')`")
        .expect("pinned Buffer hex table");
    let (_, tail) = table
        .split_once("// Return not function with Error if BigInt not supported")
        .expect("pinned Buffer numeric helper");
    format!("{BUFFER_WRAPPER}{prefix}\nfunction hexSlice(buf, start, end) {{\n  return Uint8Array.prototype.toHex.call(buf.subarray(start, end));\n}}\nfunction utf16leSlice ({rest}{tail}\nreturn configureBuffer(exports.Buffer, encodeText, decodeText);\n}}\n")
}

fn compile(ctx: Ctx<'_>, name: &str, source: &str) -> Vec<u8> {
    Module::declare(ctx, name, source)
        .unwrap_or_else(|error| panic!("could not compile trusted {name}: {error}"))
        .write(WriteOptions {
            endianness: WriteOptionsEndianness::Little,
            strip_debug: true,
            strip_source: true,
            ..WriteOptions::default()
        })
        .expect("could not write trusted bytecode")
}

fn main() {
    println!("cargo:rerun-if-changed=src");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("missing build output path"));
    // Both the compiler and Wasm interpreter use the same pinned QuickJS
    // release. Never read serialized bytecode from caller or model input.
    let runtime = Runtime::new().expect("could not start the binding compiler");
    let context = Context::full(&runtime).expect("could not initialize the binding compiler");
    let buffer = buffer_source();
    for (name, source) in [
        ("bindings", BINDINGS),
        ("skill-files", SKILL_FILES),
        ("files", FILES),
        ("buffer", &buffer),
    ] {
        let bytes = context.with(|ctx| compile(ctx, name, source));
        fs::write(out.join(format!("{name}.qbc")), bytes).expect("could not save trusted bytecode");
    }
}
