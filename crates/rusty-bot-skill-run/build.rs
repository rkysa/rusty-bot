use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-env-changed=RUSTY_BOT_SKILL_GUEST_EMBED");
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo must set OUT_DIR"));
    let expression = if let Some(path) = env::var_os("RUSTY_BOT_SKILL_GUEST_EMBED") {
        let path = PathBuf::from(path);
        println!("cargo:rerun-if-changed={}", path.display());
        let bytes = fs::read(path).expect("cannot read the trusted skill guest");
        assert!(
            bytes.starts_with(b"\0asm\x01\0\0\0") && bytes.len() <= 2 * 1024 * 1024,
            "invalid or oversized skill guest"
        );
        fs::write(out.join("skill-guest.wasm"), bytes).expect("cannot stage guest");
        "Some(include_bytes!(concat!(env!(\"OUT_DIR\"), \"/skill-guest.wasm\")))"
    } else {
        "None"
    };
    fs::write(out.join("guest.rs"), expression).expect("cannot write guest configuration");
}
