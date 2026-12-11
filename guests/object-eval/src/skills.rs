use super::{
    binding, decode_text, encode_text, read_arguments, request_bytes, request_function, result,
    runtime,
};
use rquickjs::{
    loader::{ImportAttributes, Loader, Resolver},
    module::Declared,
    prelude::IntoJs,
    Context, Ctx, Error, Function, Module, Object, Promise, Value,
};

const CONTROL_MAX: usize = 16 * 1024;
const MODULE_MAX: usize = 8 * 1024 * 1024;
const ROOT: &str = "bundle/";

struct Modules;

impl Resolver for Modules {
    fn resolve<'js>(
        &mut self,
        _: &Ctx<'js>,
        base: &str,
        name: &str,
        attributes: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<String> {
        if attributes.is_some() {
            return Err(Error::new_resolving(base, name));
        }
        relative_module(base, name).ok_or_else(|| Error::new_resolving(base, name))
    }
}

impl Loader for Modules {
    fn load<'js>(
        &mut self,
        ctx: &Ctx<'js>,
        name: &str,
        attributes: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<Module<'js, Declared>> {
        let Some(path) = name.strip_prefix(ROOT).filter(|path| valid_js_path(path)) else {
            return Err(Error::new_loading(name));
        };
        if attributes.is_some() {
            return Err(Error::new_loading(name));
        }
        // Construct the packet without JS intrinsics, which user code can
        // replace before calling import(). The path has no ASCII controls.
        let json_path = path.replace('"', "\\\"");
        let packet = format!(r#"{{"op":"load_module","path":"{json_path}"}}"#);
        let code =
            request_bytes(packet.as_bytes(), MODULE_MAX).ok_or_else(|| Error::new_loading(name))?;
        Module::declare(ctx.clone(), name, code)
    }
}

fn valid_js_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 1024
        && path.split('/').count() <= 32
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part.len() <= 255
                && !part.contains(['\\', ':'])
                && !part.chars().any(char::is_control)
        })
        && (path.ends_with(".js") || path.ends_with(".mjs"))
}

fn relative_module(base: &str, imported: &str) -> Option<String> {
    let base = base.strip_prefix(ROOT).filter(|base| valid_js_path(base))?;
    if imported.len() > 1024 || !(imported.starts_with("./") || imported.starts_with("../")) {
        return None;
    }
    let mut joined: Vec<_> = base.split('/').collect();
    joined.pop()?;
    for part in imported.split('/') {
        match part {
            "." => (),
            ".." => {
                joined.pop()?;
            }
            "" => return None,
            _ => joined.push(part),
        }
    }
    let path = joined.join("/");
    valid_js_path(&path).then(|| format!("{ROOT}{path}"))
}

fn invoke(ctx: Ctx<'_>, data: Vec<u8>) -> rquickjs::Result<String> {
    let arguments: Object = ctx.json_parse(data)?.get()?;
    let entry: String = arguments.get("entry")?;
    let input: Value = arguments.get("input")?;
    // Capture bridge intrinsics before executing any module initialization.
    let files_factory = binding(
        ctx.clone(),
        include_bytes!(concat!(env!("OUT_DIR"), "/skill-files.qbc")),
    )?;
    let files: Object = files_factory.call((request_function(ctx.clone())?,))?;
    ctx.globals()
        .set("encodeUtf8", Function::new(ctx.clone(), encode_text)?)?;
    ctx.globals()
        .set("decodeUtf8", Function::new(ctx.clone(), decode_text)?)?;
    let entry = format!("{ROOT}{entry}");
    let module = Modules.load(&ctx, &entry, None)?;
    let (module, initialized) = module.eval()?;
    initialized.finish::<()>()?;
    let run: Function = module.get("run")?;
    let args = Object::new(ctx.clone())?;
    args.set("input", input)?;
    args.set("files", files)?;
    let value: Value = run.call::<_, Promise>((args,))?.finish()?;
    let value = if value.is_undefined() {
        ().into_js(&ctx)?
    } else {
        value
    };
    Ok(match ctx.json_stringify(value)? {
        Some(json) => json.to_string()?,
        None => "null".into(),
    })
}

// Only the dedicated host bridge calls this entry point. It has no eval
// ObjectFs, registered functions, platform APIs, or untrusted bytecode.
#[no_mangle]
extern "C" fn run_skill_v2() -> i32 {
    let Some(data) = read_arguments(CONTROL_MAX * 2) else {
        return 2;
    };
    let Ok(runtime) = runtime(96 * 1024 * 1024) else {
        return 2;
    };
    runtime.set_loader(Modules, Modules);
    let Ok(context) = Context::full(&runtime) else {
        return 2;
    };
    match context.with(|ctx| invoke(ctx, data)) {
        Ok(output) if output.len() <= CONTROL_MAX => unsafe {
            result(output.as_ptr(), output.len())
        },
        Ok(_) => 3,
        Err(_) => 1,
    }
}
