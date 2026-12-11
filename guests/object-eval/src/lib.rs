use rquickjs::{
    loader::{ImportAttributes, Loader, Resolver},
    module::Declared,
    Context, Ctx, Error, Function, Module, Object, Promise, Runtime, String as JsString,
    TypedArray,
};
use std::cell::RefCell;

mod skills;

const INPUT_MAX: usize = 16 * 1024 * 1024;
const BRIDGE_MAX: usize = 64 * 1024;
const OUTPUT_MAX: usize = 16 * 1024 * 1024;

#[link(wasm_import_module = "object_eval_v3")]
extern "C" {
    fn input_len() -> i32;
    fn input(output: *mut u8, capacity: usize) -> i32;
    fn request(data: *const u8, length: usize, output: *mut u8, capacity: usize) -> i32;
    fn reply(output: *mut u8, length: usize) -> i32;
    fn result(data: *const u8, length: usize) -> i32;
}

fn bridge(data: String, output: &mut [u8]) -> String {
    if data.len() > INPUT_MAX {
        return r#"{"error":"bridge request exceeds its transfer limit"}"#.into();
    }
    // This is guest-only scratch. The host copies exactly the returned bytes.
    let received = unsafe { request(data.as_ptr(), data.len(), output.as_mut_ptr(), output.len()) };
    let Ok(size) = usize::try_from(received) else {
        return r#"{"error":"bridge request refused"}"#.into();
    };
    if size > output.len() {
        if size > OUTPUT_MAX {
            return r#"{"error":"bridge reply exceeds its transfer limit"}"#.into();
        }
        let mut bytes = vec![0; size];
        if unsafe { reply(bytes.as_mut_ptr(), bytes.len()) } != received {
            return r#"{"error":"bridge reply refused"}"#.into();
        }
        return String::from_utf8(bytes)
            .unwrap_or_else(|_| r#"{"error":"invalid bridge response"}"#.into());
    }
    std::str::from_utf8(&output[..size])
        .unwrap_or(r#"{"error":"invalid bridge response"}"#)
        .into()
}

// For the trusted module loader, return raw bytes rather than a JS value.
fn request_bytes(packet: &[u8], max_reply: usize) -> Option<Vec<u8>> {
    if packet.len() > BRIDGE_MAX {
        return None;
    }
    // The resumable v3 host returns the size, then copies a single large reply.
    let mut empty = [];
    let received = unsafe { request(packet.as_ptr(), packet.len(), empty.as_mut_ptr(), 0) };
    let size = usize::try_from(received).ok()?;
    if size > max_reply {
        return None;
    }
    let mut data = vec![0; size];
    if size != 0 && unsafe { reply(data.as_mut_ptr(), data.len()) } != received {
        return None;
    }
    Some(data)
}

fn encode_text<'js>(ctx: Ctx<'js>, text: JsString<'js>) -> rquickjs::Result<TypedArray<'js, u8>> {
    TypedArray::new(ctx, text.to_string()?.into_bytes())
}

fn decode_text<'js>(ctx: Ctx<'js>, bytes: TypedArray<'js, u8>) -> rquickjs::Result<JsString<'js>> {
    // Do not reenter the JS engine while borrowing the typed array's storage.
    let text = {
        let bytes = unsafe { bytes.as_bytes() }
            .ok_or_else(|| rquickjs::Error::new_from_js("detached Uint8Array", "UTF-8"))?;
        String::from_utf8_lossy(bytes).into_owned()
    };
    JsString::from_str(ctx, &text)
}

fn binding<'js>(ctx: Ctx<'js>, bytes: &'static [u8]) -> rquickjs::Result<Function<'js>> {
    // SAFETY: all call sites embed build.rs output from trusted source, using
    // the same pinned QuickJS version. User code is never loaded as bytecode.
    let (module, ready) = unsafe { Module::load(ctx, bytes)? }.eval()?;
    ready.finish::<()>()?;
    module.get("default")
}

fn load_fs(ctx: Ctx<'_>) -> rquickjs::Result<Function<'_>> {
    binding(ctx, include_bytes!(concat!(env!("OUT_DIR"), "/files.qbc")))
}

fn load_buffer(ctx: Ctx<'_>) -> rquickjs::Result<Function<'_>> {
    binding(ctx, include_bytes!(concat!(env!("OUT_DIR"), "/buffer.qbc")))
}

struct DenyImports;

impl Resolver for DenyImports {
    fn resolve<'js>(
        &mut self,
        _: &Ctx<'js>,
        base: &str,
        name: &str,
        _: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<String> {
        // The resolver runs before QuickJS looks up already loaded modules,
        // so even the fixed internal bytecode factories remain private.
        Err(Error::new_resolving(base, name))
    }
}

impl Loader for DenyImports {
    fn load<'js>(
        &mut self,
        _: &Ctx<'js>,
        name: &str,
        _: Option<ImportAttributes<'js>>,
    ) -> rquickjs::Result<Module<'js, Declared>> {
        Err(Error::new_loading(name))
    }
}

fn request_function(ctx: Ctx<'_>) -> rquickjs::Result<Function<'_>> {
    // Reuse initialized exchange storage across calls.
    let exchange = RefCell::new(vec![0; BRIDGE_MAX]);
    Function::new(ctx, move |data: String| {
        let Ok(mut output) = exchange.try_borrow_mut() else {
            return r#"{"error":"reentrant bridge request"}"#.into();
        };
        bridge(data, &mut output)
    })
}

// These markers advertise optional input/bridge contracts.
#[no_mangle]
extern "C" fn object_eval_skills_v1() {}

#[no_mangle]
extern "C" fn object_eval_functions_v1() {}

fn read_arguments(cap: usize) -> Option<Vec<u8>> {
    let size = usize::try_from(unsafe { input_len() }).ok()?;
    if size > cap {
        return None;
    }
    let mut data = vec![0; size];
    (unsafe { input(data.as_mut_ptr(), data.len()) } == size as i32).then_some(data)
}

fn runtime(memory: usize) -> rquickjs::Result<Runtime> {
    let runtime = Runtime::new()?;
    // The host's Wasm ceiling also covers buffers outside the JS heap.
    runtime.set_memory_limit(memory);
    runtime.set_max_stack_size(256 * 1024);
    Ok(runtime)
}

/// Called once in a fresh instance. Status is intentionally content free.
#[no_mangle]
extern "C" fn run() -> i32 {
    let Some(data) = read_arguments(INPUT_MAX) else {
        return 2;
    };
    let Ok(runtime) = runtime(192 * 1024 * 1024) else {
        return 2;
    };
    // The host selects skill mode using a distinct entry export. An eval
    // script cannot change the Wasm entry point or inject its own bridge.
    runtime.set_loader(DenyImports, DenyImports);
    let Ok(context) = Context::full(&runtime) else {
        return 2;
    };
    let output = context.with(|ctx| -> rquickjs::Result<String> {
        let arguments: Object = ctx.json_parse(data)?.get()?;
        let invoke = binding(
            ctx.clone(),
            include_bytes!(concat!(env!("OUT_DIR"), "/bindings.qbc")),
        )?;
        let modules = Object::new(ctx.clone())?;
        modules.set("fs", Function::new(ctx.clone(), load_fs)?)?;
        modules.set("buffer", Function::new(ctx.clone(), load_buffer)?)?;
        let encode = Function::new(ctx.clone(), encode_text)?;
        let decode = Function::new(ctx.clone(), decode_text)?;
        let request = request_function(ctx)?;
        invoke
            .call::<_, Promise>((request, arguments, modules, encode, decode))?
            .finish()
    });
    match output {
        Ok(output) if output.len() <= OUTPUT_MAX => unsafe {
            result(output.as_ptr(), output.len())
        },
        Ok(_) => 3,
        Err(_) => 1,
    }
}
