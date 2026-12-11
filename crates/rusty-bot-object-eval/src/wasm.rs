use super::{
    EvalError, LEGACY_INPUT_BYTES, LEGACY_RESULT_BYTES, LEGACY_SOURCE_BYTES, MAX_EXCHANGE_BYTES,
    MAX_INPUT_BYTES, MAX_RESULT_BYTES, MAX_SOURCE_BYTES,
};
use serde_json::Value;
use std::future::Future;
use wasmi::{
    Caller, CompilationMode, Config, Engine, Error as WasmError, Extern, ExternType, Linker,
    Memory, Module, Store, StoreLimits, StoreLimitsBuilder, TrapCode, TypedFunc,
    TypedResumableCall, Val,
};

const LEGACY_ABI: &str = "object_eval_v2";
const ABI: &str = "object_eval_v3";
const WASI: &str = "wasi_snapshot_preview1";
const FUEL_SLICE: u64 = 50_000;
const MEMORY_BYTES: usize = 256 * 1024 * 1024;
const LEGACY_MEMORY_BYTES: usize = 32 * 1024 * 1024;
const SKILL_MEMORY_BYTES: usize = 144 * 1024 * 1024;
const SKILL_ENTRY: &str = "run_skill_v2";

pub(crate) trait GuestBridge: Send {
    fn check(&self) -> Result<(), EvalError>;
    fn request(
        &mut self,
        data: &[u8],
        large_messages: bool,
    ) -> impl Future<Output = Result<Vec<u8>, EvalError>> + Send;
}

pub(crate) struct Guest {
    module: Module,
    linker: Linker<State>,
    legacy: bool,
    entry: &'static str,
}
struct GuestInstance {
    store: Store<State>,
    run: TypedFunc<(), i32>,
    memory: Memory,
}
struct State {
    limits: StoreLimits,
    running: bool,
    input: Option<Vec<u8>>,
    output: Option<Vec<u8>>,
    pending: Option<Pending>,
    large_reply: Option<Vec<u8>>,
}
struct Pending {
    request: Vec<u8>,
    offset: usize,
    capacity: usize,
    large_messages: bool,
}

impl Guest {
    pub(crate) fn new(wasm: &[u8]) -> Result<Self, EvalError> {
        Self::with_entry(wasm, "run")
    }

    pub(crate) fn for_skills(wasm: &[u8]) -> Result<Self, EvalError> {
        let guest = Self::with_entry(wasm, SKILL_ENTRY)?;
        if guest.legacy || !guest.supports_skills() {
            return Err(EvalError::Configuration);
        }
        Ok(guest)
    }

    fn with_entry(wasm: &[u8], entry: &'static str) -> Result<Self, EvalError> {
        let mut config = Config::default();
        config
            .consume_fuel(true)
            .compilation_mode(CompilationMode::Eager)
            .wasm_multi_memory(false)
            .allow_start_fn(false)
            .set_max_stack_height(512 * 1024)
            .set_max_recursion_depth(512)
            .set_max_cached_stacks(0);
        let engine = Engine::new(&config);
        let module = Module::new(&engine, wasm).map_err(|_| EvalError::Configuration)?;
        let mut linker = Linker::new(&engine);
        bind_imports(&mut linker).map_err(|_| EvalError::Configuration)?;
        let legacy = !module.imports().any(|import| import.module() == ABI);
        let guest = Self {
            module,
            linker,
            legacy,
            entry,
        };
        // Validate the exact imports and exports without exposing capabilities.
        // A start function is not allowed; execution begins only at `run`.
        guest
            .instance(None, FUEL_SLICE)
            .map_err(|_| EvalError::Configuration)?;
        Ok(guest)
    }

    pub(crate) fn supports_functions(&self) -> bool {
        matches!(
            self.module.get_export("object_eval_functions_v1"),
            Some(ExternType::Func(ty)) if ty.params().is_empty() && ty.results().is_empty()
        )
    }

    pub(crate) fn supports_skills(&self) -> bool {
        matches!(
            self.module.get_export("object_eval_skills_v1"),
            Some(ExternType::Func(ty)) if ty.params().is_empty() && ty.results().is_empty()
        )
    }

    pub(crate) fn input_bytes(&self) -> usize {
        if self.legacy {
            LEGACY_INPUT_BYTES
        } else {
            MAX_INPUT_BYTES
        }
    }

    pub(crate) fn source_bytes(&self) -> usize {
        if self.legacy {
            LEGACY_SOURCE_BYTES
        } else {
            MAX_SOURCE_BYTES
        }
    }

    fn instance(&self, input: Option<Vec<u8>>, fuel: u64) -> Result<GuestInstance, WasmError> {
        // Denied growth returns -1 to the guest allocator, without raising the cap.
        let limits = StoreLimitsBuilder::new()
            .memory_size(if self.entry == SKILL_ENTRY {
                SKILL_MEMORY_BYTES
            } else if self.legacy {
                LEGACY_MEMORY_BYTES
            } else {
                MEMORY_BYTES
            })
            .memories(1)
            .tables(1)
            .table_elements(4096)
            .instances(1)
            .build();
        let mut store = Store::new(
            self.module.engine(),
            State {
                limits,
                running: false,
                input,
                output: None,
                pending: None,
                large_reply: None,
            },
        );
        store.limiter(|state| &mut state.limits);
        store.set_fuel(fuel)?;
        let instance = self
            .linker
            .instantiate_and_start(&mut store, &self.module)?;
        let run = instance.get_typed_func::<(), i32>(&store, self.entry)?;
        let memory = instance
            .get_memory(&store, "memory")
            .ok_or_else(invalid_abi)?;
        store.data_mut().running = true;
        Ok(GuestInstance { store, run, memory })
    }

    pub(crate) async fn run(
        &self,
        input: Vec<u8>,
        fuel: Option<u64>,
        bridge: &mut impl GuestBridge,
    ) -> Result<Value, EvalError> {
        bridge.check()?;
        let initial = fuel.map_or(FUEL_SLICE, |remaining| remaining.min(FUEL_SLICE));
        let GuestInstance {
            mut store,
            run,
            memory,
        } = self.instance(Some(input), initial).map_err(map_trap)?;
        let mut extra_fuel = fuel.map(|total| total - initial);
        let mut invocation = run.call_resumable(&mut store, ()).map_err(map_trap)?;
        loop {
            bridge.check()?;
            invocation = match invocation {
                TypedResumableCall::Finished(status) => {
                    return match status {
                        0 => serde_json::from_slice(
                            store.data().output.as_deref().ok_or(EvalError::Guest)?,
                        )
                        .map_err(|_| EvalError::Guest),
                        1 => Err(EvalError::Script),
                        3 => Err(EvalError::OutputLimit),
                        _ => Err(EvalError::Guest),
                    };
                }
                TypedResumableCall::OutOfFuel(suspended) => {
                    let current = store.get_fuel().map_err(map_trap)?;
                    let required = suspended.required_fuel().saturating_sub(current);
                    let wanted = required.max(FUEL_SLICE);
                    let refill = match &mut extra_fuel {
                        Some(remaining) if *remaining < required || *remaining == 0 => {
                            return Err(EvalError::Fuel)
                        }
                        Some(remaining) => {
                            let refill = (*remaining).min(wanted);
                            *remaining -= refill;
                            refill
                        }
                        None => wanted,
                    };
                    store.set_fuel(current + refill).map_err(map_trap)?;
                    tokio::task::yield_now().await;
                    bridge.check()?;
                    suspended.resume(&mut store).map_err(map_trap)?
                }
                TypedResumableCall::HostTrap(suspended) => {
                    // Only the `request` import can enqueue a validated packet.
                    // Wasm stays paused while Rust awaits the scoped operation.
                    let pending = store.data_mut().pending.take().ok_or(EvalError::Guest)?;
                    let reply = bridge
                        .request(&pending.request, pending.large_messages)
                        .await?;
                    let size = reply.len();
                    if size <= pending.capacity {
                        memory
                            .write(&mut store, pending.offset, &reply)
                            .map_err(|_| EvalError::Guest)?;
                    } else if pending.large_messages {
                        // Pass the exact size. The guest allocates once and
                        // copies the pending value without re-running the call.
                        store.data_mut().large_reply = Some(reply);
                    } else {
                        return Err(EvalError::BridgeLimit);
                    }
                    tokio::task::yield_now().await;
                    bridge.check()?;
                    suspended
                        .resume(&mut store, &[Val::I32(size as i32)])
                        .map_err(map_trap)?
                }
            };
        }
    }
}

fn bind_imports(linker: &mut Linker<State>) -> Result<(), wasmi::errors::LinkerError> {
    linker.func_wrap(
        LEGACY_ABI,
        "input",
        |caller: Caller<'_, State>, offset: i32, capacity: i32| {
            get_input(caller, offset, capacity, LEGACY_INPUT_BYTES)
        },
    )?;
    linker.func_wrap(
        LEGACY_ABI,
        "result",
        |caller: Caller<'_, State>, offset: i32, length: i32| {
            put_result(caller, offset, length, LEGACY_RESULT_BYTES)
        },
    )?;
    linker.func_wrap(
        LEGACY_ABI,
        "request",
        |caller: Caller<'_, State>, data: i32, length: i32, output: i32, capacity: i32| {
            suspend_for_request(caller, data, length, output, capacity, false)
        },
    )?;
    linker.func_wrap(ABI, "input_len", input_len)?;
    linker.func_wrap(
        ABI,
        "input",
        |caller: Caller<'_, State>, offset: i32, capacity: i32| {
            get_input(caller, offset, capacity, MAX_INPUT_BYTES)
        },
    )?;
    linker.func_wrap(
        ABI,
        "result",
        |caller: Caller<'_, State>, offset: i32, length: i32| {
            put_result(caller, offset, length, MAX_RESULT_BYTES)
        },
    )?;
    linker.func_wrap(
        ABI,
        "request",
        |caller: Caller<'_, State>, data: i32, length: i32, output: i32, capacity: i32| {
            suspend_for_request(caller, data, length, output, capacity, true)
        },
    )?;
    linker.func_wrap(ABI, "reply", copy_large_reply)?;

    // This is not a WASI environment. No filesystem, stdout/stderr, sockets,
    // environment, or host entropy/time are exposed. These compatibility
    // functions are the complete system import set of the trusted guest.
    const BADF: i32 = 8;
    linker.func_wrap(
        WASI,
        "environ_sizes_get",
        |mut caller: Caller<'_, State>, count: i32, bytes: i32| -> Result<i32, WasmError> {
            guest_write(&mut caller, count, &[0; 4])?;
            guest_write(&mut caller, bytes, &[0; 4])?;
            Ok(0)
        },
    )?;
    linker.func_wrap(WASI, "environ_get", |_: i32, _: i32| 0i32)?;
    linker.func_wrap(
        WASI,
        "clock_time_get",
        |mut caller: Caller<'_, State>, _: i32, _: i64, ptr: i32| -> Result<i32, WasmError> {
            guest_write(&mut caller, ptr, &[0; 8])?;
            Ok(0)
        },
    )?;
    linker.func_wrap(
        WASI,
        "random_get",
        |mut caller: Caller<'_, State>, ptr: i32, size: i32| -> Result<i32, WasmError> {
            let (start, end) = range(ptr, size, 1024)?;
            let memory = caller_memory(&caller)?;
            memory
                .data_mut(&mut caller)
                .get_mut(start..end)
                .ok_or_else(invalid_abi)?
                .fill(0);
            Ok(0)
        },
    )?;
    linker.func_wrap(WASI, "fd_close", |_: i32| BADF)?;
    linker.func_wrap(WASI, "fd_fdstat_get", |_: i32, _: i32| BADF)?;
    linker.func_wrap(WASI, "fd_seek", |_: i32, _: i64, _: i32, _: i32| BADF)?;
    linker.func_wrap(WASI, "fd_write", |_: i32, _: i32, _: i32, _: i32| BADF)?;
    linker.func_wrap(WASI, "proc_exit", |_: i32| -> Result<(), WasmError> {
        Err(invalid_abi())
    })?;
    Ok(())
}

fn input_len(caller: Caller<'_, State>) -> Result<i32, WasmError> {
    caller
        .data()
        .input
        .as_ref()
        .map(|bytes| bytes.len() as i32)
        .ok_or_else(invalid_abi)
}

fn get_input(
    mut caller: Caller<'_, State>,
    offset: i32,
    capacity: i32,
    limit: usize,
) -> Result<i32, WasmError> {
    let (start, end) = range(offset, capacity, limit)?;
    let data = caller
        .data_mut()
        .input
        .take()
        .filter(|data| data.len() <= end - start)
        .ok_or_else(invalid_abi)?;
    guest_write(&mut caller, offset, &data)?;
    Ok(data.len() as i32)
}

fn put_result(
    mut caller: Caller<'_, State>,
    offset: i32,
    length: i32,
    limit: usize,
) -> Result<i32, WasmError> {
    if caller.data().output.is_some() {
        return Err(invalid_abi());
    }
    let data = guest_read(&caller, offset, length, limit)?;
    caller.data_mut().output = Some(data);
    Ok(0)
}

fn suspend_for_request(
    mut caller: Caller<'_, State>,
    data: i32,
    length: i32,
    output: i32,
    capacity: i32,
    large_messages: bool,
) -> Result<i32, WasmError> {
    let limit = if large_messages {
        MAX_RESULT_BYTES
    } else {
        MAX_EXCHANGE_BYTES
    };
    let request = guest_read(&caller, data, length, limit)?;
    let (offset, end) = range(output, capacity, MAX_EXCHANGE_BYTES)?;
    if caller.data().pending.is_some()
        || caller.data().large_reply.is_some()
        || end > caller_memory(&caller)?.data_size(&caller)
    {
        return Err(invalid_abi());
    }
    caller.data_mut().pending = Some(Pending {
        request,
        offset,
        capacity: end - offset,
        large_messages,
    });
    Err(WasmError::new("object request suspended"))
}

fn copy_large_reply(
    mut caller: Caller<'_, State>,
    offset: i32,
    length: i32,
) -> Result<i32, WasmError> {
    let (start, end) = range(offset, length, MAX_RESULT_BYTES)?;
    let reply = caller
        .data_mut()
        .large_reply
        .take()
        .filter(|data| data.len() == end - start)
        .ok_or_else(invalid_abi)?;
    guest_write(&mut caller, offset, &reply)?;
    Ok(length)
}

fn range(offset: i32, length: i32, limit: usize) -> Result<(usize, usize), WasmError> {
    let offset = usize::try_from(offset).map_err(|_| invalid_abi())?;
    let length = usize::try_from(length).map_err(|_| invalid_abi())?;
    if length > limit {
        return Err(invalid_abi());
    }
    Ok((offset, offset.checked_add(length).ok_or_else(invalid_abi)?))
}
fn caller_memory(caller: &Caller<'_, State>) -> Result<Memory, WasmError> {
    if !caller.data().running {
        return Err(invalid_abi());
    }
    caller
        .get_export("memory")
        .and_then(Extern::into_memory)
        .ok_or_else(invalid_abi)
}
fn guest_read(
    caller: &Caller<'_, State>,
    offset: i32,
    length: i32,
    limit: usize,
) -> Result<Vec<u8>, WasmError> {
    let (start, end) = range(offset, length, limit)?;
    Ok(caller_memory(caller)?
        .data(caller)
        .get(start..end)
        .ok_or_else(invalid_abi)?
        .to_vec())
}
fn guest_write(caller: &mut Caller<'_, State>, offset: i32, data: &[u8]) -> Result<(), WasmError> {
    caller_memory(caller)?
        .write(
            caller,
            usize::try_from(offset).map_err(|_| invalid_abi())?,
            data,
        )
        .map_err(|_| invalid_abi())
}
fn invalid_abi() -> WasmError {
    WasmError::new("invalid object eval ABI")
}
fn map_trap(error: WasmError) -> EvalError {
    if error.as_trap_code() == Some(TrapCode::OutOfFuel) {
        EvalError::Fuel
    } else {
        EvalError::Guest
    }
}
