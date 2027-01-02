use std::collections::{HashMap, VecDeque};
use std::sync::{mpsc, Mutex};
use std::time::Duration;

use wasmtime::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder, Trap};

const MAX_CACHED_MODULES: usize = 32;
/// Epoch ticks between the current engine epoch and the guest trap deadline.
const INVOCATION_EPOCH_DEADLINE: u64 = 1;
/// Disable epoch traps while linking/instantiating; reset before `transform` runs.
const SETUP_EPOCH_DEADLINE: u64 = u64::MAX;

#[derive(Debug, Clone)]
pub struct SandboxConfig {
    /// Maximum size of each guest linear memory, in bytes.
    pub max_memory_bytes: usize,
    /// Maximum number of bytes in the decimal result, including a minus sign.
    pub max_output_bytes: usize,
    /// Wasmtime instruction budget shared by initialization and execution.
    pub fuel: u64,
    /// Wall-clock budget for the `transform` invocation only (not compilation).
    pub wall_timeout: Duration,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: 64 * 1024 * 1024,
            max_output_bytes: 1024 * 1024,
            fuel: 200_000,
            wall_timeout: Duration::from_millis(50),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SandboxError {
    Compile(String),
    Link(String),
    FuelExhausted,
    WallTimeout,
    OutputTooLarge,
    Trap(String),
    InvalidOutput,
}

struct Ctx {
    limits: StoreLimits,
}

struct ModuleCache {
    modules: HashMap<Vec<u8>, Module>,
    order: VecDeque<Vec<u8>>,
}

impl ModuleCache {
    fn get_or_compile(&mut self, engine: &Engine, wasm: &[u8]) -> Result<Module, SandboxError> {
        let key = wasm.to_vec();
        if let Some(module) = self.modules.get(&key) {
            return Ok(module.clone());
        }

        let module = Module::new(engine, wasm).map_err(|e| SandboxError::Compile(e.to_string()))?;
        if self.modules.len() >= MAX_CACHED_MODULES {
            if let Some(evicted) = self.order.pop_front() {
                self.modules.remove(&evicted);
            }
        }
        self.order.push_back(key.clone());
        self.modules.insert(key, module.clone());
        Ok(module)
    }
}

/// Interrupt the engine at the deadline. Dropping the sender wakes a waiting timer.
struct WallDeadline {
    cancel: Option<mpsc::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl WallDeadline {
    fn start(engine: Engine, timeout: Duration) -> Self {
        let (cancel, timer) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            if matches!(
                timer.recv_timeout(timeout),
                Err(mpsc::RecvTimeoutError::Timeout)
            ) {
                engine.increment_epoch();
            }
        });
        Self {
            cancel: Some(cancel),
            handle: Some(handle),
        }
    }
}

impl Drop for WallDeadline {
    fn drop(&mut self) {
        drop(self.cancel.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn classify_execution_error(err: wasmtime::Error) -> SandboxError {
    if let Some(trap) = err.downcast_ref::<Trap>() {
        return match trap {
            Trap::OutOfFuel => SandboxError::FuelExhausted,
            Trap::Interrupt => SandboxError::WallTimeout,
            other => SandboxError::Trap(other.to_string()),
        };
    }

    let msg = err.to_string();
    if msg.contains("fuel") || msg.contains("Fuel") {
        SandboxError::FuelExhausted
    } else if msg.contains("interrupt") || msg.contains("Interrupt") || msg.contains("epoch") {
        SandboxError::WallTimeout
    } else {
        SandboxError::Trap(msg)
    }
}

/// Reusable compiler configuration with a bounded module cache.
pub struct TransformSandbox {
    engine: Engine,
    config: SandboxConfig,
    modules: Mutex<ModuleCache>,
}

impl TransformSandbox {
    pub fn new(config: SandboxConfig) -> anyhow::Result<Self> {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        cfg.epoch_interruption(true);
        let engine = Engine::new(&cfg)?;
        Ok(Self {
            engine,
            config,
            modules: Mutex::new(ModuleCache {
                modules: HashMap::new(),
                order: VecDeque::new(),
            }),
        })
    }

    fn module_for_wasm(&self, wasm: &[u8]) -> Result<Module, SandboxError> {
        let mut cache = self
            .modules
            .lock()
            .map_err(|_| SandboxError::Compile("module cache lock poisoned".into()))?;
        cache.get_or_compile(&self.engine, wasm)
    }

    /// Compile, instantiate and invoke the typed `transform` export. Module
    /// compilation is cached; the configured wall-clock deadline applies only
    /// to the export invocation (not compilation or linking).
    pub fn run_transform(&self, wasm: &[u8], input: i32) -> Result<i32, SandboxError> {
        let module = self.module_for_wasm(wasm)?;
        let limits = StoreLimitsBuilder::new()
            .memory_size(self.config.max_memory_bytes)
            .build();
        let mut store = Store::new(&self.engine, Ctx { limits });
        store.limiter(|ctx| &mut ctx.limits);
        store
            .set_fuel(self.config.fuel)
            .map_err(|e| SandboxError::Compile(e.to_string()))?;
        store.epoch_deadline_trap();
        store.set_epoch_deadline(SETUP_EPOCH_DEADLINE);

        let linker = Linker::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &module)
            .map_err(|e| SandboxError::Link(e.to_string()))?;

        let transform = instance
            .get_typed_func::<i32, i32>(&mut store, "transform")
            .map_err(|e| SandboxError::Link(e.to_string()))?;

        store.set_epoch_deadline(INVOCATION_EPOCH_DEADLINE);
        let _wall = WallDeadline::start(self.engine.clone(), self.config.wall_timeout);

        match transform.call(&mut store, input) {
            Ok(v) => {
                if v.to_string().len() > self.config.max_output_bytes {
                    return Err(SandboxError::OutputTooLarge);
                }
                Ok(v)
            }
            Err(e) => Err(classify_execution_error(e)),
        }
    }

    /// Probe instantiation with no host imports. This runs any start function
    /// but skips the export signature and output checks in [`Self::run_transform`].
    pub fn try_link(&self, wasm: &[u8]) -> Result<(), SandboxError> {
        let module = self.module_for_wasm(wasm)?;
        let mut store = Store::new(
            &self.engine,
            Ctx {
                limits: StoreLimitsBuilder::new().build(),
            },
        );
        store.set_epoch_deadline(SETUP_EPOCH_DEADLINE);
        let linker = Linker::new(&self.engine);
        linker
            .instantiate(&mut store, &module)
            .map_err(|e| SandboxError::Link(e.to_string()))?;
        Ok(())
    }
}

pub fn wat_module(wat: &str) -> Vec<u8> {
    wat.as_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const VALID_TRANSFORM: &str = r#"
(module
  (func (export "transform") (param $x i32) (result i32)
    local.get $x
    i32.const 2
    i32.mul))
"#;

    const INFINITE_LOOP: &str = r#"
(module
  (func (export "transform") (param $x i32) (result i32)
    (loop $l
      br $l)
    local.get $x))
"#;

    /// Pre-fix behavior: high fuel and a short wall deadline still classify as
    /// fuel/trap because wall time was never enforced. This test fails on the
    /// pre-fix sandbox and passes once epoch interruption is wired.
    #[test]
    fn wall_timeout_beats_high_fuel_loop() {
        let cfg = SandboxConfig {
            // Plenty of fuel so exhaustion cannot beat a short wall deadline.
            fuel: u64::MAX,
            wall_timeout: Duration::from_millis(30),
            ..SandboxConfig::default()
        };
        let sandbox = TransformSandbox::new(cfg).expect("sandbox");
        let wasm = wat_module(INFINITE_LOOP);
        // The guest deadline starts at invocation. Compile this exact module
        // before timing so a cold compiler cannot consume the guest budget.
        sandbox.try_link(&wasm).expect("compile and link loop");
        let started = Instant::now();
        let err = sandbox
            .run_transform(&wasm, 1)
            .expect_err("infinite loop should not return");
        let elapsed = started.elapsed();
        assert_eq!(err, SandboxError::WallTimeout, "expected wall timeout");
        assert!(
            elapsed < Duration::from_millis(200),
            "expected near wall deadline, took {elapsed:?}"
        );
    }

    #[test]
    fn fuel_exhaustion_with_generous_wall_timeout() {
        let cfg = SandboxConfig {
            fuel: 50_000,
            wall_timeout: Duration::from_secs(30),
            ..SandboxConfig::default()
        };
        let sandbox = TransformSandbox::new(cfg).expect("sandbox");
        let start = Instant::now();
        let err = sandbox
            .run_transform(&wat_module(INFINITE_LOOP), 1)
            .expect_err("loop should exhaust fuel");
        assert_eq!(err, SandboxError::FuelExhausted);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "waited for the unused 30-second wall timer"
        );
    }

    #[test]
    fn fast_transform_succeeds_with_cached_module() {
        let cfg = SandboxConfig::default();
        let sandbox = TransformSandbox::new(cfg).expect("sandbox");
        let wasm = wat_module(VALID_TRANSFORM);
        assert_eq!(sandbox.run_transform(&wasm, 21).expect("first run"), 42);
        assert_eq!(sandbox.run_transform(&wasm, 10).expect("cached run"), 20);
    }

    #[test]
    fn output_cap_unchanged() {
        let cfg = SandboxConfig {
            max_output_bytes: 3,
            ..SandboxConfig::default()
        };
        let sandbox = TransformSandbox::new(cfg).expect("sandbox");
        assert_eq!(
            sandbox.run_transform(&wat_module(VALID_TRANSFORM), 1_000),
            Err(SandboxError::OutputTooLarge)
        );
    }
}
