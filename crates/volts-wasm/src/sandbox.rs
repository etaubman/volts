use std::time::Duration;

use wasmtime::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder};

#[derive(Debug, Clone)]
pub struct SandboxConfig {
    pub max_memory_bytes: usize,
    pub max_output_bytes: usize,
    pub fuel: u64,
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
    Timeout,
    OutputTooLarge,
    Trap(String),
    InvalidOutput,
}

struct Ctx {
    limits: StoreLimits,
}

pub struct TransformSandbox {
    engine: Engine,
    config: SandboxConfig,
}

impl TransformSandbox {
    pub fn new(config: SandboxConfig) -> anyhow::Result<Self> {
        let mut cfg = Config::new();
        cfg.consume_fuel(true);
        let engine = Engine::new(&cfg)?;
        Ok(Self { engine, config })
    }

    pub fn run_transform(&self, wasm: &[u8], input: i32) -> Result<i32, SandboxError> {
        let module =
            Module::new(&self.engine, wasm).map_err(|e| SandboxError::Compile(e.to_string()))?;
        let limits = StoreLimitsBuilder::new()
            .memory_size(self.config.max_memory_bytes)
            .build();
        let mut store = Store::new(&self.engine, Ctx { limits });
        store.limiter(|ctx| &mut ctx.limits);
        store
            .set_fuel(self.config.fuel)
            .map_err(|e| SandboxError::Compile(e.to_string()))?;

        let linker = Linker::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &module)
            .map_err(|e| SandboxError::Link(e.to_string()))?;

        let transform = instance
            .get_typed_func::<i32, i32>(&mut store, "transform")
            .map_err(|e| SandboxError::Link(e.to_string()))?;

        match transform.call(&mut store, input) {
            Ok(v) => {
                if v.to_string().len() > self.config.max_output_bytes {
                    return Err(SandboxError::OutputTooLarge);
                }
                Ok(v)
            }
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("fuel") || msg.contains("Fuel") {
                    Err(SandboxError::FuelExhausted)
                } else {
                    Err(SandboxError::Trap(msg))
                }
            }
        }
    }

    pub fn try_link(&self, wasm: &[u8]) -> Result<(), SandboxError> {
        let module =
            Module::new(&self.engine, wasm).map_err(|e| SandboxError::Compile(e.to_string()))?;
        let mut store = Store::new(
            &self.engine,
            Ctx {
                limits: StoreLimitsBuilder::new().build(),
            },
        );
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
