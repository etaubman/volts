//! Run scalar WebAssembly transforms in a fresh Wasmtime store per call.
//!
//! [`TransformSandbox`] supplies an empty linker. Modules must export
//! `transform(i32) -> i32` and be self-contained. Use [`SandboxConfig`] to
//! limit guest memory, execution fuel, wall-clock time and the size of the
//! decimal result.

#![forbid(unsafe_code)]

pub mod gates;
pub mod sandbox;

pub use gates::verify_x11;
pub use sandbox::{SandboxConfig, SandboxError, TransformSandbox};
