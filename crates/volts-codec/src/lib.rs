//! Offline operator layouts and native VOLTS business records.
//!
//! A [`Layout`] is immutable. Only [`Layout::decode`] can construct a [`View`],
//! and validates every field before exposing even the key. No schema lookup,
//! heap allocation, transport or JSON parser is involved in a native read.
//! The JSON arm uses explicit conversion methods, never an inference from bytes.
#![forbid(unsafe_code)]

mod layout;
mod scalar;
mod wire;

pub use layout::{Binding, Codec, Layout, Registry};
pub use scalar::Scalar;
pub use wire::View;

use thiserror::Error;

/// Failures carry operator diagnostics for layout compilation, but no business
/// values or field names on binary admission.
#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid layout: {0}")]
    Layout(String),
    #[error("no matching native reader")]
    Reader,
    #[error("invalid business record")]
    Record,
    #[error("immutable field changed")]
    Immutable,
    #[error("output buffer too small")]
    Capacity,
}

type Result<T> = std::result::Result<T, Error>;
