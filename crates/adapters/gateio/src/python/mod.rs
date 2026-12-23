//! Python bindings for the Gate.io adapter.

pub mod http;
pub mod websocket;

use pyo3::prelude::*;

use crate::common::consts::{GATEIO, GATEIO_VENUE};

/// Loaded as `nautilus_pyo3.gateio`.
///
/// # Errors
///
/// Returns an error if a binding cannot be registered.
#[pymodule]
pub fn gateio(_: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("GATEIO", GATEIO)?;
    module.add("GATEIO_VENUE", GATEIO_VENUE.to_string())?;
    module.add_class::<http::GateioHttpClient>()?;
    module.add_class::<websocket::GateioWsTradeClient>()?;
    Ok(())
}
