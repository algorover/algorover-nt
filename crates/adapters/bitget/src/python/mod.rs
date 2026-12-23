//! Python bindings for the Bitget adapter.

pub mod http;
pub mod websocket;

use pyo3::prelude::*;

use crate::common::consts::{BITGET, BITGET_VENUE};

/// Loaded as `nautilus_pyo3.bitget`.
///
/// # Errors
///
/// Returns an error if a binding cannot be registered.
#[pymodule]
pub fn bitget(_: Python<'_>, module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("BITGET", BITGET)?;
    module.add("BITGET_VENUE", BITGET_VENUE.to_string())?;
    module.add_class::<http::BitgetHttpClient>()?;
    module.add_class::<websocket::BitgetWsTradeClient>()?;
    Ok(())
}
