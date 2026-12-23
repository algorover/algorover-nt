//! Python bindings for the Gate.io WebSocket API trade client.

use std::{sync::Arc, time::Duration};

use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use pyo3::prelude::*;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::common::size::size_to_value;
use crate::websocket::private::{
    DEFAULT_REQUEST_TIMEOUT, GateioWsTradeClient as RustGateioWsTradeClient, GateioWsTradeSession,
};

fn order_to_pyobject(
    py: Python<'_>,
    order: &crate::http::models::GateioOrder,
) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(order).map_err(to_pyvalue_err)?;
    let loads = py.import("json")?.getattr("loads")?;
    Ok(loads.call1((json,))?.unbind())
}

/// Python-facing Gate.io WebSocket API trade client (login + place / cancel / status).
#[pyclass(
    module = "nautilus_trader.core.nautilus_pyo3.gateio",
    name = "GateioWsTradeClient",
    frozen,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct GateioWsTradeClient {
    inner: RustGateioWsTradeClient,
    session: Arc<Mutex<Option<GateioWsTradeSession>>>,
}

#[pymethods]
impl GateioWsTradeClient {
    #[new]
    #[pyo3(signature = (api_key, api_secret, demo=false, url=None, channel_id=None))]
    fn py_new(
        api_key: String,
        api_secret: String,
        demo: bool,
        url: Option<String>,
        channel_id: Option<String>,
    ) -> Self {
        Self {
            inner: RustGateioWsTradeClient::new(api_key, api_secret, demo, url)
                .with_channel_id(channel_id),
            session: Arc::new(Mutex::new(None)),
        }
    }

    #[getter]
    fn url(&self) -> String {
        self.inner.url().to_string()
    }

    #[getter]
    fn is_demo(&self) -> bool {
        self.inner.is_demo()
    }

    #[getter]
    fn has_credentials(&self) -> bool {
        self.inner.has_credentials()
    }

    /// Connects and authenticates the WebSocket API session.
    #[pyo3(name = "connect")]
    fn py_connect<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let session = client.connect().await.map_err(to_pyruntime_err)?;
            *session_slot.lock().await = Some(session);
            Ok(())
        })
    }

    /// Sends `futures.ping` and waits for `futures.pong`.
    #[pyo3(name = "ping")]
    fn py_ping<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("GateioWsTradeClient is not connected"))?;
            session
                .keepalive(Duration::from_secs(5))
                .await
                .map_err(to_pyruntime_err)?;
            Ok(())
        })
    }

    /// Drops the WebSocket API session.
    #[pyo3(name = "close")]
    fn py_close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let _ = session_slot.lock().await.take();
            Ok(())
        })
    }

    /// Places a futures order. `size` is a signed decimal contract count in text form
    /// (negative sells), so fractional contracts such as `"0.5"` reach Gate unchanged.
    #[pyo3(name = "place_order", signature = (contract, size, price=None, tif=None, text=None, reduce_only=false, close=false, timeout_secs=None))]
    #[allow(clippy::too_many_arguments)]
    fn py_place_order<'py>(
        &self,
        py: Python<'py>,
        contract: String,
        size: String,
        price: Option<String>,
        tif: Option<String>,
        text: Option<String>,
        reduce_only: bool,
        close: bool,
        timeout_secs: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let size = size_to_value(&size).map_err(to_pyvalue_err)?;
        let session_slot = self.session.clone();
        let timeout = timeout(timeout_secs);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("GateioWsTradeClient is not connected"))?;

            let mut req_param = json!({
                "contract": contract.to_ascii_uppercase(),
                "size": size,
                "reduce_only": reduce_only,
                "close": close,
            });
            // Gate encodes market orders as `price="0"` with `tif="ioc"`.
            req_param["price"] = Value::String(price.unwrap_or_else(|| "0".to_owned()));
            if let Some(tif) = tif {
                req_param["tif"] = Value::String(tif);
            }
            if let Some(text) = text {
                req_param["text"] = Value::String(text);
            }

            let order = session
                .place_order(req_param, timeout)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| order_to_pyobject(py, &order))
        })
    }

    /// Cancels a futures order by exchange id, or by `t-<client_order_id>` text.
    #[pyo3(name = "cancel_order", signature = (order_id, timeout_secs=None))]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        order_id: String,
        timeout_secs: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        let timeout = timeout(timeout_secs);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("GateioWsTradeClient is not connected"))?;
            let order = session
                .cancel_order(&order_id, timeout)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| order_to_pyobject(py, &order))
        })
    }

    /// Queries a futures order over the WebSocket API.
    #[pyo3(name = "order_status", signature = (order_id, timeout_secs=None))]
    fn py_order_status<'py>(
        &self,
        py: Python<'py>,
        order_id: String,
        timeout_secs: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        let timeout = timeout(timeout_secs);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("GateioWsTradeClient is not connected"))?;
            let order = session
                .order_status(&order_id, timeout)
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| order_to_pyobject(py, &order))
        })
    }
}

fn timeout(timeout_secs: Option<u64>) -> Duration {
    timeout_secs.map_or(DEFAULT_REQUEST_TIMEOUT, Duration::from_secs)
}

impl GateioWsTradeClient {
    /// Returns a reference to the underlying Rust client.
    #[must_use]
    pub fn inner(&self) -> &RustGateioWsTradeClient {
        &self.inner
    }
}
