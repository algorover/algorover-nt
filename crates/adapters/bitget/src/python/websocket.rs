//! Python bindings for Bitget private WebSocket Trade.

use std::{sync::Arc, time::Duration};

use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use pyo3::prelude::*;
use tokio::sync::Mutex;

use crate::{
    common::enums::BitgetProductType,
    websocket::private::{
        BitgetPrivateWsClient, BitgetPrivateWsCredentials, BitgetPrivateWsSession,
        build_place_order_args,
    },
};

fn product_type_from_ws_category(category: &str) -> PyResult<BitgetProductType> {
    use std::str::FromStr;

    let normalized = category.to_ascii_lowercase();
    match normalized.as_str() {
        "spot" => Ok(BitgetProductType::Spot),
        "usdt-futures" => Ok(BitgetProductType::UsdtFutures),
        "usdc-futures" => Ok(BitgetProductType::UsdcFutures),
        "margin" => Ok(BitgetProductType::Margin),
        "coin-futures" => Ok(BitgetProductType::CoinFutures),
        _ => BitgetProductType::from_str(&category.to_ascii_uppercase())
            .map_err(|_| to_pyvalue_err(format!("unsupported Bitget WS category '{category}'"))),
    }
}

/// Python-facing private WebSocket Trade client (login + place/cancel).
#[pyclass(
    module = "nautilus_trader.core.nautilus_pyo3.bitget",
    name = "BitgetWsTradeClient",
    frozen,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct BitgetWsTradeClient {
    credentials: BitgetPrivateWsCredentials,
    demo: bool,
    api_code: Option<String>,
    session: Arc<Mutex<Option<BitgetPrivateWsSession>>>,
}

#[pymethods]
impl BitgetWsTradeClient {
    #[new]
    #[pyo3(signature = (api_key, api_secret, api_passphrase, demo=false, api_code=None))]
    fn py_new(
        api_key: String,
        api_secret: String,
        api_passphrase: String,
        demo: bool,
        api_code: Option<String>,
    ) -> Self {
        Self {
            credentials: BitgetPrivateWsCredentials {
                api_key,
                api_secret,
                api_passphrase,
            },
            demo,
            api_code,
            session: Arc::new(Mutex::new(None)),
        }
    }

    #[pyo3(name = "connect")]
    fn py_connect<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let credentials = self.credentials.clone();
        let demo = self.demo;
        let api_code = self.api_code.clone();
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = if demo {
                BitgetPrivateWsClient::new_demo(credentials)
            } else {
                BitgetPrivateWsClient::new(crate::common::urls::BITGET_WS_PRIVATE_URL, credentials)
            }
            .with_api_code(api_code);
            let session = client.connect().await.map_err(to_pyruntime_err)?;
            *session_slot.lock().await = Some(session);
            Ok(())
        })
    }

    /// Sends the UTA text `ping` and waits for `pong`.
    #[pyo3(name = "ping")]
    fn py_ping<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("BitgetWsTradeClient is not connected"))?;
            session
                .application_ping(Duration::from_secs(5))
                .await
                .map_err(to_pyruntime_err)?;
            Ok(())
        })
    }

    #[pyo3(name = "close")]
    fn py_close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let _ = session_slot.lock().await.take();
            Ok(())
        })
    }

    #[pyo3(name = "place_order", signature = (category, symbol, side, order_type, qty, price=None, time_in_force="gtc", client_oid=None, reduce_only=false, pos_side=None))]
    #[allow(clippy::too_many_arguments)]
    fn py_place_order<'py>(
        &self,
        py: Python<'py>,
        category: String,
        symbol: String,
        side: String,
        order_type: String,
        qty: String,
        price: Option<String>,
        time_in_force: &str,
        client_oid: Option<String>,
        reduce_only: bool,
        pos_side: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        let product_type = product_type_from_ws_category(&category)?;
        let time_in_force = time_in_force.to_owned();
        let pos_side = pos_side.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("BitgetWsTradeClient is not connected"))?;
            let args = build_place_order_args(
                &symbol,
                &side,
                &order_type,
                &qty,
                price,
                &time_in_force,
                client_oid,
                reduce_only,
                pos_side.as_deref(),
            );
            let result = session
                .place_order(product_type, args, Duration::from_secs(20))
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| {
                let dict = pyo3::types::PyDict::new(py);
                dict.set_item("orderId", result.order_id)?;
                dict.set_item("clientOid", result.client_oid)?;
                dict.set_item("id", result.id)?;
                dict.set_item("topic", result.topic)?;
                // Convenience attribute-style access via SimpleNamespace-compatible dict.
                Ok(dict.unbind().into_any())
            })
        })
    }

    #[pyo3(name = "cancel_order")]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        category: String,
        order_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let session_slot = self.session.clone();
        let product_type = product_type_from_ws_category(&category)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = session_slot.lock().await;
            let session = guard
                .as_mut()
                .ok_or_else(|| to_pyruntime_err("BitgetWsTradeClient is not connected"))?;
            let result = session
                .cancel_order(product_type, &order_id, Duration::from_secs(20))
                .await
                .map_err(to_pyruntime_err)?;
            Python::attach(|py| {
                let dict = pyo3::types::PyDict::new(py);
                dict.set_item("orderId", result.order_id)?;
                dict.set_item("clientOid", result.client_oid)?;
                dict.set_item("id", result.id)?;
                dict.set_item("topic", result.topic)?;
                Ok(dict.unbind().into_any())
            })
        })
    }
}
