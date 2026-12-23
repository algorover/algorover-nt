//! Python bindings for the Gate.io HTTP client.

use std::str::FromStr;

use nautilus_core::{
    nanos::UnixNanos,
    python::{to_pyruntime_err, to_pyvalue_err},
};
use nautilus_model::{
    data::{Bar, BarType},
    identifiers::InstrumentId,
    instruments::Instrument,
    python::instruments::instrument_any_to_pyobject,
    types::{Price, Quantity},
};
use pyo3::{
    conversion::IntoPyObjectExt,
    prelude::*,
    types::{PyAny, PyList},
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::common::size::size_to_value;
use crate::http::{
    client::GateioHttpClient as RustGateioHttpClient, error::GateioHttpError, models::GateioCandle,
    parse::unix_nanos_from_secs,
};

fn map_http_err(err: GateioHttpError) -> PyErr {
    to_pyruntime_err(err)
}

fn to_pyobject<T: Serialize>(py: Python<'_>, value: &T) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(value).map_err(to_pyvalue_err)?;
    let loads = py.import("json")?.getattr("loads")?;
    Ok(loads.call1((json,))?.unbind())
}

fn millis_to_secs(millis: Option<u64>) -> Option<u64> {
    millis.map(|millis| millis / 1_000)
}

fn parse_price_with_precision(value: &str, precision: u8, field: &str) -> anyhow::Result<Price> {
    Price::from_decimal_dp(
        rust_decimal::Decimal::from_str(value)
            .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))?,
        precision,
    )
    .map_err(Into::into)
}

fn parse_qty_with_precision(value: &str, precision: u8, field: &str) -> anyhow::Result<Quantity> {
    Quantity::from_decimal_dp(
        rust_decimal::Decimal::from_str(value)
            .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))?,
        precision,
    )
    .map_err(Into::into)
}

/// Converts a Gate candlestick into a Nautilus bar.
///
/// Gate stamps candles with their opening second, so `timestamp_on_close` shifts the event
/// timestamp by one bar interval to match the Nautilus convention.
fn parse_candle_bar(
    candle: &GateioCandle,
    bar_type: BarType,
    price_precision: u8,
    size_precision: u8,
    timestamp_on_close: bool,
) -> anyhow::Result<Bar> {
    let open = parse_price_with_precision(candle.o.as_str(), price_precision, "open")?;
    let high = parse_price_with_precision(candle.h.as_str(), price_precision, "high")?;
    let low = parse_price_with_precision(candle.l.as_str(), price_precision, "low")?;
    let close = parse_price_with_precision(candle.c.as_str(), price_precision, "close")?;
    let volume = parse_qty_with_precision(candle.v.as_str(), size_precision, "volume")?;

    let mut ts_event = unix_nanos_from_secs(candle.t)?;
    if timestamp_on_close {
        let interval_ns = bar_type
            .spec()
            .timedelta()
            .num_nanoseconds()
            .ok_or_else(|| anyhow::anyhow!("non-integer bar interval"))?;
        ts_event = UnixNanos::from(
            ts_event
                .as_u64()
                .checked_add(u64::try_from(interval_ns)?)
                .ok_or_else(|| anyhow::anyhow!("bar timestamp overflow"))?,
        );
    }

    Bar::new_checked(bar_type, open, high, low, close, volume, ts_event, ts_event)
}

/// Python-facing Gate.io HTTP client.
#[pyclass(
    module = "nautilus_trader.core.nautilus_pyo3.gateio",
    name = "GateioHttpClient",
    frozen,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct GateioHttpClient {
    inner: RustGateioHttpClient,
}

#[pymethods]
impl GateioHttpClient {
    #[new]
    #[pyo3(signature = (api_key=None, api_secret=None, base_url=None, demo=false, channel_id=None))]
    fn py_new(
        api_key: Option<String>,
        api_secret: Option<String>,
        base_url: Option<String>,
        demo: bool,
        channel_id: Option<String>,
    ) -> PyResult<Self> {
        Ok(Self {
            inner: RustGateioHttpClient::new(api_key, api_secret, base_url, demo)
                .map_err(to_pyruntime_err)?
                .with_channel_id(channel_id),
        })
    }

    #[getter]
    fn base_url(&self) -> String {
        self.inner.base_url().to_string()
    }

    #[getter]
    fn is_demo(&self) -> bool {
        self.inner.is_demo()
    }

    #[getter]
    fn has_credentials(&self) -> bool {
        self.inner.has_credentials()
    }

    /// Requests instrument definitions for the given settle currency (e.g. `usdt`).
    #[pyo3(name = "request_instruments")]
    fn py_request_instruments<'py>(
        &self,
        py: Python<'py>,
        settle: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instruments = client
                .request_instruments(&settle)
                .await
                .map_err(to_pyvalue_err)?;
            Python::attach(|py| {
                let mut out = Vec::with_capacity(instruments.len());
                for instrument in instruments {
                    out.push(instrument_any_to_pyobject(py, instrument)?);
                }
                Ok(PyList::new(py, out)?.into_any().unbind())
            })
        })
    }

    /// Requests historical bars. `start_ms` / `end_ms` are Unix milliseconds and are converted
    /// to the Unix seconds Gate expects.
    #[pyo3(name = "request_bars", signature = (bar_type, settle, contract, interval, limit=None, start_ms=None, end_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn py_request_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: &str,
        settle: String,
        contract: String,
        interval: String,
        limit: Option<u32>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let bar_type = BarType::from_str(bar_type).map_err(to_pyvalue_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instruments = client
                .request_instruments(&settle)
                .await
                .map_err(to_pyvalue_err)?;
            let instrument_id = InstrumentId::from_str(&format!(
                "{}-PERP.GATEIO",
                contract.to_ascii_uppercase()
            ))
            .map_err(to_pyvalue_err)?;
            let instrument = instruments
                .iter()
                .find(|item| item.id() == instrument_id)
                .ok_or_else(|| {
                    to_pyvalue_err(format!("instrument {instrument_id} not found on Gate.io"))
                })?;

            let candles = client
                .get_candlesticks(
                    &settle,
                    &contract,
                    &interval,
                    limit,
                    millis_to_secs(start_ms),
                    millis_to_secs(end_ms),
                )
                .await
                .map_err(map_http_err)?;
            let bars = candles
                .iter()
                .map(|candle| {
                    parse_candle_bar(
                        candle,
                        bar_type,
                        instrument.price_precision(),
                        instrument.size_precision(),
                        true,
                    )
                })
                .collect::<anyhow::Result<Vec<_>>>()
                .map_err(to_pyvalue_err)?;

            Python::attach(|py| {
                let mut out = Vec::with_capacity(bars.len());
                for bar in bars {
                    out.push(bar.into_py_any(py)?);
                }
                Ok(PyList::new(py, out)?.into_any().unbind())
            })
        })
    }

    #[pyo3(name = "get_tickers", signature = (settle, contract=None))]
    fn py_get_tickers<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tickers = client
                .get_tickers(&settle, contract.as_deref())
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &tickers))
        })
    }

    #[pyo3(name = "get_futures_account")]
    fn py_get_futures_account<'py>(
        &self,
        py: Python<'py>,
        settle: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let account = client
                .get_futures_account(&settle)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &account))
        })
    }

    #[pyo3(name = "get_dual_mode")]
    fn py_get_dual_mode<'py>(
        &self,
        py: Python<'py>,
        settle: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.get_dual_mode(&settle).await.map_err(map_http_err)
        })
    }

    #[pyo3(name = "set_dual_mode")]
    fn py_set_dual_mode<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        dual_mode: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let account = client
                .set_dual_mode(&settle, dual_mode)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &account))
        })
    }

    #[pyo3(name = "get_positions")]
    fn py_get_positions<'py>(
        &self,
        py: Python<'py>,
        settle: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let positions = client.get_positions(&settle).await.map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &positions))
        })
    }

    #[pyo3(name = "get_dual_comp_positions")]
    fn py_get_dual_comp_positions<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let positions = client
                .get_dual_comp_positions(&settle, &contract)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &positions))
        })
    }

    #[pyo3(name = "set_leverage", signature = (settle, contract, leverage, cross_leverage_limit=None))]
    fn py_set_leverage<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: String,
        leverage: String,
        cross_leverage_limit: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let position = client
                .set_leverage(
                    &settle,
                    &contract,
                    &leverage,
                    cross_leverage_limit.as_deref(),
                )
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &position))
        })
    }

    #[pyo3(name = "get_orders", signature = (settle, contract=None, status="open".to_string(), limit=None))]
    fn py_get_orders<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: Option<String>,
        status: String,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let orders = client
                .get_orders(&settle, contract.as_deref(), &status, limit)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &orders))
        })
    }

    #[pyo3(name = "get_order")]
    fn py_get_order<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        order_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let order = client
                .get_order(&settle, &order_id)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &order))
        })
    }

    #[pyo3(name = "get_my_trades", signature = (settle, contract=None, order_id=None, limit=None))]
    fn py_get_my_trades<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: Option<String>,
        order_id: Option<String>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let trades = client
                .get_my_trades(&settle, contract.as_deref(), order_id.as_deref(), limit)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &trades))
        })
    }

    /// Places an order over signed REST (fallback path; the WS trade API is primary).
    #[pyo3(name = "place_order", signature = (settle, contract, size, price=None, tif=None, text=None, reduce_only=false))]
    #[allow(clippy::too_many_arguments)]
    fn py_place_order<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        contract: String,
        size: String,
        price: Option<String>,
        tif: Option<String>,
        text: Option<String>,
        reduce_only: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let size = size_to_value(&size).map_err(to_pyvalue_err)?;
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut body = json!({
                "contract": contract.to_ascii_uppercase(),
                "size": size,
                "reduce_only": reduce_only,
            });
            body["price"] = Value::String(price.unwrap_or_else(|| "0".to_owned()));
            if let Some(tif) = tif {
                body["tif"] = Value::String(tif);
            }
            if let Some(text) = text {
                body["text"] = Value::String(text);
            }
            let order = client
                .place_order(&settle, body)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &order))
        })
    }

    /// Cancels an order over signed REST (fallback path).
    #[pyo3(name = "cancel_order")]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        settle: String,
        order_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let order = client
                .cancel_order(&settle, &order_id)
                .await
                .map_err(map_http_err)?;
            Python::attach(|py| to_pyobject(py, &order))
        })
    }
}

impl GateioHttpClient {
    /// Returns a reference to the underlying Rust client.
    #[must_use]
    pub fn inner(&self) -> &RustGateioHttpClient {
        &self.inner
    }
}
