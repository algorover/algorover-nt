//! Python bindings for the Bitget HTTP client.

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
use serde_json::Value;

use crate::{
    common::enums::BitgetProductType,
    http::{
        client::{BitgetHttpClient as RustBitgetHttpClient, BitgetHttpCredentials},
        error::BitgetHttpError,
        models::BitgetCandle,
    },
};

fn product_type_from_str(value: &str) -> PyResult<BitgetProductType> {
    BitgetProductType::from_str(&value.to_ascii_uppercase()).map_err(to_pyvalue_err)
}

fn map_http_err(err: BitgetHttpError) -> PyErr {
    to_pyruntime_err(err)
}

fn value_to_pyobject(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_string(value).map_err(to_pyvalue_err)?;
    let loads = py.import("json")?.getattr("loads")?;
    Ok(loads.call1((json,))?.unbind())
}

fn parse_millis_timestamp(value: &str, field: &str) -> anyhow::Result<UnixNanos> {
    let millis: u64 = value
        .parse()
        .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))?;
    Ok(UnixNanos::from(
        millis
            .checked_mul(1_000_000)
            .ok_or_else(|| anyhow::anyhow!("{field} overflow"))?,
    ))
}

fn parse_price_with_precision(value: &str, precision: u8, field: &str) -> anyhow::Result<Price> {
    Price::from_decimal_dp(
        rust_decimal::Decimal::from_str(value)
            .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))?,
        precision,
    )
    .map_err(Into::into)
}

fn parse_qty_with_precision(
    value: &str,
    precision: u8,
    field: &str,
) -> anyhow::Result<Quantity> {
    Quantity::from_decimal_dp(
        rust_decimal::Decimal::from_str(value)
            .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))?,
        precision,
    )
    .map_err(Into::into)
}

fn parse_candle_bar(
    candle: &BitgetCandle,
    bar_type: BarType,
    price_precision: u8,
    size_precision: u8,
    timestamp_on_close: bool,
) -> anyhow::Result<Bar> {
    let open = parse_price_with_precision(&candle.open, price_precision, "open")?;
    let high = parse_price_with_precision(&candle.high, price_precision, "high")?;
    let low = parse_price_with_precision(&candle.low, price_precision, "low")?;
    let close = parse_price_with_precision(&candle.close, price_precision, "close")?;
    let volume = parse_qty_with_precision(&candle.volume, size_precision, "volume")?;
    let mut ts_event = parse_millis_timestamp(&candle.ts, "candle.ts")?;
    if timestamp_on_close {
        let interval_ns = bar_type
            .spec()
            .timedelta()
            .num_nanoseconds()
            .ok_or_else(|| anyhow::anyhow!("non-integer bar interval"))?;
        let interval_ns = u64::try_from(interval_ns)?;
        ts_event = UnixNanos::from(
            ts_event
                .as_u64()
                .checked_add(interval_ns)
                .ok_or_else(|| anyhow::anyhow!("bar timestamp overflow"))?,
        );
    }
    Bar::new_checked(bar_type, open, high, low, close, volume, ts_event, ts_event)
}

/// Python-facing Bitget HTTP client.
#[pyclass(
    module = "nautilus_trader.core.nautilus_pyo3.bitget",
    name = "BitgetHttpClient",
    frozen,
    from_py_object
)]
#[derive(Clone, Debug)]
pub struct BitgetHttpClient {
    inner: RustBitgetHttpClient,
}

#[pymethods]
impl BitgetHttpClient {
    #[new]
    #[pyo3(signature = (api_key=None, api_secret=None, api_passphrase=None, base_url=None, demo=false, channel_api_code=None))]
    fn py_new(
        api_key: Option<String>,
        api_secret: Option<String>,
        api_passphrase: Option<String>,
        base_url: Option<String>,
        demo: bool,
        channel_api_code: Option<String>,
    ) -> Self {
        let inner = match (api_key, api_secret, api_passphrase) {
            (Some(api_key), Some(api_secret), Some(api_passphrase)) => {
                RustBitgetHttpClient::with_credentials(
                    BitgetHttpCredentials {
                        api_key,
                        api_secret,
                        api_passphrase,
                    },
                    demo,
                    base_url,
                )
            }
            _ => RustBitgetHttpClient::new(base_url),
        };
        Self {
            inner: inner.with_channel_api_code(channel_api_code),
        }
    }

    #[pyo3(name = "request_instruments")]
    fn py_request_instruments<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instruments = client
                .request_instruments(product_type)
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

    #[pyo3(name = "request_bars", signature = (bar_type, product_type, symbol, interval, limit=None, start_ms=None, end_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn py_request_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: String,
        product_type: String,
        symbol: String,
        interval: String,
        limit: Option<u32>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        let bar_type = BarType::from_str(&bar_type).map_err(to_pyvalue_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instruments = client
                .request_instruments(product_type)
                .await
                .map_err(to_pyvalue_err)?;
            let instrument_id = InstrumentId::from_str(&format!(
                "{}-{}.BITGET",
                symbol.to_ascii_uppercase(),
                product_type
            ))
            .map_err(to_pyvalue_err)?;
            let instrument = instruments
                .iter()
                .find(|item| item.id() == instrument_id)
                .ok_or_else(|| {
                    to_pyvalue_err(format!("instrument {instrument_id} not found on Bitget"))
                })?;
            let candles = client
                .get_candles_covering(
                    product_type,
                    &symbol,
                    &interval,
                    limit,
                    start_ms,
                    end_ms,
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

    #[pyo3(name = "get_account_settings")]
    fn py_get_account_settings<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client.get_account_settings().await.map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(name = "get_account_assets")]
    fn py_get_account_assets<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client.get_account_assets().await.map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(name = "get_positions")]
    fn py_get_positions<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        symbol: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .get_positions(product_type, symbol.as_deref())
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(name = "get_open_orders")]
    fn py_get_open_orders<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        symbol: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .get_open_orders(product_type, symbol.as_deref())
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(
        name = "get_history_orders",
        signature = (product_type, symbol=None, start_ms=None, end_ms=None, limit=None, cursor=None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn py_get_history_orders<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        symbol: Option<String>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        limit: Option<u32>,
        cursor: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .get_history_orders(
                    product_type,
                    symbol.as_deref(),
                    start_ms,
                    end_ms,
                    limit,
                    cursor.as_deref(),
                )
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(name = "get_order", signature = (product_type, symbol, order_id=None, client_oid=None))]
    fn py_get_order<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        symbol: String,
        order_id: Option<String>,
        client_oid: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        let order_id = order_id.unwrap_or_default();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .get_order(product_type, &symbol, &order_id, client_oid.as_deref())
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    #[pyo3(
        name = "get_order_fills",
        signature = (product_type, order_id=None, start_ms=None, end_ms=None, limit=None, cursor=None)
    )]
    #[allow(clippy::too_many_arguments)]
    fn py_get_order_fills<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        order_id: Option<String>,
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        limit: Option<u32>,
        cursor: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .get_order_fills(
                    product_type,
                    order_id.as_deref(),
                    start_ms,
                    end_ms,
                    limit,
                    cursor.as_deref(),
                )
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    /// Signed `POST /api/v3/trade/place-order`.
    ///
    /// The execution client calls this when the private trade channel returns 25002.
    /// `body_json` is the REST order object (`category` uppercase, `reduceOnly` lowercase).
    #[pyo3(name = "place_order")]
    fn py_place_order<'py>(
        &self,
        py: Python<'py>,
        body_json: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let body: Value = serde_json::from_str(&body_json).map_err(to_pyvalue_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client.place_order(body).await.map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }

    /// Signed `POST /api/v3/trade/cancel-order`.
    ///
    /// Used after the private trade channel returns 25002 for `cancel-order`.
    #[pyo3(name = "cancel_order")]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        product_type: String,
        symbol: String,
        order_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.inner.clone();
        let product_type = product_type_from_str(&product_type)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let response = client
                .cancel_order(product_type, &symbol, &order_id)
                .await
                .map_err(map_http_err)?;
            let value = serde_json::to_value(response).map_err(to_pyvalue_err)?;
            Python::attach(|py| value_to_pyobject(py, &value))
        })
    }
}
