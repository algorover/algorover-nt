// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Algorover 的 Lighter WebSocket 绑定：行情、账户快照和连接状态统一回调到 asyncio。
//!
//! The callback passed to `connect` receives, on the asyncio loop thread:
//! - PyCapsule `Data` for trades, quotes, deltas, depth10, bars, mark/index prices;
//! - `FundingRateUpdate` objects;
//! - `OrderStatusReport` / `FillReport` for account orders and trades (the
//!   report `client_order_id` is the venue numeric `client_order_index`
//!   string, translated by the Python execution client);
//! - `AccountState` merged from `account_all_assets` + `user_stats`;
//! - tuples `("positions_snapshot", [PositionStatusReport], complete)`,
//!   `("positions_update", [PositionStatusReport], complete)` (closed markets are
//!   emitted as FLAT reports), `("account_stream_ready", "<stream>")` and
//!   `("reconnected", epoch)`.

use std::{
    fmt::Debug,
    sync::{Arc, Mutex},
};

use dashmap::DashMap;
use nautilus_common::live::get_runtime;
use nautilus_core::{
    UnixNanos,
    python::{call_python_threadsafe, to_pyruntime_err, to_pyvalue_err},
    time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{BarType, Data, OrderBookDeltas_API},
    enums::PositionSideSpecified,
    identifiers::{AccountId, InstrumentId},
    instruments::{Instrument, InstrumentAny},
    python::{data::data_to_pycapsule, instruments::pyobject_to_instrument_any},
    reports::PositionStatusReport,
    types::Quantity,
};
use nautilus_network::websocket::TransportBackend;
use pyo3::{IntoPyObjectExt, prelude::*, types::PyList};

use crate::{
    common::{
        enums::{LighterCandleResolution, LighterEnvironment},
        symbol::{MarketRegistry, format_venue_symbol, product_type_from_instrument_id},
    },
    websocket::{
        client::LighterWebSocketClient,
        messages::{
            AccountStream, ExecutionReport, LighterWsChannel, NautilusWsMessage,
            is_position_channel_error,
        },
        parse::{parse_ws_fill_report, parse_ws_order_status_report},
    },
};

/// Snake-case label for an account stream readiness marker.
#[must_use]
pub(crate) const fn account_stream_label(stream: AccountStream) -> &'static str {
    match stream {
        AccountStream::Orders => "orders",
        AccountStream::Trades => "trades",
        AccountStream::Positions => "positions",
        AccountStream::Assets => "assets",
        AccountStream::UserStats => "user_stats",
    }
}

/// Builds a FLAT position report for a market the venue reported as closed.
#[must_use]
pub(crate) fn flat_position_report(
    instrument: &InstrumentAny,
    account_id: AccountId,
    ts: UnixNanos,
) -> PositionStatusReport {
    PositionStatusReport::new(
        account_id,
        instrument.id(),
        PositionSideSpecified::Flat,
        Quantity::zero(instrument.size_precision()),
        ts,
        ts,
        None,
        None,
        None,
    )
}

struct Inner {
    base: tokio::sync::Mutex<LighterWebSocketClient>,
    url: String,
    registry: Arc<MarketRegistry>,
    instruments: Arc<DashMap<i64, InstrumentAny>>,
    exec_context: Mutex<Option<(AccountId, i64)>>,
    consumer: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LighterWebSocketClientInner")
            .field("url", &self.url)
            .field("instruments", &self.instruments.len())
            .finish_non_exhaustive()
    }
}

/// Python-facing Lighter WebSocket client.
#[pyclass(
    name = "LighterWebSocketClient",
    module = "nautilus_trader.core.nautilus_pyo3.lighter",
    skip_from_py_object
)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.lighter")]
#[derive(Clone, Debug)]
pub struct PyLighterWebSocketClient {
    inner: Arc<Inner>,
}

impl PyLighterWebSocketClient {
    /// Creates a new client without connecting.
    #[must_use]
    pub fn new(
        environment: LighterEnvironment,
        url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
    ) -> Self {
        let registry = Arc::new(MarketRegistry::new());
        let client = LighterWebSocketClient::new(
            url,
            environment,
            Arc::clone(&registry),
            TransportBackend::default(),
            timeout_secs,
            proxy_url,
        );
        let url = client.url().to_string();
        let instruments = client.instruments_cache();
        Self {
            inner: Arc::new(Inner {
                base: tokio::sync::Mutex::new(client),
                url,
                registry,
                instruments,
                exec_context: Mutex::new(None),
                consumer: Mutex::new(None),
            }),
        }
    }

    /// Registers `instrument` under the venue `market_index` (registry and
    /// handler cache).
    ///
    /// # Errors
    ///
    /// Returns an error if the instrument id carries no `-PERP`/`-SPOT` suffix.
    pub fn register_instrument(
        &self,
        market_index: i64,
        instrument: InstrumentAny,
    ) -> anyhow::Result<()> {
        let instrument_id = instrument.id();
        let product_type = product_type_from_instrument_id(&instrument_id).ok_or_else(|| {
            anyhow::anyhow!("instrument {instrument_id} is not a Lighter -PERP/-SPOT symbol")
        })?;
        self.inner.registry.insert(
            market_index,
            format_venue_symbol(&instrument_id),
            product_type,
        );
        // Shared with the handler; `cache_instrument` also replays it when connected.
        if let Ok(base) = self.inner.base.try_lock() {
            base.cache_instrument(market_index, instrument);
        } else {
            self.inner.instruments.insert(market_index, instrument);
        }
        Ok(())
    }

    /// Returns the registered market index for an instrument.
    #[must_use]
    pub fn get_market_index(&self, instrument_id: &InstrumentId) -> Option<i64> {
        self.inner.registry.market_index(instrument_id)
    }

    async fn client(&self) -> LighterWebSocketClient {
        self.inner.base.lock().await.clone()
    }

    fn exec_context(&self) -> Option<(AccountId, i64)> {
        *self
            .inner
            .exec_context
            .lock()
            .expect("exec context mutex poisoned")
    }
}

fn instrument_for(
    instruments: &DashMap<i64, InstrumentAny>,
    market_index: i64,
) -> Option<InstrumentAny> {
    instruments.get(&market_index).map(|e| e.value().clone())
}

fn send(py: Python<'_>, call_soon: &Py<PyAny>, callback: &Py<PyAny>, obj: Py<PyAny>) {
    call_python_threadsafe(py, call_soon, callback, obj);
}

#[expect(clippy::too_many_lines)]
fn dispatch_message(
    msg: NautilusWsMessage,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
    instruments: &DashMap<i64, InstrumentAny>,
    registry: &MarketRegistry,
    exec_context: Option<(AccountId, i64)>,
) {
    match msg {
        NautilusWsMessage::Trades(ticks) => Python::attach(|py| {
            for tick in ticks {
                send(
                    py,
                    call_soon,
                    callback,
                    data_to_pycapsule(py, Data::Trade(tick)),
                );
            }
        }),
        NautilusWsMessage::Quote(quote) => Python::attach(|py| {
            send(
                py,
                call_soon,
                callback,
                data_to_pycapsule(py, Data::Quote(quote)),
            );
        }),
        NautilusWsMessage::Deltas(deltas) => Python::attach(|py| {
            let obj = data_to_pycapsule(py, Data::Deltas(OrderBookDeltas_API::new(deltas)));
            send(py, call_soon, callback, obj);
        }),
        NautilusWsMessage::Depth10(depth) => Python::attach(|py| {
            send(
                py,
                call_soon,
                callback,
                data_to_pycapsule(py, Data::Depth10(depth)),
            );
        }),
        NautilusWsMessage::Bar(bar) => Python::attach(|py| {
            send(
                py,
                call_soon,
                callback,
                data_to_pycapsule(py, Data::Bar(bar)),
            );
        }),
        NautilusWsMessage::MarkPrice(update) => Python::attach(|py| {
            send(
                py,
                call_soon,
                callback,
                data_to_pycapsule(py, Data::MarkPriceUpdate(update)),
            );
        }),
        NautilusWsMessage::IndexPrice(update) => Python::attach(|py| {
            send(
                py,
                call_soon,
                callback,
                data_to_pycapsule(py, Data::IndexPriceUpdate(update)),
            );
        }),
        NautilusWsMessage::FundingRate(update) => Python::attach(|py| {
            if let Ok(obj) = update.into_py_any(py) {
                send(py, call_soon, callback, obj);
            }
        }),
        NautilusWsMessage::ExecutionReports(reports) => {
            let Some((account_id, account_index)) = exec_context else {
                log::debug!("Lighter execution reports dropped: no execution context");
                return;
            };
            let ts_init = get_atomic_clock_realtime().get_time_ns();
            Python::attach(|py| {
                for report in reports {
                    let obj = match report {
                        ExecutionReport::Order(order) => {
                            let Some(instrument) = instrument_for(instruments, order.market_index)
                            else {
                                log::debug!(
                                    "Lighter order for uncached market_index={} skipped",
                                    order.market_index
                                );
                                continue;
                            };
                            match parse_ws_order_status_report(
                                &order,
                                &instrument,
                                account_id,
                                ts_init,
                            ) {
                                Ok(r) => Py::new(py, r).map(Py::into_any),
                                Err(e) => {
                                    log::warn!("Lighter order report parse failed: {e}");
                                    continue;
                                }
                            }
                        }
                        ExecutionReport::Fill(trade) => {
                            let Some(instrument) = instrument_for(instruments, trade.market_id)
                            else {
                                continue;
                            };
                            match parse_ws_fill_report(
                                &trade,
                                account_index,
                                &instrument,
                                account_id,
                                ts_init,
                            ) {
                                Ok(Some(r)) => Py::new(py, r).map(Py::into_any),
                                Ok(None) => continue,
                                Err(e) => {
                                    log::warn!("Lighter fill report parse failed: {e}");
                                    continue;
                                }
                            }
                        }
                    };
                    match obj {
                        Ok(obj) => send(py, call_soon, callback, obj),
                        Err(e) => log::error!("Failed to convert Lighter report to Python: {e}"),
                    }
                }
            });
        }
        NautilusWsMessage::PositionSnapshot {
            reports,
            skipped_market_ids,
        } => {
            if !skipped_market_ids.is_empty() {
                log::warn!(
                    "Lighter position snapshot skipped uncached markets: {skipped_market_ids:?}"
                );
            }
            emit_positions(
                "positions_snapshot",
                reports,
                skipped_market_ids.is_empty(),
                call_soon,
                callback,
            );
        }
        NautilusWsMessage::PositionUpdate {
            mut reports,
            closed_market_ids,
            skipped_market_ids,
        } => {
            let mut complete = skipped_market_ids.is_empty();
            if let Some((account_id, _)) = exec_context {
                let ts = get_atomic_clock_realtime().get_time_ns();
                for market_index in closed_market_ids {
                    if let Some(instrument) = instrument_for(instruments, market_index) {
                        reports.push(flat_position_report(&instrument, account_id, ts));
                    } else if let Some(id) = registry.instrument_id(market_index) {
                        complete = false;
                        log::debug!("Lighter closed position for uncached {id}");
                    } else {
                        complete = false;
                    }
                }
            }
            emit_positions("positions_update", reports, complete, call_soon, callback);
        }
        NautilusWsMessage::AccountState(state) => {
            Python::attach(|py| match (*state).into_py_any(py) {
                Ok(obj) => send(py, call_soon, callback, obj),
                Err(e) => log::error!("Failed to convert Lighter AccountState: {e}"),
            })
        }
        NautilusWsMessage::AccountStreamFirstFrame(stream) => Python::attach(|py| {
            if let Ok(obj) = ("account_stream_ready", account_stream_label(stream)).into_py_any(py)
            {
                send(py, call_soon, callback, obj);
            }
        }),
        NautilusWsMessage::Reconnected { connection_epoch } => Python::attach(|py| {
            if let Ok(obj) = ("reconnected", connection_epoch).into_py_any(py) {
                send(py, call_soon, callback, obj);
            }
        }),
        NautilusWsMessage::SendTxAck { .. } | NautilusWsMessage::SendTxRejected { .. } => {
            // Transactions are sent over HTTP by the Python adapter.
            log::debug!("Ignoring Lighter WS sendTx response");
        }
        NautilusWsMessage::Raw(value) => {
            // 已识别的仓位帧若无法反序列化，必须撤销完整性；余额等其他帧不证明空仓。
            if is_unparsed_position_frame(&value) {
                emit_positions("positions_snapshot", Vec::new(), false, call_soon, callback);
            } else {
                log::debug!("Unhandled Lighter raw frame: {value}");
            }
        }
    }
}

fn is_unparsed_position_frame(value: &serde_json::Value) -> bool {
    is_position_channel_error(value)
        || matches!(
            value.get("type").and_then(serde_json::Value::as_str),
            Some("subscribed/account_all_positions" | "update/account_all_positions")
        )
}

fn emit_positions(
    label: &'static str,
    reports: Vec<PositionStatusReport>,
    complete: bool,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    Python::attach(|py| {
        let items: PyResult<Vec<Py<PyAny>>> = reports
            .into_iter()
            .map(|r| Py::new(py, r).map(Py::into_any))
            .collect();
        let tuple = items
            .and_then(|items| PyList::new(py, items))
            .and_then(|list| (label, list, complete).into_py_any(py));
        match tuple {
            Ok(obj) => send(py, call_soon, callback, obj),
            Err(e) => log::error!("Failed to convert Lighter position reports: {e}"),
        }
    });
}

fn parse_channel(name: &str, account_index: i64) -> anyhow::Result<LighterWsChannel> {
    Ok(match name {
        "account_all_orders" => LighterWsChannel::AccountAllOrders(account_index),
        "account_all_trades" => LighterWsChannel::AccountAllTrades(account_index),
        "account_all_positions" => LighterWsChannel::AccountAllPositions(account_index),
        "account_all_assets" => LighterWsChannel::AccountAllAssets(account_index),
        "user_stats" => LighterWsChannel::UserStats(account_index),
        other => anyhow::bail!("unsupported Lighter account channel `{other}`"),
    })
}

/// Account channels subscribed by `subscribe_account_streams`.
pub(crate) const ACCOUNT_CHANNELS: [&str; 5] = [
    "account_all_orders",
    "account_all_trades",
    "account_all_positions",
    "account_all_assets",
    "user_stats",
];

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyLighterWebSocketClient {
    /// Lighter WebSocket client.
    #[new]
    #[pyo3(signature = (
        environment = LighterEnvironment::Mainnet,
        url = None,
        timeout_secs = 30,
        proxy_url = None,
    ))]
    fn py_new(
        environment: LighterEnvironment,
        url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
    ) -> Self {
        Self::new(environment, url, timeout_secs, proxy_url)
    }

    #[getter]
    #[pyo3(name = "url")]
    fn py_url(&self) -> String {
        self.inner.url.clone()
    }

    #[pyo3(name = "is_active")]
    fn py_is_active(&self) -> bool {
        self.inner
            .base
            .try_lock()
            .map(|c| c.is_active())
            .unwrap_or(false)
    }

    /// Registers an instrument under its venue market index.
    #[pyo3(name = "cache_instrument")]
    fn py_cache_instrument(
        &self,
        py: Python<'_>,
        market_index: i64,
        instrument: Py<PyAny>,
    ) -> PyResult<()> {
        let instrument = pyobject_to_instrument_any(py, instrument)?;
        self.register_instrument(market_index, instrument)
            .map_err(to_pyvalue_err)
    }

    #[pyo3(name = "market_index")]
    fn py_market_index(&self, instrument_id: InstrumentId) -> Option<i64> {
        self.get_market_index(&instrument_id)
    }

    /// Connects and starts forwarding messages to `callback` on `loop_`.
    #[pyo3(name = "connect")]
    #[expect(clippy::needless_pass_by_value)]
    fn py_connect<'py>(
        &self,
        py: Python<'py>,
        loop_: Py<PyAny>,
        callback: Py<PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let call_soon: Py<PyAny> = loop_.getattr(py, "call_soon_threadsafe")?;
        let this = self.clone();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut conn = {
                let base = this.inner.base.lock().await;
                base.clone()
            };
            conn.connect().await.map_err(to_pyruntime_err)?;
            if let Err(e) = conn.wait_until_active().await {
                let _ = conn.disconnect().await;
                return Err(to_pyruntime_err(e));
            }
            if let Some(handle) = conn.take_task_handle() {
                this.inner.base.lock().await.set_task_handle(handle);
            }

            let instruments = Arc::clone(&this.inner.instruments);
            let registry = Arc::clone(&this.inner.registry);
            let ctx_owner = this.clone();
            let handle = get_runtime().spawn(async move {
                while let Some(msg) = conn.next_event().await {
                    dispatch_message(
                        msg,
                        &call_soon,
                        &callback,
                        &instruments,
                        &registry,
                        ctx_owner.exec_context(),
                    );
                }
                log::debug!("Lighter WebSocket stream ended");
            });

            if let Some(previous) = this
                .inner
                .consumer
                .lock()
                .expect("consumer mutex poisoned")
                .replace(handle)
            {
                previous.abort();
            }
            Ok(())
        })
    }

    /// Disconnects and stops the consumer task.
    #[pyo3(name = "close")]
    fn py_close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            {
                let mut base = this.inner.base.lock().await;
                if let Err(e) = base.disconnect().await {
                    log::warn!("Error disconnecting Lighter WebSocket: {e}");
                }
            }
            if let Some(handle) = this
                .inner
                .consumer
                .lock()
                .expect("consumer mutex poisoned")
                .take()
            {
                handle.abort();
            }
            Ok(())
        })
    }

    /// Sets the account context used to type account frames.
    #[pyo3(name = "set_execution_context")]
    fn py_set_execution_context<'py>(
        &self,
        py: Python<'py>,
        account_id: AccountId,
        account_index: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        *self
            .inner
            .exec_context
            .lock()
            .expect("exec context mutex poisoned") = Some((account_id, account_index));
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .set_execution_context(account_id, account_index)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Subscribes (or re-subscribes with a fresh token) to all five account
    /// streams: orders, trades, positions, assets, user stats.
    #[pyo3(name = "subscribe_account_streams")]
    fn py_subscribe_account_streams<'py>(
        &self,
        py: Python<'py>,
        account_index: i64,
        auth_token: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let channels = ACCOUNT_CHANNELS
            .iter()
            .map(|name| parse_channel(name, account_index))
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(to_pyvalue_err)?;
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let client = this.client().await;
            for channel in channels {
                client
                    .subscribe_account(channel.clone(), auth_token.clone())
                    .await
                    .map_err(|e| {
                        to_pyruntime_err(format!(
                            "failed to subscribe Lighter account channel {channel:?}: {e}"
                        ))
                    })?;
            }
            Ok(())
        })
    }

    #[pyo3(name = "subscribe_book")]
    fn py_subscribe_book<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .subscribe_book(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "unsubscribe_book")]
    fn py_unsubscribe_book<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .unsubscribe_book(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "subscribe_book_depth10")]
    fn py_subscribe_book_depth10<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .subscribe_book_depth10(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "unsubscribe_book_depth10")]
    fn py_unsubscribe_book_depth10<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .unsubscribe_book_depth10(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "subscribe_quotes")]
    fn py_subscribe_quotes<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .subscribe_quotes(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "unsubscribe_quotes")]
    fn py_unsubscribe_quotes<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .unsubscribe_quotes(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "subscribe_trades")]
    fn py_subscribe_trades<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .subscribe_trades(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "unsubscribe_trades")]
    fn py_unsubscribe_trades<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .unsubscribe_trades(instrument_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Subscribes to closed external candles for `bar_type`
    /// (1m/5m/15m/30m/1h/4h/12h/1d/1w, LAST, EXTERNAL).
    #[pyo3(name = "subscribe_bars")]
    fn py_subscribe_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: BarType,
    ) -> PyResult<Bound<'py, PyAny>> {
        let resolution = LighterCandleResolution::try_from(&bar_type).map_err(to_pyvalue_err)?;
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .subscribe_candles(bar_type.instrument_id(), resolution)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    #[pyo3(name = "unsubscribe_bars")]
    fn py_unsubscribe_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: BarType,
    ) -> PyResult<Bound<'py, PyAny>> {
        let resolution = LighterCandleResolution::try_from(&bar_type).map_err(to_pyvalue_err)?;
        let this = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            this.client()
                .await
                .unsubscribe_candles(bar_type.instrument_id(), resolution)
                .await
                .map_err(to_pyruntime_err)
        })
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::Symbol,
        instruments::CryptoPerpetual,
        types::{Currency, Price},
    };
    use rstest::rstest;

    use super::*;
    use crate::common::consts::LIGHTER_VENUE;

    fn eth_perp() -> InstrumentAny {
        let id = InstrumentId::new(Symbol::new("ETH-PERP"), *LIGHTER_VENUE);
        InstrumentAny::CryptoPerpetual(CryptoPerpetual::new(
            id,
            Symbol::new("ETH"),
            Currency::ETH(),
            Currency::USDC(),
            Currency::USDC(),
            false,
            2,
            4,
            Price::from("0.01"),
            Quantity::from("0.0001"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UnixNanos::default(),
            UnixNanos::default(),
        ))
    }

    #[rstest]
    fn register_instrument_populates_registry_and_cache() {
        let client = PyLighterWebSocketClient::new(
            LighterEnvironment::Testnet,
            Some("wss://127.0.0.1:9/stream".to_string()),
            5,
            None,
        );
        let instrument = eth_perp();
        client.register_instrument(7, instrument.clone()).unwrap();
        assert_eq!(client.get_market_index(&instrument.id()), Some(7));
        assert!(client.inner.instruments.contains_key(&7));
    }

    #[rstest]
    fn register_instrument_rejects_unsuffixed_symbol() {
        let client = PyLighterWebSocketClient::new(LighterEnvironment::Testnet, None, 5, None);
        let id = InstrumentId::new(Symbol::new("ETH"), *LIGHTER_VENUE);
        let InstrumentAny::CryptoPerpetual(mut perp) = eth_perp() else {
            unreachable!()
        };
        perp.id = id;
        assert!(
            client
                .register_instrument(1, InstrumentAny::CryptoPerpetual(perp))
                .is_err()
        );
    }

    #[rstest]
    fn flat_position_report_uses_instrument_precision() {
        let report = flat_position_report(
            &eth_perp(),
            AccountId::from("LIGHTER-001"),
            UnixNanos::from(1),
        );
        assert_eq!(report.position_side, PositionSideSpecified::Flat);
        assert_eq!(report.quantity, Quantity::zero(4));
    }

    #[rstest]
    fn account_channels_parse() {
        for name in ACCOUNT_CHANNELS {
            assert!(parse_channel(name, 1).is_ok());
        }
        assert!(parse_channel("order_book", 1).is_err());
        assert_eq!(account_stream_label(AccountStream::UserStats), "user_stats");
    }

    #[rstest]
    #[case("subscribed/account_all_positions", true)]
    #[case("update/account_all_positions", true)]
    #[case("update/account_all", false)]
    #[case("update/account_all_assets", false)]
    fn unparsed_position_frames_invalidate_coverage(#[case] kind: &str, #[case] expected: bool) {
        assert_eq!(
            is_unparsed_position_frame(&serde_json::json!({"type": kind})),
            expected
        );
    }

    #[rstest]
    fn position_coverage_callback_ignores_balance_frames_and_invalidates_bad_positions() {
        Python::initialize();
        Python::attach(|py| {
            let events = PyList::empty(py);
            let callback = events.getattr("append").unwrap().unbind();
            let call_soon = py
                .eval(c"lambda callback, event: callback(event)", None, None)
                .unwrap()
                .unbind();
            let instruments = DashMap::new();
            let registry = MarketRegistry::default();
            dispatch_message(
                NautilusWsMessage::PositionSnapshot {
                    reports: Vec::new(),
                    skipped_market_ids: Vec::new(),
                },
                &call_soon,
                &callback,
                &instruments,
                &registry,
                None,
            );
            assert_eq!(events.len(), 1);
            assert!(
                events
                    .get_item(0)
                    .unwrap()
                    .get_item(2)
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            // 非仓位帧不覆盖已经完整的快照；坏仓位帧才显式撤销完整性。
            for kind in ["update/account_all", "update/account_all_assets"] {
                dispatch_message(
                    NautilusWsMessage::Raw(serde_json::json!({"type": kind})),
                    &call_soon,
                    &callback,
                    &instruments,
                    &registry,
                    None,
                );
                assert_eq!(events.len(), 1);
            }
            dispatch_message(
                NautilusWsMessage::Raw(
                    serde_json::json!({"type":"error", "channel":"account_all_assets:1234"}),
                ),
                &call_soon,
                &callback,
                &instruments,
                &registry,
                None,
            );
            assert_eq!(events.len(), 1);
            dispatch_message(
                NautilusWsMessage::Raw(serde_json::json!({"type": "update/account_all_positions"})),
                &call_soon,
                &callback,
                &instruments,
                &registry,
                None,
            );
            assert_eq!(events.len(), 2);
            assert!(
                !events
                    .get_item(1)
                    .unwrap()
                    .get_item(2)
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
            dispatch_message(
                NautilusWsMessage::Raw(
                    serde_json::json!({"type":"error", "channel":"account_all_positions:1234"}),
                ),
                &call_soon,
                &callback,
                &instruments,
                &registry,
                None,
            );
            assert_eq!(events.len(), 3);
            assert!(
                !events
                    .get_item(2)
                    .unwrap()
                    .get_item(2)
                    .unwrap()
                    .extract::<bool>()
                    .unwrap()
            );
        });
    }
}
