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

//! Python bindings for the dYdX WebSocket client.

use std::{
    str::FromStr,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use ahash::AHashMap;
use dashmap::{DashMap, mapref::entry::Entry};
use nautilus_common::live::get_runtime;
use nautilus_core::{
    UUID4,
    python::{call_python_threadsafe, to_pyvalue_err},
    time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{
        Bar, BarType, Data, FundingRateUpdate, IndexPriceUpdate, InstrumentStatus, MarkPriceUpdate,
        OrderBookDeltas, OrderBookDeltas_API,
    },
    enums::{AccountType, MarketStatusAction, OrderSide, OrderStatus, OrderType},
    events::{AccountState, OrderAccepted, OrderCanceled},
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, Symbol, TraderId, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    python::{data::data_to_pycapsule, instruments::pyobject_to_instrument_any},
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use nautilus_network::mode::ConnectionMode;
use pyo3::{
    IntoPyObjectExt,
    exceptions::PyValueError,
    prelude::*,
    types::{PyDict, PyList},
};
use rust_decimal::Decimal;
use serde_json::Value;
use ustr::Ustr;

use crate::{
    common::{
        consts::DYDX_VENUE,
        credential::DydxCredential,
        enums::{DydxCandleResolution, DydxMarketStatus, DydxOrderStatus},
        parse::{extract_raw_symbol, parse_price},
    },
    execution::types::{DemoOrderIdentity, OrderContext},
    http::{client::DydxHttpClient, parse::parse_account_state},
    python::encoder::PyDydxClientOrderIdEncoder,
    websocket::{
        DydxWsDispatchState, OrderIdentity,
        client::{DemoCandidateCommand, DydxWebSocketClient, candle_ids_from_topics},
        enums::DydxWsOutputMessage,
        fill_report_to_order_filled, parse as ws_parse,
        messages::{DydxWsFillSubaccountMessageContents, DydxWsOrderSubaccountMessageContents, DydxWsSubaccountsChannelData},
        parse::{is_bound_demo_order_without_height, is_unbound_demo_fill_candidate, is_unbound_demo_order_waiting_for_height, parse_ws_fill_report, parse_ws_order_report, parse_ws_position_report},
    },
};

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl DydxWebSocketClient {
    /// Creates a new public WebSocket client for market data.
    ///
    /// This creates a new independent instrument cache. To share a cache with
    /// the HTTP client, use `Self.new_public_with_cache` instead.
    #[staticmethod]
    #[pyo3(name = "new_public")]
    #[pyo3(signature = (url, heartbeat=None, proxy_url=None))]
    fn py_new_public(url: String, heartbeat: Option<u64>, proxy_url: Option<String>) -> Self {
        Self::new_public(url, heartbeat, proxy_url)
    }

    /// Creates a new private WebSocket client for account updates.
    ///
    /// This creates a new independent instrument cache. To share a cache with
    /// the HTTP client, use `Self.new_private_with_cache` instead.
    #[staticmethod]
    #[pyo3(name = "new_private")]
    #[pyo3(signature = (url, private_key, authenticator_ids, account_id, heartbeat=None, proxy_url=None))]
    fn py_new_private(
        url: String,
        private_key: &str,
        authenticator_ids: Vec<u64>,
        account_id: AccountId,
        heartbeat: Option<u64>,
        proxy_url: Option<String>,
    ) -> PyResult<Self> {
        let credential = DydxCredential::from_private_key(private_key, authenticator_ids)
            .map_err(to_pyvalue_err)?;
        Ok(Self::new_private(
            url, credential, account_id, heartbeat, proxy_url,
        ))
    }

    /// Returns `true` when any connection in the pool is connected.
    #[pyo3(name = "is_connected")]
    fn py_is_connected(&self) -> bool {
        self.is_connected()
    }

    /// 返回主连接当前 epoch 是否收到指定子账户的完整订阅 ACK。
    #[pyo3(name = "is_subaccount_ready")]
    fn py_is_subaccount_ready(&self, address: &str, subaccount_number: u32) -> bool {
        self.is_subaccount_ready(address, subaccount_number)
    }

    /// 读取当前私流连接代际与账户变化序号；未确认订阅时返回 None。
    #[pyo3(name = "subaccount_stream_cursor")]
    fn py_subaccount_stream_cursor(
        &self,
        address: &str,
        subaccount_number: u32,
    ) -> Option<(u64, u64)> {
        self.subaccount_stream_cursor(address, subaccount_number)
    }

    /// Sets the account ID for account message parsing.
    #[pyo3(name = "set_account_id")]
    fn py_set_account_id(&mut self, account_id: AccountId) {
        self.set_account_id(account_id);
    }

    /// Sets whether bar timestamps use the close time.
    #[pyo3(name = "set_bars_timestamp_on_close")]
    fn py_set_bars_timestamp_on_close(&self, value: bool) {
        self.set_bars_timestamp_on_close(value);
    }

    /// Shares the HTTP client's instrument cache with this WebSocket client.
    ///
    /// The HTTP client's cache includes CLOB pair ID and market ticker indices
    /// needed for parsing SubaccountsChannelData into typed execution events.
    /// Must be called before `connect()`.
    #[pyo3(name = "share_instrument_cache")]
    fn py_share_instrument_cache(&mut self, http_client: &DydxHttpClient) {
        self.set_instrument_cache(http_client.instrument_cache().clone());
    }

    #[pyo3(name = "register_order_identity")]
    fn py_register_order_identity(
        &self,
        client_order_id: ClientOrderId,
        instrument_id: InstrumentId,
        strategy_id: StrategyId,
        order_side: OrderSide,
        order_type: OrderType,
    ) {
        self.ws_dispatch_state().order_identities.insert(
            client_order_id,
            OrderIdentity {
                instrument_id,
                strategy_id,
                order_side,
                order_type,
            },
        );
    }

    /// 提交前登记完整订单上下文；仅匹配原生编码和区块高度的私流订单可首次绑定。
    #[pyo3(name = "register_order_context")]
    #[pyo3(signature = (client_order_id, encoded_client_id, client_metadata, trader_id, strategy_id, instrument_id, order_side, quantity, price, order_flags, submitted_block_height, demo_subaccount_id=None, demo_clob_pair_id=None, demo_good_til_block=None, demo_reduce_only=None))]
    #[allow(clippy::too_many_arguments)]
    fn py_register_order_context(
        &self,
        client_order_id: ClientOrderId,
        encoded_client_id: u32,
        client_metadata: u32,
        trader_id: TraderId,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        order_side: OrderSide,
        quantity: Quantity,
        price: Option<Price>,
        order_flags: u32,
        submitted_block_height: u64,
        demo_subaccount_id: Option<String>,
        demo_clob_pair_id: Option<u32>,
        demo_good_til_block: Option<u64>,
        demo_reduce_only: Option<bool>,
    ) -> PyResult<()> {
        if submitted_block_height == 0 {
            return Err(PyValueError::new_err("提交区块高度必须大于零"));
        }
        let demo_identity = match (
            demo_subaccount_id,
            demo_clob_pair_id,
            demo_good_til_block,
            demo_reduce_only,
        ) {
            (None, None, None, None) => None,
            (Some(subaccount_id), Some(clob_pair_id), Some(good_til_block), Some(reduce_only))
                if uuid::Uuid::parse_str(&subaccount_id).is_ok()
                    && good_til_block > submitted_block_height
                    && price.is_some()
                    && order_flags == 0 =>
            {
                Some(DemoOrderIdentity {
                    subaccount_id,
                    clob_pair_id,
                    good_til_block,
                    reduce_only,
                })
            }
            _ => return Err(PyValueError::new_err("模拟盘订单身份字段不完整")),
        };
        let pair = self
            .encoder()
            .get(&client_order_id)
            .ok_or_else(|| PyValueError::new_err("订单编码映射不存在"))?;
        // 不跨 await 或 Python 回调持锁；与候选确认的映射提交串行。
        let _candidate_guard = if demo_identity.is_some() {
            Some(self.demo_candidate_gate.lock().map_err(|_| PyValueError::new_err("候选身份锁不可用"))?)
        } else { None };
        if pair.client_id != encoded_client_id || pair.client_metadata != client_metadata {
            return Err(PyValueError::new_err("订单编码与提交上下文不一致"));
        }
        if self.verified_order_ids.contains_key(&client_order_id) {
            return Err(PyValueError::new_err("订单身份尚未清理"));
        }
        match self.order_contexts.entry(encoded_client_id) {
            Entry::Occupied(existing) => {
                // 数值 ID 在历史上可复用；活动上下文冲突时拒绝覆盖。
                if existing.get().client_order_id != client_order_id {
                    return Err(PyValueError::new_err("数值订单 ID 已有活动上下文"));
                }
                return Err(PyValueError::new_err("订单上下文已登记"));
            }
            Entry::Vacant(vacant) => {
                vacant.insert(OrderContext {
                    client_order_id,
                    client_metadata,
                    trader_id,
                    strategy_id,
                    instrument_id,
                    order_side,
                    quantity,
                    price,
                    demo_identity,
                    submitted_at: get_atomic_clock_realtime().get_time_ns(),
                    submitted_block_height,
                    bound_venue_order_id: None,
                    order_flags,
                });
            }
        }
        Ok(())
    }

    /// 查询原生解析器已核验并绑定的当前订单 UUID，供 Python 首次 Accepted 串行确认。
    #[pyo3(name = "is_verified_order_identity")]
    fn py_is_verified_order_identity(
        &self,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId,
    ) -> bool {
        let _guard = if self.demo_identity_gate_enabled.load(Ordering::Acquire) {
            let Ok(guard) = self.demo_candidate_gate.lock() else { return false; };
            Some(guard)
        } else { None };
        if let Some(bound) = self.demo_candidate_epochs.get(&client_order_id)
            && self.subaccount_stream_cursor(&bound.0, bound.1).map(|cursor| cursor.0) != Some(bound.2)
        {
            return false;
        }
        self.verified_order_ids
            .get(&client_order_id)
            .is_some_and(|id| *id == venue_order_id)
    }

    #[pyo3(name = "remove_order_identity")]
    fn py_remove_order_identity(&self, client_order_id: ClientOrderId) -> PyResult<()> {
        let is_demo = is_demo_order_context(self, client_order_id);
        let _guard = if self.demo_identity_gate_enabled.load(Ordering::Acquire) {
            Some(self.demo_candidate_gate.lock().map_err(|_| PyValueError::new_err("候选身份清理锁不可用"))?)
        } else { None };
        if self.demo_candidate_epochs.contains_key(&client_order_id) {
            let valid = self.encoder().get(&client_order_id).is_some_and(|pair| {
                self.verified_order_ids.get(&client_order_id).is_some_and(|venue| {
                    let venue = *venue;
                    self.order_contexts.get(&pair.client_id).is_some_and(|context| {
                        context.client_order_id == client_order_id && context.client_metadata == pair.client_metadata
                            && context.demo_identity.is_some()
                            && context.bound_venue_order_id.as_deref() == Some(venue.as_str())
                    }) && self.order_id_map.get(venue.as_str())
                        .is_some_and(|value| *value == (pair.client_id, pair.client_metadata))
                })
            });
            if !valid {
                // 不完整身份保留 epoch 屏障，不能把局部删除报告为清理成功。
                return Err(PyValueError::new_err("候选身份映射不完整"));
            }
        }
        let was_candidate = self.demo_candidate_epochs.remove(&client_order_id).is_some();
        self.demo_order_candidates.remove(&client_order_id);
        self.demo_candidate_conflicts.remove(&client_order_id);
        if is_demo {
            // 模拟盘仅在 Host 确认终态后清理去重状态，保留迟到成交身份。
            self.ws_dispatch_state().cleanup_terminal(&client_order_id);
        } else {
            self.ws_dispatch_state()
                .order_identities
                .remove(&client_order_id);
        }
        let venue_order_id = self
            .verified_order_ids
            .remove(&client_order_id)
            .map(|(_, id)| id);
        if let Some(pair) = self.encoder().get(&client_order_id) {
            self.order_contexts
                .remove_if(&pair.client_id, |_, context| {
                    context.client_order_id == client_order_id
                });
            if let Some(venue_order_id) = venue_order_id {
                self.order_id_map
                    .remove_if(venue_order_id.as_str(), |_, encoded| {
                        *encoded == (pair.client_id, pair.client_metadata)
                    });
            }
        }
        if was_candidate {
            // Host 已确认终态并调用清理；由输出任务回收仅已交付的候选快照。
            self.demo_candidate_cleanups.insert(client_order_id);
        }
        Ok(())
    }

    /// Host 核验后提交候选映射；返回仅代表映射提交和重放排队，不能代表订单入账或账户可解冻。
    #[pyo3(name = "confirm_demo_order_candidate")]
    fn py_confirm_demo_order_candidate<'py>(
        &self, py: Python<'py>, client_order_id: ClientOrderId, venue_order_id: VenueOrderId,
        address: String, subaccount_number: u32, epoch: u64, sequence: u64,
        candidate_epoch: u64, candidate_sequence: u64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let sender = self.demo_candidate_sender.lock()
            .map_err(|_| PyValueError::new_err("候选确认通道不可用"))?
            .clone().ok_or_else(|| PyValueError::new_err("模拟盘私流任务未运行"))?;
        let (response, received) = tokio::sync::oneshot::channel();
        sender.try_send(DemoCandidateCommand { client_order_id, venue_order_id, address,
                                           subaccount_number, epoch, sequence, candidate_epoch,
                                           candidate_sequence, response })
            .map_err(|_| PyValueError::new_err("模拟盘私流任务已结束"))?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            received.await.map_err(|_| PyValueError::new_err("候选确认已中断"))?
                .map_err(PyValueError::new_err)
        })
    }

    /// Returns the account ID if set.
    #[pyo3(name = "account_id")]
    fn py_account_id(&self) -> Option<AccountId> {
        self.account_id()
    }

    /// Returns a reference to the shared client order ID encoder.
    #[pyo3(name = "encoder")]
    fn py_encoder(&self) -> PyDydxClientOrderIdEncoder {
        PyDydxClientOrderIdEncoder::from_arc(self.encoder().clone())
    }

    /// Returns the URL of this WebSocket client.
    #[getter]
    #[pyo3(name = "url")]
    fn py_url(&self) -> String {
        self.url().to_string()
    }

    /// Connects the websocket client and opens the primary pool slot.
    ///
    /// Additional slots are spawned lazily by `subscribe_*` methods once the
    /// per-channel limit is reached on every existing slot.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection cannot be established.
    #[pyo3(name = "connect")]
    #[pyo3(signature = (loop_, instruments, callback, trader_id=None, strict_demo=false))]
    #[expect(clippy::needless_pass_by_value)]
    fn py_connect<'py>(
        &mut self,
        py: Python<'py>,
        loop_: Py<PyAny>,
        instruments: Vec<Py<PyAny>>,
        callback: Py<PyAny>,
        trader_id: Option<TraderId>,
        strict_demo: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        if strict_demo {
            // 曾用于 demo 的客户端不得通过再次 connect 关闭候选锁。
            self.demo_identity_gate_enabled.store(true, Ordering::Release);
        }
        let call_soon = loop_.getattr(py, "call_soon_threadsafe")?;

        let mut instruments_any = Vec::new();

        for inst in instruments {
            let inst_any = pyobject_to_instrument_any(py, inst)?;
            instruments_any.push(inst_any);
        }

        self.cache_instruments(instruments_any);

        let mut client = self.clone();
        let bar_types = self.bar_types().clone();
        let dispatch_state = self.ws_dispatch_state().clone();
        let trader_id = trader_id.unwrap_or(TraderId::from("TRADER-000"));

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.connect().await.map_err(to_pyvalue_err)?;

            if let Some(mut rx) = client.take_receiver() {
                let (candidate_tx, mut candidate_rx) = tokio::sync::mpsc::channel::<DemoCandidateCommand>(64);
                *client.demo_candidate_sender.lock().map_err(|_| PyValueError::new_err("候选通道锁不可用"))? =
                    strict_demo.then_some(candidate_tx);
                get_runtime().spawn(async move {
                    let _client = client; // Keep client alive in spawned task
                    let clock = get_atomic_clock_realtime();
                    let order_contexts = _client.order_contexts.clone();
                    let verified_order_ids = _client.verified_order_ids.clone();
                    // demo 需要跨帧保留已验证关联；非 demo 仍使用每次 connect 的局部映射。
                    let order_id_map = order_id_map_for_connection(strict_demo, &_client.order_id_map);
                    let bars_timestamp_on_close = _client.bars_timestamp_on_close();
                    let mut pending_bars: AHashMap<String, Bar> = AHashMap::new();
                    // 成交先于订单帧时只在当前连接内暂存，断线不得跨代重用。
                    let mut pending_demo_fills = PendingDemoFills::default();
                    let mut pending_demo_orders = PendingDemoOrderFrames::default();
                    let mut replay_frame: Option<(DydxWsSubaccountsChannelData, String, u32, (u64, u64),
                        ClientOrderId, tokio::sync::oneshot::Sender<Result<(), String>>)> = None;
                    let mut seen_tickers: ahash::AHashSet<Ustr> = ahash::AHashSet::new();

                    loop {
                        let mut is_candidate_replay = false;
                        let mut replay_accepted_scheduled = false;
                        let mut replay_report_scheduled = false;
                        let mut replay_receipt = None;
                        let msg = if let Some((frame, address, number, cursor, local, response)) = replay_frame.take() {
                            if _client.subaccount_stream_cursor(&address, number) != Some(cursor) {
                                pending_demo_orders.abort(local);
                                let _ = response.send(Err("重放前私流游标已变化".to_string()));
                                send_private_stream_error_to_python("candidate_replay_cursor_changed", &call_soon, &callback);
                                continue;
                            }
                            is_candidate_replay = true;
                            replay_receipt = Some((address, number, cursor, local, response));
                            DydxWsOutputMessage::SubaccountsChannelData(Box::new(frame))
                        } else { tokio::select! {
                            Some(command) = candidate_rx.recv() => {
                                // 与所有帧解析串行，提交中绝不调用 Python 或跨 await。
                                let snapshot = pending_demo_orders.frame(&command);
                                let result = if pending_demo_fills.len() > 0 || _client.demo_order_candidates.len() != 1
                                    || !_client.demo_candidate_conflicts.is_empty() {
                                    Err("仅支持单候选且无待验证成交".to_string())
                                } else if snapshot.is_none() {
                                    Err("候选原始订单快照不可用".to_string())
                                } else { confirm_demo_candidate(&_client, &command) };
                                if result.is_ok() && pending_demo_orders.mark_scheduled(command.client_order_id) {
                                    replay_frame = Some((snapshot.expect("已校验快照"), command.address.clone(),
                                        command.subaccount_number, (command.epoch, command.sequence),
                                        command.client_order_id, command.response));
                                } else {
                                    let response = if result.is_ok() && !pending_demo_orders.is_delivered(command.client_order_id) {
                                        Err("候选重放尚未完成或已中止".to_string())
                                    } else { result };
                                    let _ = command.response.send(response);
                                }
                                continue;
                            }
                            next = rx.recv() => match next { Some(msg) => msg, None => break },
                        }};
                        pending_demo_orders.prune_host_cleanups(&_client.demo_candidate_cleanups);
                        let ts_init = clock.get_time_ns();

                        match msg {
                            DydxWsOutputMessage::Trades { id, contents } => {
                                let Some(instrument) = _client.instrument_cache().get_by_market(&id) else {
                                    log::warn!("No instrument cached for market {id}");
                                    continue;
                                };
                                let instrument_id = instrument.id();

                                match ws_parse::parse_trade_ticks(instrument_id, &instrument, &contents, ts_init) {
                                    Ok(items) => {
                                        Python::attach(|py| {
                                            for data in items {
                                                let py_obj = data_to_pycapsule(py, data);
                                                call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                            }
                                        });
                                    }
                                    Err(e) => log::error!("Failed to parse trade ticks for {id}: {e}"),
                                }
                            }
                            DydxWsOutputMessage::OrderbookSnapshot { id, contents } => {
                                let Some(instrument) = _client.instrument_cache().get_by_market(&id) else {
                                    log::warn!("No instrument cached for market {id}");
                                    continue;
                                };
                                let instrument_id = instrument.id();
                                let price_precision = instrument.price_precision();
                                let size_precision = instrument.size_precision();

                                match ws_parse::parse_orderbook_snapshot(
                                    &instrument_id,
                                    &contents,
                                    price_precision,
                                    size_precision,
                                    ts_init,
                                ) {
                                    Ok(deltas) => {
                                        Python::attach(|py| {
                                            let data = Data::Deltas(OrderBookDeltas_API::new(deltas));
                                            let py_obj = data_to_pycapsule(py, data);
                                            call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                        });
                                    }
                                    Err(e) => log::error!("Failed to parse orderbook snapshot for {id}: {e}"),
                                }
                            }
                            DydxWsOutputMessage::OrderbookUpdate { id, contents } => {
                                let Some(instrument) = _client.instrument_cache().get_by_market(&id) else {
                                    log::warn!("No instrument cached for market {id}");
                                    continue;
                                };
                                let instrument_id = instrument.id();
                                let price_precision = instrument.price_precision();
                                let size_precision = instrument.size_precision();

                                match ws_parse::parse_orderbook_deltas(
                                    &instrument_id,
                                    &contents,
                                    price_precision,
                                    size_precision,
                                    ts_init,
                                ) {
                                    Ok(deltas) => {
                                        Python::attach(|py| {
                                            let data = Data::Deltas(OrderBookDeltas_API::new(deltas));
                                            let py_obj = data_to_pycapsule(py, data);
                                            call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                        });
                                    }
                                    Err(e) => log::error!("Failed to parse orderbook deltas for {id}: {e}"),
                                }
                            }
                            DydxWsOutputMessage::OrderbookBatch { id, updates } => {
                                let Some(instrument) = _client.instrument_cache().get_by_market(&id) else {
                                    log::warn!("No instrument cached for market {id}");
                                    continue;
                                };
                                let instrument_id = instrument.id();
                                let price_precision = instrument.price_precision();
                                let size_precision = instrument.size_precision();

                                let mut all_deltas = Vec::new();
                                let last_idx = updates.len().saturating_sub(1);
                                let mut parse_ok = true;

                                for (idx, update) in updates.iter().enumerate() {
                                    if idx < last_idx {
                                        match ws_parse::parse_orderbook_deltas_with_flag(
                                            &instrument_id,
                                            update,
                                            price_precision,
                                            size_precision,
                                            ts_init,
                                            false,
                                        ) {
                                            Ok(deltas) => all_deltas.extend(deltas),
                                            Err(e) => {
                                                log::error!("Failed to parse batch orderbook deltas for {id}: {e}");
                                                parse_ok = false;
                                                break;
                                            }
                                        }
                                    } else {
                                        match ws_parse::parse_orderbook_deltas(
                                            &instrument_id,
                                            update,
                                            price_precision,
                                            size_precision,
                                            ts_init,
                                        ) {
                                            Ok(last_deltas) => all_deltas.extend(last_deltas.deltas),
                                            Err(e) => {
                                                log::error!("Failed to parse batch orderbook deltas for {id}: {e}");
                                                parse_ok = false;
                                                break;
                                            }
                                        }
                                    }
                                }

                                if parse_ok && !all_deltas.is_empty() {
                                    let combined = OrderBookDeltas::new(instrument_id, all_deltas);
                                    Python::attach(|py| {
                                        let data = Data::Deltas(OrderBookDeltas_API::new(combined));
                                        let py_obj = data_to_pycapsule(py, data);
                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                    });
                                }
                            }
                            DydxWsOutputMessage::Candles { id, contents } => {
                                let ticker = id.split('/').next().unwrap_or(&id);

                                let Some(bar_type) = bar_types.get(&id).map(|r| *r) else {
                                    log::debug!("No bar type registered for candle topic {id}");
                                    continue;
                                };

                                let Some(instrument) = _client.instrument_cache().get_by_market(ticker) else {
                                    log::warn!("No instrument cached for market {ticker}");
                                    continue;
                                };

                                match ws_parse::parse_candle_bar(
                                    bar_type,
                                    &instrument,
                                    &contents,
                                    bars_timestamp_on_close,
                                    ts_init,
                                ) {
                                    Ok(bar) => {
                                        if let Some(prev_bar) = pending_bars.get(&id) {
                                            if bar.ts_event == prev_bar.ts_event {
                                                pending_bars.insert(id, bar);
                                            } else {
                                                let emit_bar = *prev_bar;
                                                pending_bars.insert(id.clone(), bar);
                                                Python::attach(|py| {
                                                    let py_obj = data_to_pycapsule(py, Data::Bar(emit_bar));
                                                    call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                });
                                            }
                                        } else {
                                            pending_bars.insert(id, bar);
                                        }
                                    }
                                    Err(e) => log::error!("Failed to parse candle bar for {id}: {e}"),
                                }
                            }
                            DydxWsOutputMessage::Markets(contents) => {
                                if let Some(ref oracle_prices) = contents.oracle_prices {
                                    for (ticker, oracle_data) in oracle_prices {
                                        let Some(instrument) = _client.instrument_cache().get_by_market(ticker) else {
                                            continue;
                                        };
                                        let instrument_id = instrument.id();

                                        let Ok(price) = parse_price(&oracle_data.oracle_price, "oracle_price") else {
                                            log::warn!("Failed to parse oracle price for {ticker}");
                                            continue;
                                        };

                                        let mark_price = MarkPriceUpdate::new(
                                            instrument_id,
                                            price,
                                            ts_init,
                                            ts_init,
                                        );
                                        Python::attach(|py| {
                                            match mark_price.into_py_any(py) {
                                                Ok(py_obj) => {
                                                    call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                }
                                                Err(e) => log::error!("Failed to convert MarkPriceUpdate to Python: {e}"),
                                            }
                                        });

                                        let index_price = IndexPriceUpdate::new(
                                            instrument_id,
                                            price,
                                            ts_init,
                                            ts_init,
                                        );
                                        Python::attach(|py| {
                                            match index_price.into_py_any(py) {
                                                Ok(py_obj) => {
                                                    call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                }
                                                Err(e) => log::error!("Failed to convert IndexPriceUpdate to Python: {e}"),
                                            }
                                        });
                                    }
                                }

                                handle_markets_trading_data(
                                    contents.trading.as_ref(),
                                    _client.instrument_cache(),
                                    &mut seen_tickers,
                                    &call_soon,
                                    &callback,
                                    ts_init,
                                );
                                handle_markets_trading_data(
                                    contents.markets.as_ref(),
                                    _client.instrument_cache(),
                                    &mut seen_tickers,
                                    &call_soon,
                                    &callback,
                                    ts_init,
                                );

                                // Parse oracle prices from initial snapshot markets entries
                                if let Some(ref markets_map) = contents.markets {
                                    for (ticker, update) in markets_map {
                                        if let Some(ref oracle_price_str) = update.oracle_price {
                                            let Some(instrument) = _client.instrument_cache().get_by_market(ticker) else {
                                                continue;
                                            };
                                            let instrument_id = instrument.id();
                                            let Ok(price) = parse_price(oracle_price_str, "oracle_price") else {
                                                log::warn!("Failed to parse oracle price for {ticker}");
                                                continue;
                                            };

                                            let mark_price = MarkPriceUpdate::new(
                                                instrument_id,
                                                price,
                                                ts_init,
                                                ts_init,
                                            );
                                            Python::attach(|py| {
                                                match mark_price.into_py_any(py) {
                                                    Ok(py_obj) => {
                                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                    }
                                                    Err(e) => log::error!("Failed to convert MarkPriceUpdate to Python: {e}"),
                                                }
                                            });

                                            let index_price = IndexPriceUpdate::new(
                                                instrument_id,
                                                price,
                                                ts_init,
                                                ts_init,
                                            );
                                            Python::attach(|py| {
                                                match index_price.into_py_any(py) {
                                                    Ok(py_obj) => {
                                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                    }
                                                    Err(e) => log::error!("Failed to convert IndexPriceUpdate to Python: {e}"),
                                                }
                                            });
                                        }
                                    }
                                }
                            }
                            DydxWsOutputMessage::SubaccountSubscribed(data) => {
                                let callback = match private_frame_callback(strict_demo, data.origin, &callback) {
                                    Ok(value) => value,
                                    Err(_) => {
                                        send_private_stream_error_to_python("missing_frame_origin", &call_soon, &callback);
                                        continue;
                                    }
                                };
                                if strict_demo && (data.contents.orders.as_ref().is_some_and(|orders| !orders.is_empty())
                                    || !data.contents.other.is_empty()) {
                                    // demo 尚不能证明初始挂单归属，启动前显式锁存。
                                    send_private_stream_error_to_python("parse_error@777", &call_soon, &callback);
                                    continue;
                                }
                                if let Some(ref height) = data.contents.block_height {
                                    send_subaccount_block_height_to_python(height, &call_soon, &callback);
                                }
                                let Some(account_id) = _client.account_id() else {
                                    log::warn!("Cannot parse subaccount subscription: account_id not set");
                                    continue;
                                };

                                let instrument_cache = _client.instrument_cache();

                                let inst_map = instrument_cache.to_instrument_id_map();
                                let oracle_map = instrument_cache.to_oracle_prices_map();

                                if let Some(ref subaccount) = data.contents.subaccount {
                                    match parse_account_state(
                                        subaccount,
                                        account_id,
                                        &inst_map,
                                        &oracle_map,
                                        ts_init,
                                        ts_init,
                                    ) {
                                        Ok(account_state) => {
                                            Python::attach(|py| {
                                                match account_state.into_py_any(py) {
                                                    Ok(py_obj) => {
                                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                                    }
                                                    Err(e) => {
                                                        log::error!("Failed to convert AccountState to Python: {e}");
                                                        send_private_stream_error_to_python("parse_error@810", &call_soon, &callback);
                                                    }
                                                }
                                            });
                                        }
                                    Err(e) => {
                                        log::error!("Failed to parse account state: {e}");
                                        send_private_stream_error_to_python("parse_error@817", &call_soon, &callback);
                                    }
                                }

                                if let Some(ref positions) = subaccount.open_perpetual_positions {
                                    for (market, ws_position) in positions {
                                        match parse_ws_position_report(
                                            ws_position,
                                            instrument_cache,
                                            account_id,
                                            ts_init,
                                        ) {
                                            Ok(report) => {
                                                Python::attach(|py| {
                                                    match pyo3::Py::new(py, report) {
                                                        Ok(py_obj) => {
                                                            call_python_threadsafe(py, &call_soon, &callback, py_obj.into_any());
                                                        }
                                                        Err(e) => {
                                                            log::error!("Failed to convert PositionStatusReport to Python: {e}");
                                                            send_private_stream_error_to_python("parse_error@837", &call_soon, &callback);
                                                        }
                                                    }
                                                });
                                            }
                                            Err(e) => {
                                                log::error!("Failed to parse position for {market}: {e}");
                                                send_private_stream_error_to_python("parse_error@844", &call_soon, &callback);
                                            }
                                        }
                                    }
                                }
                                } else {
                                    log::warn!("Subaccount subscription without initial state (new/empty subaccount)");

                                    // Emit zero-balance account state so account gets registered
                                    let currency = Currency::get_or_create_crypto_with_context("USDC", None);
                                    let zero = Money::zero(currency);
                                    let balance = AccountBalance::new_checked(zero, zero, zero)
                                        .expect("zero balance should always be valid");
                                    let account_state = AccountState::new(
                                        account_id,
                                        AccountType::Margin,
                                        vec![balance],
                                        vec![],
                                        true,
                                        UUID4::new(),
                                        ts_init,
                                        ts_init,
                                        None,
                                    );
                                    Python::attach(|py| {
                                        match account_state.into_py_any(py) {
                                            Ok(py_obj) => {
                                                call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                            }
                                            Err(e) => log::error!("Failed to convert AccountState to Python: {e}"),
                                        }
                                    });
                                }
                            }
                            DydxWsOutputMessage::SubaccountsChannelData(data) => {
                                let base_callback = Python::attach(|py| callback.clone_ref(py));
                                let callback = match private_frame_callback(strict_demo, data.origin, &callback) {
                                    Ok(value) => value,
                                    Err(_) => {
                                        if let Some((_, _, _, local, response)) = replay_receipt.take() {
                                            pending_demo_orders.abort(local);
                                            let _ = response.send(Err("候选重放缺少来源".to_string()));
                                        }
                                        send_private_stream_error_to_python("missing_frame_origin", &call_soon, &callback);
                                        continue;
                                    }
                                };
                                if strict_demo && data.is_parent {
                                    if let Some((_, _, _, local, response)) = replay_receipt.take() {
                                        pending_demo_orders.abort(local);
                                        let _ = response.send(Err("不支持父账户候选重放".to_string()));
                                    }
                                    // 父账户频道没有本子账户连续水位，不能进入 demo 执行路径。
                                    send_private_stream_error_to_python("unsupported_parent_subaccount", &call_soon, &callback);
                                    continue;
                                }
                                if strict_demo && !demo_candidate_epochs_active(&_client) {
                                    if let Some((_, _, _, local, response)) = replay_receipt.take() {
                                        pending_demo_orders.abort(local);
                                        let _ = response.send(Err("候选连接代次已失效".to_string()));
                                    }
                                    send_private_stream_error_to_python("candidate_connection_changed", &call_soon, &callback);
                                    continue;
                                }
                                if let Some(ref height) = data.contents.block_height {
                                    send_subaccount_block_height_to_python(height, &call_soon, &callback);
                                }
                                let Some(account_id) = _client.account_id() else {
                                    if let Some((_, _, _, local, response)) = replay_receipt.take() {
                                        pending_demo_orders.abort(local);
                                        let _ = response.send(Err("候选账户不可用".to_string()));
                                    }
                                    log::warn!("Cannot parse SubaccountsChannelData: account_id not set");
                                    continue;
                                };

                                let instrument_cache = _client.instrument_cache();
                                let encoder = _client.encoder();

                                let mut terminal_orders: Vec<(u32, u32, String)> = Vec::new();
                                let mut cum_fill_totals: AHashMap<VenueOrderId, (Decimal, Decimal)> = AHashMap::new();
                                let mut verified_fills = Vec::new();
                                let mut frame_has_unverified_fill = false;

                                // Phase 1: Parse orders and build order_id_map (needed for fill correlation)
                                let mut pending_order_reports = Vec::new();

                                if let Some(ref orders) = data.contents.orders {
                                    for ws_order in orders {
                                        if is_demo_interim_cancel(strict_demo, ws_order.status) {
                                            // 临时撤单期间继续接收成交，但必须先阻止新的账户订单。
                                            send_pending_order_evidence_to_python(&call_soon, &callback);
                                        }
                                        match parse_ws_order_report(
                                            ws_order,
                                            instrument_cache,
                                            &order_contexts,
                                            encoder,
                                            account_id,
                                            ts_init,
                                        ) {
                                            Ok(mut report) => {
                                                if strict_demo && report.client_order_id.is_none()
                                                    && is_unbound_demo_order_waiting_for_height(ws_order, &report, &order_contexts, encoder)
                                                {
                                                    // 高度缺失只保留未决，不能用 UUID 或数值 ID 猜测归属。
                                                    send_pending_order_evidence_to_python(&call_soon, &callback);
                                                    if let Ok(id) = ws_order.client_id.parse::<u32>()
                                                        && let Some(context) = order_contexts.get(&id)
                                                    {
                                                        // 仅传递符合预构字段的候选；不能将候选写入已验证身份表。
                                                        let local_id = context.client_order_id;
                                                        drop(context);
                                                        record_demo_order_candidate(
                                                            &_client.demo_order_candidates, &_client.demo_candidate_conflicts,
                                                            local_id, report.venue_order_id, data.origin.expect("来源已校验"),
                                                        );
                                                        if _client.demo_candidate_conflicts.contains_key(&local_id) {
                                                            pending_demo_orders.remove(local_id);
                                                        } else if pending_demo_orders.record(local_id, &data, ws_order).is_err() {
                                                            send_private_stream_error_to_python("candidate_snapshot_overflow", &call_soon, &callback);
                                                            continue;
                                                        }
                                                        send_demo_order_candidate_to_python(
                                                            local_id,
                                                            report.venue_order_id,
                                                            ws_order.status,
                                                            ws_order.total_filled.is_some(),
                                                            ws_order.total_filled.as_deref().and_then(|value| Decimal::from_str(value).ok()) == Some(Decimal::ZERO),
                                                            ws_order,
                                                            &call_soon,
                                                            &callback,
                                                        );
                                                    }
                                                    continue;
                                                }
                                                if strict_demo && report.client_order_id.is_none()
                                                    && let Ok(id) = ws_order.client_id.parse::<u32>()
                                                    && let Some(local) = order_contexts.get(&id).map(|context| context.client_order_id)
                                                    && _client.demo_candidate_epochs.contains_key(&local)
                                                {
                                                    // 后续缺高度帧也需匹配冻结订单全部字段、已验证 UUID 和活动连接。
                                                    if is_bound_demo_order_without_height(ws_order, &report, &order_contexts, encoder)
                                                        && report.filled_qty <= report.quantity
                                                        && _client.verified_order_ids.get(&local).is_some_and(|value| *value == report.venue_order_id)
                                                        && demo_candidate_epochs_active(&_client)
                                                    {
                                                        report.client_order_id = Some(local);
                                                    } else {
                                                        send_private_stream_error_to_python("candidate_bound_identity_conflict", &call_soon, &callback);
                                                        continue;
                                                    }
                                                }
                                                if let Ok(client_id_u32) = ws_order.client_id.parse::<u32>() {
                                                    let client_meta = ws_order.client_metadata
                                                        .as_ref()
                                                        .and_then(|s| s.parse::<u32>().ok())
                                                        .unwrap_or(crate::grpc::DEFAULT_RUST_CLIENT_METADATA);
                                                    order_id_map.insert(ws_order.id.clone(), (client_id_u32, client_meta));
                                                }
                                                if !strict_demo {
                                                    // 非 demo 保留原编码器关联，避免依赖 Host 提交上下文。
                                                    report.client_order_id = (!ws_order.client_id.is_empty())
                                                        .then(|| ClientOrderId::new(&ws_order.client_id));
                                                    if let Ok(id) = ws_order.client_id.parse::<u32>() {
                                                        let metadata = ws_order.client_metadata.as_ref().and_then(|s| s.parse::<u32>().ok())
                                                            .unwrap_or(crate::grpc::DEFAULT_RUST_CLIENT_METADATA);
                                                        if let Some(client_id) = order_contexts.get(&id).map(|ctx| ctx.client_order_id)
                                                            .or_else(|| encoder.decode_if_known(id, metadata))
                                                        {
                                                            report.client_order_id = Some(client_id);
                                                        }
                                                    }
                                                }
                                                if strict_demo && report.client_order_id.is_some()
                                                    && ws_order.client_id.parse::<u32>().ok().and_then(|id| order_contexts.get(&id).map(|ctx| ctx.demo_identity.is_some())) != Some(true)
                                                {
                                                    report.client_order_id = None;
                                                    send_private_stream_error_to_python("parse_error@1022", &call_soon, &callback);
                                                }
                                                if strict_demo && let Some(cid) = report.client_order_id {
                                                    if _client.demo_candidate_conflicts.contains_key(&cid)
                                                        || _client.demo_order_candidates.get(&cid).is_some_and(|candidate| candidate.0 != report.venue_order_id)
                                                    {
                                                        // 已观察到冲突候选，不能用后来的 UUID 覆盖。
                                                        report.client_order_id = None;
                                                        send_private_stream_error_to_python("conflicting_order_candidate", &call_soon, &callback);
                                                    } else if !is_candidate_replay {
                                                        _client.demo_order_candidates.remove(&cid);
                                                    }
                                                }
                                                if strict_demo && let Some(cid) = report.client_order_id {
                                                    let conflict = match verified_order_ids.entry(cid) {
                                                        Entry::Occupied(existing) => *existing.get() != report.venue_order_id,
                                                        Entry::Vacant(vacant) => {
                                                            vacant.insert(report.venue_order_id);
                                                            false
                                                        }
                                                    };
                                                    if conflict {
                                                        // 释放 DashMap 条目后再进入 Python，避免 GIL 锁序反转。
                                                        report.client_order_id = None;
                                                        send_private_stream_error_to_python("parse_error@1046", &call_soon, &callback);
                                                    }
                                                }
                                                if strict_demo && is_candidate_replay
                                                    && let Some(cid) = report.client_order_id
                                                    && let Some(identity) = dispatch_state.order_identities.get(&cid).map(|value| value.clone())
                                                {
                                                    // 先按真实订单来源帧建立 Accepted，再重放各自来源帧的真实成交。
                                                    replay_accepted_scheduled = ensure_accepted_to_python_checked(
                                                        cid, account_id, report.venue_order_id, &identity,
                                                        &dispatch_state, trader_id, ts_init, &call_soon, &callback,
                                                    );
                                                }
                                                if is_demo_interim_cancel(strict_demo, ws_order.status) {
                                                    // 临时撤单仅用于核验身份；不能发送 Accepted 或终态报告。
                                                    // 同帧真实成交仍会在下一阶段正常处理。
                                                    if report.client_order_id.is_none() {
                                                        send_private_stream_error_to_python("parse_error@1063", &call_soon, &callback);
                                                    }
                                                    continue;
                                                }
                                                if !report.order_status.is_open()
                                                    && let Ok(cid) = ws_order.client_id.parse::<u32>()
                                                {
                                                    let meta = ws_order.client_metadata
                                                        .as_ref()
                                                        .and_then(|s| s.parse::<u32>().ok())
                                                        .unwrap_or(crate::grpc::DEFAULT_RUST_CLIENT_METADATA);
                                                    terminal_orders.push((cid, meta, ws_order.id.clone()));
                                                }
                                                pending_order_reports.push(report);
                                            }
                                            Err(e) => {
                                                log::error!("Failed to parse WS order: {e}");
                                                send_private_stream_error_to_python("parse_error@1080", &call_soon, &callback);
                                            }
                                        }
                                    }
                                }
                                if is_candidate_replay
                                    && (pending_order_reports.len() != 1
                                        || pending_order_reports[0].client_order_id != replay_receipt.as_ref().map(|item| item.3)
                                        || !replay_receipt.as_ref().is_some_and(|item| {
                                            _client.demo_order_candidates.get(&item.3).is_some_and(|candidate| {
                                                candidate.0 == pending_order_reports[0].venue_order_id
                                            })
                                        })
                                        || !replay_accepted_scheduled
                                        || pending_order_reports[0].order_status != OrderStatus::Canceled
                                        || pending_order_reports[0].filled_qty.as_decimal() != Decimal::ZERO)
                                {
                                    // 不完整回调不能被确认为重放成功，明确中止并返回错误。
                                    if let Some((_, _, _, local, response)) = replay_receipt.take() {
                                        pending_demo_orders.abort(local);
                                        let _ = response.send(Err("候选重放订单无效".to_string()));
                                    }
                                    send_private_stream_error_to_python("candidate_replay_invalid", &call_soon, &callback);
                                    continue;
                                }

                                // Phase 2: 保留真实成交顺序；候选成交等订单身份验证后再解析。
                                let previous_pending_fill_count = pending_demo_fills.len();
                                let fills = if strict_demo {
                                    let mut invalid = false;
                                    for fill in data.contents.fills.as_deref().unwrap_or_default() {
                                        if pending_demo_fills.push(fill.clone(), data.origin).is_err() {
                                            send_private_stream_error_to_python("parse_error@1112", &call_soon, &callback);
                                            invalid = true;
                                            break;
                                        }
                                    }
                                    if invalid { continue; }
                                    pending_demo_fills.take()
                                } else {
                                    data.contents.fills.clone().unwrap_or_default().into_iter()
                                        .map(|fill| (fill, data.origin)).collect()
                                };
                                    let mut blocked_by_prior_fill = false;
                                    for (ws_fill, fill_origin) in &fills {
                                        if strict_demo && blocked_by_prior_fill {
                                            // 不允许后续订单的成交越过尚未识别的前一笔真实成交。
                                            if pending_demo_fills.push(ws_fill.clone(), *fill_origin).is_err() {
                                                frame_has_unverified_fill = true;
                                                send_private_stream_error_to_python("parse_error@1129", &call_soon, &callback);
                                            }
                                            continue;
                                        }
                                        let callback = match private_frame_callback(strict_demo, *fill_origin, &base_callback) {
                                            Ok(value) => value,
                                            Err(_) => {
                                                send_private_stream_error_to_python("missing_fill_origin", &call_soon, &base_callback);
                                                continue;
                                            }
                                        };
                                        match parse_ws_fill_report(
                                            ws_fill,
                                            instrument_cache,
                                            &order_id_map,
                                            &order_contexts,
                                            encoder,
                                            account_id,
                                            ts_init,
                                        ) {
                                            Ok(mut report) => {
                                                if !strict_demo {
                                                    // 原路径按 venue ID 查找编码，再还原本地订单 ID。
                                                    report.client_order_id = ws_fill.order_id.as_ref().and_then(|venue_id| {
                                                        order_id_map.get(venue_id).and_then(|pair| {
                                                            let (id, metadata) = *pair;
                                                            order_contexts.get(&id).map(|ctx| ctx.client_order_id)
                                                                .or_else(|| encoder.decode_if_known(id, metadata))
                                                        })
                                                    });
                                                }
                                                if let Some(cid) = report.client_order_id
                                                    && strict_demo
                                                    && !verified_order_ids.get(&cid).is_some_and(|id| *id == report.venue_order_id)
                                                {
                                                    // 成交必须沿用已核验的订单 UUID，不从可复用 client ID 补猜归属。
                                                    report.client_order_id = None;
                                                    send_private_stream_error_to_python("parse_error@1166", &call_soon, &callback);
                                                }
                                                let identity = report.client_order_id.and_then(|cid| {
                                                    dispatch_state.order_identities.get(&cid).map(|r| (cid, r.clone()))
                                                });

                                                if strict_demo && identity.is_none()
                                                    && ws_fill.order_id.as_ref().is_some_and(|id| !order_id_map.contains_key(id))
                                                    && is_unbound_demo_fill_candidate(ws_fill, &report, &order_contexts, encoder)
                                                {
                                                    // 此处仅暂存候选，不推断 client ID，也不合成成交。
                                                    send_pending_order_evidence_to_python(&call_soon, &callback);
                                                    if pending_demo_fills.push(ws_fill.clone(), *fill_origin).is_err() {
                                                        frame_has_unverified_fill = true;
                                                        send_private_stream_error_to_python("parse_error@1180", &call_soon, &callback);
                                                    }
                                                    blocked_by_prior_fill = true;
                                                    continue;
                                                }

                                                if let Some((cid, ident)) = identity {
                                                    let evidence = verified_fill_evidence(
                                                        report.trade_id.as_str(),
                                                        report.venue_order_id.as_str(),
                                                        ws_fill.created_at_height.as_deref(),
                                                    );
                                                    if let Some(evidence) = evidence {
                                                        verified_fills.push((evidence, *fill_origin));
                                                    } else {
                                                        frame_has_unverified_fill = true;
                                                        send_private_stream_error_to_python("parse_error@1196", &call_soon, &callback);
                                                    }
                                                    ensure_accepted_to_python(
                                                        cid,
                                                        account_id,
                                                        report.venue_order_id,
                                                        &ident,
                                                        &dispatch_state,
                                                        trader_id,
                                                        ts_init,
                                                        &call_soon,
                                                        &callback,
                                                    );
                                                    dispatch_state.insert_filled(cid);
                                                    let quote_currency = instrument_cache
                                                        .get(&report.instrument_id)
                                                        .map_or_else(Currency::USD, |i: InstrumentAny| i.quote_currency());
                                                    let filled = fill_report_to_order_filled(
                                                        &report, trader_id, &ident, quote_currency,
                                                    );
                                                    send_to_python(filled, &call_soon, &callback);
                                                } else {
                                                    // 未知成交不能作为账户刷新水位，也不能归给本地策略。
                                                    frame_has_unverified_fill = true;
                                                    send_private_stream_error_to_python("parse_error@1220", &call_soon, &callback);
                                                    let entry = cum_fill_totals
                                                        .entry(report.venue_order_id)
                                                        .or_default();
                                                    let qty = report.last_qty.as_decimal();
                                                    entry.0 += report.last_px.as_decimal() * qty;
                                                    entry.1 += qty;
                                                    send_to_python(report, &call_soon, &callback);
                                                }
                                            }
                                            Err(e) => {
                                                frame_has_unverified_fill = true;
                                                log::error!("Failed to parse WS fill: {e}");
                                                send_private_stream_error_to_python("parse_error@1233", &call_soon, &callback);
                                            }
                                        }
                                }

                                if strict_demo && (previous_pending_fill_count > 0 || pending_demo_fills.len() > 0) {
                                    send_pending_fill_count_to_python(pending_demo_fills.len(), &call_soon, &callback);
                                }

                                // Phase 3: Process order status updates
                                for report in &mut pending_order_reports {
                                    if let Some((notional, total_qty)) =
                                        cum_fill_totals.get(&report.venue_order_id)
                                        && !total_qty.is_zero()
                                    {
                                        report.avg_px = Some(notional / total_qty);
                                    }
                                }

                                for report in pending_order_reports {
                                    let identity = report.client_order_id.and_then(|cid| {
                                        dispatch_state.order_identities.get(&cid).map(|r| (cid, r.clone()))
                                    });

                                    if let Some((cid, ident)) = identity {
                                        match report.order_status {
                                            OrderStatus::Accepted => {
                                                if dispatch_state.emitted_accepted.contains(&cid)
                                                    || dispatch_state.filled_orders.contains(&cid)
                                                {
                                                    log::debug!("Skipping duplicate Accepted for {cid}");
                                                    continue;
                                                }
                                                dispatch_state.insert_accepted(cid);
                                                let accepted = OrderAccepted::new(
                                                    trader_id,
                                                    ident.strategy_id,
                                                    ident.instrument_id,
                                                    cid,
                                                    report.venue_order_id,
                                                    account_id,
                                                    UUID4::new(),
                                                    report.ts_last,
                                                    ts_init,
                                                    false,
                                                );
                                                send_to_python(accepted, &call_soon, &callback);
                                            }
                                            _ if strict_demo && report.order_status != OrderStatus::Rejected => {
                                                // 已完整验证的首条状态也必须先建立本地 Accepted 映射。
                                                // 终态与累计成交交由 Python 等待真实成交和日志落账后处理。
                                                ensure_accepted_to_python(
                                                    cid, account_id, report.venue_order_id, &ident,
                                                    &dispatch_state, trader_id, ts_init, &call_soon, &callback,
                                                );
                                                if is_candidate_replay {
                                                    replay_report_scheduled = send_to_python_checked(report, &call_soon, &callback);
                                                } else {
                                                    send_to_python(report, &call_soon, &callback);
                                                }
                                            }
                                            OrderStatus::Canceled => {
                                                ensure_accepted_to_python(
                                                    cid,
                                                    account_id,
                                                    report.venue_order_id,
                                                    &ident,
                                                    &dispatch_state,
                                                    trader_id,
                                                    ts_init,
                                                    &call_soon,
                                                    &callback,
                                                );
                                                let canceled = OrderCanceled::new(
                                                    trader_id,
                                                    ident.strategy_id,
                                                    ident.instrument_id,
                                                    cid,
                                                    UUID4::new(),
                                                    report.ts_last,
                                                    ts_init,
                                                    false,
                                                    Some(report.venue_order_id),
                                                    Some(account_id),
                                                );
                                                send_to_python(canceled, &call_soon, &callback);
                                                dispatch_state.cleanup_terminal(&cid);
                                            }
                                            OrderStatus::Filled => {
                                                dispatch_state.cleanup_terminal(&cid);
                                            }
                                            _ => {
                                                send_to_python(report, &call_soon, &callback);
                                            }
                                        }
                                    } else {
                                        send_to_python(report, &call_soon, &callback);
                                    }
                                }

                                // Deferred cleanup after fills are correlated
                                for (client_id, client_metadata, order_id) in terminal_orders {
                                    // 本地终态后仍可能收到迟到成交；上下文保留至 Python 明确清理身份。
                                    let is_local = order_contexts.get(&client_id).is_some_and(|ctx| {
                                        ctx.client_metadata == client_metadata
                                            && ctx.bound_venue_order_id.as_deref() == Some(order_id.as_str())
                                    });
                                    if !is_local {
                                        order_id_map.remove_if(&order_id, |_, pair| {
                                            *pair == (client_id, client_metadata)
                                        });
                                    }
                                }
                                let current_fills: Vec<_> = verified_fills.iter()
                                    .filter(|(_, origin)| *origin == data.origin)
                                    .map(|(fill, _)| fill.clone()).collect();
                                if !frame_has_unverified_fill {
                                    for (fill, origin) in verified_fills.iter().filter(|(_, origin)| *origin != data.origin) {
                                        match private_frame_callback(strict_demo, *origin, &base_callback) {
                                            Ok(fill_callback) => send_verified_fill_evidence_to_python(
                                                std::slice::from_ref(fill), &call_soon, &fill_callback,
                                            ),
                                            Err(_) => send_private_stream_error_to_python("missing_fill_origin", &call_soon, &base_callback),
                                        }
                                    }
                                }
                                // 交易奖励以 DYDX 发到钱包而非子账户保证金，不构成账户变化。
                                let account_fields = without_wallet_rewards(&data.contents.other);
                                if !account_fields.is_empty() {
                                    // 同帧订单/成交先交付，再报告账户或仓位变化供 Python 锁存及对账。
                                    send_subaccount_state_change_to_python(
                                        &account_fields,
                                        &data.id,
                                        data.contents.block_height.as_ref(),
                                        if frame_has_unverified_fill { &[] } else { &current_fills },
                                        &call_soon,
                                        &callback,
                                    );
                                } else if !current_fills.is_empty() && !frame_has_unverified_fill {
                                    send_verified_fill_evidence_to_python(
                                        &current_fills,
                                        &call_soon,
                                        &callback,
                                    );
                                }
                            }
                            DydxWsOutputMessage::SubaccountStreamFence { epoch, sequence } => {
                                // call_soon_threadsafe 的 FIFO 顺序使此回调只在该帧事件回调之后到达。
                                Python::attach(|py| {
                                    let dict = PyDict::new(py);
                                    let _ = dict.set_item("type", "subaccount_stream_fence");
                                    let _ = dict.set_item("epoch", epoch);
                                    let _ = dict.set_item("sequence", sequence);
                                    if let Ok(py_obj) = dict.into_py_any(py) {
                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                    }
                                });
                            }
                            DydxWsOutputMessage::BlockHeight { height, time } => {
                                Python::attach(|py| {
                                    let dict = PyDict::new(py);
                                    let _ = dict.set_item("type", "block_height");
                                    let _ = dict.set_item("height", height);
                                    let _ = dict.set_item("time", time.to_rfc3339());
                                    if let Ok(py_obj) = dict.into_py_any(py) {
                                        call_python_threadsafe(py, &call_soon, &callback, py_obj);
                                    }
                                });
                            }
                            DydxWsOutputMessage::Error(err) => {
                                log::warn!("dYdX WebSocket error: {err}");
                                pending_demo_fills.clear();
                                pending_demo_orders.clear();
                                if strict_demo { clear_demo_candidate_bindings(&_client); }
                                _client.demo_order_candidates.clear();
                                _client.demo_candidate_conflicts.clear();
                                send_private_stream_error_to_python("websocket_error", &call_soon, &callback);
                            }
                            DydxWsOutputMessage::Reconnected { topics } => {
                                log::info!("dYdX WebSocket reconnected");
                                pending_demo_fills.clear();
                                pending_demo_orders.clear();
                                if strict_demo { clear_demo_candidate_bindings(&_client); }
                                _client.demo_order_candidates.clear();
                                _client.demo_candidate_conflicts.clear();
                                send_private_stream_error_to_python("reconnect", &call_soon, &callback);
                                let reconnected_candles = candle_ids_from_topics(&topics);
                                pending_bars.retain(|id, _| !reconnected_candles.contains(id));
                            }
                        }
                        if let Some((address, number, cursor, local, response)) = replay_receipt {
                            let result = finish_candidate_replay(&mut pending_demo_orders, local,
                                replay_accepted_scheduled, replay_report_scheduled,
                                _client.subaccount_stream_cursor(&address, number) == Some(cursor));
                            if result.is_err() {
                                send_private_stream_error_to_python("candidate_replay_cursor_changed", &call_soon, &callback);
                            }
                            let _ = response.send(result);
                        }
                    }
                });
            }

            Ok(())
        })
    }

    /// Disconnects all websocket connections in the pool.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying clients cannot be accessed.
    #[pyo3(name = "disconnect")]
    fn py_disconnect<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let mut client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.disconnect().await.map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    #[pyo3(name = "wait_until_active")]
    fn py_wait_until_active<'py>(
        &self,
        py: Python<'py>,
        timeout_secs: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let connection_mode = self.connection_mode_atomic();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let timeout = Duration::from_secs_f64(timeout_secs);
            let start = Instant::now();

            loop {
                let mode = connection_mode.load();
                let mode_u8 = mode.load(Ordering::Relaxed);
                let is_connected = matches!(
                    mode_u8,
                    x if x == ConnectionMode::Active as u8 || x == ConnectionMode::Reconnect as u8
                );

                if is_connected {
                    break;
                }

                if start.elapsed() > timeout {
                    return Err(to_pyvalue_err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!("Client did not become active within {timeout_secs}s"),
                    )));
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            Ok(())
        })
    }

    /// 等待当前主连接的私流 ACK；重连后的旧 ACK 不会满足此条件。
    #[pyo3(name = "wait_until_subaccount_ready")]
    fn py_wait_until_subaccount_ready<'py>(
        &self,
        py: Python<'py>,
        address: String,
        subaccount_number: u32,
        timeout_secs: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !timeout_secs.is_finite() || timeout_secs <= 0.0 {
            return Err(PyValueError::new_err("等待私流订阅的超时必须为正数"));
        }
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let timeout = Duration::from_secs_f64(timeout_secs);
            let start = Instant::now();
            while !client.is_subaccount_ready(&address, subaccount_number) {
                if start.elapsed() > timeout {
                    return Err(to_pyvalue_err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "Subaccount subscription was not confirmed on the current connection",
                    )));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        })
    }

    /// Caches a single instrument.
    ///
    /// Any existing instrument with the same ID will be replaced.
    #[pyo3(name = "cache_instrument")]
    fn py_cache_instrument(&self, instrument: Py<PyAny>, py: Python<'_>) -> PyResult<()> {
        let inst_any = pyobject_to_instrument_any(py, instrument)?;
        self.cache_instrument(inst_any);
        Ok(())
    }

    /// Caches multiple instruments.
    ///
    /// Any existing instruments with the same IDs will be replaced.
    #[pyo3(name = "cache_instruments")]
    fn py_cache_instruments(&self, instruments: Vec<Py<PyAny>>, py: Python<'_>) -> PyResult<()> {
        let mut instruments_any = Vec::new();

        for inst in instruments {
            let inst_any = pyobject_to_instrument_any(py, inst)?;
            instruments_any.push(inst_any);
        }
        self.cache_instruments(instruments_any);
        Ok(())
    }

    #[pyo3(name = "is_closed")]
    fn py_is_closed(&self) -> bool {
        !self.is_connected()
    }

    /// Subscribes to public trade updates for a specific instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription request fails.
    ///
    /// # References
    ///
    /// <https://docs.dydx.trade/developers/indexer/websockets#trades-channel>
    #[pyo3(name = "subscribe_trades")]
    fn py_subscribe_trades<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .subscribe_trades(instrument_id)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Unsubscribes from public trade updates for a specific instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if the unsubscription request fails.
    #[pyo3(name = "unsubscribe_trades")]
    fn py_unsubscribe_trades<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .unsubscribe_trades(instrument_id)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Subscribes to orderbook updates for a specific instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription request fails.
    ///
    /// # References
    ///
    /// <https://docs.dydx.trade/developers/indexer/websockets#orderbook-channel>
    #[pyo3(name = "subscribe_orderbook")]
    fn py_subscribe_orderbook<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .subscribe_orderbook(instrument_id)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Unsubscribes from orderbook updates for a specific instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if the unsubscription request fails.
    #[pyo3(name = "unsubscribe_orderbook")]
    fn py_unsubscribe_orderbook<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .unsubscribe_orderbook(instrument_id)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    #[pyo3(name = "subscribe_bars")]
    fn py_subscribe_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: BarType,
    ) -> PyResult<Bound<'py, PyAny>> {
        let spec = bar_type.spec();
        let resolution = DydxCandleResolution::from_bar_spec(&spec).map_err(to_pyvalue_err)?;
        let resolution = resolution.to_string();

        let client = self.clone();
        let instrument_id = bar_type.instrument_id();
        let bar_types = self.bar_types().clone();

        // Build topic for bar type registration (e.g., "ETH-USD/1MIN")
        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let topic = format!("{ticker}/{resolution}");

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            bar_types.insert(topic, bar_type);

            client
                .subscribe_candles(instrument_id, &resolution)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    #[pyo3(name = "unsubscribe_bars")]
    fn py_unsubscribe_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: BarType,
    ) -> PyResult<Bound<'py, PyAny>> {
        let spec = bar_type.spec();
        let resolution = DydxCandleResolution::from_bar_spec(&spec).map_err(to_pyvalue_err)?;
        let resolution = resolution.to_string();

        let client = self.clone();
        let instrument_id = bar_type.instrument_id();
        let bar_types = self.bar_types().clone();

        // Build topic for unregistration
        let ticker = extract_raw_symbol(instrument_id.symbol.as_str());
        let topic = format!("{ticker}/{resolution}");

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .unsubscribe_candles(instrument_id, &resolution)
                .await
                .map_err(to_pyvalue_err)?;

            bar_types.remove(&topic);

            Ok(())
        })
    }

    /// Subscribes to market updates for all instruments.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription request fails.
    ///
    /// # References
    ///
    /// <https://docs.dydx.trade/developers/indexer/websockets#markets-channel>
    #[pyo3(name = "subscribe_markets")]
    fn py_subscribe_markets<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.subscribe_markets().await.map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Unsubscribes from market updates.
    ///
    /// # Errors
    ///
    /// Returns an error if the unsubscription request fails.
    #[pyo3(name = "unsubscribe_markets")]
    fn py_unsubscribe_markets<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client.unsubscribe_markets().await.map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Subscribes to subaccount updates (orders, fills, positions, balances).
    ///
    /// This requires authentication and will only work for private WebSocket clients
    /// created with `Self.new_private`. Subaccount streams stay pinned to the
    /// primary slot: the Indexer caps them at 256 per connection, which is well
    /// above realistic per-process usage and keeps related fill/position events
    /// on a single in-order stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the client was not created with credentials or if the
    /// subscription request fails.
    ///
    /// # References
    ///
    /// <https://docs.dydx.trade/developers/indexer/websockets#subaccounts-channel>
    #[pyo3(name = "subscribe_subaccount")]
    fn py_subscribe_subaccount<'py>(
        &self,
        py: Python<'py>,
        address: String,
        subaccount_number: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .subscribe_subaccount(&address, subaccount_number)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Unsubscribes from subaccount updates.
    ///
    /// # Errors
    ///
    /// Returns an error if the unsubscription request fails.
    #[pyo3(name = "unsubscribe_subaccount")]
    fn py_unsubscribe_subaccount<'py>(
        &self,
        py: Python<'py>,
        address: String,
        subaccount_number: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .unsubscribe_subaccount(&address, subaccount_number)
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Subscribes to block height updates.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription request fails.
    ///
    /// # References
    ///
    /// <https://docs.dydx.trade/developers/indexer/websockets#block-height-channel>
    #[pyo3(name = "subscribe_block_height")]
    fn py_subscribe_block_height<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .subscribe_block_height()
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }

    /// Unsubscribes from block height updates.
    ///
    /// # Errors
    ///
    /// Returns an error if the unsubscription request fails.
    #[pyo3(name = "unsubscribe_block_height")]
    fn py_unsubscribe_block_height<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            client
                .unsubscribe_block_height()
                .await
                .map_err(to_pyvalue_err)?;
            Ok(())
        })
    }
}

fn instrument_id_from_ticker(ticker: &str) -> InstrumentId {
    let symbol = format!("{ticker}-PERP");
    InstrumentId::new(Symbol::new(&symbol), *DYDX_VENUE)
}

/// 保留单帧所有回调的真实来源；只在事件循环实际消费时展开。
#[pyclass]
struct DemoPrivateFrameCallback {
    callback: Py<PyAny>,
    epoch: u64,
    sequence: u64,
}

#[pymethods]
impl DemoPrivateFrameCallback {
    fn __call__(&self, py: Python<'_>, payload: Py<PyAny>) -> PyResult<()> {
        let message = PyDict::new(py);
        message.set_item("type", "demo_private_event")?;
        message.set_item("epoch", self.epoch)?;
        message.set_item("sequence", self.sequence)?;
        message.set_item("payload", payload)?;
        self.callback.call1(py, (message,))?;
        Ok(())
    }
}

fn private_frame_callback(
    strict_demo: bool,
    origin: Option<(u64, u64)>,
    callback: &Py<PyAny>,
) -> PyResult<Py<PyAny>> {
    Python::attach(|py| {
        if !strict_demo {
            return Ok(callback.clone_ref(py));
        }
        let (epoch, sequence) = origin.ok_or_else(|| PyValueError::new_err("私流帧缺少来源代次"))?;
        Ok(Py::new(py, DemoPrivateFrameCallback { callback: callback.clone_ref(py), epoch, sequence })?.into_any())
    })
}

/// 已认领候选只在其来源连接仍活动时可用于解析后续订单或成交。
fn demo_candidate_epochs_active(client: &DydxWebSocketClient) -> bool {
    client.demo_candidate_epochs.iter().all(|entry| {
        let (address, number, epoch) = entry.value();
        client.subaccount_stream_cursor(address, *number).map(|value| value.0) == Some(*epoch)
    })
}

fn is_demo_order_context(client: &DydxWebSocketClient, id: ClientOrderId) -> bool {
    client.encoder().get(&id).is_some_and(|pair| {
        client.order_contexts.get(&pair.client_id).is_some_and(|context| {
            context.client_order_id == id && context.demo_identity.is_some()
        })
    })
}

/// 连接失效时撤销候选绑定；提交上下文及 Host 的未决标记保留供重新核验。
fn clear_demo_candidate_bindings(client: &DydxWebSocketClient) {
    let Ok(_guard) = client.demo_candidate_gate.lock() else { return; };
    let ids: Vec<_> = client.demo_candidate_epochs.iter().map(|entry| *entry.key()).collect();
    for id in ids {
        let Some(venue) = client.verified_order_ids.get(&id).map(|entry| *entry) else {
            // 不完整映射不能解除失效屏障。
            continue;
        };
        let Some(pair) = client.encoder().get(&id) else { continue; };
        let Some(mut context) = client.order_contexts.get_mut(&pair.client_id) else { continue; };
        if context.client_order_id != id || context.client_metadata != pair.client_metadata
            || context.demo_identity.is_none() || context.bound_venue_order_id.as_deref() != Some(venue.as_str())
            || !client.order_id_map.get(venue.as_str())
                .is_some_and(|value| *value == (pair.client_id, pair.client_metadata))
        {
            // 四处身份不完整时保留 epoch 屏障，避免局部清理被当成恢复。
            continue;
        }
        context.bound_venue_order_id = None;
        client.verified_order_ids.remove(&id);
        client.order_id_map.remove(venue.as_str());
        client.ws_dispatch_state().emitted_accepted.remove(&id);
        client.ws_dispatch_state().filled_orders.remove(&id);
        client.demo_candidate_epochs.remove(&id);
    }
}

/// 仅在输出任务内执行；任何提交期间的游标变化都回滚三处映射。
fn confirm_demo_candidate(client: &DydxWebSocketClient, command: &DemoCandidateCommand) -> Result<(), String> {
    confirm_demo_candidate_with_cursor(client, command, ||
        client.subaccount_stream_cursor(&command.address, command.subaccount_number))
}

fn confirm_demo_candidate_with_cursor(
    client: &DydxWebSocketClient,
    command: &DemoCandidateCommand,
    mut current: impl FnMut() -> Option<(u64, u64)>,
) -> Result<(), String> {
    let _guard = client.demo_candidate_gate.lock().map_err(|_| "候选锁不可用")?;
    let cursor = Some((command.epoch, command.sequence));
    if current() != cursor || client.demo_candidate_conflicts.contains_key(&command.client_order_id) {
        return Err("候选游标变化或身份冲突".into());
    }
    let candidate = client.demo_order_candidates.get(&command.client_order_id)
        .ok_or("候选不存在")?;
    if *candidate != (command.venue_order_id, command.candidate_epoch, command.candidate_sequence)
        || command.candidate_epoch != command.epoch || command.candidate_sequence > command.sequence
    {
        return Err("候选 UUID 或观察帧不一致".into());
    }
    let pair = client.encoder().get(&command.client_order_id).ok_or("订单编码不存在")?;
    let mut context = client.order_contexts.get_mut(&pair.client_id).ok_or("提交上下文不存在")?;
    let proof = context.demo_identity.as_ref().ok_or("非模拟盘不能认领候选")?;
    let namespace = uuid::Uuid::parse_str("0f9da948-a6fb-4c45-9edc-4685c3f3317d")
        .map_err(|_| "子账户命名空间无效")?;
    let subaccount = uuid::Uuid::new_v5(&namespace,
        format!("{}-{}", command.address, command.subaccount_number).as_bytes());
    if let Some(existing) = client.verified_order_ids.get(&command.client_order_id) {
        // future 取消后命令可能已提交；相同证据只能幂等确认已有完整映射。
        let same_epoch = client.demo_candidate_epochs.get(&command.client_order_id).is_some_and(|entry| {
            entry.0 == command.address && entry.1 == command.subaccount_number && entry.2 == command.epoch
        });
        let same_pair = client.order_id_map.get(command.venue_order_id.as_str())
            .is_some_and(|entry| *entry == (pair.client_id, pair.client_metadata));
        return if *existing == command.venue_order_id && same_epoch && same_pair
            && context.bound_venue_order_id.as_deref() == Some(command.venue_order_id.as_str())
            && context.client_order_id == command.client_order_id && context.client_metadata == pair.client_metadata
            && proof.subaccount_id == subaccount.to_string() && current() == cursor
        { Ok(()) } else { Err("已有候选身份不一致".into()) };
    }
    if context.client_order_id != command.client_order_id || context.client_metadata != pair.client_metadata
        || context.bound_venue_order_id.is_some() || proof.subaccount_id != subaccount.to_string()
        || current() != cursor
    {
        return Err("提交上下文或游标已变化".into());
    }
    let Entry::Vacant(verified) = client.verified_order_ids.entry(command.client_order_id) else {
        return Err("订单已绑定".into());
    };
    let venue_key = command.venue_order_id.to_string();
    let Entry::Vacant(venue) = client.order_id_map.entry(venue_key.clone()) else {
        return Err("交易所订单 UUID 已占用".into());
    };
    context.bound_venue_order_id = Some(venue_key.clone());
    verified.insert(command.venue_order_id);
    venue.insert((pair.client_id, pair.client_metadata));
    client.demo_candidate_epochs.insert(command.client_order_id,
        (command.address.clone(), command.subaccount_number, command.epoch));
    if current() != cursor || client.demo_candidate_conflicts.contains_key(&command.client_order_id) {
        // 同任务且持短锁，任何解析器或同步身份操作均看不到失败后的部分提交。
        context.bound_venue_order_id = None;
        client.verified_order_ids.remove(&command.client_order_id);
        client.order_id_map.remove(&venue_key);
        client.demo_candidate_epochs.remove(&command.client_order_id);
        return Err("候选提交期间游标变化".into());
    }
    Ok(())
}

fn handle_markets_trading_data(
    trading: Option<
        &std::collections::HashMap<String, crate::websocket::messages::DydxMarketTradingUpdate>,
    >,
    instrument_cache: &std::sync::Arc<crate::common::instrument_cache::InstrumentCache>,
    seen_tickers: &mut ahash::AHashSet<Ustr>,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
    ts_init: nautilus_core::UnixNanos,
) {
    let Some(trading_map) = trading else {
        return;
    };

    for (ticker, update) in trading_map {
        let instrument_id = instrument_id_from_ticker(ticker);

        if let Some(status) = &update.status {
            if *status == DydxMarketStatus::Unknown {
                log::warn!("Skipping unmodeled dYdX market status for {instrument_id}");
            } else {
                let action = MarketStatusAction::from(*status);
                let is_trading = matches!(status, DydxMarketStatus::Active);

                let instrument_status = InstrumentStatus::new(
                    instrument_id,
                    action,
                    ts_init,
                    ts_init,
                    None,
                    None,
                    Some(is_trading),
                    None,
                    None,
                );

                if instrument_cache.get_by_market(ticker).is_some() {
                    Python::attach(|py| match instrument_status.into_py_any(py) {
                        Ok(py_obj) => {
                            call_python_threadsafe(py, call_soon, callback, py_obj);
                        }
                        Err(e) => {
                            log::error!("Failed to convert InstrumentStatus to Python: {e}");
                        }
                    });
                }
            }
        }

        let ticker_ustr = Ustr::from(ticker.as_str());
        if !seen_tickers.contains(&ticker_ustr) {
            let is_active = update
                .status
                .as_ref()
                .is_none_or(|s| matches!(s, crate::common::enums::DydxMarketStatus::Active));

            if instrument_cache.get_by_market(ticker).is_some() {
                seen_tickers.insert(ticker_ustr);
            } else if is_active {
                seen_tickers.insert(ticker_ustr);
                log::debug!("New instrument discovered via WebSocket: {ticker}");
                Python::attach(|py| {
                    let dict = PyDict::new(py);
                    let _ = dict.set_item("type", "new_instrument_discovered");
                    let _ = dict.set_item("ticker", ticker);
                    if let Ok(py_obj) = dict.into_py_any(py) {
                        call_python_threadsafe(py, call_soon, callback, py_obj);
                    }
                });
            }
        }

        if let Some(ref rate_str) = update.next_funding_rate {
            if let Ok(rate) = Decimal::from_str(rate_str) {
                let funding_rate = FundingRateUpdate {
                    instrument_id,
                    rate,
                    interval: Some(60),
                    next_funding_ns: None,
                    ts_event: ts_init,
                    ts_init,
                };
                Python::attach(|py| match funding_rate.into_py_any(py) {
                    Ok(py_obj) => {
                        call_python_threadsafe(py, call_soon, callback, py_obj);
                    }
                    Err(e) => log::error!("Failed to convert FundingRateUpdate to Python: {e}"),
                });
            } else {
                log::warn!("Failed to parse next_funding_rate for {ticker}: {rate_str}");
            }
        }
    }
}

#[expect(clippy::too_many_arguments)]
fn ensure_accepted_to_python(
    client_order_id: ClientOrderId,
    account_id: AccountId,
    venue_order_id: VenueOrderId,
    identity: &OrderIdentity,
    state: &DydxWsDispatchState,
    trader_id: TraderId,
    ts_init: nautilus_core::UnixNanos,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    if state.emitted_accepted.contains(&client_order_id) {
        return;
    }
    state.insert_accepted(client_order_id);
    let accepted = OrderAccepted::new(
        trader_id,
        identity.strategy_id,
        identity.instrument_id,
        client_order_id,
        venue_order_id,
        account_id,
        UUID4::new(),
        ts_init,
        ts_init,
        false,
    );
    send_to_python(accepted, call_soon, callback);
}

/// 候选重放必须确认回调实际排入事件循环，不能吞掉投递错误。
#[expect(clippy::too_many_arguments)]
fn ensure_accepted_to_python_checked(
    client_order_id: ClientOrderId, account_id: AccountId, venue_order_id: VenueOrderId,
    identity: &OrderIdentity, state: &DydxWsDispatchState, trader_id: TraderId,
    ts_init: nautilus_core::UnixNanos, call_soon: &Py<PyAny>, callback: &Py<PyAny>,
) -> bool {
    if state.emitted_accepted.contains(&client_order_id) { return true; }
    let accepted = OrderAccepted::new(trader_id, identity.strategy_id, identity.instrument_id,
        client_order_id, venue_order_id, account_id, UUID4::new(), ts_init, ts_init, false);
    if !send_to_python_checked(accepted, call_soon, callback) { return false; }
    state.insert_accepted(client_order_id);
    true
}

fn send_to_python_checked<T: for<'py> IntoPyObjectExt<'py>>(
    value: T, call_soon: &Py<PyAny>, callback: &Py<PyAny>,
) -> bool {
    Python::attach(|py| value.into_py_any(py).and_then(|obj| {
        call_soon.call1(py, (callback, obj)).map(|_| ())
    }).is_ok())
}

fn send_to_python<T: for<'py> IntoPyObjectExt<'py>>(
    value: T,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    Python::attach(|py| match value.into_py_any(py) {
        Ok(py_obj) => {
            call_python_threadsafe(py, call_soon, callback, py_obj);
        }
        Err(e) => {
            log::error!("Failed to convert private stream event to Python: {e}");
            send_private_stream_error_to_python("parse_error@2141", call_soon, callback);
        }
    });
}

/// 私流 blockHeight 是正常进度字段，单独上报，不把纯高度帧当账户变更。
fn send_subaccount_block_height_to_python(
    value: &Value,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    let height = parse_subaccount_block_height(value);
    let Some(height) = height else {
        send_private_stream_error_to_python("parse_error@2154", call_soon, callback);
        return;
    };
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "subaccount_block_height").is_ok()
            && event.set_item("height", height).is_ok()
            && let Ok(py_obj) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, py_obj);
        } else {
            send_private_stream_error_to_python("parse_error@2165", call_soon, callback);
        }
    });
}

fn parse_subaccount_block_height(value: &Value) -> Option<u64> {
    let scalar = value
        .get("height")
        .or_else(|| value.get("blockHeight"))
        .unwrap_or(value);
    scalar
        .as_u64()
        .or_else(|| scalar.as_str().and_then(|raw| raw.parse::<u64>().ok()))
}

#[derive(Debug, PartialEq)]
struct PrivatePositionUpdate {
    address: String,
    subaccount_number: u32,
    market: String,
    side: String,
    status: String,
    size: String,
}

#[derive(Debug, PartialEq)]
struct PrivateAssetUpdate {
    address: String,
    subaccount_number: u32,
    asset_id: String,
    symbol: String,
    side: String,
    size: String,
}

#[derive(Debug, Clone, PartialEq)]
struct VerifiedFillEvidence {
    trade_id: String,
    venue_order_id: String,
    created_at_height: u64,
}

/// 去掉格式完整的交易奖励字段；奖励发到钱包，不改变子账户仓位或保证金。
/// 结构不符的奖励字段保留，由 `parse_private_state_updates` 按未知字段拒绝。
fn without_wallet_rewards(
    fields: &std::collections::HashMap<String, Value>,
) -> std::collections::HashMap<String, Value> {
    let is_reward = |value: &Value| {
        value.get("tradingReward").and_then(Value::as_str).is_some_and(|raw| {
            Decimal::from_str(raw).is_ok_and(|amount| amount >= Decimal::ZERO)
        })
    };
    fields
        .iter()
        .filter(|(key, value)| match key.as_str() {
            "tradingReward" => !is_reward(value),
            "tradingRewards" => !value
                .as_array()
                .is_some_and(|items| !items.is_empty() && items.iter().all(is_reward)),
            _ => true,
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// 只提取官方私流更新的绝对值，账户不匹配、字段残缺或无效数值均拒绝。
fn parse_private_state_updates(
    fields: &std::collections::HashMap<String, Value>,
    subaccount_id: &str,
) -> Option<(Vec<PrivatePositionUpdate>, Vec<PrivateAssetUpdate>)> {
    // 当前仅能核验仓位和资产绝对值；其它账户变化不能伪装成空更新。
    if fields
        .keys()
        .any(|key| !matches!(key.as_str(), "perpetualPositions" | "assetPositions"))
    {
        return None;
    }
    let (expected_address, expected_number) = subaccount_id.split_once('/')?;
    let expected_number = expected_number.parse::<u32>().ok()?;
    if expected_address.is_empty() {
        return None;
    }
    let parse_identity = |value: &Value| -> Option<(String, u32)> {
        let address = value.get("address")?.as_str()?;
        let number = u32::try_from(value.get("subaccountNumber")?.as_u64()?).ok()?;
        if address != expected_address || number != expected_number {
            return None;
        }
        Some((address.to_string(), number))
    };
    let parse_size = |value: &Value| -> Option<String> {
        let size = value.get("size")?.as_str()?;
        let parsed = Decimal::from_str(size).ok()?;
        (parsed >= Decimal::ZERO).then(|| size.to_string())
    };
    let mut positions = Vec::new();
    let mut position_markets = std::collections::HashSet::new();
    if let Some(value) = fields.get("perpetualPositions") {
        let updates = value.as_array()?;
        if updates.is_empty() {
            return None;
        }
        for update in updates {
            let (address, subaccount_number) = parse_identity(update)?;
            let market = update.get("market")?.as_str()?.trim();
            let side = update.get("side")?.as_str()?;
            let status = update.get("status")?.as_str()?;
            if market.is_empty()
                || !matches!(side, "LONG" | "SHORT")
                || !matches!(status, "OPEN" | "CLOSED" | "LIQUIDATED")
                || !position_markets.insert(market.to_string())
            {
                return None;
            }
            positions.push(PrivatePositionUpdate {
                address,
                subaccount_number,
                market: market.to_string(),
                side: side.to_string(),
                status: status.to_string(),
                size: parse_size(update)?,
            });
        }
    }
    let mut assets = Vec::new();
    let mut asset_ids = std::collections::HashSet::new();
    if let Some(value) = fields.get("assetPositions") {
        let updates = value.as_array()?;
        if updates.is_empty() {
            return None;
        }
        for update in updates {
            let (address, subaccount_number) = parse_identity(update)?;
            let asset_id = update.get("assetId")?.as_str()?.trim();
            let symbol = update.get("symbol")?.as_str()?.trim();
            let side = update.get("side")?.as_str()?;
            if asset_id.is_empty()
                || symbol.is_empty()
                || !matches!(side, "LONG" | "SHORT")
                || !asset_ids.insert(asset_id.to_string())
            {
                return None;
            }
            assets.push(PrivateAssetUpdate {
                address,
                subaccount_number,
                asset_id: asset_id.to_string(),
                symbol: symbol.to_string(),
                side: side.to_string(),
                size: parse_size(update)?,
            });
        }
    }
    Some((positions, assets))
}

/// 本帧成交必须已经由原生上下文核验；只传验证过的交易 ID 与创建高度。
fn verified_fill_evidence(
    trade_id: &str,
    venue_order_id: &str,
    created_at_height: Option<&str>,
) -> Option<VerifiedFillEvidence> {
    let height = created_at_height?.parse::<u64>().ok()?;
    if trade_id.is_empty() || venue_order_id.is_empty() || height == 0 {
        return None;
    }
    Some(VerifiedFillEvidence {
        trade_id: trade_id.to_string(),
        venue_order_id: venue_order_id.to_string(),
        created_at_height: height,
    })
}

fn append_verified_fills<'py>(
    py: Python<'py>,
    fills: &[VerifiedFillEvidence],
) -> PyResult<Bound<'py, PyList>> {
    let items = PyList::empty(py);
    for fill in fills {
        let item = PyDict::new(py);
        item.set_item("trade_id", &fill.trade_id)?;
        item.set_item("venue_order_id", &fill.venue_order_id)?;
        item.set_item("created_at_height", fill.created_at_height)?;
        items.append(item)?;
    }
    Ok(items)
}

/// 仅发送本帧的绝对仓位、资产及已核验成交，不继承上帧高度或原始私流对象。
fn send_subaccount_state_change_to_python(
    fields: &std::collections::HashMap<String, Value>,
    subaccount_id: &str,
    block_height: Option<&Value>,
    verified_fills: &[VerifiedFillEvidence],
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    let mut positions = false;
    let mut assets = false;
    let mut transfers = false;
    let mut rewards = false;
    let mut unknown = false;
    // 只使用本帧携带的高度；缺失时明确传 None，绝不继承前一帧。
    let block_height = block_height.and_then(parse_subaccount_block_height);
    let Some((position_updates, asset_updates)) =
        parse_private_state_updates(fields, subaccount_id)
    else {
        send_private_stream_error_to_python("parse_error@2349", call_soon, callback);
        return;
    };
    for key in fields.keys() {
        match key.as_str() {
            "perpetualPositions" => positions = true,
            "assetPositions" | "subaccount" => assets = true,
            "transfers" => transfers = true,
            "tradingRewards" => rewards = true,
            _ => unknown = true,
        }
    }
    Python::attach(|py| {
        let event = PyDict::new(py);
        let py_positions = PyList::empty(py);
        let py_assets = PyList::empty(py);
        let result = (|| -> PyResult<()> {
            for position in &position_updates {
                let item = PyDict::new(py);
                item.set_item("address", &position.address)?;
                item.set_item("subaccount_number", position.subaccount_number)?;
                item.set_item("market", &position.market)?;
                item.set_item("side", &position.side)?;
                item.set_item("status", &position.status)?;
                item.set_item("size", &position.size)?;
                py_positions.append(item)?;
            }
            for asset in &asset_updates {
                let item = PyDict::new(py);
                item.set_item("address", &asset.address)?;
                item.set_item("subaccount_number", asset.subaccount_number)?;
                item.set_item("asset_id", &asset.asset_id)?;
                item.set_item("symbol", &asset.symbol)?;
                item.set_item("side", &asset.side)?;
                item.set_item("size", &asset.size)?;
                py_assets.append(item)?;
            }
            event.set_item("position_updates", py_positions)?;
            event.set_item("asset_updates", py_assets)?;
            event.set_item("verified_fills", append_verified_fills(py, verified_fills)?)?;
            Ok(())
        })();
        if result.is_err() {
            send_private_stream_error_to_python("parse_error@2392", call_soon, callback);
            return;
        }
        if event.set_item("type", "subaccount_state_changed").is_ok()
            && event.set_item("positions", positions).is_ok()
            && event.set_item("assets", assets).is_ok()
            && event.set_item("transfers", transfers).is_ok()
            && event.set_item("rewards", rewards).is_ok()
            && event.set_item("unknown", unknown).is_ok()
            && event.set_item("block_height", block_height).is_ok()
            && let Ok(py_obj) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, py_obj);
        } else {
            send_private_stream_error_to_python("parse_error@2406", call_soon, callback);
        }
    });
}

/// 只有成交而无账户字段时仍独立交付本帧高度证据，供后续跨帧快照核验。
fn send_verified_fill_evidence_to_python(
    fills: &[VerifiedFillEvidence],
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "verified_fill_evidence").is_ok()
            && append_verified_fills(py, fills)
                .and_then(|items| event.set_item("verified_fills", items))
                .is_ok()
            && let Ok(py_obj) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, py_obj);
        } else {
            send_private_stream_error_to_python("parse_error@2427", call_soon, callback);
        }
    });
}

/// 向 Python 交易门禁报告私流证据缺口；reason 仅允许固定枚举，不透传原始订单内容。
fn send_private_stream_error_to_python(
    reason: &'static str,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "private_stream_error").is_ok()
            && event.set_item("reason", reason).is_ok()
            && let Ok(value) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, value);
        }
    });
}

/// 通知模拟盘等待真实终态证据；它不是订单最终撤销事件。
fn send_pending_order_evidence_to_python(call_soon: &Py<PyAny>, callback: &Py<PyAny>) {
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "pending_order_evidence").is_ok()
            && let Ok(value) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, value);
        }
    });
}

/// 将候选送到 Python 等待同帧 fence；候选本身不证明订单身份或终态。
fn send_demo_order_candidate_to_python(
    client_order_id: ClientOrderId,
    venue_order_id: VenueOrderId,
    status: DydxOrderStatus,
    total_filled_present: bool,
    explicit_zero_filled: bool,
    order: &DydxWsOrderSubaccountMessageContents,
    call_soon: &Py<PyAny>,
    callback: &Py<PyAny>,
) {
    // 原始状态作为证据保留，不能将临时状态改写为交易所终态。
    let status = match status {
        DydxOrderStatus::BestEffortOpened => "BEST_EFFORT_OPENED",
        DydxOrderStatus::BestEffortCanceled => "BEST_EFFORT_CANCELED",
        DydxOrderStatus::Canceled => "CANCELED",
        _ => return,
    };
    // 固定结构体字段顺序的 serde JSON 表示原始帧中已解析字段，不是预构订单。
    let Ok(observed_fields_json) = serde_json::to_string(order) else {
        send_private_stream_error_to_python("candidate_serialization_failed", call_soon, callback);
        return;
    };
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "demo_order_candidate").is_ok()
            && event.set_item("client_order_id", client_order_id.to_string()).is_ok()
            && event.set_item("venue_order_id", venue_order_id.to_string()).is_ok()
            && event.set_item("status", status).is_ok()
            && event.set_item("total_filled_present", total_filled_present).is_ok()
            && event.set_item("observed_fields_json", observed_fields_json).is_ok()
            && event.set_item("explicit_zero_filled", explicit_zero_filled).is_ok()
            && let Ok(value) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, value);
        }
    });
}

/// 只存当前连接的原始成交；重复 ID 只能重放完全相同的内容。
/// 缓存经本帧完整字段筛选的原始候选；不缓存账户或其他订单变化。
#[derive(Clone, Copy, PartialEq, Eq)]
enum CandidateReplayState { Fresh, Scheduled, Delivered, Aborted }

#[derive(Default)]
struct PendingDemoOrderFrames {
    entries: AHashMap<ClientOrderId, (DydxWsSubaccountsChannelData, usize, CandidateReplayState)>,
    total_bytes: usize,
}

impl PendingDemoOrderFrames {
    fn record(&mut self, id: ClientOrderId, data: &DydxWsSubaccountsChannelData,
              order: &crate::websocket::messages::DydxWsOrderSubaccountMessageContents) -> anyhow::Result<()> {
        anyhow::ensure!(!self.entries.get(&id).is_some_and(|entry| entry.2 != CandidateReplayState::Fresh),
                        "candidate snapshot was already replayed");
        let mut frame = data.clone();
        frame.contents.orders = Some(vec![order.clone()]);
        frame.contents.fills = None;
        frame.contents.block_height = None;
        frame.contents.other.clear();
        let size = serde_json::to_vec(&frame)?.len();
        let previous = self.entries.get(&id).map_or(0, |entry| entry.1);
        let total = self.total_bytes.checked_sub(previous).and_then(|value| value.checked_add(size))
            .ok_or_else(|| anyhow::anyhow!("candidate snapshot size overflow"))?;
        anyhow::ensure!(size <= 16 * 1024 && total <= 256 * 1024
                        && (self.entries.contains_key(&id) || self.entries.len() < 256),
                        "candidate snapshot capacity exceeded");
        self.entries.insert(id, (frame, size, CandidateReplayState::Fresh));
        self.total_bytes = total;
        Ok(())
    }

    fn frame(&self, command: &DemoCandidateCommand) -> Option<DydxWsSubaccountsChannelData> {
        let (frame, _, state) = self.entries.get(&command.client_order_id)?;
        if matches!(state, CandidateReplayState::Scheduled | CandidateReplayState::Aborted) { return None; }
        let order = frame.contents.orders.as_ref()?.first()?;
        (frame.origin == Some((command.candidate_epoch, command.candidate_sequence))
         && order.id == command.venue_order_id.as_str()
         && order.status == DydxOrderStatus::Canceled
         && order.total_filled.as_deref().and_then(|value| Decimal::from_str(value).ok()) == Some(Decimal::ZERO))
            .then(|| frame.clone())
    }

    fn mark_scheduled(&mut self, id: ClientOrderId) -> bool {
        let Some(entry) = self.entries.get_mut(&id) else { return false; };
        if entry.2 != CandidateReplayState::Fresh { return false; }
        entry.2 = CandidateReplayState::Scheduled;
        true
    }

    fn mark_delivered(&mut self, id: ClientOrderId) {
        if let Some(entry) = self.entries.get_mut(&id) { entry.2 = CandidateReplayState::Delivered; }
    }

    fn is_delivered(&self, id: ClientOrderId) -> bool {
        self.entries.get(&id).is_some_and(|entry| entry.2 == CandidateReplayState::Delivered)
    }

    fn is_scheduled(&self, id: ClientOrderId) -> bool {
        self.entries.get(&id).is_some_and(|entry| entry.2 == CandidateReplayState::Scheduled)
    }

    fn abort(&mut self, id: ClientOrderId) {
        if let Some(entry) = self.entries.get_mut(&id) { entry.2 = CandidateReplayState::Aborted; }
    }

    fn prune_host_cleanups(&mut self, cleanups: &dashmap::DashSet<ClientOrderId>) {
        let ids: Vec<_> = cleanups.iter().map(|entry| *entry).collect();
        for id in ids {
            // 仅 Host 终态清理过且已交付的快照可以淘汰；未决快照不能丢弃。
            if self.is_delivered(id) {
                self.remove(id);
                cleanups.remove(&id);
            } else if !self.entries.contains_key(&id) {
                cleanups.remove(&id);
            }
        }
    }

    fn remove(&mut self, id: ClientOrderId) {
        if let Some((_, size, _)) = self.entries.remove(&id) { self.total_bytes -= size; }
    }

    fn clear(&mut self) { self.entries.clear(); self.total_bytes = 0; }
}

/// 只有 Accepted、真实撤单报告均成功排队且游标未变，重放才可确认。
fn finish_candidate_replay(frames: &mut PendingDemoOrderFrames, id: ClientOrderId,
                           accepted: bool, report: bool, cursor_unchanged: bool) -> Result<(), String> {
    if accepted && report && cursor_unchanged && frames.is_scheduled(id) {
        frames.mark_delivered(id);
        Ok(())
    } else {
        frames.abort(id);
        Err("候选事件未完整交付或私流游标变化".to_string())
    }
}

#[derive(Default)]
struct PendingDemoFills {
    entries: Vec<(DydxWsFillSubaccountMessageContents, Vec<u8>, Option<(u64, u64)>)>,
    total_bytes: usize,
}

impl PendingDemoFills {
    fn len(&self) -> usize { self.entries.len() }

    fn push(&mut self, fill: DydxWsFillSubaccountMessageContents, origin: Option<(u64, u64)>) -> anyhow::Result<()> {
        let bytes = serde_json::to_vec(&fill)?;
        if let Some((_, old, _)) = self.entries.iter().find(|(old, _, _)| old.id == fill.id) {
            anyhow::ensure!(*old == bytes, "conflicting pending fill");
            return Ok(());
        }
        anyhow::ensure!(!fill.id.is_empty() && bytes.len() <= 16 * 1024 && self.entries.len() < 256,
            "pending fill size or capacity exceeded");
        let total = self.total_bytes.checked_add(bytes.len()).ok_or_else(|| anyhow::anyhow!("pending fill size overflow"))?;
        anyhow::ensure!(total <= 256 * 1024, "pending fill byte capacity exceeded");
        self.total_bytes = total;
        self.entries.push((fill, bytes, origin));
        Ok(())
    }

    fn take(&mut self) -> Vec<(DydxWsFillSubaccountMessageContents, Option<(u64, u64)>)> {
        self.total_bytes = 0;
        std::mem::take(&mut self.entries).into_iter().map(|(fill, _, origin)| (fill, origin)).collect()
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
    }
}

/// 同帧订单/成交回调之后、私流 fence 之前发送剩余候选数量。
fn send_pending_fill_count_to_python(count: usize, call_soon: &Py<PyAny>, callback: &Py<PyAny>) {
    Python::attach(|py| {
        let event = PyDict::new(py);
        if event.set_item("type", "pending_fill_count").is_ok()
            && event.set_item("count", count).is_ok()
            && let Ok(value) = event.into_py_any(py)
        {
            call_python_threadsafe(py, call_soon, callback, value);
        }
    });
}

/// 非 demo 在每次 connect 使用新映射；demo 则保留当前生命周期的可信关联。
fn order_id_map_for_connection(
    strict_demo: bool,
    shared: &Arc<DashMap<String, (u32, u32)>>,
) -> Arc<DashMap<String, (u32, u32)>> {
    if strict_demo { shared.clone() } else { Arc::new(DashMap::new()) }
}

/// 模拟盘的 best-effort 撤单仅代表临时信息，不能转换成订单状态事件。
fn is_demo_interim_cancel(strict_demo: bool, status: DydxOrderStatus) -> bool {
    strict_demo && matches!(status, DydxOrderStatus::BestEffortCanceled)
}

/// 同一连接只保留无冲突候选；重复重放幂等，冲突后不能再次选择 UUID。
fn record_demo_order_candidate(
    candidates: &DashMap<ClientOrderId, (VenueOrderId, u64, u64)>,
    conflicts: &DashMap<ClientOrderId, ()>,
    local_id: ClientOrderId,
    venue_id: VenueOrderId,
    origin: (u64, u64),
) {
    if conflicts.contains_key(&local_id) {
        return;
    }
    match candidates.entry(local_id) {
        Entry::Occupied(old) if old.get().0 != venue_id => {
            old.remove();
            conflicts.insert(local_id, ());
        }
        Entry::Occupied(mut old) => { old.insert((venue_id, origin.0, origin.1)); }
        Entry::Vacant(slot) => { slot.insert((venue_id, origin.0, origin.1)); }
    }
}

#[cfg(test)]
mod private_height_tests {
    use std::collections::HashMap;

    use serde_json::json;

    use super::{
        is_demo_interim_cancel, order_id_map_for_connection, parse_private_state_updates, without_wallet_rewards, parse_subaccount_block_height,
        record_demo_order_candidate, confirm_demo_candidate_with_cursor, clear_demo_candidate_bindings,
        PendingDemoFills, PendingDemoOrderFrames, finish_candidate_replay, send_to_python_checked,
        verified_fill_evidence,
    };
    use crate::common::enums::DydxOrderStatus;
    use crate::execution::types::{DemoOrderIdentity, OrderContext};
    use crate::websocket::client::{DemoCandidateCommand, DydxWebSocketClient};
    use std::sync::Arc;
    use dashmap::DashMap;
    use nautilus_model::{enums::OrderSide, identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId, VenueOrderId},
                         types::{Price, Quantity}};

    fn candidate_fixture() -> (DydxWebSocketClient, DemoCandidateCommand, u32) {
        let client = DydxWebSocketClient::new_public("wss://example.invalid".into(), None, None);
        let local = ClientOrderId::new("candidate-local");
        let venue = VenueOrderId::new("candidate-venue");
        let pair = client.encoder().encode(local).unwrap();
        let namespace = uuid::Uuid::parse_str("0f9da948-a6fb-4c45-9edc-4685c3f3317d").unwrap();
        let subaccount = uuid::Uuid::new_v5(&namespace, b"dydx1test-0").to_string();
        client.order_contexts.insert(pair.client_id, OrderContext {
            client_order_id: local, client_metadata: pair.client_metadata,
            trader_id: TraderId::new("T-001"), strategy_id: StrategyId::new("S-001"),
            instrument_id: "BTC-USD-PERP.DYDX".parse::<InstrumentId>().unwrap(),
            order_side: OrderSide::Buy, quantity: Quantity::new(1.0, 8),
            price: Some(Price::new(50000.0, 2)),
            demo_identity: Some(DemoOrderIdentity { subaccount_id: subaccount, clob_pair_id: 1,
                                                    good_til_block: 101, reduce_only: false }),
            submitted_at: Default::default(), submitted_block_height: 100,
            bound_venue_order_id: None, order_flags: 0,
        });
        client.demo_order_candidates.insert(local, (venue, 4, 7));
        let (response, _) = tokio::sync::oneshot::channel();
        (client, DemoCandidateCommand { client_order_id: local, venue_order_id: venue,
                                        address: "dydx1test".into(), subaccount_number: 0,
                                        epoch: 4, sequence: 8, candidate_epoch: 4, candidate_sequence: 7,
                                        response }, pair.client_id)
    }

    #[test]
    fn candidate_commit_rolls_back_when_epoch_or_sequence_changes() {
        for changed in [(4, 9), (5, 8)] {
            let (client, command, numeric) = candidate_fixture();
            let mut calls = 0;
            let result = confirm_demo_candidate_with_cursor(&client, &command, || {
                calls += 1;
                Some(if calls < 3 { (4, 8) } else { changed })
            });
            assert!(result.is_err());
            assert!(client.verified_order_ids.is_empty());
            assert!(client.order_id_map.is_empty());
            assert!(client.demo_candidate_epochs.is_empty());
            assert!(client.order_contexts.get(&numeric).unwrap().bound_venue_order_id.is_none());
        }
    }

    #[test]
    fn candidate_conflict_never_commits_identity() {
        let (client, command, numeric) = candidate_fixture();
        client.demo_candidate_conflicts.insert(command.client_order_id, ());
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_err());
        assert!(client.verified_order_ids.is_empty());
        assert!(client.order_id_map.is_empty());
        assert!(client.order_contexts.get(&numeric).unwrap().bound_venue_order_id.is_none());
    }

    #[test]
    fn candidate_must_match_original_observed_frame() {
        let (client, mut command, _) = candidate_fixture();
        command.candidate_sequence = 6;
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_err());
        assert!(client.verified_order_ids.is_empty());
    }

    #[test]
    fn candidate_replay_keeps_original_order_and_frame_without_replaying_account_state() {
        use crate::common::enums::{DydxOrderType, DydxTimeInForce};
        use crate::websocket::messages::{DydxWsOrderSubaccountMessageContents, DydxWsSubaccountsChannelContents,
                                          DydxWsSubaccountsChannelData};
        let (_, command, _) = candidate_fixture();
        let order = DydxWsOrderSubaccountMessageContents {
            id: command.venue_order_id.to_string(), subaccount_id: "subaccount".into(), client_id: "42".into(),
            clob_pair_id: "1".into(), side: OrderSide::Buy, size: "1".into(), price: "50000".into(),
            status: DydxOrderStatus::Canceled, order_type: DydxOrderType::Limit,
            time_in_force: DydxTimeInForce::Ioc, post_only: false, reduce_only: false, order_flags: "0".into(),
            good_til_block: Some("101".into()), good_til_block_time: None, created_at_height: None,
            client_metadata: Some("0".into()), trigger_price: None, total_filled: Some("0".into()),
            updated_at: None, updated_at_height: None,
        };
        let frame = DydxWsSubaccountsChannelData {
            origin: Some((4, 7)), is_parent: false, connection_id: "connection".into(), message_id: 1,
            id: "dydx1test/0".into(), version: "1".into(),
            contents: DydxWsSubaccountsChannelContents {
                orders: Some(vec![order.clone()]), fills: None, block_height: Some(json!(100)),
                other: HashMap::from([("assetPositions".into(), json!({"0": {}}))]),
            },
        };
        let mut saved = PendingDemoOrderFrames::default();
        saved.record(command.client_order_id, &frame, &order).unwrap();
        let replay = saved.frame(&command).unwrap();
        assert_eq!(replay.origin, Some((4, 7)));
        assert_eq!(replay.contents.orders.unwrap()[0].id, order.id);
        assert!(replay.contents.fills.is_none() && replay.contents.block_height.is_none() && replay.contents.other.is_empty());
        assert!(saved.mark_scheduled(command.client_order_id));
        assert!(saved.frame(&command).is_none());
        assert!(!saved.mark_scheduled(command.client_order_id));
        saved.abort(command.client_order_id);
        assert!(saved.frame(&command).is_none());
        assert!(saved.record(command.client_order_id, &frame, &order).is_err());
        let mut saved = PendingDemoOrderFrames::default();
        saved.record(command.client_order_id, &frame, &order).unwrap();
        assert!(saved.mark_scheduled(command.client_order_id));
        assert!(finish_candidate_replay(&mut saved, command.client_order_id, true, false, true).is_err());
        assert!(saved.frame(&command).is_none());
        let mut saved = PendingDemoOrderFrames::default();
        saved.record(command.client_order_id, &frame, &order).unwrap();
        assert!(saved.mark_scheduled(command.client_order_id));
        assert!(finish_candidate_replay(&mut saved, command.client_order_id, true, true, true).is_ok());
        assert!(saved.is_delivered(command.client_order_id));
        let mut saved = PendingDemoOrderFrames::default();
        let mut interim = order;
        interim.status = DydxOrderStatus::BestEffortCanceled;
        saved.record(command.client_order_id, &frame, &interim).unwrap();
        assert!(saved.frame(&command).is_none());
        interim.status = DydxOrderStatus::BestEffortOpened;
        saved.record(command.client_order_id, &frame, &interim).unwrap();
        assert!(saved.frame(&command).is_none());
    }

    #[test]
    fn host_cleanup_reclaims_over_256_delivered_candidates_but_not_pending() {
        use crate::websocket::messages::{DydxWsSubaccountsChannelContents, DydxWsSubaccountsChannelData};
        let mut frame = DydxWsSubaccountsChannelData {
            origin: Some((1, 1)), is_parent: false, connection_id: "connection".into(), message_id: 1,
            id: "dydx1test/0".into(), version: "1".into(),
            contents: DydxWsSubaccountsChannelContents { orders: None, fills: None, block_height: None, other: HashMap::new() },
        };
        let order = serde_json::from_value(json!({"id":"venue", "subaccountId":"sub", "clientId":"1",
            "clobPairId":"1", "side":"BUY", "size":"1", "price":"50000", "status":"CANCELED",
            "type":"LIMIT", "timeInForce":"IOC", "postOnly":false, "reduceOnly":false,
            "orderFlags":"0", "goodTilBlock":"101", "totalFilled":"0"})).unwrap();
        let mut frames = PendingDemoOrderFrames::default();
        let cleanups = dashmap::DashSet::new();
        let pending = ClientOrderId::new("pending-active");
        frames.record(pending, &frame, &order).unwrap();
        assert!(frames.mark_scheduled(pending));
        cleanups.insert(pending);
        for index in 0..300 {
            let name = format!("completed-{index}");
            let id = ClientOrderId::new(name.as_str());
            frame.origin = Some((1, index + 2));
            frames.record(id, &frame, &order).unwrap();
            assert!(frames.mark_scheduled(id));
            frames.mark_delivered(id);
            cleanups.insert(id);
            frames.prune_host_cleanups(&cleanups);
        }
        assert!(frames.entries.contains_key(&pending));
        assert!(cleanups.contains(&pending));
        assert_eq!(frames.entries.len(), 1);
    }

    #[test]
    fn candidate_checked_delivery_reports_callback_failure() {
        use pyo3::IntoPyObjectExt;
        pyo3::Python::attach(|py| {
            let non_callable = 1_i64.into_py_any(py).unwrap();
            let callback = py.None();
            assert!(!send_to_python_checked(42_i64, &non_callable, &callback));
        });
    }

    #[test]
    fn candidate_same_identity_retry_is_idempotent_but_changed_epoch_is_rejected() {
        let (client, command, _) = candidate_fixture();
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((5, 8))).is_err());
    }

    #[test]
    fn reconnect_clears_only_candidate_binding_and_keeps_submission_context() {
        let (client, command, numeric) = candidate_fixture();
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        client.ws_dispatch_state().emitted_accepted.insert(command.client_order_id);
        client.ws_dispatch_state().filled_orders.insert(command.client_order_id);
        clear_demo_candidate_bindings(&client);
        assert!(client.verified_order_ids.is_empty());
        assert!(client.order_id_map.is_empty());
        assert!(client.demo_candidate_epochs.is_empty());
        assert!(client.order_contexts.get(&numeric).unwrap().bound_venue_order_id.is_none());
        assert!(!client.ws_dispatch_state().emitted_accepted.contains(&command.client_order_id));
        assert!(!client.ws_dispatch_state().filled_orders.contains(&command.client_order_id));
    }

    #[test]
    fn reconnect_keeps_epoch_barrier_if_any_binding_component_is_missing() {
        let (client, command, numeric) = candidate_fixture();
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        client.order_id_map.remove(command.venue_order_id.as_str());
        clear_demo_candidate_bindings(&client);
        assert!(client.demo_candidate_epochs.contains_key(&command.client_order_id));
        assert!(client.verified_order_ids.contains_key(&command.client_order_id));
        assert_eq!(client.order_contexts.get(&numeric).unwrap().bound_venue_order_id.as_deref(),
                   Some(command.venue_order_id.as_str()));
    }

    #[test]
    fn host_cleanup_rejects_partial_binding_without_dropping_epoch_barrier() {
        use std::sync::atomic::Ordering;
        let (client, command, numeric) = candidate_fixture();
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        client.demo_identity_gate_enabled.store(true, Ordering::Release);
        client.order_id_map.remove(command.venue_order_id.as_str());
        pyo3::Python::attach(|_| {
            assert!(client.py_remove_order_identity(command.client_order_id).is_err());
        });
        assert!(client.demo_candidate_epochs.contains_key(&command.client_order_id));
        assert!(client.verified_order_ids.contains_key(&command.client_order_id));
        assert_eq!(client.order_contexts.get(&numeric).unwrap().bound_venue_order_id.as_deref(),
                   Some(command.venue_order_id.as_str()));
    }

    #[test]
    fn demo_identity_cleanup_waits_for_commit_gate() {
        use std::{sync::mpsc, time::Duration};
        use std::sync::atomic::Ordering;
        let (client, command, _) = candidate_fixture();
        client.demo_identity_gate_enabled.store(true, Ordering::Release);
        assert!(confirm_demo_candidate_with_cursor(&client, &command, || Some((4, 8))).is_ok());
        let gate = client.demo_candidate_gate.lock().unwrap();
        let worker = client.clone();
        let id = command.client_order_id;
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            started_tx.send(()).unwrap();
            done_tx.send(worker.py_remove_order_identity(id).is_ok()).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(20)).is_err());
        drop(gate);
        assert!(done_rx.recv_timeout(Duration::from_secs(1)).unwrap());
        handle.join().unwrap();
        assert!(client.verified_order_ids.is_empty());
        assert!(client.order_id_map.is_empty());
    }

    #[test]
    fn poisoned_demo_gate_is_error_but_non_demo_cleanup_is_unchanged() {
        use std::sync::atomic::Ordering;
        let (client, command, numeric) = candidate_fixture();
        let gate = client.demo_candidate_gate.clone();
        let _ = std::thread::spawn(move || {
            let _guard = gate.lock().unwrap();
            panic!("inject poisoned gate");
        }).join();
        client.demo_identity_gate_enabled.store(true, Ordering::Release);
        pyo3::Python::attach(|_| {
            assert!(client.py_remove_order_identity(command.client_order_id).is_err());
        });
        assert!(client.order_contexts.contains_key(&numeric));
        // 独立非 demo 客户端不使用此锁，即使锁不可用也沿用原清理路径。
        let (other, other_command, other_numeric) = candidate_fixture();
        let other_gate = other.demo_candidate_gate.clone();
        let _ = std::thread::spawn(move || {
            let _guard = other_gate.lock().unwrap();
            panic!("inject poisoned non-demo gate");
        }).join();
        other.order_contexts.get_mut(&other_numeric).unwrap().demo_identity = None;
        assert!(other.py_remove_order_identity(other_command.client_order_id).is_ok());
        assert!(!other.order_contexts.contains_key(&other_numeric));
    }

    #[test]
    fn demo_candidate_replay_is_idempotent_and_conflict_cannot_rebind() {
        let candidates = DashMap::new();
        let conflicts = DashMap::new();
        let local = ClientOrderId::new("local-1");
        let first = VenueOrderId::new("venue-1");
        let other = VenueOrderId::new("venue-2");
        record_demo_order_candidate(&candidates, &conflicts, local, first, (1, 1));
        record_demo_order_candidate(&candidates, &conflicts, local, first, (1, 2));
        assert_eq!(*candidates.get(&local).unwrap(), (first, 1, 2));
        record_demo_order_candidate(&candidates, &conflicts, local, other, (1, 3));
        assert!(candidates.is_empty());
        assert!(conflicts.contains_key(&local));
        record_demo_order_candidate(&candidates, &conflicts, local, first, (1, 4));
        assert!(candidates.is_empty());
    }

    #[test]
    fn demo_best_effort_cancel_cannot_become_a_final_order_status() {
        assert!(is_demo_interim_cancel(true, DydxOrderStatus::BestEffortCanceled));
        assert!(!is_demo_interim_cancel(true, DydxOrderStatus::Canceled));
        assert!(!is_demo_interim_cancel(false, DydxOrderStatus::BestEffortCanceled));
    }

    #[test]
    fn non_demo_reconnect_uses_new_order_id_map() {
        let shared = Arc::new(DashMap::new());
        shared.insert("old".to_string(), (1, 2));
        let first = order_id_map_for_connection(false, &shared);
        first.insert("local".to_string(), (3, 4));
        let second = order_id_map_for_connection(false, &shared);
        assert!(second.is_empty());
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&shared, &order_id_map_for_connection(true, &shared)));
    }

    #[test]
    fn pending_fills_deduplicate_bound_conflicts_and_clear_on_disconnect() {
        let fill: crate::websocket::messages::DydxWsFillSubaccountMessageContents = serde_json::from_value(json!({
            "id":"trade-1", "subaccountId":"sub-1", "side":"BUY", "liquidity":"TAKER",
            "type":"LIMIT", "ticker":"BTC-USD", "marketType":"PERPETUAL", "price":"50000",
            "size":"0.5", "fee":"1", "createdAt":"2026-10-30T00:00:00Z",
            "createdAtHeight":"1001", "orderId":"venue-1", "clientMetadata":"7"
        })).unwrap();
        let mut buffer = PendingDemoFills::default();
        buffer.push(fill.clone(), Some((1, 3))).unwrap();
        buffer.push(fill.clone(), Some((1, 4))).unwrap();
        assert_eq!(buffer.len(), 1);
        // 相同成交重播不得覆盖首次真实来源帧。
        let mut origins = PendingDemoFills::default();
        origins.push(fill.clone(), Some((1, 3))).unwrap();
        origins.push(fill.clone(), Some((1, 4))).unwrap();
        assert_eq!(origins.take()[0].1, Some((1, 3)));
        let mut conflict = fill.clone();
        conflict.size = "0.6".into();
        assert!(buffer.push(conflict, Some((1, 4))).is_err());
        for index in 2..=256 {
            let mut next = fill.clone();
            next.id = format!("trade-{index}");
            buffer.push(next, Some((1, 3))).unwrap();
        }
        let mut overflow = fill;
        overflow.id = "overflow".into();
        assert!(buffer.push(overflow, Some((1, 3))).is_err());
        buffer.clear();
        assert_eq!(buffer.len(), 0);
        assert!(buffer.take().is_empty());
    }

    #[test]
    fn state_change_height_must_come_from_the_same_frame() {
        let first = json!({"height": "123"});
        assert_eq!(parse_subaccount_block_height(&first), Some(123));
        let next_frame_height: Option<&serde_json::Value> = None;
        // 下一帧没有 blockHeight 时，不可借用上一帧 123。
        assert_eq!(
            next_frame_height.and_then(parse_subaccount_block_height),
            None
        );
        assert_eq!(parse_subaccount_block_height(&json!("124")), Some(124));
        assert_eq!(parse_subaccount_block_height(&json!("invalid")), None);
    }

    #[test]
    fn missing_frame_height_keeps_real_state_and_fill_evidence() {
        // 官方更新可没有 blockHeight；绝对值和成交创建高度仍来自该帧各自字段。
        let frame = json!({
            "perpetualPositions": [{"address": "dydx1test", "subaccountNumber": 0,
                "market": "BTC-USD", "side": "LONG", "status": "OPEN", "size": "0.1"}],
            "assetPositions": [{"address": "dydx1test", "subaccountNumber": 0,
                "assetId": "0", "symbol": "USDC", "side": "LONG", "size": "100"}],
            "fills": [{"id": "trade-1", "createdAtHeight": "123"}]
        });
        let fields: HashMap<String, serde_json::Value> = frame
            .as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| *key != "fills")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let (positions, assets) = parse_private_state_updates(&fields, "dydx1test/0").unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].size, "0.1");
        assert_eq!(assets.len(), 1);
        assert_eq!(assets[0].size, "100");
        assert_eq!(
            frame
                .get("blockHeight")
                .and_then(parse_subaccount_block_height),
            None
        );
        assert_eq!(
            verified_fill_evidence("trade-1", "order-1", Some("123"))
                .unwrap()
                .created_at_height,
            123
        );
    }

    #[test]
    fn state_updates_and_fill_height_fail_closed_on_missing_or_wrong_fields() {
        let wrong_account = json!({"perpetualPositions": [{"address": "dydx1other",
            "subaccountNumber": 0, "market": "BTC-USD", "side": "LONG",
            "status": "OPEN", "size": "0.1"}]});
        let missing_size = json!({"assetPositions": [{"address": "dydx1test",
            "subaccountNumber": 0, "assetId": "0", "symbol": "USDC", "side": "LONG"}]});
        let invalid_size = json!({"assetPositions": [{"address": "dydx1test",
            "subaccountNumber": 0, "assetId": "0", "symbol": "USDC", "side": "LONG",
            "size": "not-a-number"}]});
        let duplicate_market = json!({"perpetualPositions": [
            {"address": "dydx1test", "subaccountNumber": 0, "market": "BTC-USD",
                "side": "LONG", "status": "OPEN", "size": "0.1"},
            {"address": "dydx1test", "subaccountNumber": 0, "market": "BTC-USD",
                "side": "SHORT", "status": "OPEN", "size": "0.2"}]});
        let unsupported = json!({"subaccount": {"address": "dydx1test"}});
        for frame in [
            wrong_account,
            missing_size,
            invalid_size,
            duplicate_market,
            unsupported,
        ] {
            let fields = frame
                .as_object()
                .unwrap()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            assert!(parse_private_state_updates(&fields, "dydx1test/0").is_none());
        }
        assert!(verified_fill_evidence("trade-1", "order-1", None).is_none());
        assert!(verified_fill_evidence("trade-1", "order-1", Some("0")).is_none());
        assert!(verified_fill_evidence("trade-1", "order-1", Some("bad")).is_none());
    }
    #[test]
    fn wallet_reward_frames_are_not_account_changes() {
        // 测试网实测：成交后单独推送 `tradingReward`（单数）帧。
        let frame = json!({"tradingReward": {"tradingReward": "0.010655167106129461",
            "createdAtHeight": "91212278", "createdAt": "2026-11-02T12:21:44.213Z"}});
        let fields: HashMap<String, serde_json::Value> = frame
            .as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert!(parse_private_state_updates(&fields, "dydx1test/0").is_none());
        assert!(without_wallet_rewards(&fields).is_empty());

        let batch = json!({"tradingRewards": [{"tradingReward": "0.5"}]});
        let fields: HashMap<String, serde_json::Value> = batch
            .as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert!(without_wallet_rewards(&fields).is_empty());

        // 与仓位同帧时只剩仓位，仍按绝对值解析。
        let mixed = json!({"tradingReward": {"tradingReward": "0.01"},
            "perpetualPositions": [{"address": "dydx1test", "subaccountNumber": 0,
                "market": "BTC-USD", "side": "LONG", "status": "CLOSED", "size": "0"}]});
        let fields: HashMap<String, serde_json::Value> = mixed
            .as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let kept = without_wallet_rewards(&fields);
        assert_eq!(kept.len(), 1);
        let (positions, assets) = parse_private_state_updates(&kept, "dydx1test/0").unwrap();
        assert_eq!(positions[0].status, "CLOSED");
        assert!(assets.is_empty());
    }

    #[test]
    fn malformed_reward_fields_stay_rejected() {
        for frame in [
            json!({"tradingReward": {"amount": "0.01"}}),
            json!({"tradingReward": {"tradingReward": "-1"}}),
            json!({"tradingRewards": []}),
            json!({"tradingRewards": [{"tradingReward": "x"}]}),
        ] {
            let fields: HashMap<String, serde_json::Value> = frame
                .as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            let kept = without_wallet_rewards(&fields);
            assert_eq!(kept.len(), 1);
            assert!(parse_private_state_updates(&kept, "dydx1test/0").is_none());
        }
    }
}
