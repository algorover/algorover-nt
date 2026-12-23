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

//! Python bindings for dYdX order submitter.

use std::{
    num::NonZeroU32,
    str::FromStr,
    sync::{Arc, Mutex},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::Utc;
use cosmrs::{Any, proto::traits::Message};
use nautilus_core::{
    UnixNanos,
    python::{to_pyruntime_err, to_pyvalue_err},
};
use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
use nautilus_network::ratelimiter::quota::Quota;
use pyo3::{prelude::*, types::PyDict};
use rust_decimal::Decimal;

use super::grpc::PyDydxGrpcClient;
use crate::{
    execution::{block_time::BlockTimeMonitor, submitter::OrderSubmitter},
    grpc::{DEFAULT_RUST_CLIENT_METADATA, types::ChainId},
    http::client::DydxHttpClient,
    proto::dydxprotocol::clob::{
        MsgPlaceOrder,
        order::{GoodTilOneof, TimeInForce as ProtoTimeInForce},
    },
};

/// 从 protobuf 整数和同次构单市场指数精确还原 Indexer 十进制值，不能发生舍入。
fn exact_decimal_from_proto(value: u64, exponent: i32) -> PyResult<String> {
    Decimal::from_scientific(&format!("{value}e{exponent}"))
        .map(|decimal| decimal.normalize().to_string())
        .map_err(to_pyvalue_err)
}

/// 从即将广播的消息提取完整 Order；返回值只含公开订单 protobuf。
fn prepared_order_proto_base64(message: &Any) -> anyhow::Result<String> {
    anyhow::ensure!(message.type_url == "/dydxprotocol.clob.MsgPlaceOrder", "unexpected prepared message type");
    let place = MsgPlaceOrder::decode(message.value.as_slice())?;
    let order = place.order.ok_or_else(|| anyhow::anyhow!("prepared order missing payload"))?;
    let order_bytes = order.encode_to_vec();
    anyhow::ensure!(!order_bytes.is_empty() && order_bytes.len() <= 4096, "prepared order protobuf size invalid");
    Ok(STANDARD.encode(order_bytes))
}

/// 保存已经构造的 protobuf；一次性取出后即使广播结果未知也不能重复发送。
#[pyclass(name = "DydxPreparedMarketOrder")]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.dydx")]
#[derive(Debug)]
pub struct PyDydxPreparedMarketOrder {
    owner: Arc<OrderSubmitter>,
    message: Mutex<Option<Any>>,
    account_address: String,
    subaccount_number: u32,
    instrument_id: String,
    client_order_id: u32,
    client_metadata: u32,
    order_flags: u32,
    submission_block_height: u32,
    good_til_block: u32,
    clob_pair_id: u32,
    side: i32,
    quantums: u64,
    subticks: u64,
    quantity: String,
    price: String,
    size: String,
    atomic_resolution: i32,
    quantum_conversion_exponent: i32,
    time_in_force: i32,
    reduce_only: bool,
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyDydxPreparedMarketOrder {
    /// 持久化前查看与待发送 MsgPlaceOrder 同源的证据，不含签名或密钥。
    #[pyo3(name = "details")]
    fn py_details<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        // 仅序列化待广播的 Order；不暴露签名交易、签名或钱包密钥。
        let guard = self.message.lock().map_err(to_pyruntime_err)?;
        let message = guard.as_ref().ok_or_else(|| to_pyvalue_err("Prepared market order already submitted"))?;
        let order_proto_base64 = prepared_order_proto_base64(message).map_err(to_pyvalue_err)?;
        let result = PyDict::new(py);
        result.set_item("order_proto_base64", order_proto_base64)?;
        result.set_item("account_address", &self.account_address)?;
        result.set_item("subaccount_number", self.subaccount_number)?;
        result.set_item("instrument_id", &self.instrument_id)?;
        result.set_item("client_order_id", self.client_order_id)?;
        result.set_item("client_metadata", self.client_metadata)?;
        result.set_item("order_flags", self.order_flags)?;
        result.set_item("submission_block_height", self.submission_block_height)?;
        result.set_item("good_til_block", self.good_til_block)?;
        result.set_item("clob_pair_id", self.clob_pair_id)?;
        result.set_item("side", self.side)?;
        result.set_item("quantums", self.quantums)?;
        result.set_item("subticks", self.subticks)?;
        result.set_item("quantity", &self.quantity)?;
        result.set_item("price", &self.price)?;
        result.set_item("size", &self.size)?;
        result.set_item("atomic_resolution", self.atomic_resolution)?;
        result.set_item(
            "quantum_conversion_exponent",
            self.quantum_conversion_exponent,
        )?;
        result.set_item("time_in_force", self.time_in_force)?;
        result.set_item("reduce_only", self.reduce_only)?;
        Ok(result)
    }
}

/// Python wrapper for OrderSubmitter.
///
/// # Breaking Change
///
/// This class now takes `private_key` in the constructor instead of requiring
/// a wallet to be passed to each method. The wallet is owned internally.
///
/// ```python
/// # Before (old API):
/// wallet = DydxWallet.from_private_key("...")
/// submitter = DydxOrderSubmitter(grpc, http, address, ...)
/// submitter.submit_market_order(wallet, instrument_id, ...)
///
/// # After (new API):
/// submitter = DydxOrderSubmitter(grpc, http, private_key="...", ...)
/// submitter.submit_market_order(instrument_id, ...)  # no wallet param
/// ```
#[pyclass(name = "DydxOrderSubmitter")]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.dydx")]
#[derive(Debug)]
pub struct PyDydxOrderSubmitter {
    pub(crate) inner: Arc<OrderSubmitter>,
    /// Block time monitor - updated via `record_block()`.
    block_time_monitor: Arc<BlockTimeMonitor>,
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyDydxOrderSubmitter {
    /// Create a new order submitter with wallet owned internally.
    ///
    /// # Arguments
    ///
    /// * `grpc_client` - gRPC client for chain operations
    /// * `http_client` - HTTP client (provides market params cache)
    /// * `private_key` - Private key (hex-encoded) for signing transactions
    /// * `wallet_address` - Main account address (may differ from derived address for permissioned keys)
    /// * `subaccount_number` - dYdX subaccount number (default: 0)
    /// * `chain_id` - Chain ID string (default: "dydx-mainnet-1")
    /// * `grpc_rate_limit_per_second` - Optional gRPC rate limit (requests per second)
    ///
    /// # Errors
    ///
    /// Returns an error if chain_id is invalid or wallet creation fails.
    #[new]
    #[pyo3(signature = (
        grpc_client,
        http_client,
        private_key,
        wallet_address,
        subaccount_number=0,
        chain_id=None,
        grpc_rate_limit_per_second=None,
    ))]
    #[expect(clippy::needless_pass_by_value)]
    pub fn py_new(
        grpc_client: PyDydxGrpcClient,
        http_client: DydxHttpClient,
        private_key: &str,
        wallet_address: String,
        subaccount_number: u32,
        chain_id: Option<&str>,
        grpc_rate_limit_per_second: Option<u32>,
    ) -> PyResult<Self> {
        let chain_id = if let Some(chain_str) = chain_id {
            ChainId::from_str(chain_str).map_err(to_pyvalue_err)?
        } else {
            ChainId::Mainnet1
        };

        let grpc_quota = grpc_rate_limit_per_second
            .and_then(NonZeroU32::new)
            .and_then(Quota::per_second);

        // Create block time monitor (updated via record_block)
        let block_time_monitor = Arc::new(BlockTimeMonitor::new());

        let submitter = OrderSubmitter::new(
            grpc_client.inner.as_ref().clone(),
            http_client,
            private_key,
            wallet_address,
            subaccount_number,
            chain_id,
            Arc::clone(&block_time_monitor),
            grpc_quota,
        )
        .map_err(to_pyvalue_err)?;

        Ok(Self {
            inner: Arc::new(submitter),
            block_time_monitor,
        })
    }

    /// Record a block height update with timestamp.
    ///
    /// Call this when receiving block updates from WebSocket.
    /// The timestamp should be the block's timestamp (ISO 8601 format).
    ///
    /// # Errors
    ///
    /// Returns an error if the timestamp cannot be parsed.
    #[pyo3(name = "record_block")]
    fn py_record_block(&self, height: u64, timestamp: Option<&str>) -> PyResult<()> {
        let time = if let Some(ts) = timestamp {
            chrono::DateTime::parse_from_rfc3339(ts)
                .map(|dt| dt.with_timezone(&Utc))
                .map_err(|e| to_pyvalue_err(format!("Invalid timestamp: {e}")))?
        } else {
            Utc::now()
        };
        self.block_time_monitor.record_block(height, time);
        Ok(())
    }

    /// Set the current block height (legacy API, uses current time).
    ///
    /// Prefer using `record_block` with actual block timestamp for accurate
    /// block time estimation.
    #[pyo3(name = "set_block_height")]
    fn py_set_block_height(&self, height: u64) {
        self.block_time_monitor.record_block(height, Utc::now());
    }

    /// Get the current block height.
    #[pyo3(name = "get_block_height")]
    fn py_get_block_height(&self) -> u64 {
        self.block_time_monitor.current_block_height()
    }

    /// Get the estimated seconds per block (based on rolling average).
    ///
    /// Returns None if insufficient samples have been collected.
    #[pyo3(name = "estimated_seconds_per_block")]
    fn py_estimated_seconds_per_block(&self) -> Option<f64> {
        self.block_time_monitor.estimated_seconds_per_block()
    }

    /// Check if the block time monitor has enough samples for reliable estimates.
    #[pyo3(name = "is_block_time_ready")]
    fn py_is_block_time_ready(&self) -> bool {
        self.block_time_monitor.is_ready()
    }

    /// Get the wallet address.
    #[pyo3(name = "wallet_address")]
    fn py_wallet_address(&self) -> String {
        self.inner.wallet_address().to_string()
    }

    /// Resolve authenticator IDs for permissioned key trading.
    ///
    /// Call this during connect() when using an API trading key.
    /// Automatically detects if the signing wallet differs from the main account
    /// and fetches matching authenticators from the chain.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - Using permissioned key but no authenticators found
    /// - No authenticator matches the wallet's public key
    /// - gRPC query fails
    #[pyo3(name = "resolve_authenticators")]
    fn py_resolve_authenticators<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            submitter
                .tx_manager()
                .resolve_authenticators()
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Submit a market order to dYdX via gRPC.
    ///
    /// Block height is read from the internal state (set via `set_block_height`).
    #[pyo3(name = "submit_market_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, quantity, client_metadata=None, reduce_only=false))]
    fn py_submit_market_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        quantity: &str,
        client_metadata: Option<u32>,
        reduce_only: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let quantity = Quantity::from(quantity);
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_market_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    quantity,
                    reduce_only,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// 构造真实市场单并返回一次性句柄；调用方须在广播前提交持久 journal。
    #[pyo3(name = "prepare_market_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, quantity, client_metadata, reduce_only=false))]
    fn py_prepare_market_order(
        &self,
        py: Python<'_>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        quantity: &str,
        client_metadata: u32,
        reduce_only: bool,
    ) -> PyResult<Py<PyDydxPreparedMarketOrder>> {
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let parsed_instrument_id = InstrumentId::from(instrument_id);
        let parsed_quantity = Quantity::from(quantity);
        let (message, submission_block_height, market_params) = self
            .inner
            .prepare_market_order(
                parsed_instrument_id,
                client_order_id,
                client_metadata,
                side,
                parsed_quantity,
                reduce_only,
            )
            .map_err(to_pyvalue_err)?;
        let proto = MsgPlaceOrder::decode(message.value.as_slice()).map_err(to_pyvalue_err)?;
        let order = proto
            .order
            .ok_or_else(|| to_pyvalue_err("Prepared order missing payload"))?;
        let order_id = order
            .order_id
            .ok_or_else(|| to_pyvalue_err("Prepared order missing ID"))?;
        let subaccount = order_id
            .subaccount_id
            .ok_or_else(|| to_pyvalue_err("Prepared order missing subaccount"))?;
        let Some(GoodTilOneof::GoodTilBlock(good_til_block)) = order.good_til_oneof else {
            return Err(to_pyvalue_err(
                "Prepared market order has invalid expiration",
            ));
        };
        if order_id.client_id != client_order_id || order.client_metadata != client_metadata {
            return Err(to_pyvalue_err("Prepared market order identity mismatch"));
        }
        if order.time_in_force != ProtoTimeInForce::Ioc as i32
            || order_id.clob_pair_id != market_params.clob_pair_id
        {
            return Err(to_pyvalue_err("Prepared market order protocol mismatch"));
        }
        // Indexer 价格公式：subticks × 10^(qce - 6 - atomic_resolution)。
        let price_exponent = market_params
            .quantum_conversion_exponent
            .checked_sub(6)
            .and_then(|value| value.checked_sub(market_params.atomic_resolution))
            .ok_or_else(|| to_pyvalue_err("Prepared market order price exponent overflow"))?;
        let price = exact_decimal_from_proto(order.subticks, price_exponent)?;
        let size = exact_decimal_from_proto(order.quantums, market_params.atomic_resolution)?;
        Py::new(
            py,
            PyDydxPreparedMarketOrder {
                owner: Arc::clone(&self.inner),
                message: Mutex::new(Some(message)),
                account_address: subaccount.owner,
                subaccount_number: subaccount.number,
                instrument_id: instrument_id.to_string(),
                client_order_id: order_id.client_id,
                client_metadata: order.client_metadata,
                order_flags: order_id.order_flags,
                submission_block_height,
                good_til_block,
                clob_pair_id: order_id.clob_pair_id,
                side: order.side,
                quantums: order.quantums,
                subticks: order.subticks,
                quantity: quantity.to_string(),
                price,
                size,
                atomic_resolution: market_params.atomic_resolution,
                quantum_conversion_exponent: market_params.quantum_conversion_exponent,
                time_in_force: order.time_in_force,
                reduce_only: order.reduce_only,
            },
        )
    }

    /// 单次广播原预构消息；一旦进入广播路径即视为结果可能未知，禁止二次发送。
    #[pyo3(name = "submit_prepared_market_order")]
    fn py_submit_prepared_market_order<'py>(
        &self,
        py: Python<'py>,
        prepared: &PyDydxPreparedMarketOrder,
    ) -> PyResult<Bound<'py, PyAny>> {
        if !Arc::ptr_eq(&self.inner, &prepared.owner) {
            return Err(to_pyvalue_err(
                "Prepared market order belongs to another submitter",
            ));
        }
        let message = prepared
            .message
            .lock()
            .map_err(to_pyruntime_err)?
            .take()
            .ok_or_else(|| to_pyvalue_err("Prepared market order already submitted"))?;
        let client_order_id = prepared.client_order_id;
        let submitter = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            submitter
                .submit_prepared_market_order(message, client_order_id)
                .await
                .map_err(to_pyruntime_err)
        })
    }

    /// Submit a limit order to dYdX via gRPC.
    ///
    /// Block height is read from the internal state (set via `set_block_height`).
    #[pyo3(name = "submit_limit_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, price, quantity, time_in_force, post_only, reduce_only, expire_time=None, client_metadata=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_limit_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        price: &str,
        quantity: &str,
        time_in_force: i64,
        post_only: bool,
        reduce_only: bool,
        expire_time: Option<i64>,
        client_metadata: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let price = Price::from(price);
        let quantity = Quantity::from(quantity);
        let time_in_force = TimeInForce::from_repr(time_in_force as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid TimeInForce"))?;
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_limit_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    price,
                    quantity,
                    time_in_force,
                    post_only,
                    reduce_only,
                    expire_time,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Submit a stop market order to dYdX via gRPC.
    #[pyo3(name = "submit_stop_market_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, trigger_price, quantity, reduce_only, expire_time=None, client_metadata=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_stop_market_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        trigger_price: &str,
        quantity: &str,
        reduce_only: bool,
        expire_time: Option<i64>,
        client_metadata: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let trigger_price = Price::from(trigger_price);
        let quantity = Quantity::from(quantity);
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_stop_market_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    trigger_price,
                    quantity,
                    reduce_only,
                    expire_time,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Submit a stop limit order to dYdX via gRPC.
    #[pyo3(name = "submit_stop_limit_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, trigger_price, limit_price, quantity, time_in_force, post_only, reduce_only, expire_time=None, client_metadata=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_stop_limit_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        trigger_price: &str,
        limit_price: &str,
        quantity: &str,
        time_in_force: i64,
        post_only: bool,
        reduce_only: bool,
        expire_time: Option<i64>,
        client_metadata: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let trigger_price = Price::from(trigger_price);
        let limit_price = Price::from(limit_price);
        let quantity = Quantity::from(quantity);
        let time_in_force = TimeInForce::from_repr(time_in_force as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid TimeInForce"))?;
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_stop_limit_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    trigger_price,
                    limit_price,
                    quantity,
                    time_in_force,
                    post_only,
                    reduce_only,
                    expire_time,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Submit a take profit market order to dYdX via gRPC.
    #[pyo3(name = "submit_take_profit_market_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, trigger_price, quantity, reduce_only, expire_time=None, client_metadata=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_take_profit_market_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        trigger_price: &str,
        quantity: &str,
        reduce_only: bool,
        expire_time: Option<i64>,
        client_metadata: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let trigger_price = Price::from(trigger_price);
        let quantity = Quantity::from(quantity);
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_take_profit_market_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    trigger_price,
                    quantity,
                    reduce_only,
                    expire_time,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Submit a take profit limit order to dYdX via gRPC.
    #[pyo3(name = "submit_take_profit_limit_order")]
    #[pyo3(signature = (instrument_id, client_order_id, side, trigger_price, limit_price, quantity, time_in_force, post_only, reduce_only, expire_time=None, client_metadata=None))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_take_profit_limit_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        side: i64,
        trigger_price: &str,
        limit_price: &str,
        quantity: &str,
        time_in_force: i64,
        post_only: bool,
        reduce_only: bool,
        expire_time: Option<i64>,
        client_metadata: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let side = OrderSide::from_repr(side as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid OrderSide"))?;
        let trigger_price = Price::from(trigger_price);
        let limit_price = Price::from(limit_price);
        let quantity = Quantity::from(quantity);
        let time_in_force = TimeInForce::from_repr(time_in_force as usize)
            .ok_or_else(|| to_pyvalue_err("Invalid TimeInForce"))?;
        let client_metadata = client_metadata.unwrap_or(DEFAULT_RUST_CLIENT_METADATA);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .submit_take_profit_limit_order(
                    instrument_id,
                    client_order_id,
                    client_metadata,
                    side,
                    trigger_price,
                    limit_price,
                    quantity,
                    time_in_force,
                    post_only,
                    reduce_only,
                    expire_time,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Cancel an order on dYdX.
    ///
    /// Block height is read from the internal state (set via `set_block_height`).
    #[pyo3(name = "cancel_order")]
    #[pyo3(signature = (instrument_id, client_order_id, time_in_force=None, expire_time_ns=None))]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: &str,
        client_order_id: u32,
        time_in_force: Option<i64>,
        expire_time_ns: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let instrument_id = InstrumentId::from(instrument_id);
        let time_in_force = time_in_force
            .and_then(|tif| TimeInForce::from_repr(tif as usize))
            .unwrap_or(TimeInForce::Gtc);
        let expire_time_ns = expire_time_ns.map(UnixNanos::from);

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .cancel_order(
                    instrument_id,
                    client_order_id,
                    time_in_force,
                    expire_time_ns,
                )
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    /// Cancel multiple orders in a single transaction.
    ///
    /// Each order is specified as (instrument_id, client_order_id, time_in_force, expire_time_ns).
    /// For simplified usage, time_in_force and expire_time_ns can be omitted (defaults to GTC).
    #[pyo3(name = "cancel_orders_batch")]
    fn py_cancel_orders_batch<'py>(
        &self,
        py: Python<'py>,
        orders: Vec<(String, u32, Option<i64>, Option<u64>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let submitter = self.inner.clone();
        let orders: Vec<(InstrumentId, u32, TimeInForce, Option<UnixNanos>)> = orders
            .into_iter()
            .map(|(id, client_id, tif, expire_ns)| {
                let tif = tif
                    .and_then(|t| TimeInForce::from_repr(t as usize))
                    .unwrap_or(TimeInForce::Gtc);
                let expire_ns = expire_ns.map(UnixNanos::from);
                (InstrumentId::from(id), client_id, tif, expire_ns)
            })
            .collect();

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let tx_hash = submitter
                .cancel_orders_batch(&orders)
                .await
                .map_err(to_pyruntime_err)?;
            Ok(tx_hash)
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "DydxOrderSubmitter(address={}, block_height={})",
            self.inner.wallet_address(),
            self.block_time_monitor.current_block_height()
        )
    }
}

#[cfg(test)]
mod prepared_price_tests {
    use super::{exact_decimal_from_proto, prepared_order_proto_base64};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use cosmrs::proto::traits::Message;
    use crate::proto::{ToAny, dydxprotocol::clob::{MsgPlaceOrder, Order}};

    #[test]
    fn proto_price_and_size_use_exact_indexer_scale() {
        // 对应 52500 的 IOC 保护价和 0.01 BTC 的实际下单量。
        assert_eq!(
            exact_decimal_from_proto(5_250_000_000, -5).unwrap(),
            "52500"
        );
        assert_eq!(exact_decimal_from_proto(100_000_000, -10).unwrap(), "0.01");
        assert!(exact_decimal_from_proto(1, -29).is_err());
    }

    #[test]
    fn prepared_evidence_is_exact_unsigned_order_from_broadcast_message() {
        let order = Order { quantums: 123, subticks: 456, ..Default::default() };
        let original = order.encode_to_vec();
        let message = MsgPlaceOrder { order: Some(order) }.to_any();
        let encoded = prepared_order_proto_base64(&message).unwrap();
        assert_eq!(STANDARD.decode(encoded).unwrap(), original);
        let mut wrong = message.clone();
        wrong.type_url = "/cosmos.tx.v1beta1.TxRaw".into();
        assert!(prepared_order_proto_base64(&wrong).is_err());
        wrong = message;
        wrong.value = vec![255];
        assert!(prepared_order_proto_base64(&wrong).is_err());
    }
}
