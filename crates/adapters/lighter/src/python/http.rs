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

//! Algorover 的 Lighter HTTP 绑定：复用 Rust 解析、签名和 nonce，不在 Python 重复实现。
//!
//! This wrapper exposes the Rust [`LighterHttpClient`] to the legacy Python
//! (Cython `TradingNode`) adapter. Market data parsing, L2 transaction
//! signing, nonce management and auth-token minting all stay in Rust; the
//! Python side only orchestrates order lifecycle events.
//!
//! Error contract for transaction methods (`submit_order`, `cancel_order`,
//! `submit_integrator_approval`):
//! - `ValueError`: definite failure. The transaction was never sent or the
//!   venue rejected it; the nonce has been rolled back.
//! - `RuntimeError`: unknown outcome (transport failure after sending). The
//!   nonce was resynced from the venue; callers must reconcile via the
//!   account streams or REST lookups.

use std::{
    fmt::Debug,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use ahash::AHashSet;
use dashmap::DashMap;
use nautilus_core::{
    UnixNanos,
    python::{IntoPyObjectNautilusExt, to_pyruntime_err, to_pyvalue_err},
    time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::BarType,
    enums::{OrderSide, OrderType, TimeInForce},
    identifiers::{AccountId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    python::instruments::{instrument_any_to_pyobject, pyobject_to_instrument_any},
    reports::{FillReport, OrderStatusReport},
    types::{Price, Quantity},
};
use pyo3::{
    IntoPyObjectExt,
    prelude::*,
    types::{PyDict, PyList},
};
use rust_decimal::Decimal;

use crate::{
    common::{
        consts::LIGHTER_NAUTILUS_INTEGRATOR_ACCOUNT_INDEX,
        credential::{Credential, scrub_auth},
        enums::{LighterEnvironment, LighterTxStatus, LighterTxType},
        rate_limit::{LighterTxRateLimiter, await_tx_quota, build_tx_rate_limiter},
        urls::lighter_chain_id,
    },
    http::{
        client::{LIGHTER_REST_PAGE_SIZE, LighterHttpClient},
        error::LighterHttpError,
        models::{LighterOrder, LighterSendTxRequest},
        query::{LighterAccountActiveOrdersQuery, LighterAccountInactiveOrdersQuery},
    },
    signing::{
        auth_token::{build_auth_token_for, fresh_k},
        nonce::NonceManager,
        tx::{
            ApproveIntegratorTxInfo, CancelOrderTxInfo, CreateOrderTxInfo, L2TxAttributes,
            OrderInfo, TxContext, TxInfoJson, sign_tx,
        },
    },
    websocket::{
        dispatch::{
            MAX_RECONCILIATION_PAGES, derive_market_order_price_ticks,
            nautilus_to_lighter_order_type, nautilus_to_lighter_tif, order_expiry_for,
            price_to_ticks, quantity_to_ticks,
        },
        parse::{parse_ws_fill_report, parse_ws_order_status_report},
    },
};

/// Default `expired_at` window applied to signed transactions.
const TX_EXPIRY_MS: i64 = 5 * 60 * 1_000;
/// Integrator approval TTL used by the upstream execution client (5 years).
const INTEGRATOR_APPROVAL_TTL_MS: i64 = 5 * 365 * 24 * 60 * 60 * 1_000;

/// Returns the integrator attributes attached to create orders.
///
/// When `integrator_attribution` is enabled this matches the upstream Rust
/// execution client: the NautilusTrader integrator account at zero fees. When
/// disabled the attributes are empty and the transaction hash is the plain
/// body hash.
#[must_use]
pub(crate) fn order_attributes(integrator_attribution: bool) -> L2TxAttributes {
    if integrator_attribution {
        L2TxAttributes {
            integrator_account_index: LIGHTER_NAUTILUS_INTEGRATOR_ACCOUNT_INDEX,
            integrator_taker_fee: 0,
            integrator_maker_fee: 0,
            skip_nonce: 0,
        }
    } else {
        L2TxAttributes::default()
    }
}

/// Parameters for a create-order transaction prepared from Python.
#[derive(Clone, Debug)]
pub(crate) struct CreateOrderRequest {
    pub market_index: i64,
    pub client_order_index: i64,
    pub order_side: OrderSide,
    pub order_type: OrderType,
    pub quantity: Quantity,
    pub time_in_force: TimeInForce,
    /// Limit price, or for market-style orders the reference (best far-side)
    /// price the slippage cap is derived from.
    pub price: Option<Price>,
    pub trigger_price: Option<Price>,
    pub reduce_only: bool,
    pub post_only: bool,
    pub expire_time: Option<UnixNanos>,
    pub slippage_bps: u32,
}

/// Converts a Python create-order request into the venue [`OrderInfo`].
///
/// Reuses the same tick/TIF/expiry conversion helpers as the Rust execution
/// client so both adapters produce identical wire values.
///
/// # Errors
///
/// Returns an error when the order type, TIF, price, quantity or minimum
/// size/notional constraints cannot be represented on Lighter.
pub(crate) fn build_order_info(
    instrument: &InstrumentAny,
    request: &CreateOrderRequest,
    now_ms: i64,
) -> anyhow::Result<OrderInfo> {
    anyhow::ensure!(
        (0..=i64::from(i32::MAX)).contains(&request.client_order_index),
        "client_order_index {} is outside the Lighter-safe 31-bit range",
        request.client_order_index,
    );

    let order_kind = nautilus_to_lighter_order_type(request.order_type)?;
    let tif =
        nautilus_to_lighter_tif(request.order_type, request.time_in_force, request.post_only)?;
    let order_expiry = order_expiry_for(
        request.order_type,
        &request.time_in_force,
        request.expire_time,
        now_ms,
    )?;

    let size_precision = instrument.size_precision();
    let price_precision = instrument.price_precision();
    let base_amount = quantity_to_ticks(&request.quantity, size_precision)?;
    anyhow::ensure!(
        base_amount > 0,
        "quantity `{}` rounds to 0 ticks at size_precision {size_precision}",
        request.quantity,
    );

    let is_buy = request.order_side == OrderSide::Buy;
    let price_ticks = match request.order_type {
        OrderType::Market => {
            let reference = request.price.ok_or_else(|| {
                anyhow::anyhow!(
                    "MARKET orders require a reference price (best ask for BUY, best bid for SELL)"
                )
            })?;
            derive_market_order_price_ticks(
                reference.as_decimal(),
                is_buy,
                price_precision,
                request.slippage_bps,
            )?
        }
        OrderType::StopMarket | OrderType::MarketIfTouched => {
            let trigger = request.trigger_price.ok_or_else(|| {
                anyhow::anyhow!("{:?} orders require a trigger_price", request.order_type)
            })?;
            derive_market_order_price_ticks(
                trigger.as_decimal(),
                is_buy,
                price_precision,
                request.slippage_bps,
            )?
        }
        _ => {
            let price = request.price.ok_or_else(|| {
                anyhow::anyhow!("{:?} orders require a price", request.order_type)
            })?;
            price_to_ticks(&price, price_precision)?
        }
    };
    anyhow::ensure!(price_ticks > 0, "order price rounds to 0 ticks");

    let trigger_price_ticks = request
        .trigger_price
        .map(|p| price_to_ticks(&p, price_precision))
        .transpose()?
        .unwrap_or(0);

    if matches!(
        request.order_type,
        OrderType::StopMarket
            | OrderType::StopLimit
            | OrderType::MarketIfTouched
            | OrderType::LimitIfTouched
    ) {
        anyhow::ensure!(
            trigger_price_ticks > 0,
            "trigger_price rounds to 0 ticks at precision {price_precision}",
        );
    }

    validate_min_amounts(instrument, request.quantity, price_ticks, price_precision)?;

    Ok(OrderInfo {
        market_index: request.market_index,
        client_order_index: request.client_order_index,
        base_amount,
        price: price_ticks,
        is_ask: !is_buy,
        order_type: order_kind as u8,
        time_in_force: tif as u8,
        reduce_only: request.reduce_only,
        trigger_price: trigger_price_ticks,
        order_expiry,
    })
}

fn validate_min_amounts(
    instrument: &InstrumentAny,
    quantity: Quantity,
    price_ticks: u32,
    price_precision: u8,
) -> anyhow::Result<()> {
    if let Some(min_quantity) = instrument.min_quantity() {
        anyhow::ensure!(
            quantity >= min_quantity,
            "quantity `{quantity}` below Lighter min_base_amount `{min_quantity}` for {}",
            instrument.id(),
        );
    }

    if let Some(min_notional) = instrument.min_notional() {
        let price =
            Decimal::from(price_ticks) / Decimal::from(10_u64.pow(u32::from(price_precision)));
        let notional = quantity.as_decimal() * price;
        anyhow::ensure!(
            notional >= min_notional.as_decimal(),
            "order notional `{notional}` below Lighter min_quote_amount `{}` for {}",
            min_notional.as_decimal(),
            instrument.id(),
        );
    }

    Ok(())
}

/// Returns `true` when an HTTP error means the venue definitely did not apply
/// the transaction (mirrors the Rust execution client's classification).
#[must_use]
pub(crate) fn is_definite_rejection(error: &LighterHttpError) -> bool {
    match error {
        LighterHttpError::Venue { .. } => true,
        LighterHttpError::Http { status, .. } => {
            *status < 500 && !matches!(*status, 408 | 429 | 405)
        }
        // 限流或网关超时不能证明交易未受理，保留未决状态等待查询确认。
        LighterHttpError::RateLimit(_)
        | LighterHttpError::Network(_)
        | LighterHttpError::HistoryIncomplete { .. }
        | LighterHttpError::Parse(_) => false,
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn tx_status_name(status: LighterTxStatus) -> &'static str {
    match status {
        LighterTxStatus::Failed => "FAILED",
        LighterTxStatus::Pending => "PENDING",
        LighterTxStatus::Executed => "EXECUTED",
        LighterTxStatus::PendingFinal => "PENDING_FINAL",
    }
}

/// Signed transaction ready for `sendTx`.
struct SignedRequest {
    tx_type: u8,
    tx_info: String,
    tx_hash: String,
}

struct Inner {
    client: LighterHttpClient,
    environment: LighterEnvironment,
    credential: Option<Credential>,
    nonce_manager: NonceManager,
    /// Serializes nonce allocation + sign + send so nonces reach the venue in
    /// order and the latest-nonce rollback is always valid.
    tx_lock: tokio::sync::Mutex<()>,
    tx_rate_limiter: Arc<LighterTxRateLimiter>,
    instruments: DashMap<InstrumentId, InstrumentAny>,
    integrator_attribution: bool,
}

impl Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LighterHttpClientInner")
            .field("base_url", &self.client.base_url())
            .field("environment", &self.environment)
            .field("credential", &self.credential)
            .field("instruments", &self.instruments.len())
            .field("integrator_attribution", &self.integrator_attribution)
            .finish_non_exhaustive()
    }
}

impl Inner {
    fn credential(&self) -> anyhow::Result<&Credential> {
        self.credential.as_ref().ok_or_else(|| {
            anyhow::anyhow!(
                "Lighter credentials missing: set private_key, account_index and api_key_index \
                 (or the LIGHTER_[TESTNET_]API_SECRET / ACCOUNT_INDEX / API_KEY_INDEX env vars)"
            )
        })
    }

    fn instrument(&self, instrument_id: &InstrumentId) -> anyhow::Result<InstrumentAny> {
        self.instruments
            .get(instrument_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| anyhow::anyhow!("instrument {instrument_id} not cached"))
    }

    fn market_index(&self, instrument_id: &InstrumentId) -> anyhow::Result<i64> {
        self.client
            .market_registry()
            .market_index(instrument_id)
            .ok_or_else(|| anyhow::anyhow!("no Lighter market_index for {instrument_id}"))
    }

    fn auth_token(&self) -> anyhow::Result<String> {
        build_auth_token_for(self.credential()?)
    }

    async fn refresh_nonce(&self) -> anyhow::Result<i64> {
        let credential = self.credential()?;
        let next = self
            .client
            .get_next_nonce(credential.account_index(), credential.api_key_index())
            .await?
            .nonce;
        self.nonce_manager
            .refresh(credential.account_index(), credential.api_key_index(), next);
        Ok(next)
    }

    /// Allocates a nonce, signs via `sign`, and sends over HTTP while holding
    /// the transaction lock. Returns the venue tx hash.
    async fn send_signed<F>(&self, sign: F) -> PyResult<String>
    where
        F: FnOnce(TxContext, &Credential) -> anyhow::Result<SignedRequest>,
    {
        let credential = self.credential().map_err(to_pyvalue_err)?.clone();
        let account_index = credential.account_index();
        let api_key_index = credential.api_key_index();

        let _guard = self.tx_lock.lock().await;

        if self
            .nonce_manager
            .baseline(account_index, api_key_index)
            .is_none()
        {
            self.refresh_nonce().await.map_err(to_pyvalue_err)?;
        }

        let nonce = self
            .nonce_manager
            .next_nonce(account_index, api_key_index)
            .map_err(to_pyvalue_err)?;
        let context = TxContext {
            account_index,
            api_key_index,
            nonce,
            expired_at: now_ms().saturating_add(TX_EXPIRY_MS),
        };

        let signed = match sign(context, &credential) {
            Ok(signed) => signed,
            Err(e) => {
                let _ = self.nonce_manager.ack_failure(account_index, api_key_index);
                return Err(to_pyvalue_err(e));
            }
        };

        await_tx_quota(&self.tx_rate_limiter).await;
        let request = LighterSendTxRequest::new(signed.tx_type, signed.tx_info);

        match self.client.send_tx(&request).await {
            Ok(response) => {
                let _ = self
                    .nonce_manager
                    .ack_success(account_index, api_key_index, nonce);
                if response.tx_hash.is_empty() {
                    Ok(signed.tx_hash)
                } else {
                    Ok(response.tx_hash)
                }
            }
            Err(e) if is_definite_rejection(&e) => {
                let _ =
                    self.nonce_manager
                        .ack_failure_if_latest(account_index, api_key_index, nonce);
                let message = scrub_auth(&e.to_string());
                if message.to_ascii_lowercase().contains("nonce") {
                    // Local view is stale; hard refresh while still serialized.
                    let _ = self.refresh_nonce().await;
                }
                Err(to_pyvalue_err(format!(
                    "Lighter sendTx rejected: {message}"
                )))
            }
            Err(e) => {
                // Outcome unknown: the venue may have applied the tx. Resync
                // the nonce baseline from the venue while still serialized.
                if let Err(refresh_err) = self.refresh_nonce().await {
                    log::warn!(
                        "Failed to resync Lighter nonce after unknown sendTx outcome: {refresh_err}"
                    );
                }
                Err(to_pyruntime_err(format!(
                    "Lighter sendTx outcome unknown (tx_hash={}): {}",
                    signed.tx_hash,
                    scrub_auth(&e.to_string()),
                )))
            }
        }
    }

    fn parse_order(
        &self,
        order: &LighterOrder,
        account_id: AccountId,
    ) -> Option<OrderStatusReport> {
        let instrument_id = self
            .client
            .market_registry()
            .instrument_id(order.market_index)?;
        let instrument = self.instruments.get(&instrument_id)?.value().clone();
        match parse_ws_order_status_report(
            order,
            &instrument,
            account_id,
            get_atomic_clock_realtime().get_time_ns(),
        ) {
            Ok(report) => Some(report),
            Err(e) => {
                log::warn!(
                    "Failed to parse Lighter order order_index={}: {e}",
                    order.order_index
                );
                None
            }
        }
    }

    async fn active_orders(
        &self,
        auth: &str,
        market_index: i64,
    ) -> anyhow::Result<Vec<LighterOrder>> {
        let credential = self.credential()?;
        let response = self
            .client
            .get_account_active_orders(&LighterAccountActiveOrdersQuery {
                authorization: None,
                auth: Some(auth.to_string()),
                account_index: credential.account_index(),
                market_id: market_index,
            })
            .await
            .map_err(|e| anyhow::anyhow!(scrub_auth(&e.to_string())))?;
        Ok(response.orders)
    }

    async fn inactive_orders(
        &self,
        auth: &str,
        market_index: i64,
        between_timestamps: Option<String>,
        max_pages: usize,
    ) -> anyhow::Result<Vec<LighterOrder>> {
        let credential = self.credential()?;
        let mut orders = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = AHashSet::new();

        for _ in 0..max_pages {
            let response = self
                .client
                .get_account_inactive_orders(&LighterAccountInactiveOrdersQuery {
                    authorization: None,
                    auth: Some(auth.to_string()),
                    account_index: credential.account_index(),
                    market_id: Some(market_index),
                    ask_filter: None,
                    between_timestamps: between_timestamps.clone(),
                    cursor: cursor.clone(),
                    limit: LIGHTER_REST_PAGE_SIZE,
                })
                .await
                .map_err(|e| anyhow::anyhow!(scrub_auth(&e.to_string())))?;
            orders.extend(response.orders);

            match response.next_cursor {
                Some(next) if !next.is_empty() && seen.insert(next.clone()) => cursor = Some(next),
                _ => break,
            }
        }
        Ok(orders)
    }
}

/// Formats a `start_secs-end_secs` window for `between_timestamps`.
#[must_use]
pub(crate) fn between_timestamps(
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
    now: UnixNanos,
) -> Option<String> {
    let (start, end) = match (start, end) {
        (None, None) => return None,
        (Some(s), Some(e)) => (s, e),
        (Some(s), None) => (s, now),
        (None, Some(e)) => (UnixNanos::from(0), e),
    };
    Some(format!(
        "{}-{}",
        start.as_u64() / 1_000_000_000,
        end.as_u64() / 1_000_000_000
    ))
}

/// Python-facing Lighter HTTP client.
#[pyclass(
    name = "LighterHttpClient",
    module = "nautilus_trader.core.nautilus_pyo3.lighter",
    skip_from_py_object
)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.lighter")]
#[derive(Clone, Debug)]
pub struct PyLighterHttpClient {
    inner: Arc<Inner>,
}

impl PyLighterHttpClient {
    /// Creates a new client (Rust-side constructor used by tests).
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP client cannot be built or the supplied
    /// credentials are invalid.
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        environment: LighterEnvironment,
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        private_key: Option<String>,
        account_index: Option<u64>,
        api_key_index: Option<u8>,
        integrator_attribution: bool,
        sendtx_quota_per_min: Option<u32>,
        resolve_credentials: bool,
    ) -> anyhow::Result<Self> {
        let client = LighterHttpClient::new(environment, base_url, timeout_secs, proxy_url)?;
        // 公开行情预检必须显式禁用凭证解析，避免读取进程中的其他账户凭证。
        let credential = if resolve_credentials {
            Credential::resolve(private_key, account_index, api_key_index, environment)?
        } else {
            None
        };
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                environment,
                credential,
                nonce_manager: NonceManager::default(),
                tx_lock: tokio::sync::Mutex::new(()),
                tx_rate_limiter: build_tx_rate_limiter(sendtx_quota_per_min),
                instruments: DashMap::new(),
                integrator_attribution,
            }),
        })
    }

    /// Caches an instrument for report parsing and order validation.
    pub fn add_instrument(&self, instrument: InstrumentAny) {
        self.inner.instruments.insert(instrument.id(), instrument);
    }

    /// Returns the venue market index registered for `instrument_id`.
    #[must_use]
    pub fn get_market_index(&self, instrument_id: &InstrumentId) -> Option<i64> {
        self.inner
            .client
            .market_registry()
            .market_index(instrument_id)
    }
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PyLighterHttpClient {
    /// Lighter REST client with L2 transaction signing.
    ///
    /// Credentials fall back to `LIGHTER_API_SECRET` / `LIGHTER_ACCOUNT_INDEX` /
    /// `LIGHTER_API_KEY_INDEX` (or the `LIGHTER_TESTNET_*` variants).
    #[new]
    #[pyo3(signature = (
        environment = LighterEnvironment::Mainnet,
        base_url = None,
        timeout_secs = 60,
        proxy_url = None,
        private_key = None,
        account_index = None,
        api_key_index = None,
        integrator_attribution = false,
        sendtx_quota_per_min = None,
        resolve_credentials = true,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_new(
        environment: LighterEnvironment,
        base_url: Option<String>,
        timeout_secs: u64,
        proxy_url: Option<String>,
        private_key: Option<String>,
        account_index: Option<u64>,
        api_key_index: Option<u8>,
        integrator_attribution: bool,
        sendtx_quota_per_min: Option<u32>,
        resolve_credentials: bool,
    ) -> PyResult<Self> {
        Self::new(
            environment,
            base_url,
            timeout_secs,
            proxy_url,
            private_key,
            account_index,
            api_key_index,
            integrator_attribution,
            sendtx_quota_per_min,
            resolve_credentials,
        )
        .map_err(to_pyvalue_err)
    }

    #[getter]
    #[pyo3(name = "base_url")]
    fn py_base_url(&self) -> String {
        self.inner.client.base_url().to_string()
    }

    #[getter]
    #[pyo3(name = "environment")]
    fn py_environment(&self) -> LighterEnvironment {
        self.inner.environment
    }

    #[getter]
    #[pyo3(name = "chain_id")]
    fn py_chain_id(&self) -> u32 {
        lighter_chain_id(self.inner.environment)
    }

    #[getter]
    #[pyo3(name = "has_credentials")]
    fn py_has_credentials(&self) -> bool {
        self.inner.credential.is_some()
    }

    #[getter]
    #[pyo3(name = "account_index")]
    fn py_account_index(&self) -> Option<i64> {
        self.inner
            .credential
            .as_ref()
            .map(Credential::account_index)
    }

    #[getter]
    #[pyo3(name = "api_key_index")]
    fn py_api_key_index(&self) -> Option<u8> {
        self.inner
            .credential
            .as_ref()
            .map(Credential::api_key_index)
    }

    #[getter]
    #[pyo3(name = "integrator_attribution")]
    fn py_integrator_attribution(&self) -> bool {
        self.inner.integrator_attribution
    }

    /// Caches a PyO3 instrument for report parsing and order validation.
    #[pyo3(name = "cache_instrument")]
    fn py_cache_instrument(&self, py: Python<'_>, instrument: Py<PyAny>) -> PyResult<()> {
        self.add_instrument(pyobject_to_instrument_any(py, instrument)?);
        Ok(())
    }

    /// Returns the Lighter `market_index` for an instrument (after instruments
    /// were requested), or `None`.
    #[pyo3(name = "market_index")]
    fn py_market_index(&self, instrument_id: InstrumentId) -> Option<i64> {
        self.get_market_index(&instrument_id)
    }

    /// Mints a fresh short-lived auth token for private REST/WS endpoints.
    #[pyo3(name = "auth_token")]
    fn py_auth_token(&self) -> PyResult<String> {
        self.inner.auth_token().map_err(to_pyvalue_err)
    }

    /// Requests all Lighter instruments (perpetual and spot), caching them.
    #[pyo3(name = "request_instruments")]
    fn py_request_instruments<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instruments = inner
                .client
                .request_instruments()
                .await
                .map_err(to_pyvalue_err)?;
            for instrument in &instruments {
                inner
                    .instruments
                    .insert(instrument.id(), instrument.clone());
            }
            Python::attach(|py| {
                let items = instruments
                    .into_iter()
                    .map(|i| instrument_any_to_pyobject(py, i))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyList::new(py, items)?.into_any().unbind())
            })
        })
    }

    /// Requests historical external candles as bars.
    #[pyo3(name = "request_bars", signature = (bar_type, start=None, end=None, limit=None))]
    fn py_request_bars<'py>(
        &self,
        py: Python<'py>,
        bar_type: BarType,
        start: Option<chrono::DateTime<chrono::Utc>>,
        end: Option<chrono::DateTime<chrono::Utc>>,
        limit: Option<u32>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instrument = inner
                .instrument(&bar_type.instrument_id())
                .map_err(to_pyvalue_err)?;
            let bars = inner
                .client
                .request_bars(&instrument, bar_type, start, end, limit)
                .await
                .map_err(to_pyvalue_err)?;
            Python::attach(|py| {
                let items = bars
                    .into_iter()
                    .map(|b| b.into_py_any(py))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyList::new(py, items)?.into_py_any_unwrap(py))
            })
        })
    }

    /// Requests the most recent public trades.
    #[pyo3(name = "request_trades", signature = (instrument_id, limit=100))]
    fn py_request_trades<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
        limit: u16,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instrument = inner.instrument(&instrument_id).map_err(to_pyvalue_err)?;
            let trades = inner
                .client
                .request_recent_trades(&instrument, limit)
                .await
                .map_err(to_pyvalue_err)?;
            Python::attach(|py| {
                let items = trades
                    .into_iter()
                    .map(|t| t.into_py_any(py))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyList::new(py, items)?.into_py_any_unwrap(py))
            })
        })
    }

    /// Requests an order book snapshot as `OrderBookDeltas`.
    #[pyo3(name = "request_order_book_snapshot", signature = (instrument_id, limit=100))]
    fn py_request_order_book_snapshot<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
        limit: u16,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instrument = inner.instrument(&instrument_id).map_err(to_pyvalue_err)?;
            let deltas = inner
                .client
                .request_order_book_snapshot(&instrument, limit)
                .await
                .map_err(to_pyvalue_err)?;
            Python::attach(|py| deltas.into_py_any(py))
        })
    }

    /// Seeds the local nonce baseline from the venue `nextNonce` endpoint.
    #[pyo3(name = "refresh_nonce")]
    fn py_refresh_nonce<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let _guard = inner.tx_lock.lock().await;
            inner.refresh_nonce().await.map_err(to_pyvalue_err)
        })
    }

    /// Submits the zero-fee NautilusTrader integrator approval (upstream
    /// startup behaviour). Returns the tx hash, or `None` when skipped because
    /// the API key is maker-only.
    #[pyo3(name = "submit_integrator_approval")]
    fn py_submit_integrator_approval<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let credential = inner.credential().map_err(to_pyvalue_err)?.clone();

            // Maker-only keys cannot sign ApproveIntegrator (venue 62007).
            if let Ok(auth) = inner.auth_token()
                && let Ok(response) = inner
                    .client
                    .get_maker_only_api_keys(credential.account_index(), auth)
                    .await
                && response
                    .api_key_indexes
                    .contains(&i64::from(credential.api_key_index()))
            {
                log::warn!(
                    "Skipping Lighter integrator approval: api_key_index={} is maker-only",
                    credential.api_key_index()
                );
                return Ok(None);
            }

            let environment = inner.environment;
            let tx_hash = inner
                .send_signed(move |context, credential| {
                    let tx = ApproveIntegratorTxInfo {
                        context,
                        integrator_account_index: LIGHTER_NAUTILUS_INTEGRATOR_ACCOUNT_INDEX as i64,
                        max_perps_taker_fee: 0,
                        max_perps_maker_fee: 0,
                        max_spot_taker_fee: 0,
                        max_spot_maker_fee: 0,
                        approval_expiry: now_ms().saturating_add(INTEGRATOR_APPROVAL_TTL_MS),
                        skip_nonce: 0,
                    };
                    let signed = sign_tx(
                        &tx,
                        lighter_chain_id(environment),
                        &credential.private_key()?,
                        fresh_k(),
                    );
                    Ok(SignedRequest {
                        tx_type: LighterTxType::ApproveIntegrator as u8,
                        tx_info: TxInfoJson::approve_integrator(&tx, &signed, ""),
                        tx_hash: signed.tx_hash_hex(),
                    })
                })
                .await?;
            Ok(Some(tx_hash))
        })
    }

    /// Signs and submits a create-order transaction. Returns the tx hash.
    ///
    /// For MARKET orders `price` is the reference price (best ask for BUY,
    /// best bid for SELL); the limit cap is widened by `slippage_bps` and the
    /// order is sent as an IOC limit.
    #[pyo3(name = "submit_order", signature = (
        instrument_id,
        client_order_index,
        order_side,
        order_type,
        quantity,
        time_in_force,
        price = None,
        trigger_price = None,
        reduce_only = false,
        post_only = false,
        expire_time_ns = None,
        slippage_bps = 50,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn py_submit_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
        client_order_index: i64,
        order_side: OrderSide,
        order_type: OrderType,
        quantity: Quantity,
        time_in_force: TimeInForce,
        price: Option<Price>,
        trigger_price: Option<Price>,
        reduce_only: bool,
        post_only: bool,
        expire_time_ns: Option<u64>,
        slippage_bps: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let instrument = inner.instrument(&instrument_id).map_err(to_pyvalue_err)?;
            let market_index = inner.market_index(&instrument_id).map_err(to_pyvalue_err)?;
            let request = CreateOrderRequest {
                market_index,
                client_order_index,
                order_side,
                order_type,
                quantity,
                time_in_force,
                price,
                trigger_price,
                reduce_only,
                post_only,
                expire_time: expire_time_ns.map(UnixNanos::from),
                slippage_bps,
            };
            let order =
                build_order_info(&instrument, &request, now_ms()).map_err(to_pyvalue_err)?;
            let attributes = order_attributes(inner.integrator_attribution);
            let environment = inner.environment;

            inner
                .send_signed(move |context, credential| {
                    let tx = CreateOrderTxInfo {
                        context,
                        order,
                        attributes,
                    };
                    let signed = sign_tx(
                        &tx,
                        lighter_chain_id(environment),
                        &credential.private_key()?,
                        fresh_k(),
                    );
                    Ok(SignedRequest {
                        tx_type: LighterTxType::CreateOrder as u8,
                        tx_info: TxInfoJson::create_order(&tx, &signed),
                        tx_hash: signed.tx_hash_hex(),
                    })
                })
                .await
        })
    }

    /// Signs and submits a cancel for the venue `order_index`
    /// (`VenueOrderId`). Returns the tx hash.
    #[pyo3(name = "cancel_order")]
    fn py_cancel_order<'py>(
        &self,
        py: Python<'py>,
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let market_index = inner.market_index(&instrument_id).map_err(to_pyvalue_err)?;
            let index: i64 = venue_order_id.as_str().parse().map_err(|_| {
                to_pyvalue_err(format!(
                    "Lighter venue_order_id `{venue_order_id}` is not an integer order index"
                ))
            })?;
            let environment = inner.environment;

            inner
                .send_signed(move |context, credential| {
                    let tx = CancelOrderTxInfo {
                        context,
                        market_index,
                        index,
                        skip_nonce: 0,
                    };
                    let signed = sign_tx(
                        &tx,
                        lighter_chain_id(environment),
                        &credential.private_key()?,
                        fresh_k(),
                    );
                    Ok(SignedRequest {
                        tx_type: LighterTxType::CancelOrder as u8,
                        tx_info: TxInfoJson::cancel_order(&tx, &signed),
                        tx_hash: signed.tx_hash_hex(),
                    })
                })
                .await
        })
    }

    /// Looks up an accepted transaction. Returns a dict with `status`
    /// (`FAILED`/`PENDING`/`EXECUTED`/`PENDING_FINAL`), `event_info` and
    /// `nonce`, or `None` when the venue does not know the hash yet.
    #[pyo3(name = "request_tx_status")]
    fn py_request_tx_status<'py>(
        &self,
        py: Python<'py>,
        tx_hash: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            match inner.client.get_tx(tx_hash).await {
                Ok(tx) => Python::attach(|py| {
                    let dict = PyDict::new(py);
                    dict.set_item("status", tx_status_name(tx.status))?;
                    dict.set_item("event_info", tx.event_info)?;
                    dict.set_item("nonce", tx.nonce)?;
                    dict.set_item("tx_type", tx.tx_type)?;
                    Ok(dict.into_any().unbind())
                }),
                Err(LighterHttpError::Venue { code: 21500, .. }) => {
                    Python::attach(|py| Ok(py.None()))
                }
                Err(e) => Err(to_pyruntime_err(e)),
            }
        })
    }

    /// Requests order status reports for the given instruments.
    ///
    /// Active orders are always returned; inactive (terminal) orders are
    /// included when `open_only` is false, scoped by `start`/`end` (ns).
    /// `client_order_id` on returned reports is the venue numeric
    /// `client_order_index` string; callers translate it.
    #[pyo3(name = "request_order_status_reports", signature = (
        account_id,
        instrument_ids,
        open_only = true,
        start = None,
        end = None,
    ))]
    fn py_request_order_status_reports<'py>(
        &self,
        py: Python<'py>,
        account_id: AccountId,
        instrument_ids: Vec<InstrumentId>,
        open_only: bool,
        start: Option<u64>,
        end: Option<u64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let auth = inner.auth_token().map_err(to_pyvalue_err)?;
            let now = get_atomic_clock_realtime().get_time_ns();
            let window =
                between_timestamps(start.map(UnixNanos::from), end.map(UnixNanos::from), now);
            let mut reports = Vec::new();

            for instrument_id in instrument_ids {
                let Ok(market_index) = inner.market_index(&instrument_id) else {
                    log::warn!("Lighter order reports: no market_index for {instrument_id}");
                    continue;
                };
                let active = inner
                    .active_orders(&auth, market_index)
                    .await
                    .map_err(to_pyruntime_err)?;
                reports.extend(
                    active
                        .iter()
                        .filter_map(|o| inner.parse_order(o, account_id)),
                );

                if !open_only {
                    let inactive = inner
                        .inactive_orders(
                            &auth,
                            market_index,
                            window.clone(),
                            MAX_RECONCILIATION_PAGES,
                        )
                        .await
                        .map_err(to_pyruntime_err)?;
                    reports.extend(
                        inactive
                            .iter()
                            .filter_map(|o| inner.parse_order(o, account_id)),
                    );
                }
            }

            Python::attach(|py| {
                let items = reports
                    .into_iter()
                    .map(|r| Py::new(py, r).map(Py::into_any))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyList::new(py, items)?.into_any().unbind())
            })
        })
    }

    /// Looks up one order by venue `order_index` or by `client_order_index`.
    ///
    /// Client-index lookup searches active orders and then the most recent
    /// inactive pages (bounded by `max_inactive_pages`), because Lighter can
    /// reuse client indexes in terminal history.
    #[pyo3(name = "request_order_status_report", signature = (
        account_id,
        instrument_id,
        venue_order_id = None,
        client_order_index = None,
        max_inactive_pages = 3,
    ))]
    fn py_request_order_status_report<'py>(
        &self,
        py: Python<'py>,
        account_id: AccountId,
        instrument_id: InstrumentId,
        venue_order_id: Option<VenueOrderId>,
        client_order_index: Option<i64>,
        max_inactive_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let venue_index = venue_order_id
                .as_ref()
                .and_then(|v| v.as_str().parse::<i64>().ok());
            if venue_index.is_none() && client_order_index.is_none() {
                return Err(to_pyvalue_err(
                    "request_order_status_report requires venue_order_id or client_order_index",
                ));
            }
            let matches = |o: &LighterOrder| match venue_index {
                Some(v) => o.order_index == v,
                None => Some(o.client_order_index) == client_order_index,
            };

            let auth = inner.auth_token().map_err(to_pyvalue_err)?;
            let market_index = inner.market_index(&instrument_id).map_err(to_pyvalue_err)?;
            let active = inner
                .active_orders(&auth, market_index)
                .await
                .map_err(to_pyruntime_err)?;
            let mut found = active.iter().find(|o| matches(o)).cloned();

            if found.is_none() {
                let inactive = inner
                    .inactive_orders(&auth, market_index, None, max_inactive_pages.max(1))
                    .await
                    .map_err(to_pyruntime_err)?;
                // Most recent first: the venue returns inactive orders newest first.
                found = inactive.into_iter().find(|o| matches(o));
            }

            let report = found.and_then(|o| inner.parse_order(&o, account_id));
            Python::attach(|py| match report {
                Some(r) => Py::new(py, r).map(Py::into_any),
                None => Ok(py.None()),
            })
        })
    }

    /// Requests account fills (trades) as fill reports, newest first.
    #[pyo3(name = "request_fill_reports", signature = (
        account_id,
        instrument_id = None,
        start = None,
        end = None,
        max_pages = 20,
    ))]
    fn py_request_fill_reports<'py>(
        &self,
        py: Python<'py>,
        account_id: AccountId,
        instrument_id: Option<InstrumentId>,
        start: Option<u64>,
        end: Option<u64>,
        max_pages: usize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let credential = inner.credential().map_err(to_pyvalue_err)?.clone();
            let auth = inner.auth_token().map_err(to_pyvalue_err)?;
            let market_id = match instrument_id {
                Some(id) => Some(inner.market_index(&id).map_err(to_pyvalue_err)?),
                None => None,
            };
            let registry = inner.client.market_registry();
            let ts_init = get_atomic_clock_realtime().get_time_ns();

            let mut reports: Vec<FillReport> = Vec::new();
            let mut seen_trades = AHashSet::new();
            // 由 HTTP 层统一处理 DESC 上界、纳秒窗口与完整分页，避免重启恢复漏掉新成交。
            let trades = inner
                .client
                .request_account_trades_window(
                    &auth,
                    credential.account_index(),
                    market_id,
                    start,
                    end,
                    max_pages,
                )
                .await
                .map_err(|e| to_pyruntime_err(scrub_auth(&e.to_string())))?;

            for trade in &trades {
                let Some(id) = registry.instrument_id(trade.market_id) else {
                    continue;
                };
                let Some(instrument) = inner.instruments.get(&id).map(|e| e.value().clone()) else {
                    continue;
                };
                match parse_ws_fill_report(
                    trade,
                    credential.account_index(),
                    &instrument,
                    account_id,
                    ts_init,
                ) {
                    Ok(Some(report)) => {
                        if end.is_some_and(|e| report.ts_event.as_u64() > e) {
                            continue;
                        }
                        if seen_trades.insert(report.trade_id) {
                            reports.push(report);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => log::warn!("Lighter fill parse failed: {e}"),
                }
            }

            Python::attach(|py| {
                let items = reports
                    .into_iter()
                    .map(|r| Py::new(py, r).map(Py::into_any))
                    .collect::<PyResult<Vec<_>>>()?;
                Ok(PyList::new(py, items)?.into_any().unbind())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::Symbol,
        instruments::CryptoPerpetual,
        types::{Currency, Money},
    };
    use rstest::rstest;

    use super::*;
    use crate::common::{
        consts::LIGHTER_VENUE,
        enums::{LighterOrderType, LighterTimeInForce},
    };

    fn btc_perp() -> InstrumentAny {
        let id = InstrumentId::new(Symbol::new("BTC-PERP"), *LIGHTER_VENUE);
        InstrumentAny::CryptoPerpetual(CryptoPerpetual::new(
            id,
            Symbol::new("BTC"),
            Currency::BTC(),
            Currency::USDC(),
            Currency::USDC(),
            false,
            1,
            5,
            Price::from("0.1"),
            Quantity::from("0.00001"),
            None,
            None,
            None,
            Some(Quantity::from("0.0002")),
            None,
            Some(Money::new(10.0, Currency::USDC())),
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

    fn request(order_type: OrderType, side: OrderSide) -> CreateOrderRequest {
        CreateOrderRequest {
            market_index: 1,
            client_order_index: 12_345,
            order_side: side,
            order_type,
            quantity: Quantity::from("0.01000"),
            time_in_force: TimeInForce::Gtc,
            price: Some(Price::from("60000.0")),
            trigger_price: None,
            reduce_only: false,
            post_only: false,
            expire_time: None,
            slippage_bps: 50,
        }
    }

    #[rstest]
    fn market_buy_uses_ioc_with_widened_cap() {
        let info =
            build_order_info(&btc_perp(), &request(OrderType::Market, OrderSide::Buy), 0).unwrap();
        assert_eq!(info.order_type, LighterOrderType::Market as u8);
        assert_eq!(
            info.time_in_force,
            LighterTimeInForce::ImmediateOrCancel as u8
        );
        assert_eq!(info.price, 603_000); // 60000.0 * 1.005 at 1 decimal
        assert_eq!(info.base_amount, 1_000);
        assert!(!info.is_ask);
        assert_eq!(info.order_expiry, 0);
    }

    #[rstest]
    fn market_sell_floors_cap_below_reference() {
        let info =
            build_order_info(&btc_perp(), &request(OrderType::Market, OrderSide::Sell), 0).unwrap();
        assert_eq!(info.price, 597_000);
        assert!(info.is_ask);
    }

    #[rstest]
    fn limit_reduce_only_is_forwarded() {
        let mut req = request(OrderType::Limit, OrderSide::Sell);
        req.reduce_only = true;
        let info = build_order_info(&btc_perp(), &req, 1_000).unwrap();
        assert!(info.reduce_only);
        assert_eq!(info.price, 600_000);
        assert_eq!(info.time_in_force, LighterTimeInForce::GoodTillTime as u8);
        assert!(info.order_expiry > 1_000);
    }

    #[rstest]
    fn post_only_limit_maps_to_post_only_tif() {
        let mut req = request(OrderType::Limit, OrderSide::Buy);
        req.post_only = true;
        let info = build_order_info(&btc_perp(), &req, 0).unwrap();
        assert_eq!(info.time_in_force, LighterTimeInForce::PostOnly as u8);
    }

    #[rstest]
    fn market_without_reference_price_fails() {
        let mut req = request(OrderType::Market, OrderSide::Buy);
        req.price = None;
        assert!(build_order_info(&btc_perp(), &req, 0).is_err());
    }

    #[rstest]
    fn below_min_quantity_fails() {
        let mut req = request(OrderType::Limit, OrderSide::Buy);
        req.quantity = Quantity::from("0.00010");
        let err = build_order_info(&btc_perp(), &req, 0).unwrap_err();
        assert!(err.to_string().contains("min_base_amount"));
    }

    #[rstest]
    fn below_min_notional_fails() {
        let mut req = request(OrderType::Limit, OrderSide::Buy);
        req.quantity = Quantity::from("0.00020");
        req.price = Some(Price::from("100.0"));
        let err = build_order_info(&btc_perp(), &req, 0).unwrap_err();
        assert!(err.to_string().contains("min_quote_amount"));
    }

    #[rstest]
    fn client_order_index_out_of_range_fails() {
        let mut req = request(OrderType::Limit, OrderSide::Buy);
        req.client_order_index = i64::from(i32::MAX) + 1;
        assert!(build_order_info(&btc_perp(), &req, 0).is_err());
    }

    #[rstest]
    fn fok_is_rejected() {
        let mut req = request(OrderType::Limit, OrderSide::Buy);
        req.time_in_force = TimeInForce::Fok;
        assert!(build_order_info(&btc_perp(), &req, 0).is_err());
    }

    #[rstest]
    #[case(true, LIGHTER_NAUTILUS_INTEGRATOR_ACCOUNT_INDEX)]
    #[case(false, 0)]
    fn order_attributes_follow_integrator_flag(#[case] enabled: bool, #[case] expected: u64) {
        let attrs = order_attributes(enabled);
        assert_eq!(attrs.integrator_account_index, expected);
        assert_eq!(attrs.integrator_taker_fee, 0);
        assert_eq!(attrs.integrator_maker_fee, 0);
        assert_eq!(attrs.is_empty(), !enabled);
    }

    #[rstest]
    fn definite_rejection_classification() {
        assert!(!is_definite_rejection(&LighterHttpError::RateLimit(
            "rate limited".to_string()
        )));
        for status in [405, 408, 429] {
            assert!(!is_definite_rejection(&LighterHttpError::Http {
                status,
                body: String::new()
            }));
        }
        assert!(is_definite_rejection(&LighterHttpError::Venue {
            code: 21_702,
            message: "invalid price".to_string(),
        }));
        assert!(is_definite_rejection(&LighterHttpError::Http {
            status: 400,
            body: String::new(),
        }));
        assert!(!is_definite_rejection(&LighterHttpError::Http {
            status: 502,
            body: String::new(),
        }));
        assert!(!is_definite_rejection(&LighterHttpError::Network(
            "timeout".to_string()
        )));
    }

    #[rstest]
    fn between_timestamps_formats_seconds() {
        let now = UnixNanos::from(3_000_000_000_u64);
        assert_eq!(between_timestamps(None, None, now), None);
        assert_eq!(
            between_timestamps(Some(UnixNanos::from(1_500_000_000_u64)), None, now),
            Some("1-3".to_string())
        );
    }

    #[rstest]
    fn new_client_without_credentials_is_public_only() {
        // 即使进程带有其他账户环境变量或无效显式私钥，公开客户端也不解析凭证。
        let client = PyLighterHttpClient::new(
            LighterEnvironment::Testnet,
            Some("http://127.0.0.1:9".to_string()),
            5,
            None,
            Some("not-a-private-key".to_string()),
            Some(42),
            Some(4),
            false,
            None,
            false,
        )
        .unwrap();
        assert!(client.inner.credential.is_none());
        client.add_instrument(btc_perp());
        assert!(client.inner.instruments.contains_key(&btc_perp().id()));
        assert_eq!(client.get_market_index(&btc_perp().id()), None);
    }

    #[rstest]
    fn new_client_with_test_credential_signs_create_order() {
        // Offline fixture key (same as config.rs tests); never a real credential.
        let private_key =
            "0b8e0f63c24d8baacd9d29ad4e9a4b73c4a8d2bb8b16dc4fa9d7c2e1d3a8b1f0e8d3a4c5b6e7f001"
                .to_string();
        let client = PyLighterHttpClient::new(
            LighterEnvironment::Testnet,
            Some("http://127.0.0.1:9".to_string()),
            5,
            None,
            Some(private_key),
            Some(12_345),
            Some(5),
            true,
            None,
            true,
        )
        .unwrap();
        let credential = client.inner.credential().unwrap().clone();
        assert_eq!(credential.account_index(), 12_345);

        let order =
            build_order_info(&btc_perp(), &request(OrderType::Limit, OrderSide::Buy), 0).unwrap();
        let tx = CreateOrderTxInfo {
            context: TxContext {
                account_index: credential.account_index(),
                api_key_index: credential.api_key_index(),
                nonce: 7,
                expired_at: 1_000,
            },
            order,
            attributes: order_attributes(true),
        };
        let signed = sign_tx(
            &tx,
            lighter_chain_id(LighterEnvironment::Testnet),
            &credential.private_key().unwrap(),
            fresh_k(),
        );
        let json: serde_json::Value =
            serde_json::from_str(&TxInfoJson::create_order(&tx, &signed)).unwrap();
        assert_eq!(json["ClientOrderIndex"], 12_345);
        assert_eq!(json["Nonce"], 7);
        assert_eq!(json["MarketIndex"], 1);
    }
}
