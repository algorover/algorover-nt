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

//! Order types and builders for dYdX v4.
//!
//! This module provides order construction utilities for placing orders on dYdX v4.
//! dYdX supports two order lifetime types:
//!
//! - **Short-term orders**: Expire by block height (max 40 blocks).
//! - **Long-term orders**: Expire by timestamp.
//!
//! See [dYdX order types](https://docs.dydx.xyz/concepts/trading/orders).

#[cfg(test)]
use chrono::Duration;
use chrono::{DateTime, Utc};
use nautilus_model::enums::OrderType;
use rust_decimal::{Decimal, prelude::ToPrimitive};

use crate::proto::dydxprotocol::{
    clob::{
        Order, OrderId,
        order::{
            ConditionType, GoodTilOneof, Side as OrderSide, TimeInForce as OrderTimeInForce,
        },
    },
    subaccounts::SubaccountId,
};

/// Maximum short-term order lifetime in blocks.
///
/// See also [short-term vs long-term orders](https://docs.dydx.xyz/concepts/trading/orders).
pub const SHORT_TERM_ORDER_MAXIMUM_LIFETIME: u32 = 40;

/// Default slippage (5%) applied to oracle price for market order pay-through price.
///
/// Market orders are submitted as IOC limits, so unfilled slippage is not consumed.
/// The buffer sets the worst-case bound to guarantee fills in volatile conditions.
// Decimal::new(5, 2) = 0.05
pub const DEFAULT_MARKET_ORDER_SLIPPAGE: Decimal = Decimal::from_parts(5, 0, 0, false, 2);

/// Value used to identify the Rust client in order metadata.
pub const DEFAULT_RUST_CLIENT_METADATA: u32 = 4;

/// Order [expiration types](https://docs.dydx.xyz/concepts/trading/orders#comparison).
#[derive(Clone, Debug)]
pub enum OrderGoodUntil {
    /// Block expiration is used for short-term orders.
    /// The order expires after the specified block height.
    Block(u32),
    /// Time expiration is used for long-term orders.
    /// The order expires at the specified timestamp.
    Time(DateTime<Utc>),
}

/// Order flags indicating order lifetime and execution type.
///
/// See <https://docs.dydx.xyz/concepts/trading/orders#short-term-vs-long-term> for details
/// on short-term vs long-term (stateful) orders.
#[derive(Clone, Debug)]
pub enum OrderFlags {
    /// Short-term order (expires by block height).
    ShortTerm,
    /// Long-term order (expires by timestamp).
    LongTerm,
    /// Conditional order (triggered by trigger price).
    ///
    /// Conditional orders include Stop Market, Stop Limit, Take Profit Market, and Take Profit Limit.
    /// See <https://docs.dydx.xyz/concepts/trading/orders#types> for details.
    Conditional,
}

/// Market parameters required for price and size quantizations.
///
/// These quantizations are required for `Order` placement.
/// See also [dYdX trading concepts](https://docs.dydx.xyz/concepts/trading/orders).
#[derive(Clone, Debug)]
pub struct OrderMarketParams {
    /// Atomic resolution.
    pub atomic_resolution: i32,
    /// CLOB pair ID.
    pub clob_pair_id: u32,
    /// Oracle price.
    pub oracle_price: Option<Decimal>,
    /// Quantum conversion exponent.
    pub quantum_conversion_exponent: i32,
    /// Step base quantums.
    pub step_base_quantums: u64,
    /// Subticks per tick.
    pub subticks_per_tick: u32,
}

impl OrderMarketParams {
    /// Convert price into subticks.
    ///
    /// # Errors
    ///
    /// Returns an error if conversion fails.
    pub fn quantize_price(&self, price: Decimal) -> Result<u64, anyhow::Error> {
        const QUOTE_QUANTUMS_ATOMIC_RESOLUTION: i32 = -6;
        let exponent = -(self.atomic_resolution
            - self.quantum_conversion_exponent
            - QUOTE_QUANTUMS_ATOMIC_RESOLUTION);

        // When exponent is negative, we multiply by 10^|exponent|
        // When exponent is positive, we divide by 10^exponent (multiply by 10^-exponent)
        let factor = if exponent < 0 {
            Decimal::from(10_i64.pow(exponent.unsigned_abs()))
        } else {
            Decimal::new(1, exponent.unsigned_abs())
        };

        let raw_subticks = price * factor;
        let subticks_per_tick = Decimal::from(self.subticks_per_tick);
        let quantums = Self::quantize(&raw_subticks, &subticks_per_tick);
        let result = quantums.max(subticks_per_tick);

        result
            .to_u64()
            .ok_or_else(|| anyhow::anyhow!("Failed to convert price to u64"))
    }

    /// Convert decimal into quantums.
    ///
    /// The quantity must be a positive multiple of the market step size. It is never
    /// rounded: a venue order of another size than the local order leaves the local
    /// order open after the venue has filled it (EP-498: 33 XRP was sent as 30).
    ///
    /// # Errors
    ///
    /// Returns an error if the quantity is not a positive multiple of the step size,
    /// or if conversion fails.
    pub fn quantize_quantity(&self, quantity: Decimal) -> Result<u64, anyhow::Error> {
        // When atomic_resolution is negative, we multiply by 10^|atomic_resolution|
        // When atomic_resolution is positive, we divide by 10^atomic_resolution
        let factor = if self.atomic_resolution < 0 {
            Decimal::from(10_i64.pow(self.atomic_resolution.unsigned_abs()))
        } else {
            Decimal::new(1, self.atomic_resolution.unsigned_abs())
        };

        let raw_quantums = quantity * factor;
        let step_base_quantums = Decimal::from(self.step_base_quantums);
        if raw_quantums < step_base_quantums || !(raw_quantums % step_base_quantums).is_zero() {
            anyhow::bail!(
                "quantity {quantity} is not a multiple of the market step size {}",
                (step_base_quantums / factor).normalize()
            );
        }

        raw_quantums
            .to_u64()
            .ok_or_else(|| anyhow::anyhow!("Failed to convert quantity to u64"))
    }

    /// A `round`-like function that quantizes a `value` to the `fraction`.
    fn quantize(value: &Decimal, fraction: &Decimal) -> Decimal {
        (value / fraction).round() * fraction
    }

    /// Compute worst-case subticks for a market order using oracle price + slippage.
    ///
    /// # Errors
    ///
    /// Returns an error if oracle price is not available or conversion fails.
    pub fn market_order_subticks(&self, side: OrderSide) -> Result<u64, anyhow::Error> {
        let oracle = self
            .oracle_price
            .ok_or_else(|| anyhow::anyhow!("Oracle price required for market orders"))?;
        let worst_price = match side {
            OrderSide::Buy => oracle * (Decimal::ONE + DEFAULT_MARKET_ORDER_SLIPPAGE),
            OrderSide::Sell => oracle * (Decimal::ONE - DEFAULT_MARKET_ORDER_SLIPPAGE),
            _ => oracle,
        };
        self.quantize_price(worst_price)
    }

    /// Get orderbook pair id.
    #[must_use]
    pub fn clob_pair_id(&self) -> u32 {
        self.clob_pair_id
    }
}

/// [`Order`] builder.
///
/// Note that the price input to the `OrderBuilder` is in the "common" units of the perpetual/currency,
/// not the quantized/atomic value.
///
/// Two main classes of orders in dYdX from persistence perspective are
/// [short-term and long-term (stateful) orders](https://docs.dydx.xyz/concepts/trading/orders#short-term-vs-long-term).
///
/// For different types of orders see also [Stop-Limit Versus Stop-Loss](https://dydx.exchange/crypto-learning/stop-limit-versus-stop-loss)
/// and [dYdX order types](https://docs.dydx.xyz/concepts/trading/orders).
#[derive(Clone, Debug)]
pub struct OrderBuilder {
    market_params: OrderMarketParams,
    subaccount_owner: String,
    subaccount_number: u32,
    client_id: u32,
    /// Client metadata for bidirectional ClientOrderId encoding.
    /// Used to store identity bits (trader/strategy/count) for deterministic decoding.
    client_metadata: u32,
    flags: OrderFlags,
    side: Option<OrderSide>,
    order_type: Option<OrderType>,
    size: Option<Decimal>,
    price: Option<Decimal>,
    time_in_force: Option<OrderTimeInForce>,
    reduce_only: Option<bool>,
    until: Option<OrderGoodUntil>,
    trigger_price: Option<Decimal>,
    condition_type: Option<ConditionType>,
}

impl OrderBuilder {
    /// Create a new [`Order`] builder.
    ///
    /// # Arguments
    ///
    /// * `market_params` - Market parameters for price/quantity quantization
    /// * `subaccount_owner` - The wallet address that owns the subaccount
    /// * `subaccount_number` - The subaccount number (usually 0)
    /// * `client_id` - The primary client order ID (u32)
    /// * `client_metadata` - Metadata for bidirectional ClientOrderId encoding
    #[must_use]
    pub fn new(
        market_params: OrderMarketParams,
        subaccount_owner: String,
        subaccount_number: u32,
        client_id: u32,
        client_metadata: u32,
    ) -> Self {
        Self {
            market_params,
            subaccount_owner,
            subaccount_number,
            client_id,
            client_metadata,
            flags: OrderFlags::ShortTerm,
            side: Some(OrderSide::Buy),
            order_type: Some(OrderType::Market),
            size: None,
            price: None,
            time_in_force: None,
            reduce_only: None,
            until: None,
            trigger_price: None,
            condition_type: None,
        }
    }

    /// Set as Market order.
    ///
    /// An instruction to immediately buy or sell an asset at the best available price when the order is placed.
    /// dYdX implements market orders as IOC limit orders with a slippage-adjusted worst-case price.
    #[must_use]
    pub fn market(mut self, side: OrderSide, size: Decimal) -> Self {
        self.order_type = Some(OrderType::Market);
        self.side = Some(side);
        self.size = Some(size);
        self.time_in_force = Some(OrderTimeInForce::Ioc);
        self
    }

    /// Set as Limit order.
    ///
    /// With a limit order, a trader specifies the price at which they're willing to buy or sell an asset.
    /// Unlike market orders, limit orders don't go into effect until the market price hits a trader's "limit price."
    #[must_use]
    pub fn limit(mut self, side: OrderSide, price: Decimal, size: Decimal) -> Self {
        self.order_type = Some(OrderType::Limit);
        self.price = Some(price);
        self.side = Some(side);
        self.size = Some(size);
        self
    }

    /// Set as Stop Limit order.
    ///
    /// Stop-limit orders use a stop `trigger_price` and a limit `price` to give investors greater control over their trades.
    #[must_use]
    pub fn stop_limit(
        mut self,
        side: OrderSide,
        price: Decimal,
        trigger_price: Decimal,
        size: Decimal,
    ) -> Self {
        self.order_type = Some(OrderType::StopLimit);
        self.price = Some(price);
        self.trigger_price = Some(trigger_price);
        self.side = Some(side);
        self.size = Some(size);
        self.condition_type = Some(ConditionType::StopLoss);
        self.conditional()
    }

    /// Set as Stop Market order.
    ///
    /// When using a stop order, the trader sets a `trigger_price` to trigger a buy or sell order on their exchange.
    #[must_use]
    pub fn stop_market(mut self, side: OrderSide, trigger_price: Decimal, size: Decimal) -> Self {
        self.order_type = Some(OrderType::StopMarket);
        self.trigger_price = Some(trigger_price);
        self.side = Some(side);
        self.size = Some(size);
        self.condition_type = Some(ConditionType::StopLoss);
        self.conditional()
    }

    /// Set as Take Profit Limit order.
    ///
    /// The order enters in force if the price reaches `trigger_price` and is executed at `price` after that.
    #[must_use]
    pub fn take_profit_limit(
        mut self,
        side: OrderSide,
        price: Decimal,
        trigger_price: Decimal,
        size: Decimal,
    ) -> Self {
        self.order_type = Some(OrderType::LimitIfTouched);
        self.price = Some(price);
        self.trigger_price = Some(trigger_price);
        self.side = Some(side);
        self.size = Some(size);
        self.condition_type = Some(ConditionType::TakeProfit);
        self.conditional()
    }

    /// Set as Take Profit Market order.
    ///
    /// The order enters in force if the price reaches `trigger_price` and converts to an ordinary market order.
    #[must_use]
    pub fn take_profit_market(
        mut self,
        side: OrderSide,
        trigger_price: Decimal,
        size: Decimal,
    ) -> Self {
        self.order_type = Some(OrderType::MarketIfTouched);
        self.trigger_price = Some(trigger_price);
        self.side = Some(side);
        self.size = Some(size);
        self.condition_type = Some(ConditionType::TakeProfit);
        self.conditional()
    }

    /// Set order as a long-term order.
    #[must_use]
    pub fn long_term(mut self) -> Self {
        self.flags = OrderFlags::LongTerm;
        self
    }

    /// Set order as a short-term order.
    #[must_use]
    pub fn short_term(mut self) -> Self {
        self.flags = OrderFlags::ShortTerm;
        self
    }

    /// Set order as a conditional order, triggered using `trigger_price`.
    #[must_use]
    pub fn conditional(mut self) -> Self {
        self.flags = OrderFlags::Conditional;
        self
    }

    /// Set the limit price for Limit orders.
    #[must_use]
    pub fn price(mut self, price: Decimal) -> Self {
        self.price = Some(price);
        self
    }

    /// Set position size.
    #[must_use]
    pub fn size(mut self, size: Decimal) -> Self {
        self.size = Some(size);
        self
    }

    /// Set [time execution options](https://docs.dydx.xyz/types/time_in_force#time-in-force).
    #[must_use]
    pub fn time_in_force(mut self, tif: OrderTimeInForce) -> Self {
        self.time_in_force = Some(tif);
        self
    }

    /// Set an order as [reduce-only](https://docs.dydx.xyz/concepts/trading/orders#types).
    #[must_use]
    pub fn reduce_only(mut self, reduce: bool) -> Self {
        self.reduce_only = Some(reduce);
        self
    }

    /// Set order's expiration.
    #[must_use]
    pub fn until(mut self, gtof: OrderGoodUntil) -> Self {
        self.until = Some(gtof);
        self
    }

    /// Build the order.
    ///
    /// # Errors
    ///
    /// Returns an error if the order parameters are invalid.
    pub fn build(self) -> Result<Order, anyhow::Error> {
        let side = self
            .side
            .ok_or_else(|| anyhow::anyhow!("Order side not set"))?;
        let size = self
            .size
            .ok_or_else(|| anyhow::anyhow!("Order size not set"))?;

        // Quantize size
        let quantums = self.market_params.quantize_quantity(size)?;

        // Build order ID
        let order_id = Some(OrderId {
            subaccount_id: Some(SubaccountId {
                owner: self.subaccount_owner.clone(),
                number: self.subaccount_number,
            }),
            client_id: self.client_id,
            order_flags: match self.flags {
                OrderFlags::ShortTerm => 0,
                OrderFlags::LongTerm => 64,
                OrderFlags::Conditional => 32,
            },
            clob_pair_id: self.market_params.clob_pair_id,
        });

        // Set good til oneof - required for all orders
        let until = self
            .until
            .ok_or_else(|| anyhow::anyhow!("Order expiration (until) not set"))?;

        let good_til_oneof = match until {
            OrderGoodUntil::Block(height) => Some(GoodTilOneof::GoodTilBlock(height)),
            OrderGoodUntil::Time(time) => {
                Some(GoodTilOneof::GoodTilBlockTime(time.timestamp().try_into()?))
            }
        };

        // Quantize price: use explicit price if set, otherwise compute worst-case for market orders
        let subticks = if let Some(price) = self.price {
            self.market_params.quantize_price(price)?
        } else if matches!(
            self.order_type,
            Some(OrderType::Market | OrderType::StopMarket | OrderType::MarketIfTouched)
        ) {
            let side = self
                .side
                .ok_or_else(|| anyhow::anyhow!("Order side not set"))?;
            self.market_params.market_order_subticks(side)?
        } else {
            0
        };

        Ok(Order {
            order_id,
            side: side as i32,
            quantums,
            subticks,
            good_til_oneof,
            time_in_force: self.time_in_force.map_or(0, |tif| tif as i32),
            reduce_only: self.reduce_only.unwrap_or(false),
            client_metadata: self.client_metadata,
            condition_type: self.condition_type.map_or(0, |ct| ct as i32),
            conditional_order_trigger_subticks: self
                .trigger_price
                .map(|tp| self.market_params.quantize_price(tp))
                .transpose()?
                .unwrap_or(0),
            twap_parameters: None,
            builder_code_parameters: None,
            // 默认不为订单指定路由归因地址；空字符串不会写入 protobuf 消息。
            order_router_address: String::new(),
        })
    }
}

impl Default for OrderBuilder {
    fn default() -> Self {
        Self {
            market_params: OrderMarketParams {
                atomic_resolution: -10,
                clob_pair_id: 0,
                oracle_price: Some(Decimal::from(50_000)),
                quantum_conversion_exponent: -9,
                step_base_quantums: 1_000_000,
                subticks_per_tick: 100_000,
            },
            subaccount_owner: String::new(),
            subaccount_number: 0,
            client_id: 0,
            client_metadata: DEFAULT_RUST_CLIENT_METADATA,
            flags: OrderFlags::ShortTerm,
            side: Some(OrderSide::Buy),
            order_type: Some(OrderType::Market),
            size: None,
            price: None,
            time_in_force: None,
            reduce_only: None,
            until: None,
            trigger_price: None,
            condition_type: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::proto::cosmos_sdk_proto::prost::{
        Message,
        encoding::{DecodeContext, decode_key, skip_field},
    };
    use rstest::rstest;
    use rust_decimal_macros::dec;

    use super::*;

    fn sample_market_params() -> OrderMarketParams {
        OrderMarketParams {
            atomic_resolution: -10,
            clob_pair_id: 0,
            oracle_price: Some(dec!(50000)),
            quantum_conversion_exponent: -9,
            step_base_quantums: 1_000_000,
            subticks_per_tick: 100_000,
        }
    }

    // 逐字段解析顶层 protobuf，避免误把嵌套消息或字段值中的字节当成字段编号。
    fn has_order_router_field(encoded: &[u8]) -> bool {
        let mut remaining = encoded;
        while !remaining.is_empty() {
            let (tag, wire_type) = decode_key(&mut remaining).unwrap();
            if tag == 14 {
                return true;
            }
            skip_field(wire_type, tag, &mut remaining, DecodeContext::default()).unwrap();
        }
        false
    }

    #[rstest]
    #[case(OrderType::Market)]
    #[case(OrderType::Limit)]
    #[case(OrderType::StopLimit)]
    fn test_order_has_no_router_attribution(#[case] order_type: OrderType) {
        let builder = OrderBuilder::new(
            sample_market_params(),
            "dydx1test".to_string(),
            0,
            1,
            DEFAULT_RUST_CLIENT_METADATA,
        );
        let builder = match order_type {
            OrderType::Market => builder.market(OrderSide::Buy, dec!(0.01)),
            OrderType::Limit => builder.limit(OrderSide::Buy, dec!(49000), dec!(0.01)),
            OrderType::StopLimit => {
                builder.stop_limit(OrderSide::Sell, dec!(48000), dec!(49000), dec!(0.01))
            }
            _ => unreachable!(),
        };
        let mut order = builder.until(OrderGoodUntil::Block(100)).build().unwrap();

        assert!(order.order_router_address.is_empty());
        assert!(!has_order_router_field(&order.encode_to_vec()));

        // 正向对照确保测试能识别序列化后的非空路由字段。
        order.order_router_address = "dydx1example".to_string();
        assert!(has_order_router_field(&order.encode_to_vec()));
    }

    #[rstest]
    fn test_market_params_quantize_price() {
        let market = sample_market_params();
        let price = dec!(50000);
        let subticks = market.quantize_price(price).unwrap();
        // Expected: 50000 * 10^(-(-10) - (-9) - (-6)) = 50000 * 10^5 = 5_000_000_000
        // Rounded to subticks_per_tick (100_000)
        assert_eq!(subticks, 5_000_000_000);
    }

    #[rstest]
    fn test_market_params_quantize_quantity() {
        let market = sample_market_params();
        let quantity = dec!(0.01);
        let quantums = market.quantize_quantity(quantity).unwrap();
        // Expected: 0.01 * 10^10 = 100_000_000
        // Rounded to step_base_quantums (1_000_000)
        assert_eq!(quantums, 100_000_000);
    }

    #[rstest]
    fn test_testnet_btc_step_matches_order_quantums() {
        // 2026-10-30 读取 https://indexer.v4testnet.dydx.exchange/v4/perpetualMarkets 的 BTC-USD：
        // stepSize=0.0001、atomicResolution=-10、stepBaseQuantums=1000000。
        // 这些字段必须一致，否则策略按 stepSize 向下取整后，原生下单会再次改写数量。
        let market = OrderMarketParams {
            atomic_resolution: -10,
            clob_pair_id: 0,
            oracle_price: Some(dec!(50000)),
            quantum_conversion_exponent: -9,
            step_base_quantums: 1_000_000,
            subticks_per_tick: 100_000,
        };
        let api_step = dec!(0.0001);
        assert_eq!(Decimal::from(market.step_base_quantums) / dec!(10000000000), api_step);
        for (strategy_quantity, expected_quantums) in [
            (dec!(0.0001), 1_000_000),
            (dec!(0.0012), 12_000_000),
            (dec!(0.0023), 23_000_000),
            (dec!(2.34), 23_400_000_000),
        ] {
            assert_eq!(market.quantize_quantity(strategy_quantity).unwrap(), expected_quantums);
            // 市价只减仓单实际构出的 protobuf 数量也必须保持策略计划值。
            let order = OrderBuilder::new(
                market.clone(),
                "dydx1test".to_string(),
                0,
                1,
                DEFAULT_RUST_CLIENT_METADATA,
            )
            .market(OrderSide::Sell, strategy_quantity)
            .reduce_only(true)
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();
            assert_eq!(order.quantums, expected_quantums);
            assert!(order.reduce_only);
        }
    }

    #[rstest]
    fn test_quantize_price_rounding_up() {
        let market = sample_market_params();
        // Price slightly above 50000 should round to next tick
        let price = dec!(50000.6);
        let subticks = market.quantize_price(price).unwrap();
        assert_eq!(subticks, 5_000_100_000);
    }

    #[rstest]
    fn test_quantize_price_rounding_down() {
        let market = sample_market_params();
        // Price slightly below 50000 should round down
        let price = dec!(49999.4);
        let subticks = market.quantize_price(price).unwrap();
        assert_eq!(subticks, 4_999_900_000);
    }

    #[rstest]
    fn test_quantize_quantity_rounding_up() {
        let market = sample_market_params();
        // Quantity with 0.5 or more above quantum should round up
        let quantity = dec!(0.0105); // 105 quantums, rounds to 105
        let quantums = market.quantize_quantity(quantity).unwrap();
        assert_eq!(quantums, 105_000_000);
    }

    #[rstest]
    fn test_quantize_quantity_rounding_down() {
        let market = sample_market_params();
        // Quantity with less than 0.5 above quantum should round down
        let quantity = dec!(0.0104); // 104 quantums, rounds to 104
        let quantums = market.quantize_quantity(quantity).unwrap();
        assert_eq!(quantums, 104_000_000);
    }

    #[rstest]
    fn test_quantize_price_minimum_tick() {
        let market = sample_market_params();
        // Very small price should round to minimum (subticks_per_tick)
        let price = dec!(0.001);
        let subticks = market.quantize_price(price).unwrap();
        assert_eq!(subticks, market.subticks_per_tick as u64);
    }

    #[rstest]
    fn test_quantize_quantity_below_step_is_rejected() {
        let market = sample_market_params();
        // Below one step is refused, not raised to the minimum step
        let error = market.quantize_quantity(dec!(0.00000001)).unwrap_err();
        assert!(error.to_string().contains("step size 0.0001"), "{error}");
    }

    // 2026-11-18 读取 https://indexer.dydx.trade/v4/perpetualMarkets 的 XRP-USD：
    // stepSize=10、atomicResolution=-5、stepBaseQuantums=1000000（EP-498）。
    fn xrp_market_params() -> OrderMarketParams {
        OrderMarketParams {
            atomic_resolution: -5,
            clob_pair_id: 4,
            oracle_price: Some(dec!(0.95)),
            quantum_conversion_exponent: -9,
            step_base_quantums: 1_000_000,
            subticks_per_tick: 1_000_000,
        }
    }

    #[rstest]
    #[case(dec!(10), 1_000_000)]
    #[case(dec!(30), 3_000_000)]
    #[case(dec!(1230), 123_000_000)]
    fn test_quantize_quantity_keeps_step_multiples(
        #[case] quantity: Decimal,
        #[case] expected: u64,
    ) {
        assert_eq!(
            xrp_market_params().quantize_quantity(quantity).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case(dec!(33))] // was sent as 30
    #[case(dec!(36))] // was sent as 40
    #[case(dec!(7))] // was sent as 10
    #[case(dec!(30.5))]
    fn test_quantize_quantity_rejects_off_step(#[case] quantity: Decimal) {
        let error = xrp_market_params().quantize_quantity(quantity).unwrap_err();
        assert!(error.to_string().contains("step size 10"), "{error}");
    }

    #[rstest]
    fn test_order_builder_rejects_off_step_market_order() {
        let result = OrderBuilder::new(
            xrp_market_params(),
            "dydx1test".to_string(),
            0,
            1,
            DEFAULT_RUST_CLIENT_METADATA,
        )
        .market(OrderSide::Sell, dec!(33))
        .until(OrderGoodUntil::Block(100))
        .build();
        assert!(result.is_err());
    }

    #[rstest]
    fn test_quantize_price_large_values() {
        let market = sample_market_params();
        // Test large price values don't overflow
        let price = dec!(100000);
        let subticks = market.quantize_price(price).unwrap();
        assert_eq!(subticks, 10_000_000_000);
    }

    #[rstest]
    fn test_quantize_quantity_large_values() {
        let market = sample_market_params();
        // Test large quantity values don't overflow
        let quantity = dec!(10);
        let quantums = market.quantize_quantity(quantity).unwrap();
        assert_eq!(quantums, 100_000_000_000);
    }

    #[rstest]
    fn test_order_builder_market_buy() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            1,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .market(OrderSide::Buy, dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.side, OrderSide::Buy as i32);
        assert_eq!(order.quantums, 100_000_000); // 0.01 BTC quantized
        assert_eq!(order.subticks, 5_250_000_000); // 50000 * 1.05 = 52500 worst-case buy price
        assert_eq!(order.time_in_force, OrderTimeInForce::Ioc as i32);
        assert!(!order.reduce_only);
        assert_eq!(order.client_metadata, DEFAULT_RUST_CLIENT_METADATA);
    }

    #[rstest]
    fn test_order_builder_market_sell() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            2,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .market(OrderSide::Sell, dec!(0.02))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.side, OrderSide::Sell as i32);
        assert_eq!(order.quantums, 200_000_000); // 0.02 BTC quantized
        assert_eq!(order.subticks, 4_750_000_000); // 50000 * 0.95 = 47500 worst-case sell price
        assert_eq!(order.time_in_force, OrderTimeInForce::Ioc as i32);
    }

    #[rstest]
    fn test_order_builder_market_no_oracle_price_error() {
        let mut market = sample_market_params();
        market.oracle_price = None;

        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            13,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let result = builder
            .market(OrderSide::Buy, dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build();

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Oracle price required")
        );
    }

    #[rstest]
    fn test_order_builder_limit_buy() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            3,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .limit(OrderSide::Buy, dec!(49000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.side, OrderSide::Buy as i32);
        assert_eq!(order.quantums, 100_000_000); // 0.01 BTC
        assert_eq!(order.subticks, 4_900_000_000); // 49000 price quantized
        assert!(!order.reduce_only);
    }

    #[rstest]
    fn test_order_builder_limit_sell() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            4,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .limit(OrderSide::Sell, dec!(51000), dec!(0.015))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.side, OrderSide::Sell as i32);
        assert_eq!(order.quantums, 150_000_000); // 0.015 BTC
        assert_eq!(order.subticks, 5_100_000_000); // 51000 price quantized
    }

    #[rstest]
    fn test_order_builder_limit_with_reduce_only() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            5,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .limit(OrderSide::Sell, dec!(50000), dec!(0.01))
            .reduce_only(true)
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert!(order.reduce_only);
    }

    #[rstest]
    fn test_order_builder_short_term_flag() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            6,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .short_term()
            .market(OrderSide::Buy, dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        // Short-term flag is 0
        assert_eq!(order.order_id.as_ref().unwrap().order_flags, 0);
    }

    #[rstest]
    fn test_order_builder_long_term_flag() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            7,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let now = Utc::now();
        let until = now + Duration::hours(1);

        let order = builder
            .long_term()
            .limit(OrderSide::Buy, dec!(50000), dec!(0.01))
            .until(OrderGoodUntil::Time(until))
            .build()
            .unwrap();

        // Long-term flag is 64
        assert_eq!(order.order_id.as_ref().unwrap().order_flags, 64);
    }

    #[rstest]
    fn test_order_builder_conditional_flag() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            8,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .stop_limit(OrderSide::Sell, dec!(48000), dec!(49000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        // Conditional flag is 32
        assert_eq!(order.order_id.as_ref().unwrap().order_flags, 32);
        assert_eq!(order.conditional_order_trigger_subticks, 4_900_000_000);
    }

    #[rstest]
    fn test_stop_limit_sets_condition_type() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            100,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .stop_limit(OrderSide::Sell, dec!(48000), dec!(49000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.condition_type, ConditionType::StopLoss as i32);
    }

    #[rstest]
    fn test_stop_market_sets_condition_type() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            101,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .stop_market(OrderSide::Sell, dec!(49000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.condition_type, ConditionType::StopLoss as i32);
    }

    #[rstest]
    fn test_take_profit_limit_sets_condition_type() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            102,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .take_profit_limit(OrderSide::Sell, dec!(52000), dec!(51000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.condition_type, ConditionType::TakeProfit as i32);
    }

    #[rstest]
    fn test_take_profit_market_sets_condition_type() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            103,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .take_profit_market(OrderSide::Sell, dec!(51000), dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.condition_type, ConditionType::TakeProfit as i32);
    }

    #[rstest]
    fn test_order_builder_missing_size_error() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            9,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let result = builder.until(OrderGoodUntil::Block(100)).build();

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("size"));
    }

    #[rstest]
    fn test_order_builder_missing_until_error() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            10,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let result = builder.market(OrderSide::Buy, dec!(0.01)).build();

        assert!(result.is_err());
    }

    #[rstest]
    fn test_order_builder_time_in_force() {
        let market = sample_market_params();
        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            11,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .limit(OrderSide::Buy, dec!(50000), dec!(0.01))
            .time_in_force(OrderTimeInForce::Ioc)
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.time_in_force, OrderTimeInForce::Ioc as i32);
    }

    #[rstest]
    fn test_order_builder_clob_pair_id() {
        let mut market = sample_market_params();
        market.clob_pair_id = 5;

        let builder = OrderBuilder::new(
            market,
            "dydx1test".to_string(),
            0,
            12,
            DEFAULT_RUST_CLIENT_METADATA,
        );

        let order = builder
            .market(OrderSide::Buy, dec!(0.01))
            .until(OrderGoodUntil::Block(100))
            .build()
            .unwrap();

        assert_eq!(order.order_id.as_ref().unwrap().clob_pair_id, 5);
    }
}
