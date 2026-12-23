# Modifications

This is a modified version of NautilusTrader `v1.231.0` (released 2 August 2026), changed by AlgoRover since
August 2026. The date of each published version is the date of its commit. This file summarises the changes; compare
with upstream's `v1.231.0` source for the complete difference.

## New adapters

| Venue | Python package | Rust crate | Scope |
| --- | --- | --- | --- |
| Alpaca | `adapters/alpaca` | | US equities and crypto spot |
| Aster | `adapters/aster` | | USDT perpetuals, mainnet |
| Bitget | `adapters/bitget` | `bitget` | Unified trading account |
| Bithumb | `adapters/bithumb` | | KRW spot |
| Coinbase international | `adapters/coinbase_intl` | | USDC linear perpetuals |
| Gate.io | `adapters/gateio` | `gateio` | USDT perpetuals |
| HTX | `adapters/htx` | | USDT perpetuals |
| Kalshi | `adapters/kalshi` | | Crypto perpetual futures; verified on the demo exchange only |
| Lighter | `adapters/lighter` | upstream's, extended | Python runtime adapter |
| Longbridge | `adapters/longbridge` | | Hong Kong and US stocks and ETFs; needs the `longbridge` SDK |
| Upbit | `adapters/upbit` | | KRW and USDT spot |

## Live execution engine

- Order reports are replayed oldest first at startup, so a closing fill is not applied before its opening fill.
- Filtered orders are removed before position alignment instead of after it.
- A position is aligned only at a positive price; without one, startup reconciliation fails and says why.
- An order the venue reports as filled for less than its quantity is closed for the remainder.
- For clients that deliver fills only through order reports, a final report's missing fill is inferred before the
  order is closed.
- The host can state which strategy owns each order and position before reconciliation.
- A failed report makes the mass status fail instead of being read as an empty account.

## Backtest engine

- A command sent to another market is held until that market's bar with the same timestamp has been processed.
  Before, it was matched against the previous bar.

## Core

- `Instrument.make_qty(round_down=True)` rounds to a multiple of the size increment, also for increments such as 10.
- Optional `StrategyConfig.client_order_id_prefix`.
- A strategy's logger is named by its full strategy ID.
- `TimeBarAggregator` accepts historical data that is not in time order.

## Networking

- The HTTP client uses fixed HTTP/2 flow-control windows.
- WebSocket stream clients can report whether their tasks have ended.
- `adapters/_urllib_proxy.py` supports proxies that are reached over TLS.

## Existing adapters

- **Upstream fixes**: a selection of adapter fixes made upstream after `v1.231.0` is included.
- **Broker attribution**: the broker IDs upstream hardcodes for Bybit and OKX, and the default builder address for
  Hyperliquid, are removed. They are optional settings, unset by default. dYdX orders carry no router address by
  default.
- **Binance Futures**: a rejected leverage setting no longer stops the client from connecting.
- **Deribit**: fills of the client's own orders are delivered and deduplicated; single-order queries, history
  recovery and linear futures position sizes are corrected.
- **dYdX**: quantities off the step size are refused instead of rounded; reduce-only market orders; USDC
  settlement; testnet recovery evidence.
- **OKX**: WebSocket connections use port 443; one-way reduce-only stops are sent as TP/SL orders.

## Build

- `rust-toolchain.toml` is removed; Rust 1.97.1 or newer is required. Cython is limited to the 3.2 series.
- `build.py` uses half of the CPU cores by default (`NAUTILUS_BUILD_JOBS`).
- Upstream's GitHub workflows and logo files are not included.
