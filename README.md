# algorover-nt

The modified trading engine used by [AlgoRover](https://algorover.ai), based on
[NautilusTrader](https://github.com/nautechsystems/nautilus_trader) `v1.231.0`.

> This is an independent project. It is not affiliated with, endorsed by, or supported by
> Nautech Systems Pty Ltd or the official NautilusTrader project. NautilusTrader is a registered
> trademark of Nautech Systems Pty Ltd.

If you are looking for NautilusTrader itself, use the official repository and its packages.

## What is different

- Adapters upstream does not have at this version: Alpaca, Aster, Bitget, Bithumb, Coinbase international
  perpetuals, Gate.io, HTX, Kalshi perpetuals, Longbridge and Upbit, plus a Python runtime adapter for Lighter.
- Fixes to order and position reconciliation, bar backtests across several markets, networking, and existing
  adapters such as dYdX, Deribit, OKX and Hyperliquid.

[MODIFICATIONS.md](MODIFICATIONS.md) lists the changes. This repository has its own history and does not contain
upstream's commits; for the complete difference, compare it with upstream's `v1.231.0` source.

An adapter being present here does not mean it has been proven in live trading. Several have been checked only
against a demo environment, or only by unit tests.

## Versions

A tag `algorover-v<version>` holds the source of the AlgoRover build with that package version. `main` may be
ahead of the newest build.

This code stays on the NautilusTrader 1.x line. Upstream's development has moved to version 2.

## Building

Requirements: Python 3.12 or newer, Rust 1.97.1 or newer, uv 0.11.18 or newer, Clang, and the Python development
headers.

```bash
BUILD_MODE=release uv build --wheel --python 3.12
```

The wheel is written to `dist/`. It installs the Python package `nautilus_trader`, so it replaces an official
NautilusTrader installation in the same environment; use a separate virtual environment. No packages are
published to PyPI or crates.io from this repository.

Documents under `docs/` are upstream's and describe the official project.

## Issues and contributions

Report problems with this code here, not to the NautilusTrader project. The repository is exported from
AlgoRover's internal repository, so pull requests cannot be merged directly; please open an issue. Changes that
are useful to every NautilusTrader user belong upstream.

## Disclaimer

Nothing here is investment advice. Automated trading can lose all of the capital you commit. The software comes
without warranty; see the license.

## License

[GNU Lesser General Public License v3.0 or later](LICENSE), the license of NautilusTrader. Copyright in the
original work belongs to Nautech Systems Pty Ltd and its contributors.
