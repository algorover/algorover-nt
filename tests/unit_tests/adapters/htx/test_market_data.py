import asyncio
import os
from pathlib import Path
import shutil
import socket
import tempfile
import time
import unittest
from decimal import Decimal

from nautilus_trader.adapters.htx.config import HtxDataClientConfig, HtxEnvironment, protocol
from nautilus_trader.adapters.htx.factories import HtxLiveDataClientFactory
from nautilus_trader.adapters.htx.providers import base_quantity, instrument, order_size
from nautilus_trader.adapters.htx.transport import Stream
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.data.messages import SubscribeMarkPrices, UnsubscribeMarkPrices
from nautilus_trader.model.identifiers import InstrumentId, TraderId
from nautilus_trader.model.objects import Quantity


# 官方 BTC 合约规格与 2026-11-24 返回的已收盘 K 线，保留测试使用的原字段。
BTC = {"instType": "PERP", "instId": "BTC-USDT-PERP", "baseCcy": "BTC", "quoteCcy": "USDT",
       "settleCcy": "USDT", "ctVal": "0.001", "ctMult": "1", "ctValCcy": "BTC", "tickSz": "0.1",
       "minSz": "1", "ctType": "linear", "ruleType": "normal", "lotSz": "1", "state": "live"}
BTC_V5 = {"business_type": "swap", "trade_partition": "USDT", "contract_status": 1,
          "support_margin_mode": "all", "symbol": "BTC", "contract_code": "BTC-USDT",
          "contract_size": "0.001", "price_tick": "0.1"}


def mark_client(mode):
    clock, cache = LiveClock(), Cache()
    bus = MessageBus(TraderId("HTX-001"), clock)
    engine = DataEngine(bus, cache, clock)
    config = HtxDataClientConfig(environment=HtxEnvironment(mode))
    client = HtxLiveDataClientFactory.create(asyncio.get_running_loop(), "HTX", config, bus, cache, clock)
    return client, cache, engine


class MarketTests(unittest.TestCase):
    def test_base_units_do_not_round_up(self):
        api = protocol("DEMO")
        item = instrument(api, BTC, api.market(BTC))
        self.assertEqual(str(item.id), "BTC-USDT-PERP.HTX")
        self.assertEqual(base_quantity(item, 4).as_decimal(), Decimal("0.004"))
        self.assertEqual(Decimal(order_size(item, Quantity.from_str("0.004"))), 4)
        with self.assertRaises(ValueError):
            order_size(item, Quantity.from_str("0.0004"))
        live = protocol("LIVE")
        item = instrument(live, BTC_V5, live.market(BTC_V5))
        # V5 公开规格没有最小张数：按一张起订、一张递增，不需要账户先有委托。
        self.assertEqual((item.min_quantity.as_decimal(), item.size_increment.as_decimal()), (Decimal("0.001"), Decimal("0.001")))
        self.assertEqual(Decimal(order_size(item, Quantity.from_str("0.004"))), 4)
        with self.assertRaises(ValueError):
            order_size(item, Quantity.from_str("0.0004"))

    def test_candle_units_use_seconds_and_base_currency(self):
        row = ["1795464000", "61243.6", "61568", "61047.5", "61272.4", "1006", "21862", "21.862", "1341682.6874", "1"]
        event, = protocol("DEMO").public_events({"arg": {"channel": "candle4H", "instId": "BTC-USDT-PERP"}, "data": [row]})
        self.assertEqual((event[2], event[3][-2:]), (1795464000, ("21.862", True)))
        self.assertEqual(Decimal(row[6]) * Decimal(BTC["ctVal"]), Decimal(event[3][-2]))


class MarkCacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_official_wire_updates_reach_cache_in_exchange_order(self):
        # 2026-11-24 两个公开参考行情频道的连续 BTC 更新。
        samples = [
            ("LIVE", BTC_V5, "BTC-USDT", [
                {"ch": "market.BTC-USDT.mark_price.1min", "ts": 1795503080181,
                 "tick": {"id": 1795503060, "close": "60567.6"}},
                {"ch": "market.BTC-USDT.mark_price.1min", "ts": 1795503546148,
                 "tick": {"id": 1795503540, "close": "60500.7"}},
                {"ch": "market.BTC-USDT.mark_price.1min", "ts": 1795503547093,
                 "tick": {"id": 1795503540, "close": "60500.9"}},
            ], "60500.7", 1795503546148000000),
            ("DEMO", BTC, "BTC-USDT-PERP", [
                {"arg": {"channel": "mark-price", "instId": "BTC-USDT-PERP"},
                 "data": [{"instType": "PERP", "instId": "BTC-USDT-PERP", "markPx": value, "ts": ts}]}
                for value, ts in (("60508.2", "1795503546836000"), ("60508.3", "1795503547836000"),
                                  ("60508.4", "1795503548836000"))
            ], "60508.3", 1795503547836000000),
        ]
        for mode, row, name, frames, price, timestamp in samples:
            with self.subTest(mode=mode):
                client, cache, engine = mark_client(mode)
                item = instrument(client.api, row, client.api.market(row))
                client.provider.add(item)
                channel = client._channel("mark", item.id)
                self.assertEqual(channel[1], name)
                self.assertIsNone(cache.mark_price(item.id))
                await client.mark_stream.change(channel, True)
                for frame in (frames[0], frames[1], frames[0], frames[1]):
                    client._mark_message(frame)
                marks = cache.mark_prices(item.id)
                self.assertEqual(len(marks), 2)
                self.assertEqual((str(marks[0].value), marks[0].ts_event), (price, timestamp))
                await client.mark_stream.change(channel, False)
                client._mark_message(frames[2])
                self.assertEqual(len(cache.mark_prices(item.id)), 2)
                engine.dispose()


@unittest.skipUnless(os.environ.get("HTX_PUBLIC_SMOKE") == "1", "requires public HTX network")
class PublicMarketTests(unittest.IsolatedAsyncioTestCase):
    async def test_reference_subscription_is_shared_and_last_unsubscribe_closes_it(self):
        async def check(mode):
            client, cache, engine = mark_client(mode)
            btc, sol = (InstrumentId.from_str(f"{base}-USDT-PERP.HTX") for base in ("BTC", "SOL"))
            await client.provider.load_ids_async({btc, sol})
            def command(cls, iid):
                return cls(iid, client.id, iid.venue, UUID4(), time.time_ns())
            try:
                await asyncio.gather(*(client._subscribe_mark_prices(command(SubscribeMarkPrices, iid))
                                       for iid in (btc, sol)))
                async with asyncio.timeout(15):
                    while not all(cache.mark_price(iid) for iid in (btc, sol)):
                        await asyncio.sleep(0.1)
                socket_before = client.mark_stream.socket
                await client._unsubscribe_mark_prices(command(UnsubscribeMarkPrices, btc))
                self.assertIs(client.mark_stream.socket, socket_before)
                last_btc, last_sol = (cache.mark_price(iid).ts_event for iid in (btc, sol))
                async with asyncio.timeout(15):
                    while cache.mark_price(sol).ts_event <= last_sol:
                        await asyncio.sleep(0.1)
                self.assertEqual(cache.mark_price(btc).ts_event, last_btc)
                await client._unsubscribe_mark_prices(command(UnsubscribeMarkPrices, sol))
                self.assertIsNone(client.mark_stream.socket)
            finally:
                await client._disconnect()
                engine.dispose()
        await asyncio.gather(check("LIVE"), check("DEMO"))

    async def test_real_subscriptions_and_all_history_periods(self):
        errors = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: errors.append(context["message"]))
        async def observe(mode):
            api = protocol(mode, os.environ.get("HTX_PUBLIC_PROXY_" + mode))
            names = ["BTC-USDT", "SOL-USDT"] if mode == "LIVE" else ["BTC-USDT-PERP", "SOL-USDT-PERP"]
            specs = {s[1]: s for row in await api.instruments() if (s := api.market(row))}
            self.assertEqual([specs[name][3] for name in names], [Decimal("0.001"), Decimal(1)])
            next_bar = asyncio.Event()
            received = set()
            start = {}
            def read(obj):
                for channel, kind, ts, values in api.public_events(obj):
                    received.add((channel[1], kind))
                    if kind == "bar":
                        first = start.setdefault(channel, ts)
                        if values[-1] or ts > first:
                            next_bar.set()
            stream = Stream(api, False, read, lambda: asyncio.sleep(0))
            reference = Stream(api, False, read, url=f"wss://{api.host}{api.mark_ws_path}")
            channels = [api.channel(kind, name, 60) for name in names for kind in ("quote", "trade", "bar")]
            try:
                await stream.start(channels)
                await reference.start([api.channel("mark", name) for name in names])
                for duration in api.periods:
                    opened = int(time.time()) // duration * duration - duration
                    rows = [r async for r in api.candles(names[0], duration, opened, opened)]
                    self.assertEqual([r[0] for r in rows], [opened], (mode, duration))
                async with asyncio.timeout(100):
                    await next_bar.wait()
                    while len(received) < 8:
                        await asyncio.sleep(0.2)
                self.assertTrue(stream.healthy())
                self.assertTrue(reference.healthy())
            finally:
                await asyncio.gather(stream.close(), reference.close())
        await asyncio.gather(observe("LIVE"), observe("DEMO"))
        self.assertEqual(errors, [])

    @unittest.skipUnless(os.environ.get("HTX_TEST_PROXY_RECONNECT") == "1" and shutil.which("mitmdump"),
                         "requires local CONNECT proxies")
    async def test_rest_and_reconnected_websockets_use_each_selected_proxy(self):
        async def check(mode, root):
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            api = protocol(mode, f"http://127.0.0.1:{port}")
            generation = {"quote": 0, "mark": 0}
            delivered = {kind: asyncio.Event() for kind in generation}
            async def restored(kind):
                generation[kind] += 1
            def message(raw):
                for _, kind, _, _ in api.public_events(raw):
                    if generation[kind]:
                        delivered[kind].set()
            stream = Stream(api, False, message, lambda: restored("quote"))
            reference = Stream(api, False, message, lambda: restored("mark"),
                               url=f"wss://{api.host}{api.mark_ws_path}")
            with (root / (mode + ".log")).open("w+") as log:
                async def start_proxy():
                    process = await asyncio.create_subprocess_exec(
                        shutil.which("mitmdump"), "--listen-host", "127.0.0.1", "--listen-port", str(port),
                        "--ignore-hosts", ".*", "--set", f"confdir={root / mode}",
                        env={**os.environ, "PYTHONUNBUFFERED": "1"}, stdout=log, stderr=log)
                    async with asyncio.timeout(15):
                        while process.returncode is None:
                            with socket.socket() as probe:
                                if probe.connect_ex(("127.0.0.1", port)) == 0:
                                    return process
                            await asyncio.sleep(0.1)
                    raise RuntimeError("HTX acceptance proxy did not start")
                proxy = await start_proxy()
                try:
                    self.assertTrue(await api.instruments())
                    name = "BTC-USDT-PERP" if mode == "DEMO" else "BTC-USDT"
                    await stream.start([api.channel("quote", name)])
                    await reference.start([api.channel("mark", name)])
                    async with asyncio.timeout(45):
                        await asyncio.gather(*(event.wait() for event in delivered.values()))
                    proxy.terminate()
                    await proxy.wait()
                    log.flush()
                    offset = log.tell()
                    proxy = await start_proxy()
                    async with asyncio.timeout(55):
                        while min(generation.values()) < 2:
                            await asyncio.sleep(0.1)
                        for event in delivered.values():
                            event.clear()
                        await asyncio.gather(*(event.wait() for event in delivered.values()))
                    self.assertTrue(stream.healthy())
                    self.assertTrue(reference.healthy())
                finally:
                    await asyncio.gather(stream.close(), reference.close())
                    if proxy.returncode is None:
                        proxy.terminate()
                        await proxy.wait()
                log.seek(0)
                self.assertIn(api.host, log.read(offset))
                self.assertIn(api.host, log.read())
        with tempfile.TemporaryDirectory() as directory:
            await asyncio.gather(check("DEMO", Path(directory)), check("LIVE", Path(directory)))
