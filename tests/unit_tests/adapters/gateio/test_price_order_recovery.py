"""Gate 条件单重启恢复与撤单回归。"""

import asyncio
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from nautilus_trader.adapters.gateio.conditional import sign
from nautilus_trader.adapters.gateio.conditional import signed_request
from nautilus_trader.adapters.gateio.config import GateioExecClientConfig
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import CacheConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


INSTRUMENT = InstrumentId.from_str("BTC_USDT-PERP.GATEIO")
VENUE_ID = VenueOrderId("1283293")
CLIENT_ID = ClientOrderId("O-409")
STRATEGY_ID = StrategyId("Recovery-001")
LIST_PATH = "/futures/usdt/price_orders"
ORDER_PATH = f"{LIST_PATH}/{VENUE_ID}"
REST = "nautilus_trader.adapters.gateio.execution.conditional_request"

# 按 Gate 文档的 initial/trigger 结构构造同一张订单的两个状态。
OPEN_ROW = {
    "initial": {
        "contract": "BTC_USDT",
        "size": -5,
        "price": "0",
        "tif": "ioc",
        "text": "t-O-409",
        "reduce_only": True,
    },
    "trigger": {"price": "3000", "rule": 2, "price_type": 0},
    "id": 1283293,
    "status": "open",
    "create_time": 1514764800,
}
CANCELLED_ROW = {
    **OPEN_ROW,
    "status": "finished",
    "finish_as": "cancelled",
    "finish_time": 1514764900,
}


def make_client(monkeypatch):
    """用全新缓存创建客户端以模拟执行客户端重启。"""
    clock = LiveClock()
    http = SimpleNamespace(get_orders=AsyncMock(return_value=[]), get_order=AsyncMock())
    client = GateioExecutionClient(
        asyncio.get_running_loop(),
        http,
        MessageBus(TraderId("TEST-001"), clock),
        Cache(config=CacheConfig()),
        clock,
        InstrumentProvider(),
        GateioExecClientConfig(demo=True),
    )
    monkeypatch.setattr(
        client,
        "_instrument_for_contract",
        lambda contract: SimpleNamespace(
            id=INSTRUMENT,
            make_qty=lambda value: Quantity(float(value), 0),
            make_price=lambda value: Price(float(value), 2),
        ),
    )
    client._ws_client = SimpleNamespace(cancel_order=AsyncMock())
    return client


def list_command():
    return GenerateOrderStatusReports(
        instrument_id=None,
        start=None,
        end=None,
        open_only=True,
        command_id=UUID4(),
        ts_init=0,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rule", "order_type"), [(2, OrderType.STOP_MARKET), (1, OrderType.MARKET_IF_TOUCHED)]
)
async def test_fresh_client_discovers_and_cancels_old_condition(monkeypatch, rule, order_type):
    client = make_client(monkeypatch)
    open_row = {**OPEN_ROW, "trigger": {**OPEN_ROW["trigger"], "rule": rule}}
    cancelled_row = {**CANCELLED_ROW, "trigger": open_row["trigger"]}
    request = AsyncMock(side_effect=[[open_row], cancelled_row, []])
    monkeypatch.setattr(REST, request)
    assert not client._price_order_ids()

    (report,) = await client.generate_order_status_reports(list_command())
    assert report.order_status == OrderStatus.ACCEPTED
    assert report.order_type == order_type
    assert report.client_order_id == CLIENT_ID
    assert report.reduce_only
    assert str(report.trigger_price) == "3000.00"

    await client._cancel(INSTRUMENT, CLIENT_ID, VENUE_ID, STRATEGY_ID)
    assert request.await_args_list[1].args == (client, "DELETE", ORDER_PATH)
    client._ws_client.cancel_order.assert_not_awaited()
    assert await client.generate_order_status_reports(list_command()) == []


@pytest.mark.asyncio
async def test_fresh_client_reads_terminal_condition_by_exchange_id(monkeypatch):
    client = make_client(monkeypatch)
    client._http_client.get_order.side_effect = RuntimeError("ORDER_NOT_FOUND")
    request = AsyncMock(return_value=CANCELLED_ROW)
    monkeypatch.setattr(REST, request)

    report = await client.generate_order_status_report(
        GenerateOrderStatusReport(
            instrument_id=INSTRUMENT,
            client_order_id=CLIENT_ID,
            venue_order_id=VENUE_ID,
            command_id=UUID4(),
            ts_init=0,
        )
    )

    request.assert_awaited_once_with(client, "GET", ORDER_PATH)
    assert report.order_status == OrderStatus.CANCELED
    assert report.filled_qty.as_decimal() == 0


@pytest.mark.asyncio
async def test_condition_read_failure_does_not_report_empty_account(monkeypatch):
    client = make_client(monkeypatch)
    monkeypatch.setattr(REST, AsyncMock(side_effect=TimeoutError))
    with pytest.raises(TimeoutError):
        await client.generate_order_status_reports(list_command())


@pytest.mark.asyncio
async def test_regular_order_still_cancels_over_websocket(monkeypatch):
    client = make_client(monkeypatch)
    request = AsyncMock()
    monkeypatch.setattr(REST, request)

    await client._cancel(INSTRUMENT, CLIENT_ID, VENUE_ID, STRATEGY_ID)

    request.assert_not_awaited()
    client._ws_client.cancel_order.assert_awaited_once_with(order_id=VENUE_ID.value)


@pytest.mark.asyncio
async def test_delete_without_cancellation_evidence_does_not_emit_canceled(monkeypatch):
    client = make_client(monkeypatch)
    client._price_order_ids().add(VENUE_ID.value)
    monkeypatch.setattr(REST, AsyncMock(return_value=OPEN_ROW))
    cancelled = Mock()
    monkeypatch.setattr(client, "generate_order_canceled", cancelled)
    rejected = Mock()
    monkeypatch.setattr(client, "_reject_cancel", rejected)

    await client._cancel(INSTRUMENT, CLIENT_ID, VENUE_ID, STRATEGY_ID)

    cancelled.assert_not_called()
    rejected.assert_called_once()


@pytest.mark.asyncio
async def test_cached_trigger_type_can_route_cancel_before_listing(monkeypatch):
    client = make_client(monkeypatch)
    trader_id = TraderId("TEST-001")
    # 模拟对账已经恢复进缓存的条件单, 但执行客户端的临时单号集合仍为空。
    order = OrderFactory(trader_id, STRATEGY_ID, client._clock).stop_market(
        INSTRUMENT,
        OrderSide.SELL,
        Quantity.from_int(5),
        Price.from_str("3000"),
        client_order_id=CLIENT_ID,
    )
    client._cache.add_order(order, None)
    request = AsyncMock(return_value=CANCELLED_ROW)
    monkeypatch.setattr(REST, request)
    assert not client._price_order_ids()

    await client._cancel_order(
        CancelOrder(
            trader_id=trader_id,
            strategy_id=STRATEGY_ID,
            instrument_id=INSTRUMENT,
            client_order_id=CLIENT_ID,
            venue_order_id=VENUE_ID,
            command_id=UUID4(),
            ts_init=0,
        )
    )

    request.assert_awaited_once_with(client, "DELETE", ORDER_PATH)
    client._ws_client.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_condition_order_list_reads_all_pages(monkeypatch):
    client = make_client(monkeypatch)
    first_page = [{**OPEN_ROW, "id": number} for number in range(1, 101)]
    offsets = []

    async def request(client, method, path, *, query):
        offsets.append(query["offset"])
        return first_page if query["offset"] == 0 else [OPEN_ROW]

    monkeypatch.setattr(REST, request)
    assert len(await client.generate_order_status_reports(list_command())) == 101
    assert offsets == [0, 100]


def test_condition_list_signature_covers_query_parameters(monkeypatch):
    def urlopen(request, timeout):
        query = "status=open&limit=100&offset=100"
        assert request.full_url == f"https://example.invalid/api/v4{LIST_PATH}?{query}"
        expected = sign(
            "secret", "GET", f"/api/v4{LIST_PATH}", query, "", request.get_header("Timestamp")
        )
        assert request.get_header("Sign") == expected
        return BytesIO(b"[]")

    monkeypatch.setattr("nautilus_trader.adapters.gateio.conditional.urlopen", urlopen)
    assert (
        signed_request(
            api_key="key",
            api_secret="secret",
            base_url="https://example.invalid/api/v4",
            method="GET",
            path=LIST_PATH,
            query={"status": "open", "limit": 100, "offset": 100},
        )
        == []
    )


def _full_close_row():
    # amount 优先。Gate 的零张全平单没有固定下单数量。
    return {
        **OPEN_ROW,
        "initial": {**OPEN_ROW["initial"], "amount": "0", "close": True},
    }


@pytest.mark.asyncio
async def test_full_close_and_unloaded_contract_are_preserved_in_account_snapshot(monkeypatch):
    client = make_client(monkeypatch)
    load = client._instrument_for_contract
    monkeypatch.setattr(
        client,
        "_instrument_for_contract",
        lambda contract: load(contract) if contract == "BTC_USDT" else None,
    )
    other = {**OPEN_ROW, "id": 23, "initial": {**OPEN_ROW["initial"], "contract": "ETH_USDT"}}
    monkeypatch.setattr(REST, AsyncMock(return_value=[_full_close_row(), other]))

    assert await client.generate_order_status_reports(list_command()) == []
    full, unloaded = await client.generate_account_order_status_reports(list_command())
    assert (full.instrument_id, full.quantity, full.reduce_only) == (INSTRUMENT, 0, True)
    assert full.order_status == OrderStatus.ACCEPTED
    assert str(unloaded.instrument_id) == "ETH_USDT-PERP.GATEIO"
    assert unloaded.quantity == 5


@pytest.mark.asyncio
async def test_full_close_cancel_does_not_target_other_contracts(monkeypatch):
    client = make_client(monkeypatch)
    other = {**OPEN_ROW, "id": 23, "initial": {**OPEN_ROW["initial"], "contract": "ETH_USDT"}}
    request = AsyncMock(side_effect=[[_full_close_row(), other], CANCELLED_ROW])
    monkeypatch.setattr(REST, request)

    assert await client.cancel_uncached_price_orders([INSTRUMENT], frozenset())
    assert [(call.args[1], call.args[2]) for call in request.await_args_list] == [
        ("GET", LIST_PATH),
        ("DELETE", ORDER_PATH),
    ]
    client._ws_client.cancel_order.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("child_status", "finish_as", "left", "expected", "filled"),
    [
        ("finished", "filled", 0, OrderStatus.FILLED, 5),
        ("finished", "cancelled", -2, OrderStatus.CANCELED, 3),
        ("open", "", -2, OrderStatus.TRIGGERED, 0),
        ("finished", "unknown", -2, OrderStatus.TRIGGERED, 0),
    ],
)
async def test_condition_triggered_before_cancel_follows_child_evidence(
    monkeypatch,
    child_status,
    finish_as,
    left,
    expected,
    filled,
):
    client = make_client(monkeypatch)
    client._price_order_ids().add(VENUE_ID.value)
    parent = {**OPEN_ROW, "status": "finished", "finish_as": "succeeded", "trade_id": 13566}
    request = AsyncMock(side_effect=[RuntimeError("ORDER_NOT_FOUND"), parent])
    monkeypatch.setattr(REST, request)
    client._http_client.get_order.return_value = {
        "id": 13566,
        "contract": "BTC_USDT",
        "status": child_status,
        "finish_as": finish_as,
        "size": -5,
        "left": left,
        "fill_price": "2999",
    }

    await client._cancel(INSTRUMENT, CLIENT_ID, VENUE_ID, STRATEGY_ID)
    report = await client.generate_order_status_report(
        GenerateOrderStatusReport(
            instrument_id=INSTRUMENT,
            client_order_id=CLIENT_ID,
            venue_order_id=VENUE_ID,
            command_id=UUID4(),
            ts_init=0,
        ),
    )

    client._http_client.get_order.assert_awaited_once_with("usdt", "13566")
    assert report.venue_order_id == VENUE_ID
    assert report.client_order_id == CLIENT_ID
    assert (report.order_status, report.filled_qty.as_decimal()) == (expected, filled)


# EP-601：单笔查单只在 Gate 明确查无时返回 None；网络失败不能被当作订单不存在。
NOT_FOUND = RuntimeError("Gate.io API error (HTTP 404) ORDER_NOT_FOUND: order not found")
PRICE_NOT_FOUND = RuntimeError(f'GET {ORDER_PATH} failed: 404 {{"label":"ORDER_NOT_FOUND","message":"not found"}}')


def status_command(venue_order_id=VENUE_ID):
    return GenerateOrderStatusReport(
        instrument_id=INSTRUMENT,
        client_order_id=CLIENT_ID,
        venue_order_id=venue_order_id,
        command_id=UUID4(),
        ts_init=0,
    )


@pytest.mark.asyncio
async def test_order_query_transport_failure_raises_instead_of_reporting_absent(monkeypatch):
    client = make_client(monkeypatch)
    client._http_client.get_order.side_effect = RuntimeError("HTTP request failed: error sending request")
    request = AsyncMock()
    monkeypatch.setattr(REST, request)

    with pytest.raises(RuntimeError, match="HTTP request failed"):
        await client.generate_order_status_report(status_command(venue_order_id=None))
    request.assert_not_awaited()


@pytest.mark.asyncio
async def test_order_absent_from_both_endpoints_is_reported_absent(monkeypatch):
    client = make_client(monkeypatch)
    client._http_client.get_order.side_effect = NOT_FOUND
    monkeypatch.setattr(REST, AsyncMock(side_effect=PRICE_NOT_FOUND))

    assert await client.generate_order_status_report(status_command()) is None
    assert client.order_absence_authoritative is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [TimeoutError("timed out"), RuntimeError(f"GET {ORDER_PATH} failed: 502 bad gateway")])
async def test_price_order_read_failure_raises(monkeypatch, failure):
    client = make_client(monkeypatch)
    client._price_order_ids().add(VENUE_ID.value)
    monkeypatch.setattr(REST, AsyncMock(side_effect=failure))

    with pytest.raises(type(failure)):
        await client.generate_order_status_report(status_command())


@pytest.mark.asyncio
async def test_unparseable_price_order_is_not_reported_absent(monkeypatch):
    client = make_client(monkeypatch)
    client._price_order_ids().add(VENUE_ID.value)
    monkeypatch.setattr(REST, AsyncMock(return_value={"id": VENUE_ID.value}))

    with pytest.raises(RuntimeError, match="could not be parsed"):
        await client.generate_order_status_report(status_command())


@pytest.mark.asyncio
@pytest.mark.parametrize(("open_rows", "finished_rows"), [([OPEN_ROW], []), ([], [CANCELLED_ROW])])
async def test_order_without_venue_id_is_found_among_price_orders_by_text(monkeypatch, open_rows, finished_rows):
    client = make_client(monkeypatch)
    client._http_client.get_order.side_effect = NOT_FOUND
    row = (open_rows or finished_rows)[0]
    request = AsyncMock(side_effect=[open_rows, finished_rows, row])
    monkeypatch.setattr(REST, request)

    report = await client.generate_order_status_report(status_command(venue_order_id=None))

    assert report.venue_order_id == VENUE_ID
    assert report.client_order_id == CLIENT_ID
    assert request.await_args_list[1].kwargs["query"] == {"status": "finished", "contract": "BTC_USDT", "limit": 100}
    assert request.await_args_list[2].args == (client, "GET", ORDER_PATH)


@pytest.mark.asyncio
async def test_order_without_venue_id_absent_from_price_orders_is_reported_absent(monkeypatch):
    client = make_client(monkeypatch)
    client._http_client.get_order.side_effect = NOT_FOUND
    other = {**OPEN_ROW, "id": 7, "initial": {**OPEN_ROW["initial"], "text": "t-O-other"}}
    monkeypatch.setattr(REST, AsyncMock(side_effect=[[other], []]))

    assert await client.generate_order_status_report(status_command(venue_order_id=None)) is None


def submit_client(monkeypatch):
    client = make_client(monkeypatch)
    events = {name: Mock() for name in ("generate_order_submitted", "generate_order_accepted", "generate_order_rejected")}
    for name, mock in events.items():
        monkeypatch.setattr(client, name, mock)
    order = OrderFactory(TraderId("TEST-001"), STRATEGY_ID, client._clock).stop_market(
        INSTRUMENT,
        OrderSide.SELL,
        Quantity.from_int(5),
        Price.from_str("3000"),
        client_order_id=CLIENT_ID,
    )
    return client, order, events


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [TimeoutError("timed out"), ConnectionResetError("reset"), RuntimeError(f"POST {LIST_PATH} failed: 502 bad gateway")],
)
async def test_price_order_placed_despite_uncertain_submit_is_accepted(monkeypatch, failure):
    client, order, events = submit_client(monkeypatch)
    request = AsyncMock(side_effect=[failure, [OPEN_ROW], []])
    monkeypatch.setattr(REST, request)

    await client._submit_price_order(order, "BTC_USDT")

    events["generate_order_rejected"].assert_not_called()
    events["generate_order_accepted"].assert_called_once()
    assert events["generate_order_accepted"].call_args.kwargs["venue_order_id"] == VENUE_ID
    assert VENUE_ID.value in client._price_order_ids()


@pytest.mark.asyncio
async def test_price_order_missing_after_uncertain_submit_is_rejected(monkeypatch):
    client, order, events = submit_client(monkeypatch)
    monkeypatch.setattr(REST, AsyncMock(side_effect=[TimeoutError("timed out"), [], []]))

    await client._submit_price_order(order, "BTC_USDT")

    events["generate_order_accepted"].assert_not_called()
    events["generate_order_rejected"].assert_called_once()


@pytest.mark.asyncio
async def test_price_order_stays_unconfirmed_when_the_lookup_fails(monkeypatch):
    client, order, events = submit_client(monkeypatch)
    monkeypatch.setattr(REST, AsyncMock(side_effect=[TimeoutError("timed out"), TimeoutError("timed out")]))

    await client._submit_price_order(order, "BTC_USDT")

    events["generate_order_accepted"].assert_not_called()
    events["generate_order_rejected"].assert_not_called()


@pytest.mark.asyncio
async def test_price_order_refused_by_gate_is_rejected_without_lookup(monkeypatch):
    client, order, events = submit_client(monkeypatch)
    request = AsyncMock(side_effect=RuntimeError(f'POST {LIST_PATH} failed: 400 {{"label":"INVALID_PARAM_VALUE"}}'))
    monkeypatch.setattr(REST, request)

    await client._submit_price_order(order, "BTC_USDT")

    request.assert_awaited_once()
    events["generate_order_rejected"].assert_called_once()
