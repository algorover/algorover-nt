from nautilus_trader.adapters.coinbase_intl.reports import filled_amount, required_id


async def triggered_execution_id(rest, instrument, trigger_id):
    params = {"currency": "USDC", "instrument_name": instrument, "count": 100}
    cursors = set()
    children = set()
    while True:
        response = await rest.read(rest.client.private_get_trigger_order_history, **params)
        entries = response["entries"]
        if not isinstance(entries, list) or any(row["instrument_name"] != instrument for row in entries):
            raise ValueError("Invalid Coinbase trigger history page")
        children.update(required_id(row, "order_id") for row in entries
                        if str(row.get("trigger_order_id") or "") == str(trigger_id)
                        and row.get("order_id") and str(row["order_id"]) != str(trigger_id))
        if len(children) > 1:
            raise ValueError("Coinbase trigger has conflicting execution order IDs")
        cursor = response.get("continuation")
        if cursor is None or cursor == "":
            return children.pop() if children else None
        if not entries or cursor in cursors or len(cursors) >= 1000:
            raise ValueError("Coinbase trigger history pagination is incomplete")
        cursors.add(cursor)
        params["continuation"] = cursor


async def order_history(rest, name, start, end):
    orders = {}
    # 完全未成交的订单由近期接口提供，归档查询不接受 include_unfilled=True。
    for options in ({"include_old": True, "include_unfilled": True}, {"historical": True}):
        params = {"instrument_name": name, "count": 1000, "with_continuation": True, **options}
        seen = set()
        while True:
            result = await rest.read(rest.client.private_get_order_history_by_instrument, **params)
            page = result["orders"]
            if not isinstance(page, list):
                raise ValueError("Coinbase invalid order history page")
            for row in page:
                if row["instrument_name"] != name:
                    raise ValueError("Coinbase returned order history for another instrument")
                stamp = int(row["last_update_timestamp"])
                if start <= stamp <= end:
                    remember_order(orders, row)
            cursor = result.get("continuation")
            if cursor is None or cursor == "":
                break
            if not page or cursor in seen or len(seen) >= 1000:
                raise ValueError("Coinbase order history continuation did not finish")
            seen.add(cursor)
            params["continuation"] = cursor
    return list(orders.values())


def remember_order(rows, row):
    key = required_id(row, "order_id")
    previous = rows.get(key)
    if previous is not None and previous["instrument_name"] != row["instrument_name"]:
        raise ValueError("Coinbase order ID is bound to another instrument")
    def rank(value):
        return (int(value["last_update_timestamp"]), filled_amount(value),
                value["order_state"] in {"filled", "cancelled", "expired", "rejected"})
    if previous is None or rank(row) > rank(previous):
        rows[key] = row


async def trade_history(rest, name, start, end):
    trades = {}
    for archival in (False, True):
        method = rest.client.private_get_user_trades_by_instrument_and_time
        base = {"instrument_name": name, "count": 1000, "sorting": "asc", "historical": archival}
        params = {**base, "start_timestamp": start, "end_timestamp": end}
        previous = -1
        previous_time = -1
        while True:
            result = await rest.read(method, **params)
            page, more = result["trades"], result["has_more"]
            if not isinstance(page, list) or type(more) is not bool:
                raise ValueError("Coinbase invalid trade history page")
            for row in page:
                seq = int(row["trade_seq"])
                stamp = int(row["timestamp"])
                if row["instrument_name"] != name or seq <= previous or stamp < previous_time:
                    raise ValueError("Coinbase trade history sequence did not advance")
                previous = seq
                previous_time = stamp
                if start <= int(row["timestamp"]) <= end:
                    key = (required_id(row, "order_id"), required_id(row, "trade_id"))
                    earlier = trades.get(key)
                    fields = ("timestamp", "direction", "amount", "price", "fee", "fee_currency", "liquidity")
                    if earlier is not None and any(earlier[k] != row[k] for k in fields):
                        raise ValueError("Conflicting Coinbase trade history")
                    trades[key] = row
            if not more or (page and int(page[-1]["timestamp"]) > end):
                break
            if not page or len(trades) > 100_000:
                raise ValueError("Coinbase trade history is incomplete")
            method = rest.client.private_get_user_trades_by_instrument
            params = {**base, "start_seq": previous + 1}
    return sorted(trades.values(), key=lambda row: (int(row["timestamp"]), int(row["trade_seq"])))
