"""验证 dYdX 首次连接代次零及跨代水位安全边界。"""
import asyncio
import importlib.util
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

ROOT = Path(__file__).resolve().parents[4]
spec = importlib.util.spec_from_file_location('dydx_epoch_flat', ROOT / 'tests/unit_tests/adapters/dydx/test_flat_baseline.py')
flat = importlib.util.module_from_spec(spec)
spec.loader.exec_module(flat)
client_type = flat.module.DydxExecutionClient


def deliver(client, epoch, sequence):
    client_type._handle_dict_message(client, {'type': 'subaccount_stream_fence', 'epoch': epoch, 'sequence': sequence})


def test_initial_zero_epoch_fence_reaches_flat_baseline():
    async def run():
        client = flat.make_client()
        client._delivered_stream_cursor = None
        client._ws_client.subaccount_stream_cursor.return_value = (0, 0)
        deliver(client, 0, 0)
        assert client.current_stream_cursor() == (0, 0)
        with patch.object(flat.module.asyncio, 'sleep', new_callable=AsyncMock):
            mass = await client_type._generate_flat_baseline(client)
        assert not mass.order_reports and not mass.position_reports
        assert client._edgepilot_confirm_baseline.call_args.args[0]['cursor_before'] == (0, 0)
        client._edgepilot_stream_dirty.assert_not_called()
    asyncio.run(run())


@pytest.mark.parametrize(('epoch', 'sequence'), [(True, 0), (0, False), (-1, 0), (0, -1), ('0', 0), (None, 0)])
def test_invalid_fence_latches_guard(epoch, sequence):
    client = flat.make_client()
    deliver(client, epoch, sequence)
    assert client._startup_stream_changed
    assert client.current_stream_cursor() is None
    client._edgepilot_stream_dirty.assert_called_once()


def test_old_fence_and_unconfirmed_subscription_never_prove_new_cursor():
    client = flat.make_client()
    client._ws_client.subaccount_stream_cursor.return_value = (1, 0)
    deliver(client, 0, 0)
    assert client.current_stream_cursor() is None
    client._ws_client.subaccount_stream_cursor.return_value = None
    deliver(client, 1, 0)
    assert client.current_stream_cursor() is None
    client._ws_client.subaccount_stream_cursor.return_value = (1, 0)
    assert client.current_stream_cursor() == (1, 0)
    # 重连通知锁存失败，新的 fence 不得自动解除。
    client_type._handle_dict_message(client, {'type': 'private_stream_error', 'reason': 'reconnect'})
    deliver(client, 1, 0)
    assert client.current_stream_cursor() is None
    assert client._startup_stream_changed


def test_native_initial_ack_epoch_zero_reaches_python_baseline():
    """真实 native WebSocket 连接本机假服务，串接 ACK、fence 和启动基线。"""
    import base64
    import hashlib
    import json
    import struct
    from nautilus_trader.core import nautilus_pyo3 as native

    address = 'dydx1abc123def456ghi789jkl012mno345pqr678stu'
    snapshot = json.loads((ROOT / 'crates/adapters/dydx/test_data/ws_subaccounts_subscribed.json').read_text())
    snapshot['contents']['subaccount']['openPerpetualPositions'] = {}
    async def read_frame(reader):
        header = await reader.readexactly(2)
        length = header[1] & 127
        if length == 126:
            length = struct.unpack('!H', await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack('!Q', await reader.readexactly(8))[0]
        mask = await reader.readexactly(4) if header[1] & 128 else None
        payload = await reader.readexactly(length)
        return bytes(value ^ mask[index % 4] for index, value in enumerate(payload)) if mask else payload
    def frame(payload):
        data = json.dumps(payload).encode()
        length = len(data)
        prefix = bytes([0x81, length]) if length < 126 else bytes([0x81, 126]) + struct.pack('!H', length)
        return prefix + data
    async def run():
        done = asyncio.Event()
        drop_first = asyncio.Event()
        reconnected = asyncio.Event()
        connection_count = 0
        async def handler(reader, writer):
            nonlocal connection_count
            connection_count += 1
            first = connection_count == 1
            request = (await reader.readuntil(b'\r\n\r\n')).decode()
            headers = dict(line.split(':', 1) for line in request.split('\r\n')[1:] if ':' in line)
            key = next(value.strip() for name, value in headers.items() if name.lower() == 'sec-websocket-key')
            accept = base64.b64encode(hashlib.sha1((key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').encode()).digest()).decode()
            writer.write(('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n'
                          f'Sec-WebSocket-Accept: {accept}\r\n\r\n').encode())
            writer.write(frame({'type': 'connected', 'connection_id': 'local-fake'}))
            await writer.drain()
            while True:
                request = json.loads(await read_frame(reader))
                if request.get('channel') == 'v4_subaccounts':
                    break
            writer.write(frame(snapshot))
            await writer.drain()
            if first:
                await drop_first.wait()
            else:
                await done.wait()
            writer.close()
            await writer.wait_closed()
        server = await asyncio.start_server(handler, '127.0.0.1', 0)
        port = server.sockets[0].getsockname()[1]
        # 固定测试用私钥只用于构造本机客户端，不访问或代表用户账户。
        ws = native.DydxWebSocketClient.new_private(f'ws://127.0.0.1:{port}', '0' * 63 + '1', [],
                                                     native.AccountId('DYDX-001'))
        client = flat.make_client()
        client._wallet_address = address
        client._ws_client = ws
        client._delivered_stream_cursor = None
        client._http_client.request_account_snapshot_evidence.return_value['address'] = address
        delivered = asyncio.Event()
        redelivered = asyncio.Event()
        def callback(message):
            if isinstance(message, dict):
                client_type._handle_dict_message(client, message)
                if message.get('type') == 'subaccount_stream_fence':
                    delivered.set()
                    if message.get('epoch') == 1:
                        redelivered.set()
                if message.get('type') == 'private_stream_error' and message.get('reason') == 'reconnect':
                    reconnected.set()
        try:
            await ws.connect(asyncio.get_running_loop(), [], callback)
            await ws.wait_until_active(5.0)
            await ws.subscribe_subaccount(address, 0)
            await ws.wait_until_subaccount_ready(address, 0, 5.0)
            await asyncio.wait_for(delivered.wait(), 5.0)
            assert ws.subaccount_stream_cursor(address, 0) == (0, 0)
            assert client.current_stream_cursor() == (0, 0)
            with patch.object(flat.module.asyncio, 'sleep', new_callable=AsyncMock):
                mass = await client_type._generate_flat_baseline(client)
            assert not mass.order_reports and not mass.position_reports
            assert client._edgepilot_confirm_baseline.call_args.args[0]['cursor_before'] == (0, 0)
            # 实际中断连接后必须收到重连失效；新 ACK 不能自动解除旧基线锁存。
            drop_first.set()
            await asyncio.wait_for(reconnected.wait(), 15.0)
            await ws.wait_until_subaccount_ready(address, 0, 10.0)
            await asyncio.wait_for(redelivered.wait(), 10.0)
            assert ws.subaccount_stream_cursor(address, 0)[0] == 1
            assert client._startup_stream_changed
            assert client.current_stream_cursor() is None
        finally:
            done.set()
            await ws.disconnect()
            server.close()
            await server.wait_closed()
    asyncio.run(run())
