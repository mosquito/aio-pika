import asyncio
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from aio_pika.robust_channel import RobustChannel


@pytest.fixture
async def robust_channel():
    loop = asyncio.get_running_loop()
    underlay = AsyncMock()
    underlay.closing = loop.create_future()
    underlay.is_closed = False
    # lets a failed reopen close the channel instead of waiting forever
    underlay.close.side_effect = lambda *_: underlay.closing.set_result(None)
    underlay.on_return_callbacks = set()
    underlay.on_consumer_cancel_callbacks = set()
    underlay.queue_declare.side_effect = lambda queue, **_: Mock(queue=queue)

    connection = MagicMock(is_closed=False, close_called=False)
    connection.ready = AsyncMock()
    connection.transport.ready = AsyncMock()
    transport = connection.transport.connection
    transport.ready = AsyncMock()
    transport.closing = loop.create_future()
    transport.channel = AsyncMock(return_value=underlay)

    channel = RobustChannel(connection)
    await channel.initialize()
    return channel, underlay


async def test_restore_declares_exchanges_before_binding(robust_channel):
    channel, underlay = robust_channel
    destination = await channel.declare_exchange("destination")
    source = await channel.declare_exchange("source")
    await destination.bind(source, "key")

    underlay.reset_mock()
    await channel.reopen()

    calls = [
        (name, args[0] if args else kwargs["source"])
        for name, args, kwargs in underlay.mock_calls
        if name in ("exchange_declare", "exchange_bind")
    ]
    bind = calls.index(("exchange_bind", "source"))
    assert ("exchange_declare", "source") in calls[:bind]
    assert [name for name, _ in calls].count("exchange_bind") == 1
