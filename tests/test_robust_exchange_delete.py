from unittest.mock import AsyncMock, MagicMock

from aio_pika.robust_channel import RobustChannel


async def test_deleted_exchange_is_not_restored(monkeypatch):
    channel = RobustChannel(MagicMock())
    underlay = AsyncMock()
    monkeypatch.setattr(channel, "ready", AsyncMock())
    monkeypatch.setattr(
        channel, "get_underlay_channel", AsyncMock(return_value=underlay)
    )

    exchange = await channel.declare_exchange("events")
    await exchange.delete()

    underlay.exchange_delete.assert_awaited_once()
    assert "events" not in channel._exchanges
