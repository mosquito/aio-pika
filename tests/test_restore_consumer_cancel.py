from unittest.mock import AsyncMock

import aiormq
import pytest

from aio_pika.robust_queue import RobustQueue


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", ["first", "second"])
async def test_cancel_during_queue_restore(cancelled):
    channel = AsyncMock()
    broker = channel.get_underlay_channel.return_value
    broker.queue_declare.return_value.queue = "jobs"
    queue = RobustQueue(channel, "jobs")

    async def consume(*, consumer_tag, **kwargs):
        return aiormq.spec.Basic.ConsumeOk(consumer_tag=consumer_tag)

    broker.basic_consume.side_effect = consume
    for tag in ("first", "second"):
        await queue.consume(AsyncMock(), consumer_tag=tag)

    # Interleave a cancellation while waiting for the first ConsumeOk.
    async def restore(*, consumer_tag, **kwargs):
        if consumer_tag == "first":
            await queue.cancel(cancelled)
        return await consume(consumer_tag=consumer_tag)

    broker.basic_consume.reset_mock()
    broker.basic_consume.side_effect = restore
    await queue.restore()
    tags = [
        call.kwargs["consumer_tag"]
        for call in broker.basic_consume.await_args_list
    ]
    assert tags == (["first"] if cancelled == "second" else ["first", "second"])

    broker.basic_consume.reset_mock()
    broker.basic_consume.side_effect = consume
    await queue.restore()
    broker.basic_consume.assert_awaited_once()
    assert broker.basic_consume.await_args.kwargs["consumer_tag"] != cancelled
