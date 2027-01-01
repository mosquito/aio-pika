import asyncio
import uuid

import pytest

import aio_pika
from aio_pika.abc import AbstractRobustConnection


async def publish_and_receive(connection, queue_name, received):
    async with connection.channel() as channel:
        await channel.default_exchange.publish(
            aio_pika.Message(b"after"), routing_key=queue_name
        )
    return await asyncio.wait_for(received.get(), timeout=10)


@pytest.mark.parametrize("delete_through_channel", [False, True])
async def test_refused_delete_keeps_queue_and_consumer(
    amqp_url, delete_through_channel
):
    name = f"test_refused_delete_{uuid.uuid4().hex}"
    received: asyncio.Queue = asyncio.Queue()

    async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
        await received.put(message.body)

    connection: AbstractRobustConnection
    async with await aio_pika.connect_robust(amqp_url) as connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(name)
        await queue.consume(on_message, no_ack=True)

        try:
            # The queue has a consumer, therefore the broker refuses
            with pytest.raises(aio_pika.exceptions.ChannelPreconditionFailed):
                if delete_through_channel:
                    await channel.queue_delete(name, if_unused=True)
                else:
                    await queue.delete(if_unused=True)

            await asyncio.wait_for(channel.ready(), timeout=10)

            assert await publish_and_receive(connection, name, received) == (
                b"after"
            )
        finally:
            async with connection.channel() as cleanup:
                await cleanup.queue_delete(name)
