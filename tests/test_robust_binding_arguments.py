from unittest.mock import AsyncMock, create_autospec

import pytest

from aio_pika.abc import AbstractChannel
from aio_pika.robust_exchange import RobustExchange
from aio_pika.robust_queue import RobustQueue


@pytest.fixture(params=["queue", "exchange"])
def destination(request):
    channel = create_autospec(AbstractChannel, instance=True)
    underlay = AsyncMock()
    underlay.queue_declare.return_value.queue = "destination"
    channel.get_underlay_channel.return_value = underlay
    if request.param == "queue":
        queue = RobustQueue(channel, "destination")
        return queue, underlay.queue_bind
    exchange = RobustExchange(channel, "destination")
    return exchange, underlay.exchange_bind


async def restored_arguments(entity, bind):
    bind.reset_mock()
    await entity.restore()
    return [call.kwargs["arguments"] for call in bind.await_args_list]


async def test_bindings_differing_in_arguments(destination):
    entity, bind = destination
    first = {"x-match": "all", "types": ["a"]}
    second = {"x-match": "all", "types": ["b"]}

    arguments = dict(first)
    await entity.bind("headers", "key", arguments=arguments)
    arguments.update(second)
    await entity.bind("headers", "key", arguments=arguments)
    assert await restored_arguments(entity, bind) == [first, second]

    await entity.unbind("headers", "key")
    assert await restored_arguments(entity, bind) == [first, second]

    await entity.unbind("headers", "key", arguments=first)
    assert await restored_arguments(entity, bind) == [second]


@pytest.mark.parametrize("bound", [None, {}])
@pytest.mark.parametrize("unbound", [None, {}])
async def test_no_arguments_equal_empty_arguments(destination, bound, unbound):
    entity, bind = destination
    await entity.bind("source", "key", arguments=bound)
    await entity.unbind("source", "key", arguments=unbound)
    assert await restored_arguments(entity, bind) == []
