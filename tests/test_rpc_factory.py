from unittest.mock import MagicMock, create_autospec

import pytest

from aio_pika.abc import AbstractChannel, AbstractQueue
from aio_pika.patterns import RPC, JsonRPC
from aio_pika.tools import CallbackCollection


class DefaultLoggingRPC(RPC):
    def __init__(self, channel):
        super().__init__(channel, host_exceptions=True)


@pytest.mark.parametrize(
    ("rpc_class", "options", "host_exceptions"),
    [
        (RPC, {}, False),
        (RPC, {"host_exceptions": False}, False),
        (RPC, {"host_exceptions": True}, True),
        (JsonRPC, {}, False),
        (JsonRPC, {"host_exceptions": False}, False),
        (JsonRPC, {"host_exceptions": True}, True),
        (DefaultLoggingRPC, {}, True),
        (DefaultLoggingRPC, {"host_exceptions": False}, False),
        (DefaultLoggingRPC, {"host_exceptions": True}, True),
    ],
)
async def test_create_handles_host_exceptions(
    rpc_class,
    options,
    host_exceptions,
):
    channel = create_autospec(AbstractChannel, instance=True)
    channel.close_callbacks = MagicMock()
    channel.return_callbacks = MagicMock()
    result_queue = create_autospec(AbstractQueue, instance=True)
    result_queue.name = "rpc-results"
    result_queue.consume.return_value = "result-consumer"
    channel.declare_queue.return_value = result_queue
    arguments = {"x-expires": 1000}

    rpc = await rpc_class.create(
        channel,
        auto_delete=False,
        durable=True,
        arguments=arguments,
        **options,
    )
    try:
        assert isinstance(rpc, rpc_class)
        assert rpc.host_exceptions is host_exceptions
        channel.declare_queue.assert_awaited_once_with(
            None,
            auto_delete=False,
            durable=True,
            arguments=arguments,
        )
    finally:
        await rpc.close()


async def test_close_removes_only_own_channel_callbacks():
    """Closing one RPC should not leave stale handlers on a shared channel."""
    channel = create_autospec(AbstractChannel, instance=True)
    channel.close_callbacks = CallbackCollection(channel)
    channel.return_callbacks = CallbackCollection(channel)
    queues = [create_autospec(AbstractQueue, instance=True) for _ in range(2)]
    for index, queue in enumerate(queues):
        queue.name = f"rpc-results-{index}"
    channel.declare_queue.side_effect = queues

    first = await RPC.create(channel)
    second = await RPC.create(channel)
    await first.close()

    assert set(channel.close_callbacks) == {second.on_close}
    assert set(channel.return_callbacks) == {second.on_message_returned}

    await second.close()
    assert not channel.close_callbacks
    assert not channel.return_callbacks


async def create_rpc():
    channel = create_autospec(AbstractChannel, instance=True)
    channel.close_callbacks = MagicMock()
    channel.return_callbacks = MagicMock()

    def declare_queue(name=None, **kwargs):
        queue = create_autospec(AbstractQueue, instance=True)
        queue.name = name or "rpc-results"
        queue.consume.return_value = f"consumer-{queue.name}"
        return queue

    channel.declare_queue.side_effect = declare_queue
    return await RPC.create(channel)


def sync_method():
    pass


class AsyncCallable:
    async def __call__(self):
        pass


class UnhashableCallable(AsyncCallable):
    __hash__ = None  # type: ignore[assignment]


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
@pytest.mark.parametrize("func", [sync_method, AsyncCallable()])
async def test_unregister_wrapped_callable(func):
    rpc = await create_rpc()
    await rpc.register("method", func)
    queue = rpc.queues[func]

    with pytest.raises(RuntimeError, match="already registered"):
        await rpc.register("other", func)

    await rpc.unregister(func)
    queue.cancel.assert_awaited_once_with("consumer-method")
    assert not rpc.routes
    assert not rpc.queues
    assert not rpc.consumer_tags
    await rpc.close()


async def test_register_unhashable_callable():
    rpc = await create_rpc()
    await rpc.register("method", UnhashableCallable())
    assert list(rpc.routes) == ["method"]
    await rpc.close()


@pytest.mark.parametrize("arguments", [None, {"x-max-length": 1}])
async def test_register_copies_queue_arguments(arguments):
    rpc = await create_rpc()
    passed = None if arguments is None else dict(arguments)

    await rpc.register("method", AsyncCallable(), arguments=passed)

    assert passed == arguments
    declared = rpc.channel.declare_queue.await_args.kwargs["arguments"]
    assert declared == {
        **(arguments or {}),
        "x-dead-letter-exchange": "rpc.dlx",
    }
    await rpc.close()
