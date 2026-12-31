import asyncio
import logging
import warnings
from functools import partial
from threading import Lock
from unittest.mock import Mock

import pytest

import aio_pika
from aio_pika import Message
from aio_pika.exceptions import MessageProcessError
from aio_pika.message import IncomingMessage
from aio_pika.patterns.rpc import RPC
from aio_pika.patterns.rpc import log as rpc_logger
from tests import get_random_name


async def rpc_func(*, foo, bar):
    assert not foo
    assert not bar

    return {"foo": "bar"}


async def rpc_func2(*, foo, bar):
    assert not foo
    assert not bar

    return {"foo": "bar2"}


async def test_cancelled_rpc_ignores_reply_before_future_cleanup():
    rpc = RPC(Mock())
    future, correlation_id = rpc.create_future()
    message = Mock(
        spec=IncomingMessage,
        correlation_id=correlation_id,
        type="result",
        body=rpc.serialize(42),
    )

    future.cancel()
    # The done callback has not removed the cancelled future yet.
    await rpc.on_result_message(message)
    assert future.cancelled()
    assert not rpc.futures


@pytest.mark.parametrize("decode_error", [False, True])
async def test_cancelled_rpc_while_decoding_reply(decode_error):
    class SlowRPC(RPC):
        async def deserialize_message(self, message):
            await asyncio.sleep(0)
            if decode_error:
                raise ValueError("invalid reply")
            return 42

    rpc = SlowRPC(Mock())
    future, correlation_id = rpc.create_future()
    message = Mock(
        spec=IncomingMessage, correlation_id=correlation_id, type="result"
    )

    rpc.loop.call_soon(future.cancel)
    await rpc.on_result_message(message)
    assert future.cancelled()
    assert not rpc.futures


async def test_cancelled_reply_handler_cancels_pending_rpc():
    """Cancelling the decoder must also wake the caller awaiting its reply."""
    decoding = asyncio.Event()

    class SlowRPC(RPC):
        async def deserialize_message(self, message):
            decoding.set()
            await asyncio.Future()

    rpc = SlowRPC(Mock())
    future, correlation_id = rpc.create_future()
    message = Mock(
        spec=IncomingMessage, correlation_id=correlation_id, type="result"
    )

    handler = asyncio.create_task(rpc.on_result_message(message))
    await asyncio.wait_for(decoding.wait(), timeout=2)
    handler.cancel()
    with pytest.raises(asyncio.CancelledError):
        await handler
    assert future.cancelled()
    assert not rpc.futures


class TestCase:
    async def test_unserializable_call_removes_future(
        self,
        channel: aio_pika.Channel,
    ):
        rpc = await RPC.create(channel, auto_delete=True)
        try:
            with pytest.raises(TypeError):
                await rpc.call("test.rpc", {"lock": Lock()})

            await asyncio.sleep(0)
            assert not rpc.futures
        finally:
            for future in rpc.futures.values():
                future.cancel()
            await rpc.close()

    @pytest.mark.parametrize("channel_closed", [False, True])
    async def test_failed_publish_finishes_future(
        self,
        channel: aio_pika.Channel,
        monkeypatch,
        channel_closed,
    ):
        rpc = await RPC.create(channel, auto_delete=True)
        futures: list[asyncio.Future] = []
        error = RuntimeError("publish failed")

        async def fail_publish(exchange, *args, **kwargs):
            futures.extend(rpc.futures.values())
            if channel_closed:
                rpc.on_close(channel, error)
            raise error

        monkeypatch.setattr(
            type(channel.default_exchange), "publish", fail_publish
        )
        try:
            with pytest.raises(RuntimeError) as exc_info:
                await rpc.call("test.rpc")

            assert exc_info.value is error
            await asyncio.sleep(0)
            assert not rpc.futures
            assert all(future.done() for future in futures)
            assert all(not future._log_traceback for future in futures)
        finally:
            for future in futures:
                if not future.done():
                    future.cancel()
                elif not future.cancelled():
                    future.exception()
            await rpc.close()

    @pytest.mark.parametrize("stage", ["serialize", "publish"])
    async def test_cancelled_call_finishes_future(
        self,
        channel: aio_pika.Channel,
        monkeypatch,
        stage,
    ):
        rpc = await RPC.create(channel, auto_delete=True)
        started = asyncio.Event()

        async def wait_forever(*args, **kwargs):
            started.set()
            await asyncio.Future()

        if stage == "serialize":
            monkeypatch.setattr(type(rpc), "serialize_message", wait_forever)
        else:
            monkeypatch.setattr(
                type(channel.default_exchange), "publish", wait_forever
            )

        task = asyncio.create_task(rpc.call("test.rpc"))
        try:
            await started.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            await asyncio.sleep(0)
            assert not rpc.futures
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            for future in rpc.futures.values():
                future.cancel()
            await rpc.close()

    async def test_simple(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.register("test.rpc", rpc_func, auto_delete=True)

        result = await rpc.proxy.test.rpc(foo=None, bar=None)
        assert result == {"foo": "bar"}

        await rpc.unregister(rpc_func)
        await rpc.close()

        # Close already closed
        await rpc.close()

    async def test_error(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.register("test.rpc", rpc_func, auto_delete=True)

        with pytest.raises(AssertionError):
            await rpc.proxy.test.rpc(foo=True, bar=None)

        await rpc.unregister(rpc_func)
        await rpc.close()

    async def test_unroutable(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.register("test.rpc", rpc_func, auto_delete=True)

        with pytest.raises(MessageProcessError):
            await rpc.proxy.unroutable()

        await rpc.unregister(rpc_func)
        await rpc.close()

    async def test_timed_out(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.register("test.rpc", rpc_func, auto_delete=True)

        await channel.declare_queue(
            "test.timed_out",
            auto_delete=True,
            arguments={"x-dead-letter-exchange": RPC.DLX_NAME},
        )

        with pytest.raises(asyncio.TimeoutError):
            await rpc.call("test.timed_out", expiration=1)

        await rpc.unregister(rpc_func)
        await rpc.close()

    async def test_close_twice(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.close()
        await rpc.close()

    async def test_init_twice(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        await rpc.initialize()

        await rpc.close()

    async def test_send_unknown_message(
        self,
        channel: aio_pika.Channel,
        caplog,
    ):
        rpc = await RPC.create(channel, auto_delete=True)

        body = b"test body"
        with caplog.at_level(logging.WARNING, logger=rpc_logger.name):
            await channel.default_exchange.publish(
                Message(body),
                routing_key=rpc.result_queue.name,
            )

            await asyncio.sleep(0.5)

            for log_record in caplog.records:
                if log_record.levelno == logging.WARNING:
                    break
            else:
                raise pytest.fail("Expected log message")

            incoming = log_record.args[0]

            assert isinstance(incoming, IncomingMessage)
            assert incoming.body == body
            assert (
                "Message without correlation_id was received:"
                in log_record.message
            )

        with caplog.at_level(logging.WARNING, logger=rpc_logger.name):
            await channel.default_exchange.publish(
                Message(body),
                routing_key="should-returned",
            )

            await asyncio.sleep(0.5)

            for log_record in caplog.records:
                if log_record.levelno == logging.WARNING:
                    break
            else:
                raise pytest.fail("Expected log message")

            incoming = log_record.args[0]
            assert isinstance(incoming, IncomingMessage)
            assert incoming.body == body
            assert (
                "Message without correlation_id was received:"
                in log_record.message
            )

        await rpc.close()

    async def test_close_cancelling(
        self,
        channel: aio_pika.Channel,
        event_loop,
    ):
        rpc = await RPC.create(channel, auto_delete=True)

        async def sleeper():
            await asyncio.sleep(60)

        method_name = get_random_name("test", "sleeper")

        await rpc.register(method_name, sleeper, auto_delete=True)

        tasks = set()

        for _ in range(10):
            tasks.add(event_loop.create_task(rpc.call(method_name)))

        await rpc.close()

        logging.info("Waiting for results")
        for task in tasks:
            with pytest.raises(asyncio.CancelledError):
                await task

    async def test_register_twice(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        async def bypass(_: aio_pika.abc.AbstractIncomingMessage):
            return

        await rpc.register("test.sleeper", bypass, auto_delete=True)

        with pytest.raises(RuntimeError):
            await rpc.register(
                "test.sleeper",
                bypass,
                auto_delete=True,
            )

        await rpc.register("test.one", rpc_func, auto_delete=True)

        with pytest.raises(RuntimeError):
            await rpc.register("test.two", rpc_func, auto_delete=True)

        await rpc.unregister(rpc_func)
        await rpc.unregister(rpc_func)

        await rpc.close()

    async def test_register_non_coroutine(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        def bypass(_):
            return

        with pytest.deprecated_call():
            await rpc.register(
                "test.non-coroutine",
                bypass,  # type: ignore
                auto_delete=True,
            )

        async def coro(_):
            return

        with pytest.warns(UserWarning) as record:
            warnings.warn("Test", UserWarning)
            await rpc.register(
                "test.coroutine",
                coro,  # type: ignore
                auto_delete=True,
            )

        assert len([w for w in record if w.category is UserWarning]) == 1

        with pytest.warns() as record:
            warnings.warn("Test", UserWarning)
            await rpc.register(
                "test.coroutine_partial",
                partial(partial(coro)),  # type: ignore
                auto_delete=True,
            )

        assert len([w for w in record if w.category is UserWarning]) == 1

    async def test_non_serializable_result(self, channel: aio_pika.Channel):
        rpc = await RPC.create(channel, auto_delete=True)

        async def bad_func():
            async def inner():
                await asyncio.sleep(0)

            return inner()

        await rpc.register(
            "test.not-serializable",
            bad_func,
            auto_delete=True,
        )

        with pytest.raises(TypeError):
            await rpc.call("test.not-serializable")

    async def test_custom_exchange(self, channel: aio_pika.Channel):
        rpc_ex1 = await RPC.create(channel, auto_delete=True, exchange="ex1")
        rpc_ex2 = await RPC.create(channel, auto_delete=True, exchange="ex2")
        rpc_default = await RPC.create(channel, auto_delete=True)

        await rpc_ex1.register("test.rpc", rpc_func, auto_delete=True)
        result = await rpc_ex1.proxy.test.rpc(foo=None, bar=None)
        assert result == {"foo": "bar"}

        with pytest.raises(MessageProcessError):
            await rpc_ex2.proxy.test.rpc(foo=None, bar=None)

        await rpc_ex2.register("test.rpc", rpc_func2, auto_delete=True)
        result = await rpc_ex2.proxy.test.rpc(foo=None, bar=None)
        assert result == {"foo": "bar2"}

        with pytest.raises(MessageProcessError):
            await rpc_default.proxy.test.rpc(foo=None, bar=None)

        await rpc_default.register("test.rpc", rpc_func, auto_delete=True)
        result = await rpc_default.proxy.test.rpc(foo=None, bar=None)
        assert result == {"foo": "bar"}

        await rpc_ex1.unregister(rpc_func)
        await rpc_ex1.close()

        await rpc_ex2.unregister(rpc_func2)
        await rpc_ex2.close()

        await rpc_default.unregister(rpc_func)
        await rpc_default.close()
