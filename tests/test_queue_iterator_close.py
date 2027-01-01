import asyncio
import gc
import weakref
from unittest.mock import AsyncMock, MagicMock

import pytest

from aio_pika.queue import Queue, QueueIterator
from aio_pika.robust_queue import RobustQueueIterator


@pytest.fixture(params=[QueueIterator, RobustQueueIterator])
async def iterator(request):
    queue = MagicMock()
    queue.channel.closed.return_value = (
        asyncio.get_running_loop().create_future()
    )
    queue.channel._connection.closed.return_value = (
        asyncio.get_running_loop().create_future()
    )
    result = request.param(queue, timeout=0.01)
    result._consumer_tag = "test-consumer"
    return result


@pytest.mark.parametrize("close_error", [None, RuntimeError, TimeoutError])
@pytest.mark.parametrize(
    "body_error", [None, ValueError, asyncio.CancelledError]
)
async def test_context_observes_deferred_close(
    iterator, monkeypatch, caplog, close_error, body_error
):
    release = asyncio.Event()
    finished = asyncio.Event()
    calls = 0

    async def close():
        nonlocal calls
        calls += 1
        try:
            await release.wait()
            if close_error:
                raise close_error("cleanup failed")
        finally:
            finished.set()

    monkeypatch.setattr(iterator, "close", close)
    try:
        with pytest.raises(TimeoutError):
            await anext(iterator)
        closing = iterator._QueueIterator__closing
        release.set()
        await finished.wait()

        async def exit_context():
            async with iterator:
                if body_error:
                    raise body_error("original error")

        expected = body_error or close_error
        if expected:
            with pytest.raises(expected) as exc:
                await exit_context()
            assert str(exc.value) == (
                "original error" if body_error else "cleanup failed"
            )
        else:
            await exit_context()
        assert calls == 1
        assert not hasattr(iterator, "_QueueIterator__closing")
        assert iterator._closed.done()
        if body_error and close_error:
            assert "cleanup failed" in caplog.text
    finally:
        release.set()
        closing = getattr(iterator, "_QueueIterator__closing", None)
        if closing is not None:
            await asyncio.gather(closing, return_exceptions=True)


async def test_context_cancels_expired_cleanup(iterator, monkeypatch):
    finished = asyncio.Event()

    async def close():
        try:
            await asyncio.Future()
        finally:
            finished.set()

    monkeypatch.setattr(iterator, "close", close)
    with pytest.raises(TimeoutError):
        await anext(iterator)
    closing = iterator._QueueIterator__closing
    exiting = asyncio.create_task(iterator.__aexit__(None, None, None))
    try:
        done, _ = await asyncio.wait({exiting}, timeout=1)
        assert exiting in done
        await exiting
        assert closing.done()
        assert finished.is_set()
        assert not hasattr(iterator, "_QueueIterator__closing")
        assert iterator._closed.done()
    finally:
        exiting.cancel()
        closing.cancel()
        await asyncio.gather(exiting, closing, return_exceptions=True)


async def test_repeated_cancellation_during_deferred_close(
    iterator, monkeypatch
):
    cancelling = asyncio.Event()

    async def close():
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            cancelling.set()
            await asyncio.Future()

    monkeypatch.setattr(iterator, "close", close)
    with pytest.raises(TimeoutError):
        await anext(iterator)
    closing = iterator._QueueIterator__closing
    exiting = asyncio.create_task(
        iterator.__aexit__(
            asyncio.CancelledError, asyncio.CancelledError(), None
        )
    )
    try:
        await asyncio.wait_for(cancelling.wait(), 1)
        exiting.cancel("second cancellation")
        done, _ = await asyncio.wait({exiting}, timeout=1)
        assert exiting in done
        with pytest.raises(asyncio.CancelledError, match="second cancellation"):
            await exiting
        assert closing.done()
        assert iterator._closed.done()
    finally:
        exiting.cancel()
        closing.cancel()
        await asyncio.gather(exiting, closing, return_exceptions=True)


async def test_queue_close_notifies_live_iterator(monkeypatch):

    channel = MagicMock(is_closed=False)
    channel.closed.return_value = asyncio.get_running_loop().create_future()
    queue = Queue(channel, "queue", False, False, False, None)
    cancel = AsyncMock()
    monkeypatch.setattr(Queue, "cancel", cancel)
    iterator = QueueIterator(queue)
    iterator._consumer_tag = "consumer"
    message = MagicMock()
    message.nack = AsyncMock()
    await iterator.on_message(message)

    await queue.close_callbacks(None)

    assert iterator._closed.done()
    cancel.assert_awaited_once_with("consumer")
    message.nack.assert_awaited_once_with(requeue=True, multiple=False)
    with pytest.raises(StopAsyncIteration):
        await anext(iterator)


async def test_robust_iterator_keeps_recovery_on_channel_close(monkeypatch):

    channel = MagicMock(is_closed=True)
    channel.closed.return_value = asyncio.get_running_loop().create_future()
    channel._connection.closed.return_value = (
        asyncio.get_running_loop().create_future()
    )
    queue = Queue(channel, "queue", False, False, False, None)
    cancel = AsyncMock()
    monkeypatch.setattr(Queue, "cancel", cancel)
    iterator = RobustQueueIterator(queue)
    iterator._consumer_tag = "consumer"

    assert len(queue.close_callbacks) == 1

    # Unlike ordinary iterators, robust iterators must keep the
    # subscription and only close permanently on connection shutdown.
    await queue.close_callbacks(None)

    assert not iterator._closed.done()
    assert iterator.consumer_tag == "consumer"
    cancel.assert_not_awaited()
    channel._connection.closed.return_value.set_result(True)
    await asyncio.sleep(0)
    assert iterator._closed.done()


async def test_queue_callbacks_do_not_keep_unused_iterator_alive():
    channel = MagicMock()
    channel.closed.return_value = asyncio.get_running_loop().create_future()
    queue = Queue(channel, "queue", False, False, False, None)
    iterator = QueueIterator(queue)
    reference = weakref.ref(iterator)

    assert len(queue.close_callbacks) == 2
    del iterator
    gc.collect()
    assert reference() is None
    assert len(queue.close_callbacks) == 0
