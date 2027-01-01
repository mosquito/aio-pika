import asyncio
import logging
from copy import copy
from threading import Event, Thread
from types import coroutine
from typing import Any, List
from unittest import mock

import pytest

from aio_pika.tools import (
    CallbackCollection,
    OneShotCallback,
    create_task,
    ensure_awaitable,
)


log = logging.getLogger(__name__)


# noinspection PyTypeChecker
class TestCase:
    @pytest.fixture
    def instance(self) -> mock.MagicMock:
        return mock.MagicMock()

    @pytest.fixture
    def collection(self, instance):
        return CallbackCollection(instance)

    def test_basic(self, collection):
        def func(sender, *args, **kwargs):
            pass

        collection.add(func)

        assert func in collection

        with pytest.raises(ValueError):
            collection.add(None)

        collection.remove(func)

        with pytest.raises(LookupError):
            collection.remove(func)

        for _ in range(10):
            collection.add(func)

        assert len(collection) == 1

        collection.freeze()

        with pytest.raises(RuntimeError):
            collection.freeze()

        assert len(collection) == 1

        with pytest.raises(RuntimeError):
            collection.add(func)

        with pytest.raises(RuntimeError):
            collection.remove(func)

        with pytest.raises(RuntimeError):
            collection.clear()

        collection2 = copy(collection)
        collection.unfreeze()

        assert not copy(collection).is_frozen

        assert collection.is_frozen != collection2.is_frozen

        with pytest.raises(RuntimeError):
            collection.unfreeze()

        collection.clear()
        assert collection2
        assert not collection

    def test_callback_call(self, collection):
        l1: List[Any] = list()
        l2: List[Any] = list()

        assert l1 == l2

        collection.add(lambda sender, x: l1.append(x))
        collection.add(lambda sender, x: l2.append(x))

        collection(1)
        collection(2)

        assert l1 == l2
        assert l1 == [1, 2]

    @pytest.mark.parametrize("operation", ["remove", "clear", "add"])
    @pytest.mark.parametrize("weak", [False, True])
    def test_callback_can_mutate_collection(self, collection, operation, weak):
        entered = Event()
        calls: List[str] = []
        errors: List[Exception] = []

        def added(sender):
            calls.append("added")

        def callback(sender):
            calls.append("callback")
            entered.set()
            if operation == "remove":
                collection.remove(callback)
            elif operation == "clear":
                collection.clear()
            else:
                collection.add(added)

        def dispatch():
            try:
                collection()
            except Exception as exc:
                errors.append(exc)

        collection.add(callback, weak=weak)
        worker = Thread(target=dispatch, daemon=True)
        worker.start()
        assert entered.wait(1)
        worker.join(1)
        assert not worker.is_alive()
        assert not errors
        assert calls == ["callback"]

        collection()
        if operation == "add":
            assert calls.count("callback") == 2
            assert calls.count("added") == 1
        else:
            assert not collection
            assert calls == ["callback"]

    async def test_blank_awaitable_callback(self, collection):
        await collection()

    async def test_awaitable_callback(
        self,
        event_loop,
        collection,
        instance,
    ):
        future = event_loop.create_future()

        shared = []

        async def coro(arg):
            shared.append(arg)

        def task_maker(arg):
            return event_loop.create_task(coro(arg))

        collection.add(future.set_result)
        collection.add(coro)
        collection.add(task_maker)

        await collection()

        assert shared == [instance, instance]
        assert await future == instance

    async def test_collection_create_tasks(
        self,
        event_loop,
        collection,
        instance,
    ):
        future = event_loop.create_future()

        async def coro(arg):
            await asyncio.sleep(0.5)
            future.set_result(arg)

        collection.add(coro)

        # noinspection PyAsyncCall
        collection()

        assert await future == instance

    async def test_collection_run_tasks_parallel(self, collection):
        class Callable:
            def __init__(self):
                self.counter = 0

            async def __call__(self, *args, **kwargs):
                await asyncio.sleep(1)
                self.counter += 1

        callables = [Callable() for _ in range(100)]

        for callable in callables:
            collection.add(callable)

        await asyncio.wait_for(collection(), timeout=2)

        assert [c.counter for c in callables] == [1] * 100

    async def test_callback_errors_are_logged(self, collection, caplog):
        calls: List[str] = []

        def sync_callback(sender):
            raise ValueError("sync callback failed")

        async def async_callback(sender):
            await asyncio.sleep(0)
            raise ValueError("async callback failed")

        async def good_callback(sender):
            await asyncio.sleep(0)
            calls.append("good")

        collection.add(sync_callback)
        collection.add(async_callback)
        collection.add(good_callback)

        with caplog.at_level(logging.ERROR, logger="aio_pika.tools"):
            await collection()

        assert calls == ["good"]
        messages = sorted(record.getMessage() for record in caplog.records)
        assert messages == sorted(
            f"Callback {callback!r} error: ValueError: {text}"
            for callback, text in (
                (sync_callback, "sync callback failed"),
                (async_callback, "async callback failed"),
            )
        )

    async def test_nested_callback_error_is_logged_once(
        self, collection, instance, caplog
    ):
        async def callback(sender):
            raise ValueError("nested callback failed")

        nested: CallbackCollection[Any, ...] = CallbackCollection(instance)
        nested.add(callback)
        collection.add(nested)

        with caplog.at_level(logging.ERROR, logger="aio_pika.tools"):
            await collection()

        assert [record.getMessage() for record in caplog.records] == [
            f"Callback {callback!r} error: ValueError: nested callback failed"
        ]

    async def test_cancelled_callback_is_not_logged(self, collection, caplog):
        started = asyncio.Event()

        async def callback(sender):
            started.set()
            await asyncio.Event().wait()

        collection.add(callback)

        with caplog.at_level(logging.DEBUG, logger="aio_pika.tools"):
            waiter = asyncio.ensure_future(collection())
            await started.wait()
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)

        assert not caplog.records


class TestEnsureAwaitable:
    async def test_non_coroutine(self):
        with pytest.deprecated_call(match="You probably registering the"):
            func = ensure_awaitable(lambda x: x * x)

        with pytest.deprecated_call(match="Function"):
            assert await func(2) == 4

        with pytest.deprecated_call(match="Function"):
            assert await func(4) == 16

    async def test_coroutine(self):
        async def square(x):
            return x * x

        func = ensure_awaitable(square)
        assert await func(2) == 4
        assert await func(4) == 16

    async def test_generator_based_coroutine(self):
        @coroutine
        def square(x):
            yield from asyncio.sleep(0).__await__()
            return x * x

        with pytest.deprecated_call(match="You probably registering the"):
            func = ensure_awaitable(square)

        assert await func(2) == 4

    async def test_something_awaitable_returned(self):

        def non_coro(x):
            async def coro(x):
                return x * x

            return coro(x)

        with pytest.deprecated_call(match="You probably registering the"):
            func = ensure_awaitable(non_coro)

        assert await func(2) == 4

    async def test_something_non_awaitable_returned(self):

        def non_coro(x):
            def coro(x):
                return x * x

            return coro(x)

        with pytest.deprecated_call(match="You probably registering the"):
            func = ensure_awaitable(non_coro)

        with pytest.deprecated_call(match="Function"):
            assert await func(2) == 4


@pytest.mark.filterwarnings("error::RuntimeWarning")
async def test_create_task_async_callable(event_loop):
    class Callback:
        async def __call__(self, value, *, increment):
            await asyncio.sleep(0)
            return value + increment

    assert (
        await create_task(
            Callback(),
            40,
            increment=2,
            loop=event_loop,
        )
        == 42
    )


@pytest.mark.filterwarnings("error::RuntimeWarning")
async def test_create_task_async_callable_exception(caplog):
    error = ValueError("callback failed")
    loop = asyncio.get_running_loop()
    loop_errors: List[Any] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(
        lambda _, context: loop_errors.append(context),
    )

    class Callback:
        async def __call__(self):
            raise error

    try:
        with caplog.at_level(logging.DEBUG, logger="aio_pika.tools"):
            with pytest.raises(ValueError) as caught:
                await create_task(Callback())

        assert caught.value is error
        assert [r.exc_info[1] for r in caplog.records if r.exc_info] == [
            error,
        ]
        assert not loop_errors
    finally:
        loop.set_exception_handler(previous_handler)


async def test_create_task_callable_class():
    class Callback:
        def __init__(self, value):
            self.value = value

        async def __call__(self):
            return self.value

    # Exercise the existing synchronous factory path.
    callback: Callback = await create_task(Callback, 42)  # type: ignore[arg-type]

    assert isinstance(callback, Callback)
    assert await callback() == 42


@pytest.mark.parametrize("shadow", [False, True])
async def test_create_task_sync_callable(shadow):
    class Callback:
        def __call__(self, value):
            return value + 1

    callback = Callback()
    call = mock.AsyncMock() if shadow else callback.__call__
    with mock.patch.object(callback, "__call__", call):
        assert await create_task(callback, 41) == 42


@pytest.mark.parametrize("timeout", [False, True])
async def test_one_shot_waiters_are_independent(timeout, create_task):
    started = asyncio.Event()
    release = asyncio.Event()
    completed = mock.Mock()

    async def callback():
        started.set()
        await release.wait()
        completed()

    one_shot = OneShotCallback(callback)
    callback_task = asyncio.ensure_future(one_shot())

    async def wait(entered, delay=None):
        async with asyncio.timeout(delay):
            entered.set()
            return await one_shot.wait()

    first_entered = asyncio.Event()
    second_entered = asyncio.Event()

    try:
        async with asyncio.timeout(5):
            await started.wait()
            second = create_task(wait(second_entered))
            await second_entered.wait()
            first = create_task(wait(first_entered, 0 if timeout else None))
            await first_entered.wait()

            if timeout:
                with pytest.raises(TimeoutError):
                    await first
            else:
                first.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await first

            assert not second.done()
            assert not callback_task.done()
            release.set()
            assert await second is True
            completed.assert_called_once_with()
    finally:
        release.set()
        await asyncio.gather(callback_task, return_exceptions=True)


async def test_one_shot_wait_returns_completion_result():
    one_shot = OneShotCallback(mock.AsyncMock())
    with mock.patch.object(
        one_shot.finished,
        "set",
        wraps=one_shot.finished.set,
    ) as finish:
        await one_shot()
        assert await asyncio.wait_for(one_shot.wait(), 1) is True
        finish.assert_called_once_with()


async def test_one_shot_cancelled_before_start_still_finishes():
    callback = mock.AsyncMock()
    one_shot = OneShotCallback(callback)
    task = asyncio.ensure_future(one_shot())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert await asyncio.wait_for(one_shot.wait(), 1) is True
    callback.assert_not_called()
    assert not hasattr(one_shot, "callback")
