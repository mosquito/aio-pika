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
async def test_create_task_async_callable_exception():
    error = ValueError("callback failed")

    class Callback:
        async def __call__(self):
            await asyncio.sleep(0)
            raise error

    with pytest.raises(ValueError) as caught:
        await create_task(Callback())

    assert caught.value is error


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


async def test_one_shot_wait_cancellation_cancels_callback():
    started = asyncio.Event()

    async def callback():
        started.set()
        await asyncio.Event().wait()

    one_shot = OneShotCallback(callback)
    callback_task = asyncio.ensure_future(one_shot())
    await started.wait()
    waiter = asyncio.create_task(one_shot.wait())
    try:
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        await asyncio.sleep(0)
        assert callback_task.cancelled()
    finally:
        waiter.cancel()
        callback_task.cancel()
        await asyncio.gather(waiter, callback_task, return_exceptions=True)


async def test_one_shot_wait_returns_completion_result():
    async def callback():
        pass

    one_shot = OneShotCallback(callback)
    await one_shot()
    assert await one_shot.wait() is True


async def test_one_shot_cancelled_before_start_still_finishes():
    async def callback():
        await asyncio.Event().wait()

    one_shot = OneShotCallback(callback)
    waiter = asyncio.create_task(one_shot.wait())
    await asyncio.sleep(0)
    waiter.cancel()
    callback_task = asyncio.ensure_future(one_shot())
    await asyncio.gather(waiter, callback_task, return_exceptions=True)
    await asyncio.sleep(0)

    assert callback_task.cancelled()
    assert one_shot.finished.is_set()
    assert not hasattr(one_shot, "callback")
