import asyncio
import logging
import os
import sys
import textwrap
from contextlib import suppress
from unittest.mock import AsyncMock, Mock

import pytest
from aiormq.exceptions import ChannelInvalidStateError, ConnectionClosed
from yarl import URL

from aio_pika import (
    Connection,
    RobustChannel,
    RobustConnection,
    RobustQueue,
    connect_robust,
)


@pytest.mark.parametrize("closed", [False, True])
async def test_restore_waiting_for_lock_stops_on_connection_close(
    closed,
    monkeypatch,
):
    connection = Mock(is_closed=False, close_called=False)
    channel = RobustChannel(connection)
    reopen = AsyncMock()
    monkeypatch.setattr(channel, "reopen", reopen)
    lock = getattr(channel, "_RobustChannel__restore_lock")
    await lock.acquire()
    task = asyncio.create_task(channel.restore())
    await asyncio.sleep(0)
    connection.is_closed = closed
    connection.close_called = not closed
    lock.release()
    await asyncio.wait_for(task, 1)
    reopen.assert_not_awaited()


@pytest.mark.parametrize("closed", [False, True])
async def test_channel_operations_fail_after_connection_close(closed):
    # A closed RobustConnection never becomes ready again (#253)
    connection = Mock(is_closed=closed, close_called=not closed)
    connection.ready = AsyncMock(side_effect=asyncio.Event().wait)
    channel = RobustChannel(connection)
    with pytest.raises(ChannelInvalidStateError):
        await asyncio.wait_for(channel.get_underlay_channel(), 1)
    with pytest.raises(ChannelInvalidStateError):
        await asyncio.wait_for(channel.ready(), 1)


@pytest.mark.parametrize("closed", [False, True])
async def test_queue_iterator_fails_after_connection_close(closed):
    # The iterator must not retry forever after a deliberate close (#253)
    connection = Mock(is_closed=closed, close_called=not closed)
    connection.ready = AsyncMock(side_effect=asyncio.Event().wait)
    queue = RobustQueue(RobustChannel(connection), "test")

    async def enter():
        async with queue.iterator():
            pass

    with pytest.raises(ChannelInvalidStateError):
        await asyncio.wait_for(enter(), 1)
    with pytest.raises(ChannelInvalidStateError):
        await asyncio.wait_for(anext(queue.iterator()), 1)


@pytest.mark.parametrize("explicit_reason", [False, True])
async def test_connection_close_does_not_restore_channels(
    amqp_url,
    explicit_reason,
    monkeypatch,
    caplog,
):
    caplog.set_level(logging.ERROR)
    for _ in range(3):
        connection = await connect_robust(amqp_url)
        channels = [await connection.channel() for _ in range(3)]
        restores = []
        for channel in channels:
            restore = AsyncMock(wraps=channel.restore)
            monkeypatch.setattr(channel, "restore", restore)
            restores.append(restore)
        if explicit_reason:
            await asyncio.wait_for(connection.close(ConnectionClosed), 10)
        else:
            await asyncio.wait_for(connection.close(), 10)
        await connection.close()
        for restore in restores:
            restore.assert_not_awaited()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


@pytest.mark.parametrize("shutdown", [False, True])
async def test_close_during_restore_preserves_unrelated_errors(
    shutdown,
    monkeypatch,
):
    connection = Mock(is_closed=False, close_called=False)
    channel = RobustChannel(connection)
    getattr(channel, "_RobustChannel__restored").set()
    error = RuntimeError("transport closed during reopen")

    async def reopen():
        connection.close_called = shutdown
        raise error

    monkeypatch.setattr(channel, "reopen", reopen)
    closing = asyncio.get_running_loop().create_future()
    reason = ConnectionClosed(320, "broker closed connection")
    closing.set_exception(reason)
    if shutdown:
        assert await channel._on_close(closing) is reason
    else:
        with pytest.raises(RuntimeError) as raised:
            await channel._on_close(closing)
        assert raised.value is error


async def test_connection_close_during_channel_reopen(
    amqp_url,
    monkeypatch,
    caplog,
):
    caplog.set_level(logging.ERROR)
    connection = await connect_robust(amqp_url)
    channel = await connection.channel()
    underlay = await channel.get_underlay_channel()
    assert isinstance(channel, RobustChannel)
    assert channel._channel is not None
    close_callback = channel._channel.close_callback
    entered = asyncio.Event()
    release = asyncio.Event()
    original_open = channel._open

    async def delayed_open():
        entered.set()
        await release.wait()
        await original_open()

    monkeypatch.setattr(channel, "_open", delayed_open)
    closing_channel = asyncio.create_task(underlay.close())
    try:
        await asyncio.wait_for(entered.wait(), 10)
        closing_connection = asyncio.create_task(connection.close())
        await asyncio.wait_for(closing_connection, 10)
        assert connection.close_called
        release.set()
        await asyncio.wait_for(
            asyncio.gather(closing_channel, close_callback.wait()),
            10,
        )
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    finally:
        release.set()
        await connection.close()
        await asyncio.gather(closing_channel, return_exceptions=True)


async def test_reconnection_task_stops_on_external_cancel_without_close(
    monkeypatch,
):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked_connect(self, timeout=None):
        entered.set()
        await release.wait()

    monkeypatch.setattr(Connection, "connect", blocked_connect)

    connection = RobustConnection(
        URL(
            "amqp://guest:guest@localhost/?reconnect_interval=0.05&fail_fast=0"
        ),
        loop=asyncio.get_running_loop(),
    )
    connect_task = asyncio.create_task(connection.connect())
    reconnection_task = None
    try:
        await asyncio.wait_for(entered.wait(), 5)
        reconnection_task = getattr(
            connection, "_RobustConnection__reconnection_task"
        )
        assert reconnection_task is not None
        reconnection_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(reconnection_task), 1)
    finally:
        release.set()
        if reconnection_task is not None and not reconnection_task.done():
            reconnection_task.cancel()
            with suppress(asyncio.CancelledError):
                await reconnection_task
        connect_task.cancel()
        with suppress(asyncio.CancelledError):
            await connect_task
        await connection.close()


async def test_asyncio_run_exits_when_cancelled_during_reconnect():
    script = textwrap.dedent(
        """
        import asyncio
        from yarl import URL
        from aio_pika import Connection, RobustConnection

        entered = None
        release = None

        async def blocked_connect(self, timeout=None):
            assert entered is not None
            assert release is not None
            entered.set()
            await release.wait()

        Connection.connect = blocked_connect

        async def main() -> None:
            global entered, release
            loop = asyncio.get_running_loop()
            entered = asyncio.Event()
            release = asyncio.Event()
            connection = RobustConnection(
                URL(
                    "amqp://guest:guest@localhost/"
                    "?reconnect_interval=0.05&fail_fast=0"
                ),
                loop=loop,
            )
            connect_task = asyncio.create_task(connection.connect())
            await entered.wait()
            current_task = asyncio.current_task()
            assert current_task is not None
            current_task.cancel()
            await connect_task

        try:
            asyncio.run(main())
        except asyncio.CancelledError:
            raise SystemExit(0)
        raise SystemExit("expected CancelledError")
        """
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        script,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), 5)
    except TimeoutError:
        proc.kill()
        await proc.wait()
        pytest.fail("asyncio.run hung instead of exiting on cancellation")
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert proc.returncode == 0, (
        f"subprocess exited with {proc.returncode}: "
        f"stdout={stdout.decode()} stderr={stderr.decode()}"
    )


async def test_internal_cancelled_error_during_connect_still_retries(
    monkeypatch,
):
    attempts = 0

    async def flaky_connect(self, timeout=None):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise asyncio.CancelledError
        self.connected.set()

    monkeypatch.setattr(Connection, "connect", flaky_connect)

    connection = RobustConnection(
        URL(
            "amqp://guest:guest@localhost/?reconnect_interval=0.01&fail_fast=0"
        ),
        loop=asyncio.get_running_loop(),
    )
    try:
        await asyncio.wait_for(connection.connect(), 2)
        assert attempts == 2
        assert connection.connected.is_set()
    finally:
        await connection.close()
