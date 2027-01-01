import asyncio
import uuid
import warnings
from copy import copy
from typing import (
    Literal,
    overload,
    Any,
    Awaitable,
    Callable,
    Dict,
    Optional,
    Tuple,
    Union,
    cast,
)

import aiormq
from aiormq import ChannelInvalidStateError
from pamqp.common import Arguments

from .abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractIncomingMessage,
    AbstractQueueIterator,
    AbstractRobustQueue,
    ConsumerTag,
    TimeoutType,
    get_exchange_name,
)
from .exchange import ExchangeParamType
from .log import get_logger
from .queue import Queue, QueueIterator
from .tools import _arguments_key


log = get_logger(__name__)


class RobustQueue(Queue, AbstractRobustQueue):
    __slots__ = ("_consumers", "_bindings")

    _consumers: Dict[ConsumerTag, Dict[str, Any]]
    _bindings: Dict[
        Tuple[Union[AbstractExchange, str], str, str],
        Dict[str, Any],
    ]

    def __init__(
        self,
        channel: AbstractChannel,
        name: Optional[str],
        durable: bool = False,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: Arguments = None,
        passive: bool = False,
    ):

        super().__init__(
            channel=channel,
            name=name or f"amq_{uuid.uuid4().hex}",
            durable=durable,
            exclusive=exclusive,
            auto_delete=auto_delete,
            arguments=arguments,
            passive=passive,
        )

        self._consumers = {}
        self._bindings = {}

    async def restore(self, channel: Any = None) -> None:
        if channel is not None:
            warnings.warn(
                "Channel argument will be ignored because you "
                "don't need to pass this anymore.",
                DeprecationWarning,
            )

        await self.declare()
        bindings = tuple(self._bindings.items())
        consumers = tuple(self._consumers.items())

        for (exchange, routing_key, _), kwargs in bindings:
            await self.bind(exchange, routing_key, **kwargs)

        for consumer_tag, kwargs in consumers:
            # A previous await may have let cancel() remove or replace
            # this consumer. Don't write it back if cancelled mid-RPC either.
            if self._consumers.get(consumer_tag) is kwargs:
                await self.consume(
                    consumer_tag=consumer_tag, robust=False, **kwargs
                )

    async def _probe(self, channel: aiormq.abc.AbstractChannel) -> None:
        await channel.queue_declare(
            queue=self.name,
            durable=self.durable,
            exclusive=self.exclusive,
            auto_delete=self.auto_delete,
            arguments=self.arguments,
            passive=self.passive,
            timeout=5,
        )
        for (exchange, routing_key, _), kwargs in tuple(self._bindings.items()):
            await channel.queue_bind(
                queue=self.name,
                exchange=get_exchange_name(exchange),
                routing_key=routing_key,
                timeout=5,
                **kwargs,
            )

    async def delete(
        self,
        *,
        if_unused: bool = True,
        if_empty: bool = True,
        timeout: TimeoutType = None,
    ) -> aiormq.spec.Queue.DeleteOk:
        return await self.channel.queue_delete(
            self.name,
            if_unused=if_unused,
            if_empty=if_empty,
            timeout=timeout,
        )

    async def bind(
        self,
        exchange: ExchangeParamType,
        routing_key: Optional[str] = None,
        *,
        arguments: Arguments = None,
        timeout: TimeoutType = None,
        robust: bool = True,
    ) -> aiormq.spec.Queue.BindOk:
        if routing_key is None:
            routing_key = self.name

        result = await super().bind(
            exchange=exchange,
            routing_key=routing_key,
            arguments=arguments,
            timeout=timeout,
        )

        if robust:
            key = (exchange, routing_key, _arguments_key(arguments))
            self._bindings[key] = dict(arguments=copy(arguments))

        return result

    async def unbind(
        self,
        exchange: ExchangeParamType,
        routing_key: Optional[str] = None,
        arguments: Arguments = None,
        timeout: TimeoutType = None,
    ) -> aiormq.spec.Queue.UnbindOk:
        if routing_key is None:
            routing_key = self.name

        result = await super().unbind(
            exchange,
            routing_key,
            arguments,
            timeout,
        )
        exchange_name = get_exchange_name(exchange)
        arguments_key = _arguments_key(arguments)
        for key in tuple(self._bindings):
            bound_exchange, bound_key, bound_arguments = key
            if (
                get_exchange_name(bound_exchange) == exchange_name
                and bound_key == routing_key
                and bound_arguments == arguments_key
            ):
                self._bindings.pop(key, None)

        return result

    async def consume(
        self,
        callback: Callable[[AbstractIncomingMessage], Awaitable[Any]],
        no_ack: bool = False,
        exclusive: bool = False,
        arguments: Arguments = None,
        consumer_tag: Optional[ConsumerTag] = None,
        timeout: TimeoutType = None,
        robust: bool = True,
    ) -> ConsumerTag:
        consumer_tag = await super().consume(
            consumer_tag=consumer_tag,
            timeout=timeout,
            callback=callback,
            no_ack=no_ack,
            exclusive=exclusive,
            arguments=arguments,
        )

        if robust:
            self._consumers[consumer_tag] = dict(
                callback=callback,
                no_ack=no_ack,
                exclusive=exclusive,
                arguments=arguments,
            )

        return consumer_tag

    @overload
    async def cancel(
        self,
        consumer_tag: ConsumerTag,
        timeout: TimeoutType = None,
        nowait: Literal[False] = False,
    ) -> aiormq.spec.Basic.CancelOk: ...

    @overload
    async def cancel(
        self,
        consumer_tag: ConsumerTag,
        timeout: TimeoutType = None,
        nowait: Literal[True] = True,
    ) -> None: ...

    @overload
    async def cancel(
        self,
        consumer_tag: ConsumerTag,
        timeout: TimeoutType = None,
        nowait: bool = False,
    ) -> aiormq.spec.Basic.CancelOk | None: ...

    async def cancel(
        self,
        consumer_tag: ConsumerTag,
        timeout: TimeoutType = None,
        nowait: bool = False,
    ) -> aiormq.spec.Basic.CancelOk | None:
        # A requested cancellation must also prevent restoration if the RPC
        # times out or is cancelled before Basic.CancelOk arrives.
        self._consumers.pop(consumer_tag, None)
        return await super().cancel(consumer_tag, timeout, nowait)

    def iterator(self, **kwargs: Any) -> AbstractQueueIterator:
        return RobustQueueIterator(self, **kwargs)


class RobustQueueIterator(QueueIterator):
    """Queue iterator that survives channel reconnection.

    This iterator handles channel disconnection/reconnection gracefully
    by waiting for channel restoration instead of raising StopAsyncIteration.
    """

    RETRY_DELAY: float = 0.5

    def __init__(self, queue: Queue, **kwargs: Any):
        super().__init__(queue, **kwargs)

        # Remove close callback to survive reconnection
        self._amqp_queue.close_callbacks.discard(self._queue_closed_callback)

        # But listen to connection close to stop iteration when
        # connection is intentionally closed
        channel = self._amqp_queue.channel
        if hasattr(channel, "_connection"):
            connection = channel._connection
            self._wake_up_on(
                cast(asyncio.Future, connection.closed()),
                self._on_connection_closed,
            )

    def _on_connection_closed(self, _: asyncio.Future) -> None:
        """Handle connection closed - set _closed to stop iteration."""
        if not self._closed.done():
            self._closed.set_result(True)
        self._message_or_closed.set()

    async def close(self) -> None:
        """Close the iterator and stop restoring its consumer.

        While the channel is closed, Basic.Cancel cannot be sent, so the
        consumer would stay registered for recovery and the next
        reconnection would subscribe this closed iterator again.
        """
        consumer_tag = self.consumer_tag
        if consumer_tag is not None and isinstance(
            self._amqp_queue, RobustQueue
        ):
            self._amqp_queue._consumers.pop(consumer_tag, None)
        await super().close()

    async def consume(self) -> None:
        """Consume with retry on channel errors.

        Waits for channel to be ready before consuming, with backoff delay
        between retries to prevent CPU spinning during reconnection.
        """
        while True:
            try:
                # Wait for channel to be fully ready before consuming
                channel = self._amqp_queue.channel
                if hasattr(channel, "ready"):
                    await channel.ready()

                return await super().consume()
            except ChannelInvalidStateError:
                # A connection closed on purpose is never restored
                if hasattr(channel, "_connection"):
                    connection = channel._connection
                    if connection.is_closed or connection.close_called:
                        raise
                log.debug(
                    "Channel invalid state in %r, waiting for restoration",
                    self,
                )
                # Backoff to prevent CPU spinning during reconnection
                await asyncio.sleep(self.RETRY_DELAY)

    async def __anext__(self) -> AbstractIncomingMessage:
        """Get next message, handling reconnection gracefully.

        During reconnection, the queue may be empty and _message_or_closed
        may be set due to channel closure. In robust mode, we wait for
        reconnection instead of raising StopAsyncIteration.
        """
        while True:
            # Check if explicitly closed
            if self._closed.done():
                raise StopAsyncIteration

            if not hasattr(self, "_consumer_tag"):
                await self.consume()

            timeout: Optional[float] = self._consume_kwargs.get("timeout")

            if not self._message_or_closed.is_set():
                coroutine: Awaitable[Any] = self._message_or_closed.wait()
                if timeout is not None and timeout > 0:
                    coroutine = asyncio.wait_for(coroutine, timeout=timeout)

                try:
                    await coroutine
                except (asyncio.TimeoutError, asyncio.CancelledError):
                    # Handle timeout same as parent class
                    if timeout is not None:
                        timeout_val = (
                            timeout
                            if timeout > 0
                            else self.DEFAULT_CLOSE_TIMEOUT
                        )
                        log.info(
                            "%r closing with timeout %d seconds",
                            self,
                            timeout_val,
                        )

                    task = asyncio.create_task(self.close())
                    close_coro: Awaitable[Any] = task
                    if timeout is not None:
                        close_coro = asyncio.wait_for(
                            asyncio.shield(task),
                            timeout=timeout_val,
                        )

                    try:
                        await close_coro
                    except asyncio.TimeoutError:
                        self._QueueIterator__closing = task

                    raise

            # Check queue for messages
            if not self._queue.empty():
                msg = self._queue.get_nowait()

                if (
                    self._queue.empty()
                    and not self._amqp_queue.channel.is_closed
                    and not self._closed.done()
                ):
                    self._message_or_closed.clear()

                return msg

            # Queue is empty - check if this is a reconnection scenario
            channel = self._amqp_queue.channel
            if hasattr(channel, "ready"):
                # This is a RobustChannel - check if connection is still alive
                if hasattr(channel, "_connection"):
                    connection = channel._connection
                    # Only wait for reconnection if connection wasn't
                    # intentionally closed
                    if not connection.is_closed and not connection.close_called:
                        # Connection is alive, channel is being restored
                        log.debug(
                            "%r queue empty during channel restoration, "
                            "waiting for reconnection",
                            self,
                        )

                        # Clear the event and wait for channel restoration
                        self._message_or_closed.clear()

                        try:
                            # Wait for channel to become ready
                            await asyncio.wait_for(
                                channel.ready(),
                                timeout=60.0,
                            )

                            # Re-establish consumer if needed
                            if not hasattr(self, "_consumer_tag"):
                                await self.consume()

                            # Continue loop to wait for new messages
                            continue
                        except asyncio.TimeoutError:
                            log.error(
                                "%r timeout waiting for channel reconnection",
                                self,
                            )
                            raise StopAsyncIteration

            # Truly empty and not reconnecting - stop iteration
            raise StopAsyncIteration


__all__ = ("RobustQueue",)
