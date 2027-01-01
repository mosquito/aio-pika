import asyncio
import warnings
from copy import copy
from typing import Any, Dict, Tuple, Union

import aiormq
from pamqp.common import Arguments

from .abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractRobustExchange,
    ExchangeParamType,
    TimeoutType,
    get_exchange_name,
)
from .exchange import Exchange, ExchangeType
from .log import get_logger
from .tools import _arguments_key


log = get_logger(__name__)


class RobustExchange(Exchange, AbstractRobustExchange):
    """Exchange abstraction"""

    _bindings: Dict[
        Tuple[Union[AbstractExchange, str], str, str],
        Dict[str, Any],
    ]

    def __init__(
        self,
        channel: AbstractChannel,
        name: str,
        type: Union[ExchangeType, str] = ExchangeType.DIRECT,
        *,
        auto_delete: bool = False,
        durable: bool = False,
        internal: bool = False,
        passive: bool = False,
        arguments: Arguments = None,
    ):
        super().__init__(
            channel=channel,
            name=name,
            type=type,
            auto_delete=auto_delete,
            durable=durable,
            internal=internal,
            passive=passive,
            arguments=arguments,
        )

        self._bindings = {}
        self.__restore_lock = asyncio.Lock()

    async def restore(self, channel: Any = None) -> None:
        if channel is not None:
            warnings.warn(
                "Channel argument will be ignored because you "
                "don't need to pass this anymore.",
                DeprecationWarning,
            )
        async with self.__restore_lock:
            try:
                # special case for default exchange
                if self.name == "":
                    return

                await self.declare()

                for (exchange, routing_key, _), kwargs in tuple(
                    self._bindings.items()
                ):
                    await self.bind(exchange, routing_key, **kwargs)
            except Exception:
                raise

    async def bind(
        self,
        exchange: ExchangeParamType,
        routing_key: str = "",
        *,
        arguments: Arguments = None,
        timeout: TimeoutType = None,
        robust: bool = True,
    ) -> aiormq.spec.Exchange.BindOk:
        result = await super().bind(
            exchange,
            routing_key=routing_key,
            arguments=arguments,
            timeout=timeout,
        )

        if robust:
            key = (exchange, routing_key, _arguments_key(arguments))
            self._bindings[key] = dict(arguments=copy(arguments))

        return result

    async def delete(
        self,
        if_unused: bool = False,
        timeout: TimeoutType = None,
    ) -> aiormq.spec.Exchange.DeleteOk:
        log.info("Deleting %r", self)
        # Through the channel, so it also stops restoring this exchange.
        result = await self.channel.exchange_delete(
            self.name,
            if_unused=if_unused,
            timeout=timeout,
        )
        del self.channel
        return result

    async def unbind(
        self,
        exchange: ExchangeParamType,
        routing_key: str = "",
        arguments: Arguments = None,
        timeout: TimeoutType = None,
    ) -> aiormq.spec.Exchange.UnbindOk:
        result = await super().unbind(
            exchange,
            routing_key,
            arguments=arguments,
            timeout=timeout,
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


__all__ = ("RobustExchange",)
