"""RabbitMQ broker wrapper (aio-pika).

Why RabbitMQ over Redis Streams: native **dead-lettering**. The hard problem is
a message that can never be processed (bad data, or a downstream that stays
down) — without broker support it gets retried forever. RabbitMQ solves this
with two built-ins we lean on:

* A **dead-letter exchange (DLX)**: a message we `nack(requeue=False)` is routed
  by the broker to the DLQ — used for data we *know* is bad (poison), straight
  away.
* A **delivery-limit** (`x-delivery-limit` on a quorum queue): the broker counts
  redeliveries and, after the limit, dead-letters the message itself. This is
  the backstop for messages we *can't* classify — they physically cannot loop
  forever, whether or not we recognise them as poison.

Topology:

    publish ─▶ (default exchange) ─▶ [transactions]  --x-delivery-limit-->┐
                                          │ nack(requeue=False)            │ limit
                                          ▼                                ▼
                                        [dlx] ─────────────────▶ [transactions.dlq]

Crash recovery is free: if a consumer dies, RabbitMQ automatically requeues its
unacked messages — no reclaim loop needed.
"""
from __future__ import annotations

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from app import config
from app.models import TransactionEvent


class Broker:
    def __init__(self, connection, channel, mgmt_channel, main_queue) -> None:
        self._conn = connection
        self._channel = channel
        # A second channel for depth queries, so polling the queue size never
        # races with publish/consume RPCs on the main channel.
        self._mgmt_channel = mgmt_channel
        self.main_queue = main_queue  # consumer iterates this

    @classmethod
    async def connect(cls) -> "Broker":
        # connect_robust auto-reconnects on transient network drops.
        connection = await aio_pika.connect_robust(config.RABBITMQ_URL)
        channel = await connection.channel()  # publisher confirms on by default
        # prefetch = how many unacked messages the broker hands this consumer
        # at once; bounds in-flight work.
        await channel.set_qos(prefetch_count=config.PREFETCH)
        main_queue = await cls._declare(channel)
        mgmt_channel = await connection.channel()
        return cls(connection, channel, mgmt_channel, main_queue)

    @staticmethod
    async def _declare(channel):
        # Dead-letter side: exchange + queue where poison/over-limit messages land.
        dlx = await channel.declare_exchange(
            config.DLX, ExchangeType.DIRECT, durable=True
        )
        dlq = await channel.declare_queue(config.DLQ, durable=True)
        await dlq.bind(dlx, routing_key=config.DEAD_ROUTING_KEY)

        # Main work queue: quorum type so x-delivery-limit is honoured.
        return await channel.declare_queue(
            config.QUEUE,
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-dead-letter-exchange": config.DLX,
                "x-dead-letter-routing-key": config.DEAD_ROUTING_KEY,
                "x-delivery-limit": config.DELIVERY_LIMIT,
            },
        )

    async def publish(self, event: TransactionEvent) -> None:
        """Publish an event (used by the API).

        Persistent + publisher-confirmed: the await only returns once the broker
        has accepted the message. `timeout` makes a down broker fail fast (so the
        API returns 503) instead of hanging on auto-reconnect.
        """
        await self._channel.default_exchange.publish(
            Message(
                body=event.model_dump_json().encode(),
                delivery_mode=DeliveryMode.PERSISTENT,
                content_type="application/json",
            ),
            routing_key=config.QUEUE,
            timeout=config.PUBLISH_TIMEOUT,
        )

    async def queue_depth(self, name: str) -> int:
        """Messages ready in a queue (passive declare reads the count)."""
        q = await self._mgmt_channel.declare_queue(name, passive=True)
        return q.declaration_result.message_count

    async def close(self) -> None:
        await self._conn.close()
