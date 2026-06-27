"""Async Kafka consumer with retry, dead-letter queue, and manual commit."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import structlog
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.config.settings import get_settings
from src.models.incident import EventType, RawEvent
from src.observability.metrics import KAFKA_MESSAGES_CONSUMED

logger = structlog.get_logger(__name__)


@dataclass
class KafkaConsumerConfig:
    bootstrap_servers: str
    group_id: str
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    session_timeout_ms: int = 30000
    heartbeat_interval_ms: int = 10000
    max_poll_records: int = 100


EventHandler = Callable[[RawEvent], Awaitable[None]]


class SREEventConsumer:
    def __init__(
        self,
        topics: list[str],
        handler: EventHandler,
        config: KafkaConsumerConfig | None = None,
    ) -> None:
        settings = get_settings()
        self._topics = topics
        self._handler = handler
        self._config = config or KafkaConsumerConfig(
            bootstrap_servers=settings.kafka.bootstrap_servers,
            group_id=settings.kafka.group_id,
            auto_offset_reset=settings.kafka.auto_offset_reset,
            enable_auto_commit=settings.kafka.enable_auto_commit,
            session_timeout_ms=settings.kafka.session_timeout_ms,
            heartbeat_interval_ms=settings.kafka.heartbeat_interval_ms,
        )
        self._consumer: AIOKafkaConsumer | None = None
        self._running = False
        self._dlq_topic_suffix = "-dlq"

    async def start(self) -> None:
        self._consumer = AIOKafkaConsumer(
            *self._topics,
            bootstrap_servers=self._config.bootstrap_servers,
            group_id=self._config.group_id,
            auto_offset_reset=self._config.auto_offset_reset,
            enable_auto_commit=self._config.enable_auto_commit,
            session_timeout_ms=self._config.session_timeout_ms,
            heartbeat_interval_ms=self._config.heartbeat_interval_ms,
            value_deserializer=lambda v: v,
        )
        await self._consumer.start()
        self._running = True
        logger.info("kafka_consumer.started", topics=self._topics)
        await self._consume_loop()

    async def stop(self) -> None:
        self._running = False
        if self._consumer:
            await self._consumer.stop()
            logger.info("kafka_consumer.stopped")

    async def _consume_loop(self) -> None:
        assert self._consumer is not None
        async for msg in self._consumer:
            if not self._running:
                break
            await self._process_message(msg)

    async def _process_message(self, msg: ConsumerRecord) -> None:
        log = logger.bind(
            topic=msg.topic,
            partition=msg.partition,
            offset=msg.offset,
        )
        try:
            await self._process_with_retry(msg)
            assert self._consumer is not None
            await self._consumer.commit()
            KAFKA_MESSAGES_CONSUMED.labels(topic=msg.topic).inc()
            log.debug("kafka_consumer.message_processed")
        except Exception as exc:
            log.error("kafka_consumer.message_failed_permanently", error=str(exc))
            await self._send_to_dlq(msg, str(exc))

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type(Exception),
        reraise=True,
    )
    async def _process_with_retry(self, msg: ConsumerRecord) -> None:
        payload = json.loads(msg.value)
        event = RawEvent.model_validate(payload)
        await self._handler(event)

    async def _send_to_dlq(self, msg: ConsumerRecord, error: str) -> None:
        from src.streaming.kafka_producer import SREEventProducer

        dlq_topic = f"{msg.topic}{self._dlq_topic_suffix}"
        try:
            producer = SREEventProducer()
            await producer.start()
            await producer.publish_to_dlq(msg.topic, msg.value, error)
            await producer.stop()
            logger.info("kafka_consumer.sent_to_dlq", dlq_topic=dlq_topic)
        except Exception as dlq_exc:
            logger.error("kafka_consumer.dlq_failed", error=str(dlq_exc))


class EventRouter:
    """Routes incoming RawEvents to registered type-specific handlers."""

    def __init__(self) -> None:
        self._handlers: dict[EventType, list[EventHandler]] = {}

    def register(self, event_type: EventType, handler: EventHandler) -> None:
        self._handlers.setdefault(event_type, []).append(handler)
        logger.debug("event_router.registered", event_type=event_type)

    async def route(self, event: RawEvent) -> None:
        handlers = self._handlers.get(event.event_type, [])
        if not handlers:
            logger.warning("event_router.no_handler", event_type=event.event_type)
            return
        await asyncio.gather(*[h(event) for h in handlers], return_exceptions=True)
