"""Async Kafka producer for publishing SRE events and incidents."""

from __future__ import annotations

import json
from datetime import datetime

import structlog
from aiokafka import AIOKafkaProducer
from pydantic import BaseModel

from src.config.settings import get_settings
from src.models.incident import IncidentContext

logger = structlog.get_logger(__name__)


class SREEventProducer:
    def __init__(self) -> None:
        settings = get_settings()
        self._bootstrap_servers = settings.kafka.bootstrap_servers
        self._incident_topic = settings.kafka.topic_incidents
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=lambda v: v,
            key_serializer=lambda k: k.encode() if k else None,
            acks="all",
            enable_idempotence=True,
        )
        await self._producer.start()
        logger.info("kafka_producer.started")

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()
            logger.info("kafka_producer.stopped")

    async def publish(
        self,
        topic: str,
        event: BaseModel,
        key: str | None = None,
    ) -> None:
        assert self._producer is not None, "Producer not started"
        payload = event.model_dump_json(default=str).encode()
        await self._producer.send_and_wait(topic, value=payload, key=key)
        logger.debug("kafka_producer.published", topic=topic, key=key)

    async def publish_incident(self, incident_context: IncidentContext) -> None:
        """Publish an enriched incident context to the incidents topic."""
        assert self._producer is not None
        payload = incident_context.model_dump_json(default=str).encode()
        key = incident_context.service
        await self._producer.send_and_wait(
            self._incident_topic, value=payload, key=key.encode()
        )
        logger.info(
            "kafka_producer.incident_published",
            correlation_id=incident_context.correlation_id,
            service=incident_context.service,
        )

    async def publish_to_dlq(
        self,
        original_topic: str,
        original_message: bytes,
        error: str,
    ) -> None:
        assert self._producer is not None
        dlq_topic = f"{original_topic}-dlq"
        envelope = json.dumps(
            {
                "original_topic": original_topic,
                "error": error,
                "failed_at": datetime.utcnow().isoformat(),
                "payload": original_message.decode(errors="replace"),
            }
        ).encode()
        await self._producer.send_and_wait(dlq_topic, value=envelope)
        logger.info("kafka_producer.dlq_published", dlq_topic=dlq_topic, error=error)
