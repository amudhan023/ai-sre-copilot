"""OpenTelemetry tracing setup and helpers."""

from __future__ import annotations

import functools
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Callable

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from src.config.settings import get_settings


def setup_tracing(service_name: str | None = None) -> None:
    """Configure OTel TracerProvider and instrument FastAPI."""
    settings = get_settings()
    name = service_name or settings.observability.service_name

    resource = Resource.create(
        {
            "service.name": name,
            "service.version": "0.1.0",
            "deployment.environment": settings.app.env,
        }
    )

    exporter = OTLPSpanExporter(endpoint=settings.observability.otlp_endpoint, insecure=True)
    processor = BatchSpanProcessor(exporter)

    provider = TracerProvider(resource=resource)
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)

    FastAPIInstrumentor().instrument()


def get_tracer(name: str) -> trace.Tracer:
    return trace.get_tracer(name)


@asynccontextmanager
async def trace_span(
    name: str,
    tracer_name: str = "sre-copilot",
    attributes: dict[str, Any] | None = None,
) -> AsyncGenerator[trace.Span, None]:
    """Async context manager that creates and closes a span."""
    tracer = get_tracer(tracer_name)
    with tracer.start_as_current_span(name) as span:
        if attributes:
            for key, value in attributes.items():
                span.set_attribute(key, str(value))
        yield span


def add_span_attributes(span: trace.Span, **kwargs: Any) -> None:
    for key, value in kwargs.items():
        span.set_attribute(key, str(value))


def traced(span_name: str | None = None) -> Callable:
    """Decorator that wraps an async function in an OTel span."""

    def decorator(func: Callable) -> Callable:
        name = span_name or func.__qualname__

        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            async with trace_span(name):
                return await func(*args, **kwargs)

        return wrapper

    return decorator
