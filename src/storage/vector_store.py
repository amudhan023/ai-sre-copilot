"""Vector store abstraction supporting pgvector and Chroma backends."""

from __future__ import annotations

from abc import ABC, abstractmethod
from functools import lru_cache
from typing import Any

import structlog
from langchain_core.documents import Document
from langchain_openai import OpenAIEmbeddings

from src.config.settings import get_settings

logger = structlog.get_logger(__name__)


class VectorStore(ABC):
    @abstractmethod
    async def add_documents(self, documents: list[Document]) -> list[str]:
        """Embed and store documents. Returns list of document IDs."""

    @abstractmethod
    async def similarity_search(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[Document]:
        """Return top-k most similar documents."""

    @abstractmethod
    async def similarity_search_with_score(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[tuple[Document, float]]:
        """Return top-k documents with their similarity scores."""

    @abstractmethod
    async def delete_collection(self) -> None:
        """Drop/clear the entire collection."""


class PGVectorStore(VectorStore):
    def __init__(self) -> None:
        settings = get_settings()
        self._embeddings = OpenAIEmbeddings(
            model=settings.openai.embedding_model,
            api_key=settings.openai.api_key,
        )
        self._connection_string = settings.database.url.replace(
            "postgresql+asyncpg://", "postgresql+psycopg2://"
        )
        self._collection = settings.vector_store.collection_name
        self._store: Any = None

    def _get_store(self) -> Any:
        if self._store is None:
            from langchain_community.vectorstores import PGVector

            self._store = PGVector(
                connection_string=self._connection_string,
                embedding_function=self._embeddings,
                collection_name=self._collection,
            )
        return self._store

    async def add_documents(self, documents: list[Document]) -> list[str]:
        store = self._get_store()
        ids = store.add_documents(documents)
        logger.info("vector_store.documents_added", count=len(documents), backend="pgvector")
        return ids

    async def similarity_search(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[Document]:
        store = self._get_store()
        return store.similarity_search(query, k=k, filter=filter)

    async def similarity_search_with_score(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[tuple[Document, float]]:
        store = self._get_store()
        return store.similarity_search_with_score(query, k=k, filter=filter)

    async def delete_collection(self) -> None:
        store = self._get_store()
        store.delete_collection()
        logger.info("vector_store.collection_deleted", backend="pgvector")


class ChromaVectorStore(VectorStore):
    def __init__(self) -> None:
        settings = get_settings()
        self._embeddings = OpenAIEmbeddings(
            model=settings.openai.embedding_model,
            api_key=settings.openai.api_key,
        )
        self._host = settings.vector_store.chroma_host
        self._port = settings.vector_store.chroma_port
        self._collection = settings.vector_store.collection_name
        self._store: Any = None

    def _get_store(self) -> Any:
        if self._store is None:
            import chromadb
            from langchain_community.vectorstores import Chroma

            chroma_client = chromadb.HttpClient(host=self._host, port=self._port)
            self._store = Chroma(
                client=chroma_client,
                collection_name=self._collection,
                embedding_function=self._embeddings,
            )
        return self._store

    async def add_documents(self, documents: list[Document]) -> list[str]:
        store = self._get_store()
        ids = store.add_documents(documents)
        logger.info("vector_store.documents_added", count=len(documents), backend="chroma")
        return ids

    async def similarity_search(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[Document]:
        store = self._get_store()
        return store.similarity_search(query, k=k, where=filter)

    async def similarity_search_with_score(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> list[tuple[Document, float]]:
        store = self._get_store()
        return store.similarity_search_with_score(query, k=k, where=filter)

    async def delete_collection(self) -> None:
        store = self._get_store()
        store.delete_collection()
        logger.info("vector_store.collection_deleted", backend="chroma")


@lru_cache(maxsize=1)
def get_vector_store() -> VectorStore:
    """Return singleton vector store based on VECTOR_STORE_TYPE setting."""
    settings = get_settings()
    if settings.vector_store.store_type == "pgvector":
        return PGVectorStore()
    return ChromaVectorStore()
