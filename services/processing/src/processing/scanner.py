"""Построение индекса метаинформации сканированием директории `metadata/` хранилища.

Правила — раздел «ИНДЕКС МЕТАИНФОРМАЦИИ» спецификации, «Построение индекса при запуске», и
раздел «ОПЕРАЦИИ», «Резервирование имени», пункт 5. Единственный источник истины о
метаинформации — json файлы хранилища; индексная запись и строки истории выводятся из раздела
`system` тем же способом, что и при загрузке (`metadata.index_entry`).
"""

import json
import logging
from dataclasses import dataclass

import httpx2 as httpx

from processing.metadata import index_entry
from processing.metrics import (
    INDEX_SCAN_FILES_INDEXED,
    INDEX_SCAN_FILES_PROCESSED,
    INDEX_SCAN_FILES_SKIPPED,
    INDEX_SCAN_FILES_TOTAL,
    INDEX_SCAN_IN_PROGRESS,
)
from processing.wrapper_client import (
    StorageRefusedError,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ScanResult:
    """Итог запуска сканирования."""

    ran: bool
    total: int = 0
    indexed: int = 0
    skipped: int = 0


class IndexScanner:
    """Строит индекс метаинформации из json файлов хранилища через примитивы обертки."""

    def __init__(self, wrapper: WrapperClient) -> None:
        self._wrapper = wrapper

    def scan(self, *, force: bool = False) -> ScanResult:
        """Проверить состояние индекса и при необходимости построить его сканированием.

        С `force=True` индекс очищается и строится заново, даже если он не пуст. С `force=False`
        сканирование идет, если индекс пуст, а хранилище нет, или если предыдущее сканирование
        было прервано (признак `rebuilding` остался включен). При недоступности обертки
        (`WrapperUnavailableError`) признак не снимается: повтор задачи продолжит сканирование.
        """
        if force:
            self._wrapper.start_index_rebuild(clear=True)
            paths = self._wrapper.list_metadata_files()
        else:
            status = self._wrapper.index_status()
            if not status.empty and not status.rebuilding:
                logger.info("metadata index is already built, skipping scan")
                return ScanResult(ran=False)
            paths = self._wrapper.list_metadata_files()
            if not paths and not status.rebuilding:
                logger.info("metadata storage is empty, skipping scan")
                return ScanResult(ran=False)
            self._wrapper.start_index_rebuild(clear=False)

        INDEX_SCAN_IN_PROGRESS.set(1)
        INDEX_SCAN_FILES_TOTAL.set(len(paths))
        INDEX_SCAN_FILES_PROCESSED.set(0)
        indexed = 0
        skipped = 0
        logger.info("index scan started", extra={"force": force, "files": len(paths)})
        try:
            for processed, path in enumerate(paths, start=1):
                if self._index_file(path):
                    indexed += 1
                    INDEX_SCAN_FILES_INDEXED.inc()
                else:
                    skipped += 1
                INDEX_SCAN_FILES_PROCESSED.set(processed)
            self._wrapper.finish_index_rebuild()
        finally:
            INDEX_SCAN_IN_PROGRESS.set(0)

        logger.info(
            "index scan finished",
            extra={"force": force, "total": len(paths), "indexed": indexed, "skipped": skipped},
        )
        return ScanResult(ran=True, total=len(paths), indexed=indexed, skipped=skipped)

    def _index_file(self, path: str) -> bool:
        try:
            raw = self._wrapper.read(path)
        except StorageRefusedError as error:
            logger.error(
                "failed to read metadata json during scan",
                extra={"path": path, "reason": error.reason},
            )
            INDEX_SCAN_FILES_SKIPPED.labels("read_error").inc()
            return False

        try:
            content = json.loads(raw)
            entry, history = index_entry(content)
        except (ValueError, KeyError, TypeError, AttributeError, IndexError) as error:
            logger.error(
                "invalid metadata json skipped during scan",
                extra={"path": path, "error": str(error)},
            )
            INDEX_SCAN_FILES_SKIPPED.labels("invalid_json").inc()
            return False

        try:
            self._wrapper.create_index_entry(entry=entry, history=history)
        except WrapperRefusedError as refusal:
            logger.error(
                "duplicate path in metadata json skipped during scan",
                extra={"path": path, "file_id": entry["file_id"], "reason": refusal.reason},
            )
            INDEX_SCAN_FILES_SKIPPED.labels(refusal.reason).inc()
            return False
        except httpx.HTTPStatusError as error:
            if error.response.status_code != 422:
                raise
            logger.error(
                "invalid metadata json skipped during scan",
                extra={"path": path, "error": str(error)},
            )
            INDEX_SCAN_FILES_SKIPPED.labels("invalid_json").inc()
            return False
        return True
