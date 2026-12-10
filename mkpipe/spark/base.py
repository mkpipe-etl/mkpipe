from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Type

from ..exceptions import PluginNotFoundError
from ..models import ExtractResult, TableConfig
from ..watermark import (
    format_last_point,
    normalize_last_point,
    resolve_tz_aware,
    session_timezone,
)


class BaseExtractor(ABC):
    _registry: Dict[str, Type['BaseExtractor']] = {}

    def __init_subclass__(cls, variant: Optional[str] = None, **kwargs):
        super().__init_subclass__(**kwargs)
        if variant:
            cls._registry[variant] = cls

    @classmethod
    def create(cls, variant: str, **kwargs) -> 'BaseExtractor':
        extractor_class = cls._registry.get(variant)
        if not extractor_class:
            from ..plugins.registry import discover_extractor

            extractor_class = discover_extractor(variant)
        if not extractor_class:
            raise PluginNotFoundError(
                f"No extractor found for variant: '{variant}'. "
                f'Available: {list(cls._registry.keys())}'
            )
        return extractor_class(**kwargs)

    @abstractmethod
    def extract(self, table: TableConfig, spark, last_point: Optional[str] = None) -> ExtractResult:
        pass

    # ── Watermark helpers shared by every extractor ───────────────────
    # Plugins should implement :meth:`detect_tz_aware` (when the source can
    # answer it) and call the format/normalize helpers instead of building
    # watermark strings with ``str(max(...))``.

    def detect_tz_aware(self, table: TableConfig, spark) -> Optional[bool]:
        """Whether the iterate column stores a timezone-aware instant.

        Return ``True``/``False`` when the source can answer, ``None`` when
        detection is not possible. The default cannot detect anything.
        """
        return None

    def resolve_tz_aware(self, table: TableConfig, spark) -> bool:
        return resolve_tz_aware(table, spark, self.detect_tz_aware)

    def format_watermark(self, value: Any, table: TableConfig, spark) -> str:
        return format_last_point(
            value,
            iterate_column_type=table.iterate_column_type or 'datetime',
            tz_aware=self.resolve_tz_aware(table, spark),
            session_tz=session_timezone(spark),
        )

    def normalize_watermark(
        self, last_point: Optional[str], table: TableConfig, spark
    ) -> Optional[str]:
        return normalize_last_point(
            last_point,
            tz_aware=self.resolve_tz_aware(table, spark),
            session_tz=session_timezone(spark),
        )

    def watermark_literal(self, value: str, table: TableConfig, spark=None) -> str:
        """SQL literal for a watermark value (default: quoted string).

        Dialects whose timestamp parser does not accept an explicit offset
        (MySQL/MariaDB, ClickHouse) override this to wrap the canonical UTC
        watermark in a dialect-specific cast. The column itself is never
        wrapped, so index range scans keep working.
        """
        return f"'{value}'"



class BaseLoader(ABC):
    _registry: Dict[str, Type['BaseLoader']] = {}
    ingested_at_column: str = '_ingested_at'
    ingestion_id_column: str = 'mkpipe_id'
    column_name_case: str = 'as_is'
    if_exists: str = 'replace'

    def __init_subclass__(cls, variant: Optional[str] = None, **kwargs):
        super().__init_subclass__(**kwargs)
        if variant:
            cls._registry[variant] = cls

    @classmethod
    def create(cls, variant: str, **kwargs) -> 'BaseLoader':
        loader_class = cls._registry.get(variant)
        if not loader_class:
            from ..plugins.registry import discover_loader

            loader_class = discover_loader(variant)
        if not loader_class:
            raise PluginNotFoundError(
                f"No loader found for variant: '{variant}'. Available: {list(cls._registry.keys())}"
            )
        return loader_class(**kwargs)

    @abstractmethod
    def load(self, table: TableConfig, data: ExtractResult, spark) -> None:
        pass
