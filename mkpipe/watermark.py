"""Incremental watermark formatting shared by every extractor.

A watermark is the max value of the ``iterate_column`` seen by the previous
run. It is persisted as a string and embedded verbatim in the next run's
``WHERE`` clause, so its format must match how the *source* parses it.

The rules:

* timezone-aware datetime columns (``timestamptz``, ``TIMESTAMP_LTZ``,
  ``datetimeoffset``, ...) are stored in UTC with an explicit ``+00`` offset.
  A naive literal would be parsed by the source in its own session timezone
  and silently shift the boundary (e.g. by five hours on a US/Eastern
  Snowflake account), skipping rows.
* naive datetime columns keep a naive wall-clock string in the session
  timezone.
* numeric / string columns are stored as-is.

Extractors should call :func:`format_last_point` when producing a watermark
and :func:`normalize_last_point` when consuming one, so the contract lives in
one place instead of being re-implemented per plugin.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
from zoneinfo import ZoneInfo

TZMode = str

# Column types that store true instants. Their watermarks must carry an
# explicit UTC offset when embedded in a source query.
TZ_AWARE_DATA_TYPES = frozenset(
    {
        'timestamp with time zone',
        'timestamp with local time zone',
        'timestamptz',
        'timestamp_tz',
        'timestamp_ltz',
        'datetimeoffset',
    }
)

# Matches a timestamp that ends with an explicit UTC offset ('+00',
# '-05:00', 'Z', ...). The time component is required so a date-only value
# such as '2025-12-31' is not mistaken for a '-31' offset.
_OFFSET_RE = re.compile(
    r'[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)$'
)

_DATETIME_FORMAT = '%Y-%m-%d %H:%M:%S.%f'


def has_utc_offset(value: str) -> bool:
    """True when *value* already carries an explicit UTC offset."""
    return bool(_OFFSET_RE.search(value.strip()))


def is_tz_aware_type(data_type: str) -> bool:
    """True for SQL/warehouse types that store a timezone-aware instant."""
    normalized = str(data_type).strip().lower()
    if normalized in TZ_AWARE_DATA_TYPES:
        return True
    return 'with time zone' in normalized or 'with local time zone' in normalized


def session_timezone(spark) -> str:
    """Spark session timezone (the zone Spark renders naive datetimes in)."""
    try:
        return spark.conf.get('spark.sql.session.timeZone') or 'UTC'
    except Exception:
        return 'UTC'


def _zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except Exception:
        return ZoneInfo('UTC')


def epoch_to_datetime(epoch_us: int) -> datetime:
    """Convert Spark epoch microseconds to a UTC datetime."""
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
        microseconds=int(epoch_us)
    )


def format_last_point(
    value: Any,
    *,
    iterate_column_type: str = 'datetime',
    tz_aware: bool = True,
    session_tz: str = 'UTC',
) -> str:
    """Render a max(iterate_column) value using the watermark contract.

    ``value`` may be a ``datetime`` (naive values are interpreted in
    ``session_tz``, the zone Spark renders them in), an epoch-microsecond
    number (as returned by the JDBC bounds projection), or a string/number.
    """
    if iterate_column_type == 'int':
        return str(int(value))

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_zone(session_tz))
        if tz_aware:
            return value.astimezone(timezone.utc).strftime(_DATETIME_FORMAT) + '+00'
        return (
            value.astimezone(_zone(session_tz))
            .replace(tzinfo=None)
            .strftime(_DATETIME_FORMAT)
        )

    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        rendered = epoch_to_datetime(int(value))
        if tz_aware:
            return rendered.strftime(_DATETIME_FORMAT) + '+00'
        return (
            rendered.astimezone(_zone(session_tz))
            .replace(tzinfo=None)
            .strftime(_DATETIME_FORMAT)
        )

    return str(value)


def normalize_last_point(
    last_point: Optional[str],
    *,
    tz_aware: bool,
    session_tz: str = 'UTC',
) -> Optional[str]:
    """Normalize a stored watermark before it is embedded in a source query.

    Watermarks written before the timezone fix are naive even for tz-aware
    columns. They were produced from a naive Spark datetime in ``session_tz``,
    so re-attach that zone and convert to UTC instead of letting the source
    parse them in its own (different) session timezone.
    """
    if not last_point or not tz_aware:
        return last_point
    if has_utc_offset(last_point):
        return last_point

    try:
        parsed = datetime.fromisoformat(last_point.strip())
    except ValueError:
        return last_point

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_zone(session_tz))
    return parsed.astimezone(timezone.utc).strftime(_DATETIME_FORMAT) + '+00'


def resolve_tz_aware(table, spark, detector=None) -> bool:
    """Resolve ``iterate_column_tz`` for a table.

    ``aware``/``naive`` win; ``auto`` (the default) delegates to *detector*
    and falls back to ``False`` when the detector cannot decide.
    """
    mode = (getattr(table, 'iterate_column_tz', None) or 'auto').lower()
    if mode == 'aware':
        return True
    if mode == 'naive':
        return False
    if detector is not None:
        detected = detector(table, spark)
        if detected is not None:
            return detected
    return False
