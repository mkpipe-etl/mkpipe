from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from mkpipe.watermark import (
    epoch_to_datetime,
    format_last_point,
    has_utc_offset,
    is_tz_aware_type,
    normalize_last_point,
    resolve_tz_aware,
)


def _epoch_us(value: datetime) -> int:
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return int((value - epoch) / timedelta(microseconds=1))


def test_format_tz_aware_datetime_is_utc_with_offset():
    value = datetime(2026, 12, 10, 2, 11, 53, 307576)

    rendered = format_last_point(value, tz_aware=True, session_tz='America/New_York')

    assert rendered == '2026-12-10 07:11:53.307576+00'


def test_format_naive_datetime_keeps_session_wall_clock():
    value = datetime(2026, 12, 10, 2, 11, 53, 307576)

    rendered = format_last_point(value, tz_aware=False, session_tz='America/New_York')

    assert rendered == '2026-12-10 02:11:53.307576'


def test_format_epoch_microseconds():
    value = _epoch_us(datetime(2026, 12, 10, 7, 11, 53, 307576, tzinfo=timezone.utc))

    assert format_last_point(value, tz_aware=True) == '2026-12-10 07:11:53.307576+00'
    assert (
        format_last_point(value, tz_aware=False, session_tz='America/New_York')
        == '2026-12-10 02:11:53.307576'
    )


def test_format_int_column_is_plain():
    assert format_last_point(42, iterate_column_type='int') == '42'


def test_normalize_legacy_naive_watermark_to_utc():
    # The Snowflake/ECM case: the manifest stores the UTC wall clock without
    # an offset, while the source session timezone is US/Eastern.
    assert (
        normalize_last_point('2026-12-10 06:11:59.463989', tz_aware=True)
        == '2026-12-10 06:11:59.463989+00'
    )


def test_normalize_keeps_explicit_offset():
    value = '2026-12-10 06:11:59.463989+00'

    assert normalize_last_point(value, tz_aware=True) == value


def test_normalize_keeps_naive_column_watermark():
    value = '2026-12-10 06:11:59.463989'

    assert normalize_last_point(value, tz_aware=False) == value


def test_normalize_unparseable_watermark_is_returned_as_is():
    assert normalize_last_point('not-a-timestamp', tz_aware=True) == 'not-a-timestamp'


@pytest.mark.parametrize(
    'data_type',
    [
        'timestamp with time zone',
        'timestamp with local time zone',
        'TIMESTAMP_LTZ',
        'TIMESTAMPTZ',
        'datetimeoffset',
        'timestamp(6) with time zone',
    ],
)
def test_tz_aware_types(data_type):
    assert is_tz_aware_type(data_type)


@pytest.mark.parametrize(
    'data_type',
    ['timestamp without time zone', 'timestamp', 'datetime', 'DATETIME', 'date', 'int'],
)
def test_naive_types(data_type):
    assert not is_tz_aware_type(data_type)


def test_has_utc_offset():
    assert has_utc_offset('2026-12-10 06:11:59.463989+00')
    assert has_utc_offset('2026-12-10 06:11:59.463989-05:00')
    assert has_utc_offset('2026-12-10T06:11:59Z')
    assert not has_utc_offset('2026-12-10 06:11:59.463989')


def test_resolve_tz_aware_prefers_explicit_mode():
    table = SimpleNamespace(iterate_column_tz='aware')
    assert resolve_tz_aware(table, spark=None, detector=lambda *_: False) is True

    table = SimpleNamespace(iterate_column_tz='naive')
    assert resolve_tz_aware(table, spark=None, detector=lambda *_: True) is False


def test_resolve_tz_aware_uses_detector_in_auto_mode():
    table = SimpleNamespace(iterate_column_tz=None)
    assert resolve_tz_aware(table, spark=None, detector=lambda *_: True) is True
    assert resolve_tz_aware(table, spark=None, detector=lambda *_: None) is False


def test_epoch_to_datetime_round_trip():
    value = datetime(2026, 12, 10, 7, 11, 53, 307576, tzinfo=timezone.utc)

    assert epoch_to_datetime(_epoch_us(value)) == value


def test_default_watermark_literal_is_quoted():
    from mkpipe.spark.base import BaseExtractor

    class DummyExtractor(BaseExtractor):
        def extract(self, table, spark, last_point=None):
            raise NotImplementedError

    assert (
        DummyExtractor().watermark_literal('2026-01-01 00:00:00+00', None)
        == "'2026-01-01 00:00:00+00'"
    )
