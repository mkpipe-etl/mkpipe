from __future__ import annotations

from typing import Any, List, Optional

import pytest

from mkpipe.models import ConnectionConfig, TableConfig
from mkpipe.spark.jdbc_extractor import JdbcExtractor

LAST_POINT = '2026-07-28 01:38:06.816212'


class _Frame:
    def __init__(self, row: Optional[List[Any]] = None):
        self._row = row

    def select(self, *columns):
        return self

    def first(self):
        return self._row


class _RecordingExtractor(JdbcExtractor):
    driver_name = 'postgresql'
    driver_jdbc = 'org.postgresql.Driver'

    def __init__(self, connection: ConnectionConfig, rows: Optional[list] = None):
        super().__init__(connection)
        self._rows = list(rows or [])
        self.queries: List[str] = []

    def _build_reader(self, spark, jdbc_url, dbtable, **kwargs):
        self.queries.append(dbtable)
        return _Frame(self._rows.pop(0) if self._rows else None)

    def _bounds_projection(self, df, *columns):
        return df


@pytest.fixture
def connection() -> ConnectionConfig:
    return ConnectionConfig(
        variant='postgresql', host='h', port=5432, database='db', user='u', password='p'
    )


@pytest.fixture
def extractor(connection: ConnectionConfig) -> _RecordingExtractor:
    return _RecordingExtractor(connection)


def _table(**overrides: Any) -> TableConfig:
    defaults: dict = {
        'name': 'cust',
        'target_name': 'raw_stg_cust',
        'replication_method': 'incremental',
        'iterate_column': ['cdate', 'udate'],
        'iterate_column_type': 'datetime',
        'iterate_column_tz': 'naive',
        'partitions_column': 'cdate',
        'partitions_column_type': 'datetime',
        'last_point_bound': 'exclusive',
    }
    defaults.update(overrides)
    return TableConfig(**defaults)


def test_probe_sql_reuses_the_bounds_predicate(connection):
    """The probe must ask exactly the question the bounds query asks."""
    extractor = _RecordingExtractor(connection, [None])
    table = _table()

    extractor.extract(table, spark=None, last_point=LAST_POINT)
    bounds_query = extractor.queries[0]
    probe = extractor.probe_sql(table, LAST_POINT)

    assert probe == (
        "SELECT 1 FROM cust WHERE (cdate > '2026-07-28 01:38:06.816212') "
        "OR (udate > '2026-07-28 01:38:06.816212') LIMIT 1"
    )
    assert f"WHERE (cdate > '{LAST_POINT}') OR (udate > '{LAST_POINT}')" in bounds_query


def test_probe_sql_single_column_has_no_parentheses(extractor):
    probe = extractor.probe_sql(_table(iterate_column='cdate'), LAST_POINT)

    assert probe == f"SELECT 1 FROM cust WHERE cdate > '{LAST_POINT}' LIMIT 1"


def test_probe_sql_int_column_is_not_quoted(extractor):
    table = _table(iterate_column='id', iterate_column_type='int', partitions_column='id')

    probe = extractor.probe_sql(table, '100')

    assert probe == 'SELECT 1 FROM cust WHERE id > 100 LIMIT 1'


def test_probe_sql_unwraps_custom_query(extractor):
    table = _table(custom_query='(SELECT id, cdate, udate FROM cust {query_filter}) c')

    probe = extractor.probe_sql(table, LAST_POINT)

    assert probe is not None
    assert probe.startswith('SELECT 1 FROM (')
    assert 'FROM cust' in probe
    assert 'WHERE 1=1' in probe
    assert "_bounds_src WHERE (cdate > '2026-07-28 01:38:06.816212')" in probe
    assert probe.endswith(' LIMIT 1')


def test_probe_sql_is_none_for_inclusive_bound(extractor):
    assert extractor.probe_sql(_table(last_point_bound='inclusive'), LAST_POINT) is None
    assert extractor.probe_sql(_table(last_point_bound=None), LAST_POINT) is None


def test_probe_sql_is_none_without_last_point(extractor):
    assert extractor.probe_sql(_table(), None) is None


def test_probe_sql_is_none_for_full_replication(extractor):
    assert extractor.probe_sql(_table(replication_method='full'), LAST_POINT) is None


def test_probe_sql_is_none_with_static_filter_bounds(extractor):
    table = _table(filter_lower_bound='2026-01-01 00:00:00.000000')

    assert extractor.probe_sql(table, LAST_POINT) is None


def test_probe_sql_is_none_without_iterate_column(extractor):
    table = _table(iterate_column=None)

    assert extractor.probe_sql(table, LAST_POINT) is None


def test_probe_sql_is_none_for_naive_watermark_in_auto_mode(extractor):
    """Without Spark the column type cannot be resolved; a naive watermark
    on a possibly tz-aware column must not answer "no new rows"."""
    assert extractor.probe_sql(_table(iterate_column_tz=None), LAST_POINT) is None


def test_probe_sql_normalizes_is_not_needed_for_aware_watermark(extractor):
    probe = extractor.probe_sql(_table(iterate_column_tz='aware'), LAST_POINT + '+00')

    assert probe is not None
    assert LAST_POINT + '+00' in probe
