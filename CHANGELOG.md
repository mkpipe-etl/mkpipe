# Changelog

## [0.35.1] - 2026-12-09

### Fixed
- Plugin discovery keyed the cache by entry-point name only, so a variant whose
  name differs from the entry point (postgres: entry point `postgresql`, variant
  `postgres`) could not be resolved in a process that had not imported the
  plugin yet — e.g. the Spark-free probe, which runs before any session or jar
  collection. `BaseExtractor._registry` / `BaseLoader._registry` are merged
  after discovery, so the variant always resolves.
- A plugin whose import fails is now logged once per process instead of being
  silently skipped, which turned every such failure into "No extractor found".

## [0.35.0] - 2026-12-09

### Added
- `JdbcExtractor.probe_sql(table, last_point)`: the `SELECT 1 … LIMIT 1` form
  of the incremental bounds predicate, so a caller can answer "are there
  unseen rows?" with a plain DB-API connection instead of starting Spark.
  It returns `None` when the question does not apply (full replication, no
  watermark, static filter bounds, inclusive bound).
- `api.resolve_table_settings()` is public: it applies the pipeline/settings
  fallbacks to a table config.

### Changed
- The bounds `FROM` source and `WHERE` clause are built by
  `_bounds_base_source()` / `_bounds_where()`, shared by the extractor and the
  probe so the two predicates cannot drift.

## [0.34.0] - 2026-12-09

### Added
- `settings.iterate_column_tz` / `table.iterate_column_tz`: set the watermark
  timezone mode once instead of letting every datetime table run an
  `information_schema` probe (one extra Spark JDBC job per table).
- `settings.last_point_bound` / `table.last_point_bound`
  (`inclusive` (default) | `exclusive`): `exclusive` compares
  `> last_point`, so an unchanged table yields no bounds row and exits without
  reading or writing any data.

### Changed
- Spark sessions disable the UI (`spark.ui.enabled=false`): a per-table step
  lives for seconds, and the 4040/4041 port scan collides when several steps
  start at once. Override with `settings.spark.extra_config`.

## [Unreleased]

### Added
- Initial release of MkPipe with core ETL functionality.
- Support for PostgreSQL extractor plugin.
- Support for basic YAML configuration format.

### Changed
- Refactored core logic to support dynamic plugin discovery for extractors and loaders.

### Fixed
- Fixed issue with loader not handling large datasets correctly.

## [0.1.0] - 2024-11-30

### Added
- First official release of MkPipe.
- Basic implementation of the `mkpipe` package and `mkpipe-extractor-postgres` extractor plugin.

### Changed
- None.

### Fixed
- Initial bug fixes related to dependency installation.

## [0.1.1] - 2024-12-01

### Added
- Documentation for installation and usage.
