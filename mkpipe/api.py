import time
from pathlib import Path
from typing import List, Optional, Sequence, Union

from .config import load_config
from .exceptions import ConfigError, PluginNotFoundError, TransformError
from .models import ExtractResult, MkpipeConfig, PipelineConfig, SettingsConfig, TableConfig
from .utils import get_logger, set_log_dir

logger = get_logger(__name__)

# Deterministic failures: retrying cannot change the outcome.
_NON_RETRYABLE_ERRORS = (ConfigError, PluginNotFoundError, TransformError)


def _get_config(config: Union[str, Path, MkpipeConfig]) -> MkpipeConfig:
    if isinstance(config, MkpipeConfig):
        return config
    return load_config(config)


def _ignore_extra_source_columns(
    table: TableConfig, pipeline: PipelineConfig, settings: SettingsConfig
) -> bool:
    if table.ignore_extra_source_columns is not None:
        return table.ignore_extra_source_columns
    if pipeline.ignore_extra_source_columns is not None:
        return pipeline.ignore_extra_source_columns
    return settings.ignore_extra_source_columns


def _filter_tables_by_tags(
    tables: Sequence[TableConfig],
    tags: Optional[List[str]],
) -> List[TableConfig]:
    if not tags:
        return list(tables)
    tag_set = set(tags)
    return [t for t in tables if tag_set & set(t.tags)]


def _resolve_table_settings(
    table: TableConfig, pipeline: PipelineConfig, settings: SettingsConfig
) -> TableConfig:
    """Apply pipeline/settings fallbacks to a table before it is extracted."""
    updates = {
        'pass_on_error': table.pass_on_error or pipeline.pass_on_error,
        'ignore_extra_source_columns': _ignore_extra_source_columns(table, pipeline, settings),
    }
    if table.iterate_column_tz is None and settings.iterate_column_tz is not None:
        updates['iterate_column_tz'] = settings.iterate_column_tz
    if table.last_point_bound is None:
        updates['last_point_bound'] = settings.last_point_bound
    return table.model_copy(update=updates)


def _ensure_spark(spark, cfg: MkpipeConfig):
    if spark is not None:
        return spark

    from .plugins.jars import collect_jars
    from .spark.session import create_spark_session

    jars, packages = collect_jars(comet=cfg.settings.spark.comet)
    return create_spark_session(
        config=cfg.settings.spark,
        jars=jars,
        packages=packages,
        timezone=cfg.settings.timezone,
    )


def _create_backend(cfg: MkpipeConfig):
    from .backend.base import BackendBase

    backend_dict = cfg.settings.backend.model_dump()
    return BackendBase.create(backend_dict)


def _run_table(
    extractor,
    loader,
    table: TableConfig,
    backend,
    spark,
    pipeline_name: str,
    transform_fn=None,
):
    target_name = table.target_name
    replication_method = table.replication_method.value
    pass_on_error = table.pass_on_error
    max_retries = max(table.max_retries, 0)
    retry_delay = table.retry_delay
    attempt = 0

    while True:
        try:
            # The in-progress guard protects against concurrent runs; our own
            # retry already owns the table, so only check it on the first try.
            if attempt == 0:
                status = backend.get_table_status(pipeline_name, target_name)
                if status in ('extracting', 'loading'):
                    logger.info(
                        {
                            'table': target_name,
                            'status': 'skipped',
                            'reason': 'already in progress',
                        }
                    )
                    return

            # --- EXTRACT ---
            backend.manifest_table_update(
                pipeline_name=pipeline_name,
                table_name=target_name,
                status='extracting',
                replication_method=replication_method,
                error_message='',
            )

            last_point = backend.get_last_point(pipeline_name, target_name)
            data = extractor.extract(table, spark, last_point=last_point)

            if data.df is not None:
                logger.debug(
                    {
                        'table': target_name,
                        'status': 'schema_after_extract',
                        'schema': {
                            f.name: f.dataType.simpleString() for f in data.df.schema.fields
                        },
                    }
                )

            # --- TRANSFORM ---
            if data.df is not None and transform_fn is not None:
                logger.info(
                    {'table': target_name, 'pipeline': pipeline_name, 'status': 'transforming'}
                )
                try:
                    data.df = transform_fn(data.df)
                except Exception as e:
                    raise TransformError(f"Transform failed for '{target_name}': {e}") from e

            # --- LOAD ---
            if data.df is not None:
                backend.manifest_table_update(
                    pipeline_name=pipeline_name,
                    table_name=target_name,
                    status='loading',
                    replication_method=replication_method,
                    error_message='',
                )
                loader.load(table, data, spark)

            # --- COMPLETED ---
            backend.manifest_table_update(
                pipeline_name=pipeline_name,
                table_name=target_name,
                value=data.last_point_value,
                value_type=table.iterate_column_type,
                status='completed',
                replication_method=replication_method,
                error_message='',
            )

            logger.info(
                {
                    'table': target_name,
                    'pipeline': pipeline_name,
                    'status': 'completed',
                }
            )
            return

        except Exception as e:
            error_msg = str(e)
            retryable = not isinstance(e, _NON_RETRYABLE_ERRORS)
            will_retry = retryable and attempt < max_retries

            if will_retry:
                attempt += 1
                logger.warning(
                    {
                        'table': target_name,
                        'pipeline': pipeline_name,
                        'status': 'retrying',
                        'attempt': attempt,
                        'max_retries': max_retries,
                        'retry_delay': retry_delay,
                        'error': error_msg,
                    }
                )
            else:
                logger.exception(
                    {
                        'table': target_name,
                        'pipeline': pipeline_name,
                        'status': 'failed',
                        'error': error_msg,
                    }
                )

            try:
                backend.manifest_table_update(
                    pipeline_name=pipeline_name,
                    table_name=target_name,
                    status='failed',
                    replication_method=replication_method,
                    error_message=error_msg,
                )
            except Exception as be:
                logger.exception(
                    {
                        'table': target_name,
                        'pipeline': pipeline_name,
                        'status': 'backend_update_failed',
                        'error': str(be),
                    }
                )

            if will_retry:
                time.sleep(retry_delay)
                continue

            if not pass_on_error:
                raise
            return


def run(
    config: Union[str, Path, MkpipeConfig],
    pipeline: Optional[str] = None,
    table: Optional[str] = None,
    tags: Optional[List[str]] = None,
    spark=None,
):
    cfg = _get_config(config)
    set_log_dir(cfg.settings.log_dir)
    spark = _ensure_spark(spark, cfg)
    backend = _create_backend(cfg)

    pipelines = cfg.pipelines
    if pipeline:
        pipelines = [p for p in pipelines if p.name == pipeline]
        if not pipelines:
            raise ConfigError(
                f"Pipeline '{pipeline}' not found. Available: {[p.name for p in cfg.pipelines]}"
            )

    from .plugins.registry import get_extractor, get_loader

    for pipe in pipelines:
        source_conn = cfg.connections.get(pipe.source)
        if not source_conn:
            raise ConfigError(f"Connection '{pipe.source}' not found for pipeline '{pipe.name}'")
        dest_conn = cfg.connections.get(pipe.destination)
        if not dest_conn:
            raise ConfigError(
                f"Connection '{pipe.destination}' not found for pipeline '{pipe.name}'"
            )

        extractor_cls = get_extractor(source_conn.variant)
        loader_cls = get_loader(dest_conn.variant)

        extractor = extractor_cls(connection=source_conn)
        loader = loader_cls(connection=dest_conn)
        loader.ingested_at_column = cfg.settings.ingested_at_column
        loader.ingestion_id_column = cfg.settings.ingestion_id_column

        tables = pipe.tables
        if table:
            tables = [t for t in tables if t.name == table or t.target_name == table]
        tables = _filter_tables_by_tags(tables, tags)

        for tbl in tables:
            transform_fn = None
            if tbl.transform:
                from .transform.loader import load_transform_fn

                config_dir = None
                if isinstance(config, (str, Path)):
                    config_dir = str(Path(config).parent)
                transform_fn = load_transform_fn(tbl.transform, base_dir=config_dir)

            tbl_with_pass = _resolve_table_settings(tbl, pipe, cfg.settings)

            # Resolve column_name_case: table-level override > settings default
            loader.column_name_case = tbl.column_name_case or cfg.settings.column_name_case
            # Resolve if_exists: table-level override > settings default
            loader.if_exists = tbl.if_exists or cfg.settings.if_exists

            _run_table(
                extractor=extractor,
                loader=loader,
                table=tbl_with_pass,
                backend=backend,
                spark=spark,
                pipeline_name=pipe.name,
                transform_fn=transform_fn,
            )


def extract(
    config: Union[str, Path, MkpipeConfig],
    table: str,
    pipeline: Optional[str] = None,
    tags: Optional[List[str]] = None,
    spark=None,
) -> ExtractResult:
    cfg = _get_config(config)
    set_log_dir(cfg.settings.log_dir)
    spark = _ensure_spark(spark, cfg)

    from .plugins.registry import get_extractor

    backend = _create_backend(cfg)

    for pipe in cfg.pipelines:
        if pipeline and pipe.name != pipeline:
            continue

        source_conn = cfg.connections.get(pipe.source)
        if not source_conn:
            continue

        filtered = _filter_tables_by_tags(pipe.tables, tags)
        for tbl in filtered:
            if tbl.name == table or tbl.target_name == table:
                extractor_cls = get_extractor(source_conn.variant)
                extractor = extractor_cls(connection=source_conn)
                last_point = backend.get_last_point(pipe.name, tbl.target_name)
                return extractor.extract(
                    _resolve_table_settings(tbl, pipe, cfg.settings),
                    spark,
                    last_point=last_point,
                )

    raise ConfigError(f"Table '{table}' not found in any pipeline")


def load(
    config: Union[str, Path, MkpipeConfig],
    table: str,
    df,
    write_mode: str = 'overwrite',
    pipeline: Optional[str] = None,
    spark=None,
) -> None:
    cfg = _get_config(config)
    set_log_dir(cfg.settings.log_dir)
    spark = _ensure_spark(spark, cfg)

    from .plugins.registry import get_loader

    for pipe in cfg.pipelines:
        if pipeline and pipe.name != pipeline:
            continue

        dest_conn = cfg.connections.get(pipe.destination)
        if not dest_conn:
            continue

        for tbl in pipe.tables:
            if tbl.name == table or tbl.target_name == table:
                loader_cls = get_loader(dest_conn.variant)
                loader = loader_cls(connection=dest_conn)
                loader.ingested_at_column = cfg.settings.ingested_at_column
                loader.ingestion_id_column = cfg.settings.ingestion_id_column
                loader.column_name_case = tbl.column_name_case or cfg.settings.column_name_case
                loader.if_exists = tbl.if_exists or cfg.settings.if_exists
                data = ExtractResult(df=df, write_mode=write_mode)
                effective_table = tbl.model_copy(
                    update={
                        'ignore_extra_source_columns': _ignore_extra_source_columns(
                            tbl, pipe, cfg.settings
                        ),
                    }
                )
                loader.load(effective_table, data, spark)
                return

    raise ConfigError(f"Table '{table}' not found in any pipeline")
