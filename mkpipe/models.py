import warnings
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field, StrictBool, model_validator

# ConnectionConfig/BackendConfig use a `schema` field; renaming it would break
# plugins across separate packages, so we silence only this shadowing warning.
warnings.filterwarnings(
    'ignore',
    message=r'Field name "schema" .* shadows an attribute in parent "BaseModel"',
    category=UserWarning,
)


class ReplicationMethod(str, Enum):
    FULL = 'full'
    INCREMENTAL = 'incremental'


class WriteStrategy(str, Enum):
    APPEND = 'append'
    REPLACE = 'replace'
    UPSERT = 'upsert'
    MERGE = 'merge'


class LastPointBound(str, Enum):
    """How ``last_point`` is compared in the incremental bounds query.

    ``inclusive`` (default) keeps the historical ``>= last_point`` predicate:
    the watermark rows match every run, so an unchanged table still reads and
    writes them again (late-arriving rows with the same timestamp are caught,
    duplicates must be handled by the write strategy).

    ``exclusive`` uses ``> last_point``: only unseen rows match, so an
    unchanged table returns no bounds and the run exits without a data read.
    Rows that arrive later with the watermark's exact timestamp are missed.
    """

    INCLUSIVE = 'inclusive'
    EXCLUSIVE = 'exclusive'


def _check_iterate_column_tz(value: Optional[str]) -> None:
    if value is not None and value not in ('auto', 'aware', 'naive'):
        raise ValueError(f"iterate_column_tz must be 'auto', 'aware' or 'naive', got '{value}'")


class TableConfig(BaseModel):
    name: str
    target_name: str
    replication_method: ReplicationMethod = ReplicationMethod.FULL
    iterate_column: Optional[Union[str, List[str]]] = None
    iterate_column_type: Optional[str] = None
    iterate_column_tz: Optional[str] = None
    mongodb_utc_watermark_mode: StrictBool = False
    last_point_bound: Optional[LastPointBound] = None
    partitions_column: Optional[str] = None
    partitions_column_type: Optional[str] = None
    partitions_count: int = 10
    partitions_lower_bound: Optional[Union[int, str]] = None
    partitions_upper_bound: Optional[Union[int, str]] = None
    partitions_bounds_filtered: bool = False
    fetchsize: int = 100_000
    batchsize: int = 10_000
    write_partitions: Optional[int] = None
    custom_query: Optional[str] = None
    custom_query_file: Optional[str] = None
    transform: Optional[str] = None
    tags: List[str] = Field(default_factory=list)
    pass_on_error: bool = False
    dedup_columns: Optional[List[str]] = None
    partitioner: Optional[str] = None
    partitioner_options: Dict[str, Any] = Field(default_factory=dict)
    iceberg_partition_by: Optional[List[str]] = None
    iceberg_sort_by: Optional[List[str]] = None
    iceberg_properties: Dict[str, str] = Field(default_factory=dict)
    iceberg_schema_evolution: str = 'merge'
    delta_partition_by: Optional[List[str]] = None
    delta_z_order_by: Optional[List[str]] = None
    delta_properties: Dict[str, str] = Field(default_factory=dict)
    delta_schema_evolution: str = 'merge'
    filter_lower_bound: Optional[str] = None
    filter_upper_bound: Optional[str] = None
    write_strategy: Optional[WriteStrategy] = None
    write_key: Optional[List[str]] = None
    ignore_extra_source_columns: Optional[bool] = None
    if_exists: Optional[str] = None
    column_name_case: Optional[str] = None
    max_retries: int = 2
    retry_delay: float = 10

    @property
    def iterate_columns(self) -> List[str]:
        if self.iterate_column is None:
            return []
        if isinstance(self.iterate_column, list):
            return self.iterate_column
        return [self.iterate_column]

    @property
    def is_multi_iterate_column(self) -> bool:
        return isinstance(self.iterate_column, list) and len(self.iterate_column) > 1

    @model_validator(mode='after')
    def _validate_write_strategy(self) -> 'TableConfig':
        if self.write_strategy in (WriteStrategy.UPSERT, WriteStrategy.MERGE):
            if not self.write_key:
                raise ValueError(f"write_strategy '{self.write_strategy.value}' requires write_key")
        _check_iterate_column_tz(self.iterate_column_tz)
        return self


class ConnectionConfig(BaseModel):
    variant: str
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    schema: Optional[str] = None
    warehouse: Optional[str] = None
    private_key_file: Optional[str] = None
    private_key_file_pwd: Optional[str] = None
    mongo_uri: Optional[str] = None
    collection: Optional[str] = None
    bucket_name: Optional[str] = None
    s3_prefix: Optional[str] = None
    aws_access_key: Optional[str] = None
    aws_secret_key: Optional[str] = None
    region: Optional[str] = None
    api_key: Optional[str] = None
    oauth_token: Optional[str] = None
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    credentials_file: Optional[str] = None
    extra: Dict[str, Any] = Field(default_factory=dict)


class SparkConfig(BaseModel):
    master: Optional[str] = None
    driver_memory: Optional[str] = None
    executor_memory: Optional[str] = None
    comet: bool = False
    extra_config: Dict[str, str] = Field(default_factory=dict)


class BackendConfig(BaseModel):
    variant: str = 'sqlite'
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    schema: Optional[str] = None
    extra: Dict[str, Any] = Field(default_factory=dict)


class SettingsConfig(BaseModel):
    timezone: str = 'UTC'
    log_dir: Optional[str] = None
    ingested_at_column: str = '_ingested_at'
    ingestion_id_column: str = 'mkpipe_id'
    column_name_case: str = 'as_is'
    ignore_extra_source_columns: bool = False
    if_exists: str = 'replace'
    # Fallbacks for tables that do not set the field themselves.
    iterate_column_tz: Optional[str] = None
    last_point_bound: LastPointBound = LastPointBound.INCLUSIVE
    backend: BackendConfig = Field(default_factory=BackendConfig)
    spark: SparkConfig = Field(default_factory=SparkConfig)

    @model_validator(mode='after')
    def _validate_iterate_column_tz(self) -> 'SettingsConfig':
        _check_iterate_column_tz(self.iterate_column_tz)
        return self


class PipelineConfig(BaseModel):
    name: str
    source: str
    destination: str
    tables: List[TableConfig]
    pass_on_error: bool = False
    ignore_extra_source_columns: Optional[bool] = None


class MkpipeConfig(BaseModel):
    version: int = 2
    settings: SettingsConfig = Field(default_factory=SettingsConfig)
    connections: Dict[str, ConnectionConfig] = Field(default_factory=dict)
    pipelines: List[PipelineConfig] = Field(default_factory=list)


@dataclass
class ExtractResult:
    df: Any = None
    write_mode: str = 'overwrite'
    last_point_value: Optional[str] = None
