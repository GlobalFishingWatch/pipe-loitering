"""Configuration of the raw loitering table."""

from dataclasses import dataclass

from gfw.common.bigquery.table_config import TableConfig

from pipe_loitering.create_raw_loitering.transforms.write_sink import TABLE_SCHEMA


@dataclass
class RawLoiteringTableConfig(TableConfig):
    """Configuration of the raw loitering table."""

    # The schema is defined in code, next to the sink, so there is no file to read.
    schema_file: str = ""
    partition_type: str = "MONTH"
    partition_field: str = "loitering_start_timestamp"
    clustering_fields: tuple[str, ...] = ("loitering_start_timestamp",)

    @property
    def schema(self) -> list[dict]:
        """The table's schema."""
        return TABLE_SCHEMA["fields"]
