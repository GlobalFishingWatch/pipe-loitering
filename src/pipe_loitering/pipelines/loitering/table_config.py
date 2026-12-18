"""Configuration of the loitering table."""

from dataclasses import dataclass

from gfw.common.bigquery.table_config import TableConfig
from gfw.common.bigquery.table_description import TableDescription

from pipe_loitering.assets import schemas


SUMMARY = """\
Loitering events: groups of consecutive slow hours of a segment, merged from the daily raw
loitering events, so an event that crosses midnight is one row.
"""

CAVEATS = """\
⬖ The table is rebuilt from the whole raw loitering table on each run.
⬖ Rows are identified by segment, not by vessel.
"""


@dataclass
class LoiteringTableDescription(TableDescription):
    """Description of the loitering table."""

    repo_name: str = "pipe-loitering"
    title: str = "LOITERING"
    subtitle: str = "Consolidated loitering events, per segment"
    summary: str = SUMMARY
    caveats: str = CAVEATS


@dataclass
class LoiteringTableConfig(TableConfig):
    """Configuration of the loitering table."""

    schema_file: str = "loitering.json"
    partition_type: str = "MONTH"
    partition_field: str = "loitering_start_timestamp"
    clustering_fields: tuple[str, ...] = ("loitering_start_timestamp", "ssvid")
    require_partition_filter: bool = True

    @property
    def schema(self) -> list[dict]:
        """The table's schema."""
        return schemas.get_schema(self.schema_file)
