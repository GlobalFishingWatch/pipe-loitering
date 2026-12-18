"""Configuration of the raw loitering table."""

from dataclasses import dataclass
from datetime import date
from typing import Optional

from gfw.common.bigquery.table_config import TableConfig
from gfw.common.bigquery.table_description import TableDescription

from pipe_loitering.assets import schemas


SUMMARY = """\
Daily loitering events: groups of consecutive slow hours of a segment, detected one day at a
time. This is an intermediate, internal table, that the merge-raw-loitering command later
consolidates into the actual loitering events.
"""

CAVEATS = """\
⬖ A loitering event that crosses midnight is split into one row per day, so rows of the same
event have to be merged to get the whole event.
⬖ Rows are identified by segment, not by vessel.
"""


@dataclass
class RawLoiteringTableDescription(TableDescription):
    """Description of the raw loitering table."""

    repo_name: str = "pipe-loitering"
    title: str = "RAW LOITERING"
    subtitle: str = "Daily loitering events, per segment"
    summary: str = SUMMARY
    caveats: str = CAVEATS


@dataclass
class RawLoiteringTableConfig(TableConfig):
    """Configuration of the raw loitering table."""

    schema_file: str = "raw_loitering.json"
    partition_type: str = "MONTH"
    partition_field: str = "loitering_start_timestamp"
    clustering_fields: tuple[str, ...] = ("loitering_start_timestamp",)

    @property
    def schema(self) -> list[dict]:
        """The table's schema."""
        return schemas.get_schema(self.schema_file)

    def delete_query(self, start_date: date, end_date: Optional[date] = None) -> str:
        """Returns the query that deletes the rows of the processed range [start_date, end_date).

        The pipeline appends, so the range is cleared first to make reprocessing it idempotent.
        Rows are deleted by their end timestamp. Without end_date, it deletes everything from
        start_date on.
        """
        query = (
            f"DELETE FROM `{self.table_id}` "
            f"WHERE DATE(loitering_end_timestamp) >= '{start_date}'"
        )
        if end_date is not None:
            query += f" AND DATE(loitering_end_timestamp) < '{end_date}'"

        return query
