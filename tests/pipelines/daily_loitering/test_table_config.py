"""Tests the raw loitering table's configuration."""

import datetime

from pipe_loitering.pipelines.daily_loitering.table_config import RawLoiteringTableConfig


def test_schema_is_read_from_the_assets() -> None:
    """Checks the schema has the partition field of the table."""
    table_config = RawLoiteringTableConfig(table_id="project.dataset.raw_loitering")

    names = {field["name"] for field in table_config.schema}

    assert table_config.partition_field in names


def test_delete_query_excludes_the_end_date() -> None:
    """Checks the delete query covers [start_date, end_date) by the end timestamp."""
    table_config = RawLoiteringTableConfig(table_id="project.dataset.raw_loitering")

    query = table_config.delete_query(datetime.date(2024, 1, 2), datetime.date(2024, 1, 3))

    assert query == (
        "DELETE FROM `project.dataset.raw_loitering` "
        "WHERE DATE(loitering_end_timestamp) >= '2024-01-02' "
        "AND DATE(loitering_end_timestamp) < '2024-01-03'"
    )


def test_delete_query_without_end_date_deletes_from_the_start_date_on() -> None:
    """Checks the delete query has no upper bound when there is no end date."""
    table_config = RawLoiteringTableConfig(table_id="project.dataset.raw_loitering")

    query = table_config.delete_query(datetime.date(2024, 1, 2), None)

    assert query == (
        "DELETE FROM `project.dataset.raw_loitering` "
        "WHERE DATE(loitering_end_timestamp) >= '2024-01-02'"
    )
