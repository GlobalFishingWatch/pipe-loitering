"""Tests the daily-loitering pipeline's main module, run on mocked BigQuery."""

import datetime

from collections.abc import Callable
from pathlib import Path

import apache_beam as beam
import pytest

from apache_beam.pvalue import PCollection
from apache_beam.testing.util import assert_that
from apache_beam.transforms.window import GlobalWindows

from gfw.common.beam.transforms.bigquery import FakeReadFromBigQuery
from gfw.common.bigquery.helper import BigQueryHelper

from pipe_loitering.assets import schemas
from pipe_loitering.pipelines.daily_loitering.config import DailyLoiteringConfig
import pipe_loitering.pipelines.daily_loitering.main as main_module
from pipe_loitering.pipelines.daily_loitering.main import messages_query, run


def config(**overrides: object) -> DailyLoiteringConfig:
    """Returns the pipeline's config for the test dates, with the fields overridden."""
    fields = {
        "bq_in_messages": "project.dataset.messages",
        "bq_out_raw_loitering": "project.dataset.raw_loitering",
        "start_date": datetime.date(2024, 1, 2),
        "end_date": datetime.date(2024, 1, 3),
        "labels": {"environment": "test"},
    }
    fields.update(overrides)
    return DailyLoiteringConfig(**fields)


def test_messages_query_starts_one_day_before_the_range() -> None:
    """Checks the query reads the configured table, with a day of context before the start."""
    query = messages_query(config())

    assert query.source_messages == "project.dataset.messages"
    assert (query.start_date, query.end_date) == (
        datetime.date(2024, 1, 1),
        datetime.date(2024, 1, 3),
    )


# Beam's local runner, named explicitly: DirectRunner would fall back to other runners for
# pipelines Prism doesn't support.
RUNNER = "PrismRunner"

T0 = datetime.datetime(2024, 1, 2, 9)
EVERY = datetime.timedelta(minutes=10)


def messages(seg_id: str, speed_m_per_10min: float, hours: int = 3) -> list[dict[str, object]]:
    """Rows shaped like MessagesQuery's output: a segment moving at a constant speed."""
    return [
        {
            "ssvid": "123456789",
            "seg_id": seg_id,
            "timestamp": T0 + i * EVERY,
            "meters_to_prev": None if i == 0 else speed_m_per_10min,
            "hours": None if i == 0 else 10 / 60,
            "lat": 0.0,
            "lon": 0.0001 * i,
            "distance_from_shore_m": 18520.0,
        }
        for i in range(hours * 6 + 1)
    ]


class AssertWritten(beam.PTransform):
    """Stands in for WriteToBigQuery: checks the rows to be written, inside the pipeline."""

    def __init__(self, check: Callable[[list[dict[str, object]]], None], **kwargs: object) -> None:
        """Stores the check to run on the rows written."""
        super().__init__()
        self._check = check

    def expand(self, pcoll: PCollection) -> PCollection:
        """Checks the rows, then passes them on."""
        # The rows come in sliding windows, and assert_that checks each window on its own,
        # including the ones with no rows.
        assert_that(pcoll | beam.WindowInto(GlobalWindows()), self._check)
        return pcoll


def check_one_loitering_event_of_the_slow_segment(rows: list[dict[str, object]]) -> None:
    """Checks the one loitering event written, for the slow segment only."""
    (row,) = rows
    assert {f["name"] for f in schemas.get_schema("raw_loitering.json")} == set(row)
    assert (row["ssvid"], row["seg_id"]) == ("123456789", "slow")
    assert row["loitering_start_timestamp"] == T0
    assert row["loitering_end_timestamp"] == T0 + 3 * datetime.timedelta(hours=1)
    # 100 m every 10 minutes is 600 m/h, which is about 0.32 knots.
    assert round(row["avg_speed_knots"], 2) == 0.32
    assert round(row["loitering_hours"], 2) == 3.0
    assert round(row["avg_distance_from_shore_nm"], 2) == 10.0


def test_run(tmp_path: Path) -> None:
    """Runs the pipeline on mocked BigQuery, then checks the query, the rows and the deletes."""
    reads: list[dict[str, object]] = []
    writes: list[dict[str, object]] = []

    def read_factory(**kwargs: object) -> FakeReadFromBigQuery:
        reads.append(kwargs)
        # The fast segment moves 5 km in 10 minutes, about 16 knots: it is not loitering.
        return FakeReadFromBigQuery(
            elements=messages("slow", 100.0) + messages("fast", 5000.0), **kwargs
        )

    def write_factory(**kwargs: object) -> AssertWritten:
        writes.append(kwargs)
        return AssertWritten(check_one_loitering_event_of_the_slow_segment, **kwargs)

    bq_clients = []

    def bq_client_factory(**kwargs: object) -> object:
        bq_clients.append(BigQueryHelper.get_client_factory(mocked=True)(**kwargs))
        return bq_clients[-1]

    run(
        config(mock_bq_clients=True, unknown_parsed_args={"project": "test-project"}),
        read_from_bigquery_factory=read_factory,
        write_to_bigquery_factory=write_factory,
        bq_client_factory=bq_client_factory,
        runner=RUNNER,
    )

    assert len(reads) == 1
    assert "`project.dataset.messages`" in reads[0]["query"]
    assert "DATE(timestamp) >= '2024-01-01'" in reads[0]["query"]
    assert "DATE(timestamp) < '2024-01-03'" in reads[0]["query"]
    assert reads[0]["bigquery_job_labels"] == {"environment": "test"}
    assert writes[0]["table"] == "project.dataset.raw_loitering"
    assert writes[0]["write_disposition"] == "WRITE_APPEND"
    assert writes[0]["create_disposition"] == "CREATE_NEVER"

    queries = [c for client in bq_clients for c in client.query.call_args_list]
    (delete,) = [c for c in queries if c.args[0].startswith("DELETE")]
    assert delete.kwargs["job_config"].labels == {"environment": "test"}
    assert "DATE(loitering_end_timestamp) >= '2024-01-02'" in delete.args[0]
    assert "DATE(loitering_end_timestamp) < '2024-01-03'" in delete.args[0]


@pytest.mark.parametrize("mocked", [True, False])
def test_run_builds_the_default_bigquery_factories(mocker, mocked: bool) -> None:
    """Checks that, without factories, the BigQuery clients are mocked only when configured."""
    mocker.patch("pipe_loitering.pipelines.daily_loitering.main.Pipeline")
    read = mocker.spy(main_module.ReadFromBigQuery, "get_client_factory")
    write = mocker.spy(main_module.WriteToBigQueryWrapper, "get_client_factory")
    bq = mocker.spy(main_module.BigQueryHelper, "get_client_factory")

    run(config(mock_bq_clients=mocked))

    for factory in (read, write, bq):
        assert factory.call_args.kwargs == {"mocked": mocked}
