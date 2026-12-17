import datetime

from unittest import mock

from pipe_loitering.create_raw_loitering.transforms import read_source


def test_source_query_excludes_the_end_date():
    transform = read_source.ReadSource(
        source_table="project.dataset.messages",
        date_range=(datetime.date(2023, 12, 31), datetime.date(2024, 1, 3)),
        labels={},
        source_timestamp_field="timestamp",
    )

    with mock.patch.object(read_source.beam.io, "ReadFromBigQuery") as read:
        transform.read_source()

    query = read.call_args.kwargs["query"]
    assert "DATE(timestamp) >= '2023-12-31'" in query
    assert "DATE(timestamp) < '2024-01-03'" in query
