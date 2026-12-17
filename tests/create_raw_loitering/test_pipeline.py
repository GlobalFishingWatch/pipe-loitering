import datetime
import json

from types import SimpleNamespace
from unittest import mock

import pytest

from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.runners import PipelineState

from pipe_loitering.create_raw_loitering import pipeline as raw_pipeline


LABELS = {"environment": "test", "stage": "loitering"}


@pytest.fixture
def options():
    return SimpleNamespace(
        bq_in_messages="project.dataset.messages",
        bq_out_raw_loitering="project.dataset.raw_loitering",
        start_date=datetime.date(2024, 1, 1),
        end_date=datetime.date(2024, 1, 3),
        slow_threshold_knots=2,
        messages_timestamp_field="timestamp",
        labels=LABELS,
        unknown_unparsed_args=(),
        unknown_parsed_args={"project": "project"},
    )


@pytest.fixture(autouse=True)
def create_table_hook():
    with mock.patch.object(raw_pipeline, "create_table_hook") as hook:
        yield hook


def test_dataflow_job_is_labelled(options):
    loitering = raw_pipeline.LoiteringPipeline(options)

    labels = loitering.pipeline.options.view_as(GoogleCloudOptions).labels

    # Beam forwards the dict as one JSON flag, which the Dataflow runner parses.
    assert [json.loads(label) for label in labels] == [LABELS]


def test_delete_query_is_labelled_and_awaited(options):
    loitering = raw_pipeline.LoiteringPipeline(options)
    loitering.pipeline = mock.Mock()
    loitering.pipeline.run.return_value.state = PipelineState.FAILED

    with mock.patch.object(raw_pipeline.bigquery, "Client") as client:
        loitering.run()

    query = client.return_value.query
    assert query.call_args.kwargs["job_config"].labels == LABELS
    query.return_value.result.assert_called_once()


def test_table_is_created_before_the_delete(options, create_table_hook):
    loitering = raw_pipeline.LoiteringPipeline(options)
    loitering.pipeline = mock.Mock()
    loitering.pipeline.run.return_value.state = PipelineState.FAILED
    calls = mock.Mock()

    with mock.patch.object(raw_pipeline.bigquery, "Client") as client:
        create_table_hook.return_value.side_effect = lambda p: calls.create_table(p)
        client.return_value.query.side_effect = lambda *args, **kwargs: calls.delete()
        loitering.run()

    table_config = create_table_hook.call_args.args[0]
    assert table_config.table_id == "project.dataset.raw_loitering"
    assert table_config.partition_type == "MONTH"
    assert table_config.partition_field == "loitering_start_timestamp"
    assert table_config.clustering_fields == ("loitering_start_timestamp",)
    assert [call[0] for call in calls.mock_calls[:2]] == ["create_table", "delete"]
    calls.create_table.assert_called_once_with(loitering.gfw_pipeline)


def test_delete_query_excludes_the_end_date(options):
    loitering = raw_pipeline.LoiteringPipeline(options)
    loitering.pipeline = mock.Mock()
    loitering.pipeline.run.return_value.state = PipelineState.FAILED

    with mock.patch.object(raw_pipeline.bigquery, "Client") as client:
        loitering.run()

    query = client.return_value.query.call_args.args[0]
    assert "DATE(loitering_end_timestamp) >= '2024-01-01'" in query
    assert "DATE(loitering_end_timestamp) < '2024-01-03'" in query
