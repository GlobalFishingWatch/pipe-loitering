"""Tests the loitering pipeline's main module, run on mocked BigQuery."""

from gfw.common.bigquery.helper import BigQueryHelper

from pipe_loitering.assets import schemas
from pipe_loitering.pipelines.loitering.config import LoiteringConfig
from pipe_loitering.pipelines.loitering.main import loitering_query, run


LABELS = {"environment": "test"}


def config(**overrides: object) -> LoiteringConfig:
    """Returns the pipeline's config, with the fields overridden."""
    fields = {
        "bq_in_raw_loitering": "project.dataset.raw_loitering",
        "bq_out_loitering": "project.dataset.loitering",
        "labels": LABELS,
        "mock_bq_clients": True,
    }
    fields.update(overrides)
    return LoiteringConfig(**fields)


def test_query_reads_the_raw_loitering_table() -> None:
    """Checks the query reads the configured table."""
    query = loitering_query(config()).render()

    assert "`project.dataset.raw_loitering`" in query


def test_run_writes_the_query_into_the_output_table() -> None:
    """Checks the query's job replaces the output table, labelled."""
    clients = []

    def bq_client_factory(**kwargs: object) -> object:
        clients.append(BigQueryHelper.get_client_factory(mocked=True)(**kwargs))
        return clients[-1]

    run(config(), bq_client_factory=bq_client_factory)

    (client,) = clients
    client.query.assert_called_once()
    job_config = client.query.call_args.kwargs["job_config"]
    assert "`project.dataset.raw_loitering`" in client.query.call_args.args[0]
    assert job_config.destination.table_id == "loitering"
    assert job_config.write_disposition == "WRITE_TRUNCATE"
    assert job_config.labels == LABELS
    assert job_config.time_partitioning.field == "loitering_start_timestamp"
    assert job_config.time_partitioning.type_ == "MONTH"
    assert job_config.clustering_fields == ["loitering_start_timestamp", "ssvid"]


def test_run_sets_the_table_metadata() -> None:
    """Checks the table gets its schema, description, labels and the partition filter."""
    clients = []

    def bq_client_factory(**kwargs: object) -> object:
        clients.append(BigQueryHelper.get_client_factory(mocked=True)(**kwargs))
        return clients[-1]

    run(config(), bq_client_factory=bq_client_factory)

    (client,) = clients
    table = client.update_table.call_args.args[0]
    assert table.require_partition_filter is True
    assert table.labels == LABELS
    assert table.schema == schemas.get_schema("loitering.json")
    assert "pipe-loitering" in table.description


def test_run_uses_mocked_bigquery_clients_by_default() -> None:
    """Checks that, without a client factory, the run uses the mocked clients when configured."""
    run(config(mock_bq_clients=True))
