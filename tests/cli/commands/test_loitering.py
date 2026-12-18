"""Tests for the loitering CLI command, run on mocked BigQuery."""

import argparse

from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from gfw.common.bigquery.helper import BigQueryHelper

from pipe_loitering.cli import main


BASE_ARGS = [
    "loitering",
    "--bq-in-raw-loitering",
    "project.dataset.raw_loitering",
    "--bq-out-loitering",
    "project.dataset.loitering",
    "--labels",
    "environment=test",
]


@pytest.fixture
def bq_clients() -> list[MagicMock]:
    """The mocked BigQuery clients that the run created."""
    return []


@pytest.fixture
def bq_client_factory(bq_clients: list[MagicMock]) -> Callable[..., MagicMock]:
    """A factory of mocked BigQuery clients, which keeps them to check their calls."""

    def factory(**kwargs: object) -> MagicMock:
        client = BigQueryHelper.get_client_factory(mocked=True)(**kwargs)
        bq_clients.append(client)
        return client

    return factory


def test_cli_runs_the_query_from_the_arguments_into_the_output_table(
    bq_client_factory: Callable[..., MagicMock], bq_clients: list[MagicMock]
) -> None:
    """Checks that the tables and the labels of the arguments reach the query job."""
    main.run(BASE_ARGS, bq_client_factory=bq_client_factory)

    (client,) = bq_clients
    client.query.assert_called_once()
    job_config = client.query.call_args.kwargs["job_config"]
    assert "`project.dataset.raw_loitering`" in client.query.call_args.args[0]
    assert job_config.destination.table_id == "loitering"
    assert job_config.labels == {"environment": "test"}


@pytest.mark.parametrize(
    "option, name",
    [
        ("--bq-in-raw-loitering", "bq_in_raw_loitering"),
        ("--bq-out-loitering", "bq_out_loitering"),
    ],
)
def test_cli_requires_the_tables(option: str, name: str) -> None:
    """Checks that the CLI rejects a missing input or output table."""
    args = BASE_ARGS.copy()
    index = args.index(option)
    end = index + 2
    del args[index:end]

    with pytest.raises(argparse.ArgumentTypeError, match=name):
        main.run(args)


def test_config_file_provides_the_tables(
    tmp_path: Path, bq_client_factory: Callable[..., MagicMock], bq_clients: list[MagicMock]
) -> None:
    """Checks that the tables and the labels can come from a config file."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "bq_in_raw_loitering: project.dataset.raw_loitering\n"
        "bq_out_loitering: project.dataset.loitering\n"
        "labels:\n"
        "  environment: test\n"
    )

    main.run(["loitering", "-c", str(config_file)], bq_client_factory=bq_client_factory)

    (client,) = bq_clients
    job_config = client.query.call_args.kwargs["job_config"]
    assert "`project.dataset.raw_loitering`" in client.query.call_args.args[0]
    assert job_config.destination.table_id == "loitering"
