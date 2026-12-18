"""Tests for the daily-loitering CLI command."""

import argparse

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from pytest_mock import MockerFixture

from gfw.common.config import PipelineConfigError
from pipe_loitering.cli import main
from pipe_loitering.pipelines.daily_loitering.config import DailyLoiteringConfig


BASE_ARGS = [
    "daily-loitering",
    "--bq-in-messages",
    "project.dataset.messages",
    "--bq-out-raw-loitering",
    "project.dataset.raw_loitering",
    "--start-date",
    "2024-01-02",
    "--end-date",
    "2024-01-03",
    "--labels",
    "environment=test",
]


@pytest.fixture
def run(mocker: MockerFixture) -> MagicMock:
    """Mocks the pipeline run that the CLI calls."""
    return mocker.patch("pipe_loitering.cli.commands.daily_loitering.main.run")


def test_cli_executes_run_with_the_config(run: MagicMock) -> None:
    """Checks that the CLI builds the config and passes it to run."""
    main.run(BASE_ARGS)

    config = run.call_args.args[0]
    assert isinstance(config, DailyLoiteringConfig)
    assert config.bq_in_messages == "project.dataset.messages"
    assert config.bq_out_raw_loitering == "project.dataset.raw_loitering"
    assert config.start_date == date(2024, 1, 2)
    assert config.end_date == date(2024, 1, 3)
    assert config.slow_threshold_knots == 2
    assert config.messages_timestamp_field == "timestamp"
    assert config.mock_bq_clients is False
    assert config.labels == {"environment": "test"}


def test_cli_passes_the_optional_parameters(run: MagicMock) -> None:
    """Checks that the slow threshold and the timestamp field reach the config."""
    main.run(
        [*BASE_ARGS, "--slow-threshold-knots", "1.5", "--messages-timestamp-field", "ts"]
    )

    config = run.call_args.args[0]
    assert config.slow_threshold_knots == 1.5
    assert config.messages_timestamp_field == "ts"


@pytest.mark.parametrize(
    "option, name",
    [
        ("--bq-in-messages", "bq_in_messages"),
        ("--bq-out-raw-loitering", "bq_out_raw_loitering"),
    ],
)
def test_cli_requires_the_tables(run: MagicMock, option: str, name: str) -> None:
    """Checks that the CLI rejects a missing input or output table."""
    args = BASE_ARGS.copy()
    index = args.index(option)
    end = index + 2
    del args[index:end]

    with pytest.raises(argparse.ArgumentTypeError, match=name):
        main.run(args)


def test_cli_rejects_an_empty_date_range(run: MagicMock) -> None:
    """Checks that the CLI rejects an end date that is not after the start date."""
    args = [a.replace("2024-01-03", "2024-01-02") for a in BASE_ARGS]

    with pytest.raises(PipelineConfigError, match="end_date"):
        main.run(args)


class StopAfterPipeline(Exception):
    """Stops the run once the Beam pipeline is built, before reading or writing anything."""


def test_config_file_beam_options_reach_the_pipeline(
    mocker: MockerFixture, tmp_path: Path
) -> None:
    """Checks that Beam options from the config file reach the pipeline."""
    pipeline = mocker.patch(
        "pipe_loitering.pipelines.daily_loitering.main.Pipeline", side_effect=StopAfterPipeline
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text("project: test-project\nmax_num_workers: 50\n")

    with pytest.raises(StopAfterPipeline):
        main.run([*BASE_ARGS, "-c", str(config_file)])

    kwargs = pipeline.call_args.kwargs
    assert kwargs["labels"] == {"environment": "test"}
    assert kwargs["project"] == "test-project"
    assert kwargs["max_num_workers"] == 50
