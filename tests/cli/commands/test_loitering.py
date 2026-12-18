"""Tests for the loitering CLI command."""

import argparse

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from pytest_mock import MockerFixture

from pipe_loitering.cli import main
from pipe_loitering.pipelines.loitering.config import LoiteringConfig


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
def run(mocker: MockerFixture) -> MagicMock:
    """Mocks the pipeline run that the CLI calls."""
    return mocker.patch("pipe_loitering.cli.commands.loitering.main.run")


def test_cli_executes_run_with_the_config(run: MagicMock) -> None:
    """Checks that the CLI builds the config and passes it to run."""
    main.run(BASE_ARGS)

    config = run.call_args.args[0]
    assert isinstance(config, LoiteringConfig)
    assert config.bq_in_raw_loitering == "project.dataset.raw_loitering"
    assert config.bq_out_loitering == "project.dataset.loitering"
    assert config.mock_bq_clients is False
    assert config.labels == {"environment": "test"}


@pytest.mark.parametrize(
    "option, name",
    [
        ("--bq-in-raw-loitering", "bq_in_raw_loitering"),
        ("--bq-out-loitering", "bq_out_loitering"),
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


def test_config_file_provides_the_tables(run: MagicMock, tmp_path: Path) -> None:
    """Checks that the tables can come from a config file."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "bq_in_raw_loitering: project.dataset.raw_loitering\n"
        "bq_out_loitering: project.dataset.loitering\n"
        "labels:\n"
        "  environment: test\n"
    )

    main.run(["loitering", "-c", str(config_file)])

    config = run.call_args.args[0]
    assert config.bq_in_raw_loitering == "project.dataset.raw_loitering"
    assert config.bq_out_loitering == "project.dataset.loitering"
