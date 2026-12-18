"""Tests for the CLI of pipe-loitering."""

import sys

import pytest

from pytest_mock import MockerFixture

from gfw.common.config import PipelineConfigError
from pipe_loitering.cli import main
from pipe_loitering.version import __version__


def test_help_shows_the_version_and_lists_the_commands(capsys: pytest.CaptureFixture) -> None:
    """Checks that the help has the version of the package and both commands."""
    with pytest.raises(SystemExit) as exit_info:
        main.run(["--help"])

    out = capsys.readouterr().out
    assert exit_info.value.code == 0
    assert __version__ in out
    assert "daily-loitering" in out
    assert "loitering" in out


def test_help_is_printed_when_no_command_is_given(capsys: pytest.CaptureFixture) -> None:
    """Checks that the CLI prints its help when no command is given."""
    with pytest.raises(SystemExit):
        main.run([])

    assert "daily-loitering" in capsys.readouterr().out


def test_labels_are_required() -> None:
    """Checks that a command without labels is rejected, as every job must be labelled."""
    args = [
        "loitering",
        "--bq-in-raw-loitering",
        "project.dataset.raw_loitering",
        "--bq-out-loitering",
        "project.dataset.loitering",
    ]

    with pytest.raises(PipelineConfigError, match="labels"):
        main.run(args)


def test_main_runs_the_cli_with_the_command_line_arguments(mocker: MockerFixture) -> None:
    """Checks that the entry point of the console script passes sys.argv to the CLI."""
    run = mocker.patch("pipe_loitering.cli.main.run")
    mocker.patch.object(sys, "argv", ["pipe-loitering", "loitering", "--labels", "a=b"])

    main.main()

    run.assert_called_once_with(["loitering", "--labels", "a=b"])
