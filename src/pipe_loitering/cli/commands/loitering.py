from typing import Any
from types import SimpleNamespace

from gfw.common.cli import Command, Option

from pipe_loitering.pipelines.loitering import main
from pipe_loitering.pipelines.loitering.config import LoiteringConfig

HELP_BQ_IN_RAW = "Date-partitioned table to read the raw loitering events from."
HELP_BQ_OUT_LOITERING = "Table to write the consolidated loitering events to."


class Loitering(Command):
    @property
    def name(cls):
        return "loitering"

    @property
    def description(self):
        return "Merges the daily loitering events into whole events."

    @property
    def options(self):
        return [
            Option("--bq-in-raw-loitering", type=str, required=True, help=HELP_BQ_IN_RAW),
            Option("--bq-out-loitering", type=str, required=True, help=HELP_BQ_OUT_LOITERING),
        ]

    @classmethod
    def run(cls, config: SimpleNamespace, **kwargs: Any) -> Any:
        return main.run(LoiteringConfig.from_namespace(config), **kwargs)
