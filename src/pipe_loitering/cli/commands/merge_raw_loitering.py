from typing import Any
from types import SimpleNamespace

from gfw.common.cli import Command, Option

from pipe_loitering.pipelines.merge_raw_loitering import main
from pipe_loitering.pipelines.merge_raw_loitering.config import MergeRawLoiteringConfig

HELP_BQ_IN_RAW = "Date-partitioned table to read the raw loitering events from."
HELP_BQ_OUT_LOITERING = "Table to write the consolidated loitering events to."


class MergeRawLoitering(Command):
    @property
    def name(cls):
        return "merge-raw-loitering"

    @property
    def description(self):
        return "Merges the raw loitering events."

    @property
    def options(self):
        return [
            Option("--bq-in-raw-loitering", type=str, required=True, help=HELP_BQ_IN_RAW),
            Option("--bq-out-loitering", type=str, required=True, help=HELP_BQ_OUT_LOITERING),
        ]

    @classmethod
    def run(cls, config: SimpleNamespace, **kwargs: Any) -> Any:
        return main.run(MergeRawLoiteringConfig.from_namespace(config), **kwargs)
