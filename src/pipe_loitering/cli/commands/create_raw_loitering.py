from typing import Any
from types import SimpleNamespace

from gfw.common.cli import Command, Option, date_range_options

from pipe_loitering.pipelines.create_raw_loitering import main
from pipe_loitering.pipelines.create_raw_loitering.config import CreateRawLoiteringConfig

HELP_BQ_IN_MESSAGES = (
    "Table to read messages from, in the format 'PROJECT.DATASET.TABLE'. "
    "Usually, this is the pre-thinned and filtered gfw_research.pipe_vXYZ table, "
    "such as gfw_research.pipe_v20201001."
)
HELP_BQ_OUT_RAW = (
    "Table to write the raw loitering events to, in the format 'PROJECT.DATASET.TABLE'."
)
HELP_SLOW_THRESHOLD = "Threshold speed in knots to consider an hour to be slow."
HELP_TS = "Field of the messages table used to filter its records by date."


class CreateRawLoitering(Command):
    @property
    def name(cls):
        return "create-raw-loitering"

    @property
    def description(self):
        return (
            "Detects raw loitering events.\n"
            "The date range starts at start-date and ends before end-date."
        )

    @property
    def options(self):
        return [
            Option("--bq-in-messages", type=str, required=True, help=HELP_BQ_IN_MESSAGES),
            Option("--bq-out-raw-loitering", type=str, required=True, help=HELP_BQ_OUT_RAW),
            *date_range_options(),
            Option("--slow-threshold-knots", type=float, default=2, help=HELP_SLOW_THRESHOLD),
            Option("--messages-timestamp-field", type=str, default="timestamp", help=HELP_TS),
        ]

    @classmethod
    def run(cls, config: SimpleNamespace, **kwargs: Any) -> Any:
        return main.run(CreateRawLoiteringConfig.from_namespace(config), **kwargs)
