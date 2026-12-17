import logging
import datetime as dt
from types import SimpleNamespace

from google.cloud import bigquery
from apache_beam.runners import PipelineState
from gfw.common.beam.pipeline import Pipeline
from gfw.common.beam.pipeline.hooks import create_table_hook

from pipe_loitering.create_raw_loitering.table_config import RawLoiteringTableConfig
from pipe_loitering.create_raw_loitering.transforms.calculate_hourly_stats import (
    CalculateHourlyStats,
)
from pipe_loitering.create_raw_loitering.transforms.calculate_loitering_stats import (
    CalculateLoiteringStats,
)
from pipe_loitering.create_raw_loitering.transforms.group_loitering_ranges import (
    GroupLoiteringRanges,
)

from pipe_loitering.create_raw_loitering.transforms.read_source import ReadSource
from pipe_loitering.create_raw_loitering.transforms.window_by_day import SlidingWindowByDay
from pipe_loitering.create_raw_loitering.transforms.write_sink import WriteSink
from pipe_loitering.utils.ver import get_pipe_ver


logger = logging.getLogger(__name__)


def get_description(opts):
    return f"""
Created by pipe-loitering: {get_pipe_ver()}.
* Daily static loitering events. This is an intermediate internal table that's
used to later aggregate into actual loitering events.
* https://github.com/GlobalFishingWatch/pipe-loitering
* Source: {opts.bq_in_messages}
* Threshold speed (knots): {opts.slow_threshold_knots}
"""


DELETE_QUERY = """
    DELETE FROM `{table}`
    WHERE DATE({partitioning_field}) >= '{start_date}'
    AND DATE({partitioning_field}) < '{end_date}'
"""


# TODO: refactor to use gfw.common.beam.pipeline package.
def run(args: SimpleNamespace):
    pipeline = LoiteringPipeline(args)
    result = pipeline.run()
    result.wait_until_finish()


class LoiteringPipeline:
    def __init__(self, options):
        pipeline = Pipeline(
            unparsed_args=options.unknown_unparsed_args,
            labels=options.labels,
            **options.unknown_parsed_args
        )

        self.pipeline = pipeline.pipeline

        start_date = options.start_date
        end_date = options.end_date

        start_date_with_buffer = start_date - dt.timedelta(days=1)
        # The range includes the start date and excludes the end date, as the CLI dates.
        date_range = (start_date_with_buffer, end_date)

        (
            self.pipeline
            | ReadSource(
                date_range=date_range,
                source_table=options.bq_in_messages,
                labels=options.labels,
                source_timestamp_field=options.messages_timestamp_field,
            )
            | CalculateHourlyStats(slow_threshold=options.slow_threshold_knots)
            | SlidingWindowByDay()
            | GroupLoiteringRanges(date_range=date_range)
            | CalculateLoiteringStats()
            | WriteSink(sink_table=options.bq_out_raw_loitering)
        )

        self.options = options
        self.gfw_pipeline = pipeline
        self.table_config = RawLoiteringTableConfig(table_id=options.bq_out_raw_loitering)
        self.gcloud_params = pipeline.cloud_options
        self.start_date = start_date
        self.end_date = end_date

    def run(self):
        bq = bigquery.Client(project=self.gcloud_params.project)

        # The delete below fails on a table that does not exist yet, as in a first run.
        create_table_hook(self.table_config)(self.gfw_pipeline)

        # Ensure we delete any existing rows from the date to be processed.
        # Needed to maintain consistency if are re-processing dates.
        logger.info(
            "Deleting events from {} whose end_date is in the range [{}, {})...".format(
                self.options.bq_out_raw_loitering, self.start_date, self.end_date
            )
        )

        bq.query(
            DELETE_QUERY.format(
                table=self.options.bq_out_raw_loitering,
                partitioning_field="loitering_end_timestamp",
                start_date=self.start_date,
                end_date=self.end_date,
            ),
            job_config=bigquery.QueryJobConfig(labels=self.options.labels),
        ).result()

        result = self.pipeline.run()
        result.wait_until_finish()

        if result.state == PipelineState.DONE:
            logger.info("Updating table description...")
            table = bq.get_table(self.options.bq_out_raw_loitering)
            table.description = get_description(self.options)
            bq.update_table(table, ["description"])
            logger.info("Ok.")

        return result
