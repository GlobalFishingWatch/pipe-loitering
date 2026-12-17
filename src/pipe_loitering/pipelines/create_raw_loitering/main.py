"""Create-raw-loitering pipeline: detects the daily loitering events of the messages."""

import datetime

from typing import Any, Callable

import apache_beam as beam

from gfw.common.beam.pipeline.base import Pipeline
from gfw.common.beam.pipeline.dag import LinearDag
from gfw.common.beam.pipeline.hooks import (
    create_table_hook,
    delete_events_hook,
    update_table_hook,
)
from gfw.common.beam.transforms import ReadFromBigQuery, WriteToBigQueryWrapper
from gfw.common.bigquery.helper import BigQueryHelper

from pipe_loitering.pipelines.create_raw_loitering.config import CreateRawLoiteringConfig
from pipe_loitering.pipelines.create_raw_loitering.queries import MessagesQuery
from pipe_loitering.pipelines.create_raw_loitering.table_config import (
    RawLoiteringTableConfig,
    RawLoiteringTableDescription,
)
from pipe_loitering.pipelines.create_raw_loitering.transforms.core import DetectRawLoitering
from pipe_loitering.version import __version__


def messages_query(config: CreateRawLoiteringConfig) -> MessagesQuery:
    """Returns the query that reads the messages of the source table.

    It starts one day before the config's start date: the detection needs that day as context
    for the first day of the range.
    """
    query = MessagesQuery(
        source_messages=config.bq_in_messages,
        start_date=config.start_date - datetime.timedelta(days=1),
        end_date=config.end_date,
        timestamp_field=config.messages_timestamp_field,
    )
    return query.with_env(config.jinja_env)


def run(
    config: CreateRawLoiteringConfig,
    read_from_bigquery_factory: Callable | None = None,
    write_to_bigquery_factory: Callable | None = None,
    bq_client_factory: Callable | None = None,
    **kwargs: Any,
) -> None:
    """Runs the create-raw-loitering pipeline.

    Args:
        config:
            The pipeline's configuration.

        read_from_bigquery_factory:
            Builds the transforms that read from BigQuery. Defaults to gfw-common's, mocked if
            config.mock_bq_clients is set.

        write_to_bigquery_factory:
            Builds the transform that writes to BigQuery. Defaults to gfw-common's, mocked if
            config.mock_bq_clients is set.

        bq_client_factory:
            Builds the BigQuery client of the table hooks. Defaults to gfw-common's, mocked if
            config.mock_bq_clients is set.

        **kwargs:
            Apache Beam pipeline options.
    """
    if read_from_bigquery_factory is None:
        read_from_bigquery_factory = ReadFromBigQuery.get_client_factory(
            mocked=config.mock_bq_clients
        )
    if write_to_bigquery_factory is None:
        write_to_bigquery_factory = WriteToBigQueryWrapper.get_client_factory(
            mocked=config.mock_bq_clients
        )
    if bq_client_factory is None:
        bq_client_factory = BigQueryHelper.get_client_factory(mocked=config.mock_bq_clients)

    table_config = RawLoiteringTableConfig(
        table_id=config.bq_out_raw_loitering,
        description=RawLoiteringTableDescription(
            version=__version__,
            relevant_params={
                "bq_in_messages": config.bq_in_messages,
                "start_date": config.start_date,
                "end_date": config.end_date,
                "slow_threshold_knots": config.slow_threshold_knots,
            },
        ),
    )

    dag = LinearDag(
        sources=[
            ReadFromBigQuery.from_query(
                messages_query(config),
                label="ReadMessages",
                read_from_bigquery_factory=read_from_bigquery_factory,
                read_from_bigquery_kwargs={"bigquery_job_labels": config.labels},
            )
        ],
        core=DetectRawLoitering(
            buffer_date=config.start_date - datetime.timedelta(days=1),
            slow_threshold_knots=config.slow_threshold_knots,
        ),
        sinks=(
            WriteToBigQueryWrapper(
                table=table_config.table_id,
                schema=table_config.schema,
                write_to_bigquery_factory=write_to_bigquery_factory,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            ),
        ),
    )

    pipeline = Pipeline(
        dag=dag,
        pre_hooks=[
            create_table_hook(
                table_config, labels=config.labels, bq_client_factory=bq_client_factory
            ),
            delete_events_hook(
                table_config,
                start_date=config.start_date,
                end_date=config.end_date,
                labels=config.labels,
                bq_client_factory=bq_client_factory,
            ),
        ],
        post_hooks=[
            update_table_hook(
                table_config, labels=config.labels, bq_client_factory=bq_client_factory
            )
        ],
        unparsed_args=config.unknown_unparsed_args,
        labels=config.labels,
        **config.unknown_parsed_args,
        **kwargs,
    )

    pipeline.run()
