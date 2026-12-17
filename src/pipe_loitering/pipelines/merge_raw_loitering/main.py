"""Merge-raw-loitering pipeline: consolidates the raw loitering events into loitering events."""

import logging

from typing import Callable

from gfw.common.bigquery.helper import BigQueryHelper

from pipe_loitering.pipelines.merge_raw_loitering.config import MergeRawLoiteringConfig
from pipe_loitering.pipelines.merge_raw_loitering.queries import LoiteringQuery
from pipe_loitering.pipelines.merge_raw_loitering.table_config import (
    LoiteringTableConfig,
    LoiteringTableDescription,
)
from pipe_loitering.version import __version__


logger = logging.getLogger(__name__)


def loitering_query(config: MergeRawLoiteringConfig) -> LoiteringQuery:
    """Returns the query that merges the raw loitering events of the source table."""
    query = LoiteringQuery(source_raw_loitering=config.bq_in_raw_loitering)
    return query.with_env(config.jinja_env)


def run(config: MergeRawLoiteringConfig, bq_client_factory: Callable | None = None) -> None:
    """Runs the merge-raw-loitering pipeline.

    Args:
        config:
            The pipeline's configuration.

        bq_client_factory:
            Builds the BigQuery client. Defaults to gfw-common's, mocked if
            config.mock_bq_clients is set.
    """
    if bq_client_factory is None:
        bq_client_factory = BigQueryHelper.get_client_factory(mocked=config.mock_bq_clients)

    table_config = LoiteringTableConfig(
        table_id=config.bq_out_loitering,
        description=LoiteringTableDescription(
            version=__version__,
            relevant_params={"bq_in_raw_loitering": config.bq_in_raw_loitering},
        ),
    )

    bq = BigQueryHelper(bq_client_factory)

    logger.info("Running query...")
    bq.run_query(
        loitering_query(config).render(),
        destination=table_config.table_id,
        write_disposition="WRITE_TRUNCATE",
        partition_type=table_config.partition_type,
        partition_field=table_config.partition_field,
        clustering_fields=table_config.clustering_fields,
        schema=table_config.schema,
        description=table_config.description.render(),
        labels=config.labels,
        update_table_metadata=True,
    )
    bq.update_table_metadata(
        table_config.table_id, require_partition_filter=table_config.require_partition_filter
    )
    logger.info("Done.")
    logger.info(f"You can check the results in: {table_config.table_id}")
