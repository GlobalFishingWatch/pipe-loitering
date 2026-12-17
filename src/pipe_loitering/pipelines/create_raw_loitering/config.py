"""Configuration of the create-raw-loitering pipeline."""

from __future__ import annotations

from dataclasses import dataclass

from gfw.common.config import DatePipelineConfig


@dataclass(frozen=True, kw_only=True)
class CreateRawLoiteringConfig(DatePipelineConfig):
    """Configuration of the create-raw-loitering pipeline.

    Processes the dates in [start_date, end_date).
    """

    bq_in_messages: str
    """Table to read the messages from."""

    bq_out_raw_loitering: str
    """Table in which to append the raw loitering events."""

    slow_threshold_knots: float = 2
    """Threshold speed (knots) to consider an hour to be slow."""

    messages_timestamp_field: str = "timestamp"
    """Field of the messages table used to filter its records by date."""
