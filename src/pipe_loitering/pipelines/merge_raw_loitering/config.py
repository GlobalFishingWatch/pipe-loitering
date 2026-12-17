"""Configuration of the merge-raw-loitering pipeline."""

from __future__ import annotations

from dataclasses import dataclass

from gfw.common.config import PipelineConfig


@dataclass(frozen=True, kw_only=True)
class MergeRawLoiteringConfig(PipelineConfig):
    """Configuration of the merge-raw-loitering pipeline.

    Merges all the raw loitering events of the source table, with no range of dates.
    """

    bq_in_raw_loitering: str
    """Table to read the raw loitering events from."""

    bq_out_loitering: str
    """Table in which to write the consolidated loitering events, replacing its rows."""
