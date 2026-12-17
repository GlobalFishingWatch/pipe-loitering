"""Queries of the merge-raw-loitering pipeline."""

import dataclasses

from dataclasses import dataclass

from gfw.common.query import Query


@dataclass
class LoiteringQuery(Query):
    """Loitering events that merge the daily raw loitering events of each segment.

    Its fields are the template's variables (see template_vars).
    """

    source_raw_loitering: str

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "loitering.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)
