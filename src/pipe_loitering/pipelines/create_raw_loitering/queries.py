"""Queries of the create-raw-loitering pipeline."""

import dataclasses
import datetime

from dataclasses import dataclass

from gfw.common.query import Query


@dataclass
class MessagesQuery(Query):
    """Messages of the source table in [start_date, end_date), one row per message.

    Its fields are the template's variables (see template_vars).
    """

    source_messages: str
    start_date: datetime.date
    end_date: datetime.date
    timestamp_field: str = "timestamp"

    @property
    def template_filename(self) -> str:
        """The template's file, in assets/queries."""
        return "messages.sql.j2"

    @property
    def template_vars(self) -> dict:
        """The template's variables: the query's fields."""
        return dataclasses.asdict(self)
