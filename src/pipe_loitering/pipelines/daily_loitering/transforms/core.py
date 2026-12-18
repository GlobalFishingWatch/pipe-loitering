"""Core transform of the daily-loitering pipeline."""

import datetime

from apache_beam import PCollection, PTransform

from pipe_loitering.pipelines.daily_loitering.transforms.calculate_hourly_stats import (
    CalculateHourlyStats,
)
from pipe_loitering.pipelines.daily_loitering.transforms.calculate_loitering_stats import (
    CalculateLoiteringStats,
)
from pipe_loitering.pipelines.daily_loitering.transforms.group_loitering_ranges import (
    GroupLoiteringRanges,
)
from pipe_loitering.pipelines.daily_loitering.transforms.window_by_day import (
    AssignHourlyWindows,
    SlidingWindowByDay,
)


class DetectDailyLoitering(PTransform):
    """Detects the daily loitering events in message rows, as raw loitering rows.

    Args:
        buffer_date:
            First date of the messages read, the day before the range's start. Its windows are
            only there to give context to the first day of the range, and are not output.
        slow_threshold_knots:
            Threshold speed (knots) to consider an hour to be slow.
    """

    def __init__(self, buffer_date: datetime.date, slow_threshold_knots: float) -> None:
        """Initialize the transform."""
        super().__init__()
        self.buffer_date = buffer_date
        self.slow_threshold_knots = slow_threshold_knots

    def expand(self, messages: PCollection) -> PCollection:
        """Detect the raw loitering events of the message rows."""
        return (
            messages
            | AssignHourlyWindows()
            | CalculateHourlyStats(slow_threshold=self.slow_threshold_knots)
            | SlidingWindowByDay()
            | GroupLoiteringRanges(buffer_date=self.buffer_date)
            | CalculateLoiteringStats()
        )
