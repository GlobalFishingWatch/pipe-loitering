import calendar

import apache_beam as beam

from apache_beam.transforms.window import FixedWindows, SlidingWindows, TimestampedValue


HOUR_IN_SECONDS = 60 * 60
DAY_IN_SECONDS = 24 * HOUR_IN_SECONDS


def to_unix_time(dt):
    return calendar.timegm(dt.utctimetuple())


class AssignHourlyWindows(beam.PTransform):
    """Gives each message its own timestamp as event time, and puts it in the window of its hour.

    A grouping of the messages (by segment, for the hourly buckets) is then done per hour, and its
    output is stamped at the end of the hour. That is inside the same day as the messages, so the
    buckets can be put in sliding windows afterwards without moving their timestamps back in time.
    Grouping in the global window instead would stamp the buckets at the end of time.
    """

    def expand(self, pcoll):
        return pcoll | self.assign_timestamps() | self.window_by_hour()

    def assign_timestamps(self):
        return beam.Map(lambda msg: TimestampedValue(msg, to_unix_time(msg["timestamp"])))

    def window_by_hour(self):
        return beam.WindowInto(FixedWindows(HOUR_IN_SECONDS))


class SlidingWindowByDay(beam.PTransform):
    def expand(self, pcoll):
        return pcoll | self.apply_windowing()

    def apply_windowing(self):
        return beam.WindowInto(SlidingWindows(2 * DAY_IN_SECONDS, DAY_IN_SECONDS))
