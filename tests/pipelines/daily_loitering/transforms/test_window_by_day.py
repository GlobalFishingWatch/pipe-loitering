import datetime as dt

import apache_beam as beam

from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.transforms.window import GlobalWindows

import pipe_loitering.pipelines.daily_loitering.transforms.window_by_day as window_by_day


UTC = dt.timezone.utc


class TestToUnixTime:
    def test_aware_datetime_is_read_as_utc(self):
        result = window_by_day.to_unix_time(dt.datetime(2024, 1, 2, 9, tzinfo=UTC))

        assert result == 1704186000

    def test_naive_datetime_is_read_as_utc(self):
        result = window_by_day.to_unix_time(dt.datetime(2024, 1, 2, 9))

        assert result == 1704186000


class TestWindowing:
    def test_group_of_messages_of_an_hour_is_placed_in_the_days_of_that_hour(self):
        messages = [
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 9, 30, tzinfo=UTC)},
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 9, 10, tzinfo=UTC)},
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 9, 50, tzinfo=UTC)},
        ]

        def current_day(group, window=beam.DoFn.WindowParam):
            return (group[0].seg_id, window.end.to_utc_datetime().date().isoformat())

        def check(result):
            # Two windows of two days, each ending a day after the other.
            assert sorted(result) == [("1", "2024-01-03"), ("1", "2024-01-04")]

        with TestPipeline() as p:
            result = (
                p
                | beam.Create(messages)
                | window_by_day.AssignHourlyWindows()
                | beam.GroupBy(seg_id=lambda msg: msg["seg_id"])
                | window_by_day.SlidingWindowByDay()
                | beam.Map(current_day)
            )
            assert_that(result | beam.WindowInto(GlobalWindows()), check)

    def test_last_hour_of_the_day_stays_in_that_day(self):
        messages = [
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 23, 10, tzinfo=UTC)},
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 23, 50, tzinfo=UTC)},
        ]

        def current_day(group, window=beam.DoFn.WindowParam):
            return (group[0].seg_id, window.end.to_utc_datetime().date().isoformat())

        def check(result):
            assert sorted(result) == [("1", "2024-01-03"), ("1", "2024-01-04")]

        with TestPipeline() as p:
            result = (
                p
                | beam.Create(messages)
                | window_by_day.AssignHourlyWindows()
                | beam.GroupBy(seg_id=lambda msg: msg["seg_id"])
                | window_by_day.SlidingWindowByDay()
                | beam.Map(current_day)
            )
            assert_that(result | beam.WindowInto(GlobalWindows()), check)

    def test_messages_of_different_hours_are_grouped_apart(self):
        messages = [
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 9, 59, tzinfo=UTC)},
            {"seg_id": "1", "timestamp": dt.datetime(2024, 1, 2, 10, 1, tzinfo=UTC)},
        ]

        def check(result):
            assert sorted(result) == [1, 1]

        with TestPipeline() as p:
            result = (
                p
                | beam.Create(messages)
                | window_by_day.AssignHourlyWindows()
                | beam.GroupBy(seg_id=lambda msg: msg["seg_id"])
                | beam.Map(lambda group: len(group[1]))
            )
            assert_that(result | beam.WindowInto(GlobalWindows()), check)
