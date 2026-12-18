"""Pytest configuration for the tests."""

import logging


# Beam logs a warning each time it stops the Prism process, at the end of every test run.
logging.getLogger("apache_beam.utils.subprocess_server").setLevel(logging.ERROR)
