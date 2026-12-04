"""Dependency contracts required by the FastAPI web test suite."""

import inspect

from opentelemetry import _logs


def test_opentelemetry_get_logger_accepts_fastapi_telemetry_arguments():
   parameters = inspect.signature(_logs.get_logger).parameters
   assert "instrumenting_library_version" in parameters
   assert "logger_provider" in parameters
