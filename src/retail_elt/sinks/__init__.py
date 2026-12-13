"""Sink adapters: concrete implementations of :class:`retail_elt.ports.Sink`."""

from retail_elt.sinks.memory import InMemorySink
from retail_elt.warehouse import DuckDBSink

__all__ = ["DuckDBSink", "InMemorySink"]
