"""Factories: build the right Source / Sink adapter from configuration.

Adapters register themselves under a name, so supporting a new system is one class plus one
``@register_*`` line - no ``if/elif`` chain to edit (open/closed principle).
"""

from __future__ import annotations

from collections.abc import Callable
from urllib.parse import urlsplit

from retail_elt.ports import Source
from retail_elt.sources import CsvSource, SqlSource

SourceFactory = Callable[[str], Source]

_SOURCES: dict[str, SourceFactory] = {}


def register_source(*schemes: str) -> Callable[[SourceFactory], SourceFactory]:
    """Register a factory for URLs whose scheme is one of ``schemes``."""

    def decorator(factory: SourceFactory) -> SourceFactory:
        for scheme in schemes:
            _SOURCES[scheme] = factory
        return factory

    return decorator


@register_source("csv")
def _csv_source(url: str) -> Source:
    parts = urlsplit(url)
    path = parts.netloc + parts.path  # csv://relative/dir or csv:///abs/dir
    if len(path) > 2 and path[0] == "/" and path[2] == ":":
        path = path[1:]  # csv:///C:/drops on Windows
    return CsvSource(path)


@register_source("postgresql", "postgresql+psycopg", "sqlite")
def _sql_source(url: str) -> Source:
    return SqlSource.from_url(url)


def make_source(url: str) -> Source:
    """``csv://drops/2026-12-12`` -> CsvSource; ``postgresql+psycopg://...`` -> SqlSource."""
    scheme = urlsplit(url).scheme
    try:
        factory = _SOURCES[scheme]
    except KeyError:
        known = ", ".join(sorted(_SOURCES))
        raise ValueError(f"no source registered for '{scheme}://' (known: {known})") from None
    return factory(url)
