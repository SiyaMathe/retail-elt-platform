import pytest

from retail_elt.config import Settings
from retail_elt.factories import make_sink, make_source, register_source
from retail_elt.sinks import DuckDBSink, InMemorySink
from retail_elt.sources import CsvSource, SqlSource


def test_csv_urls_make_a_csv_source(tmp_path):
    absolute = make_source(f"csv:///{tmp_path.as_posix().lstrip('/')}")
    assert isinstance(absolute, CsvSource)
    assert absolute.folder.resolve() == tmp_path.resolve()
    assert make_source("csv://drops/today").folder.as_posix() == "drops/today"


def test_database_urls_make_a_sql_source(tmp_path):
    source = make_source(f"sqlite:///{tmp_path / 'x.db'}")
    try:
        assert isinstance(source, SqlSource)
    finally:
        source.close()


def test_unknown_scheme_lists_the_known_ones():
    with pytest.raises(ValueError, match="known: .*csv"):
        make_source("ftp://example.com/drop")


def test_new_sources_plug_in_without_editing_the_factory(tmp_path):
    @register_source("test-drop")
    def _make(url):
        return CsvSource(tmp_path)

    assert isinstance(make_source("test-drop://anything"), CsvSource)


def settings(tmp_path, sink="duckdb"):
    return Settings(
        source_db_url="sqlite://",
        warehouse_path=tmp_path / "w.duckdb",
        lookback_seconds=0,
        sink=sink,
    )


def test_sink_is_chosen_from_settings(tmp_path):
    duck = make_sink(settings(tmp_path))
    try:
        assert isinstance(duck, DuckDBSink)
    finally:
        duck.close()
    assert isinstance(make_sink(settings(tmp_path, sink="memory")), InMemorySink)


def test_explicit_name_overrides_settings(tmp_path):
    assert isinstance(make_sink(settings(tmp_path), name="memory"), InMemorySink)


def test_unknown_sink_lists_the_known_ones(tmp_path):
    with pytest.raises(ValueError, match="known: duckdb, memory"):
        make_sink(settings(tmp_path, sink="snowflake"))
