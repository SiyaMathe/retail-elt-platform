import pytest

from retail_elt.factories import make_source, register_source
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
