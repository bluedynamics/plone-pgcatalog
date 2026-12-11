"""NUL characters never reach PostgreSQL (#305, #278).

PostgreSQL ``text`` and ``jsonb`` values cannot hold NUL.  pgcatalog
removes it from every string on the write side and on the query side
with the same function, so a query value with a NUL matches the stored
value of content that carried the same NUL.
"""

from plone.pgcatalog.backends import BM25Backend
from plone.pgcatalog.pending import set_partial_pending
from plone.pgcatalog.pending import set_pending
from plone.pgcatalog.processor import CatalogStateProcessor
from plone.pgcatalog.query import build_query
from plone.pgcatalog.utils import strip_nul
from psycopg.types.json import Json
from tests.conftest import insert_object
from unittest import mock


def _nul_values(value):
    """Every string in *value* (params, Json, nested) that holds a NUL."""
    if isinstance(value, Json):
        return _nul_values(value.obj)
    if isinstance(value, str):
        return [value] if "\x00" in value else []
    if isinstance(value, dict):
        found = []
        for key, item in value.items():
            found += _nul_values(key) + _nul_values(item)
        return found
    if isinstance(value, (list, tuple, set, frozenset)):
        found = []
        for item in value:
            found += _nul_values(item)
        return found
    return []


class TestStripNul:
    def test_string(self):
        assert strip_nul("a\x00b\x00") == "ab"

    def test_clean_string_is_returned_unchanged(self):
        value = "abc"
        assert strip_nul(value) is value

    def test_nested_structure(self):
        value = {"a": ["x\x00", ("y\x00", 1)], "b": {"c": "z\x00"}, "n": None}
        assert strip_nul(value) == {"a": ["x", ("y", 1)], "b": {"c": "z"}, "n": None}

    def test_tuple_stays_tuple(self):
        assert strip_nul(("a\x00",)) == ("a",)

    def test_sets(self):
        """``language_codes()`` accepts a set as ``Language`` value."""
        assert strip_nul({"de\x00"}) == {"de"}
        assert strip_nul(frozenset({"de\x00"})) == frozenset({"de"})

    def test_dict_keys(self):
        assert strip_nul({"k\x00": 1}) == {"k": 1}

    def test_clean_structure_is_returned_unchanged(self):
        value = {"a": ["x", ("y",)], "b": {"c": 1}}
        assert strip_nul(value) is value

    def test_bytes_are_not_text(self):
        """A ZODB oid in a ``zoid`` query is bytes and holds NUL bytes."""
        value = b"\x00\x00\x00\x00\x00\x00\x00\x05"
        assert strip_nul(value) is value

    def test_other_types_unchanged(self):
        for value in (1, 1.5, None, True):
            assert strip_nul(value) is value


class TestProcessorWrites:
    def test_full_catalog_entry(self):
        zoid = 30501
        set_pending(
            zoid,
            {
                "path": "/plone/doc",
                "idx": {
                    "portal_type": "Document",
                    "Title": "a\x00b",
                    "Subject": ["t\x00g"],
                    "@meta": {"Title": "a\x00b"},
                },
                "searchable_text": "x\x00y",
            },
        )
        result = CatalogStateProcessor().process(zoid, "mod", "Cls", {})
        assert _nul_values(result) == []
        assert result["idx"].obj["Title"] == "ab"
        assert result["searchable_text"] == "xy"

    def test_bm25_columns(self):
        zoid = 30502
        set_pending(
            zoid,
            {
                "path": "/plone/doc",
                "idx": {"Title": "a\x00b", "Description": "c\x00d"},
                "searchable_text": "x\x00y",
            },
        )
        with mock.patch(
            "plone.pgcatalog.processor.get_backend",
            return_value=BM25Backend(languages=[]),
        ):
            result = CatalogStateProcessor().process(zoid, "mod", "Cls", {})
        assert result["search_bm25"] == "ab ab ab cd xy"

    def test_partial_update(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        zoid = 30503
        insert_object(conn, zoid)
        conn.execute(
            "UPDATE object_state SET path = '/plone/doc', idx = %(idx)s, "
            "meta = %(meta)s WHERE zoid = %(zoid)s",
            {
                "zoid": zoid,
                "idx": Json({"portal_type": "Document", "Title": "old"}),
                "meta": Json({"Title": "old"}),
            },
        )
        conn.commit()

        set_partial_pending(zoid, {"Title": "a\x00b", "@meta": {"Title": "a\x00b"}})
        with conn.cursor() as cursor:
            CatalogStateProcessor().finalize(cursor)
        conn.commit()

        row = conn.execute(
            "SELECT idx, meta FROM object_state WHERE zoid = %s", (zoid,)
        ).fetchone()
        assert row["idx"]["Title"] == "ab"
        assert row["meta"]["Title"] == "ab"


class TestQueryParams:
    def test_field(self):
        qr = build_query({"portal_type": "Doc\x00ument"})
        assert _nul_values(qr["params"]) == []
        assert "Document" in qr["params"].values()

    def test_field_dict_spec(self):
        qr = build_query({"portal_type": {"query": ["Doc\x00", "News\x00Item"]}})
        assert _nul_values(qr["params"]) == []

    def test_keyword(self):
        qr = build_query({"Subject": ["a\x00", "b"]})
        assert _nul_values(qr["params"]) == []

    def test_searchable_text(self):
        qr = build_query({"SearchableText": "foo\x00bar"})
        assert _nul_values(qr["params"]) == []

    def test_title(self):
        qr = build_query({"Title": "a\x00b"})
        assert _nul_values(qr["params"]) == []

    def test_zoid_bytes_keep_their_nul_bytes(self):
        qr = build_query({"zoid": b"\x00\x00\x00\x00\x00\x00\x00\x05"})
        assert 5 in qr["params"].values() or [5] in qr["params"].values()

    def test_language_of_a_text_query(self):
        qr = build_query({"SearchableText": "foo", "Language": "de\x00"})
        assert _nul_values(qr["params"]) == []
