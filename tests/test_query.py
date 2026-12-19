"""Unit tests for plone.pgcatalog.query — query translation (no PG needed)."""

from datetime import datetime
from datetime import UTC
from plone.pgcatalog.query import _bool_to_lower_str
from plone.pgcatalog.query import _MAX_SEARCH_LANGS
from plone.pgcatalog.query import _MAX_SEARCH_LENGTH
from plone.pgcatalog.query import _MAX_SEARCH_TERMS
from plone.pgcatalog.query import _tsquery_prefix_operand
from plone.pgcatalog.query import build_query
from plone.pgcatalog.query import language_codes
from plone.pgcatalog.query import parse_search_terms
from plone.pgcatalog.query import parse_text_query
from Products.ZCTextIndex.ParseTree import ParseError
from psycopg.types.json import Json
from unittest import mock

import logging
import pytest


# ---------------------------------------------------------------------------
# FieldIndex
# ---------------------------------------------------------------------------


class TestFieldIndex:
    def test_exact_match(self):
        qr = build_query({"portal_type": "Document"})
        assert "idx->>'portal_type' =" in qr["where"]
        # Param should be a plain string (btree-friendly operator)
        param = _find_str_param(qr["params"])
        assert param == "Document"

    def test_exact_match_explicit_query(self):
        qr = build_query({"portal_type": {"query": "Document"}})
        param = _find_str_param(qr["params"])
        assert param == "Document"

    def test_multi_value(self):
        qr = build_query({"portal_type": {"query": ["Document", "News Item"]}})
        assert "= ANY(" in qr["where"]
        vals = _find_list_param(qr["params"])
        assert set(vals) == {"Document", "News Item"}

    def test_range_min(self):
        qr = build_query({"sortable_title": {"query": "b", "range": "min"}})
        assert "idx->>'sortable_title' >=" in qr["where"]

    def test_range_max(self):
        qr = build_query({"sortable_title": {"query": "m", "range": "max"}})
        assert "idx->>'sortable_title' <=" in qr["where"]

    def test_range_min_max(self):
        qr = build_query({"sortable_title": {"query": ["b", "m"], "range": "min:max"}})
        assert "idx->>'sortable_title' >=" in qr["where"]
        assert "idx->>'sortable_title' <=" in qr["where"]

    def test_not_single(self):
        qr = build_query({"portal_type": {"not": "Document"}})
        assert "idx->>'portal_type' !=" in qr["where"]

    def test_not_list(self):
        qr = build_query({"portal_type": {"not": ["Document", "News Item"]}})
        assert "NOT (idx->>'portal_type' = ANY(" in qr["where"]

    def test_query_and_not(self):
        qr = build_query({"portal_type": {"query": "Document", "not": ["News Item"]}})
        assert "idx->>'portal_type' =" in qr["where"]
        assert "NOT (idx->>'portal_type' = ANY(" in qr["where"]


# ---------------------------------------------------------------------------
# KeywordIndex
# ---------------------------------------------------------------------------


class TestKeywordIndex:
    def test_single_value(self):
        qr = build_query({"Subject": "Python"})
        # Single value uses @> containment (GIN-friendly, #80)
        assert "idx @>" in qr["where"]

    def test_or_operator(self):
        qr = build_query({"Subject": {"query": ["Python", "Zope"], "operator": "or"}})
        assert "?|" in qr["where"]
        vals = _find_list_param(qr["params"])
        assert set(vals) == {"Python", "Zope"}

    def test_and_operator(self):
        qr = build_query({"Subject": {"query": ["Python", "Zope"], "operator": "and"}})
        assert "idx @>" in qr["where"]
        param = _find_json_param(qr["params"])
        assert param.obj == {"Subject": ["Python", "Zope"]}

    def test_default_operator_is_or(self):
        qr = build_query({"Subject": {"query": ["Python", "Zope"]}})
        assert "?|" in qr["where"]

    def test_non_iterable_non_str_coerced_to_single_value(self):
        """Regression for #152: a caller accidentally passing a non-string,
        non-iterable value (e.g. a Zope ``DateTime``, a number, etc.) must
        not crash the query builder with ``TypeError: object is not
        iterable``.  Observed on a production site where an addon passed a
        ``DateTime`` through a keyword criterion by mistake.
        """

        class _NotIterable:
            """Mimics Zope ``DateTime`` — has ``__str__`` but no
            ``__iter__`` and isn't a ``str``."""

            def __str__(self):
                return "2026-04-20"

        qr = build_query({"Subject": _NotIterable()})
        # Falls into the single-value branch — containment (`@>`).
        assert "idx @>" in qr["where"]
        # Value was coerced to its str form.
        param = _find_json_param(qr["params"])
        assert param.obj == {"Subject": ["2026-04-20"]}

    def test_zope_datetime_as_keyword_does_not_crash(self):
        """The specific shape that surfaced in production: a Zope
        ``DateTime`` passed as a keyword-index query value.  It should
        be coerced via ``str()`` into a single-element list, not crash.
        """
        from datetime import datetime
        from datetime import UTC

        # Python ``datetime`` is also not iterable — exactly the same
        # bug class.
        dt = datetime(2026, 4, 20, tzinfo=UTC)
        qr = build_query({"Subject": dt})
        assert "idx @>" in qr["where"]
        param = _find_json_param(qr["params"])
        assert len(param.obj["Subject"]) == 1


# ---------------------------------------------------------------------------
# BooleanIndex
# ---------------------------------------------------------------------------


class TestBooleanIndex:
    def test_true(self):
        qr = build_query({"is_folderish": True})
        assert "(idx->>'is_folderish')::boolean =" in qr["where"]
        param = _find_bool_param(qr["params"])
        assert param is True

    def test_false(self):
        qr = build_query({"is_folderish": False})
        assert "(idx->>'is_folderish')::boolean =" in qr["where"]
        param = _find_bool_param(qr["params"])
        assert param is False

    def test_truthy_coerced(self):
        qr = build_query({"is_folderish": 1})
        assert "(idx->>'is_folderish')::boolean =" in qr["where"]
        param = _find_bool_param(qr["params"])
        assert param is True


# ---------------------------------------------------------------------------
# DateIndex
# ---------------------------------------------------------------------------


class TestDateIndex:
    def test_exact(self):
        dt = datetime(2025, 1, 15, 10, 30, 0, tzinfo=UTC)
        qr = build_query({"created": dt})
        assert "pgcatalog_to_timestamptz(idx->>'created') =" in qr["where"]

    def test_range_min(self):
        dt = datetime(2025, 1, 1, tzinfo=UTC)
        qr = build_query({"modified": {"query": dt, "range": "min"}})
        assert "pgcatalog_to_timestamptz(idx->>'modified') >=" in qr["where"]

    def test_range_max(self):
        dt = datetime(2025, 12, 31, tzinfo=UTC)
        qr = build_query({"modified": {"query": dt, "range": "max"}})
        assert "pgcatalog_to_timestamptz(idx->>'modified') <=" in qr["where"]

    def test_range_min_max(self):
        dt_min = datetime(2025, 1, 1, tzinfo=UTC)
        dt_max = datetime(2025, 12, 31, tzinfo=UTC)
        qr = build_query({"modified": {"query": [dt_min, dt_max], "range": "min:max"}})
        where = qr["where"]
        assert "pgcatalog_to_timestamptz(idx->>'modified') >=" in where
        assert "pgcatalog_to_timestamptz(idx->>'modified') <=" in where

    def test_zope_datetime(self):
        """Zope DateTime objects (duck-typed via asdatetime)."""

        class FakeDateTime:
            def asdatetime(self):
                return datetime(2025, 6, 15, tzinfo=UTC)

        qr = build_query({"created": FakeDateTime()})
        assert "pgcatalog_to_timestamptz" in qr["where"]
        val = next(iter(qr["params"].values()))
        assert val == datetime(2025, 6, 15, tzinfo=UTC)


class TestDateRangeListValues:
    """Regression for #200 — DateIndex list values with ``range='min'``/``'max'``.

    ``plone.app.querystring.queryparser.parseFormquery`` merges rows on the
    same index: two "after ..." rows on one date index produce
    ``{'query': [date1, date2], 'range': 'min'}``.  ZCatalog resolves that
    as ``min(keys)`` / ``max(keys)`` (``Products.PluginIndexes`` UnIndex);
    pgcatalog bound ``str(list)`` as a single timestamptz parameter and PG
    aborted the whole search with InvalidDatetimeFormat (22007).
    """

    D1 = datetime(2021, 10, 8, tzinfo=UTC)
    D2 = datetime(2026, 8, 3, tzinfo=UTC)

    def test_range_min_list_uses_minimum(self):
        qr = build_query({"modified": {"query": [self.D2, self.D1], "range": "min"}})
        assert "pgcatalog_to_timestamptz(idx->>'modified') >=" in qr["where"]
        assert list(qr["params"].values()) == [self.D1]

    def test_range_max_list_uses_maximum(self):
        qr = build_query({"modified": {"query": [self.D1, self.D2], "range": "max"}})
        assert "pgcatalog_to_timestamptz(idx->>'modified') <=" in qr["where"]
        assert list(qr["params"].values()) == [self.D2]

    def test_exact_list_matches_any_value(self):
        """Plain multi-value date query without range: ZCatalog ORs over
        the keys — translate to ``= ANY(...)``, not one scalar bind."""
        qr = build_query({"modified": {"query": [self.D1, self.D2]}})
        assert "= ANY(" in qr["where"]
        assert list(qr["params"].values()) == [[self.D1, self.D2]]

    def test_range_min_empty_list_emits_no_clause(self):
        qr = build_query({"modified": {"query": [], "range": "min"}})
        assert "modified" not in qr["where"]

    def test_exact_empty_list_emits_no_clause(self):
        qr = build_query({"modified": {"query": []}})
        assert "modified" not in qr["where"]

    def test_range_min_list_of_zope_datetimes(self):
        """The real-world shape: queryparser yields Zope DateTime objects,
        and they mix tz-naive and tz-aware (#203).

        A stored row value like ``'2021-10-08 14:55'`` has no timezone, so
        ``DateTime(...)`` is ``timezoneNaive()`` and ``asdatetime()`` is
        naive; the merged ``afterToday`` partner (``DateTime()``) is aware.
        b70 crashed on ``min(naive, aware)`` — a FakeDateTime with only
        aware values hid exactly this.
        """
        from DateTime import DateTime

        d_naive = DateTime("2021-10-08 14:55")  # widget-stored, tz-less
        d_aware = DateTime("2026/08/03 12:00:00 UTC")  # afterToday-like
        assert d_naive.timezoneNaive()

        qr = build_query({"modified": {"query": [d_aware, d_naive], "range": "min"}})
        assert list(qr["params"].values()) == [d_naive.asdatetime()]


# ---------------------------------------------------------------------------
# DateRangeIndex (effectiveRange)
# ---------------------------------------------------------------------------


class TestDateRangeIndex:
    def test_effective_range(self):
        now = datetime(2025, 6, 15, tzinfo=UTC)
        qr = build_query({"effectiveRange": now})
        where = qr["where"]
        assert "idx->>'effective'" in where
        assert "idx->>'expires'" in where
        assert "IS NULL" in where

    def test_effective_range_sql_structure(self):
        now = datetime(2025, 6, 15, tzinfo=UTC)
        qr = build_query({"effectiveRange": now})
        # Should have: effective <= now AND (expires >= now OR expires IS NULL)
        where = qr["where"]
        assert "<=" in where  # effective <= now
        assert ">=" in where  # expires >= now
        assert "OR idx->>'expires' IS NULL" in where


# ---------------------------------------------------------------------------
# UUIDIndex
# ---------------------------------------------------------------------------


class TestUUIDIndex:
    def test_exact_match(self):
        qr = build_query({"UID": "abc123def456"})
        assert "idx->>'UID' =" in qr["where"]
        param = _find_str_param(qr["params"])
        assert param == "abc123def456"

    def test_list_uses_any(self):
        """UID=list should use ``= ANY`` so plone.app.querystring
        ``list.contains`` operator matches any element in the list.
        Regression test for empty @@getVocabulary results.
        """
        qr = build_query({"UID": ["uid-a", "uid-b", "uid-c"]})
        assert "idx->>'UID' = ANY(" in qr["where"]
        vals = _find_list_param(qr["params"])
        assert vals == ["uid-a", "uid-b", "uid-c"]

    def test_tuple_uses_any(self):
        qr = build_query({"UID": ("uid-a", "uid-b")})
        assert "idx->>'UID' = ANY(" in qr["where"]
        vals = _find_list_param(qr["params"])
        assert vals == ["uid-a", "uid-b"]

    def test_single_element_list(self):
        """Single-element list still uses ANY (consistent with _handle_field)."""
        qr = build_query({"UID": ["only-one"]})
        assert "idx->>'UID' = ANY(" in qr["where"]
        vals = _find_list_param(qr["params"])
        assert vals == ["only-one"]


# ---------------------------------------------------------------------------
# SearchableText (ZCTextIndex)
# ---------------------------------------------------------------------------


class TestSearchableText:
    def test_full_text_search(self):
        qr = build_query({"SearchableText": "quick fox", "Language": "de"})
        assert "searchable_text @@ " in qr["where"]
        assert "plainto_tsquery" in qr["where"]
        assert "pgcatalog_lang_to_regconfig" in qr["where"]
        assert "::regconfig" in qr["where"]

    def test_searchable_text_without_language(self):
        """Without Language in query the tsquery uses 'simple' only."""
        qr = build_query({"SearchableText": "hello"})
        assert "'simple'::regconfig" in qr["where"]
        # Nothing to look up: no language code reaches the SQL function.
        assert "pgcatalog_lang_to_regconfig" not in qr["where"]

    def test_searchable_text_with_language_filter(self):
        """When Language is in query dict, it's passed to the SQL function."""
        qr = build_query({"SearchableText": "hallo", "Language": "de"})
        lang_params = [v for v in qr["params"].values() if v == "de"]
        assert lang_params

    def test_searchable_text_with_language_dict(self):
        """Language as a dict query spec."""
        qr = build_query({"SearchableText": "bonjour", "Language": {"query": "fr"}})
        lang_params = [v for v in qr["params"].values() if v == "fr"]
        assert lang_params

    def test_text_field_with_idx_key(self):
        """Title/Description with idx_key → tsvector expression match."""
        qr = build_query({"Title": "Hello"})
        assert "to_tsvector('simple'::regconfig" in qr["where"]
        assert "plainto_tsquery('simple'::regconfig" in qr["where"]
        assert "idx->>'Title'" in qr["where"]
        # Should NOT use JSONB containment for text indexes
        assert "idx @>" not in qr["where"]

    def test_description_text_search(self):
        """Description index also uses tsvector expression match."""
        qr = build_query({"Description": "overview"})
        assert "to_tsvector('simple'::regconfig" in qr["where"]
        assert "idx->>'Description'" in qr["where"]

    def test_addon_text_index_uses_tsvector(self):
        """A dynamically registered TEXT index uses tsvector, not containment."""
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        registry = get_registry()
        registry.register("my_text_field", IndexType.TEXT, "my_text_field")
        try:
            qr = build_query({"my_text_field": "search term"})
            assert "to_tsvector('simple'::regconfig" in qr["where"]
            assert "idx->>'my_text_field'" in qr["where"]
            assert "plainto_tsquery" in qr["where"]
        finally:
            registry._indexes.pop("my_text_field", None)

    def test_auto_relevance_order_by(self):
        """SearchableText query should auto-add ts_rank_cd ORDER BY."""
        qr = build_query({"SearchableText": "hello"})
        assert qr["order_by"] is not None
        assert "ts_rank_cd" in qr["order_by"]
        assert "DESC" in qr["order_by"]

    def test_sort_on_overrides_relevance(self):
        """Explicit sort_on should override auto-relevance ranking."""
        qr = build_query(
            {
                "SearchableText": "hello",
                "sort_on": "modified",
                "sort_order": "descending",
            }
        )
        assert "ts_rank_cd" not in qr["order_by"]
        assert "modified" in qr["order_by"]

    def test_no_relevance_without_searchable_text(self):
        """Without SearchableText, no auto-relevance ORDER BY."""
        qr = build_query({"portal_type": "Document"})
        assert qr["order_by"] is None


# ---------------------------------------------------------------------------
# PathIndex
# ---------------------------------------------------------------------------


class TestPathIndex:
    def test_subtree_default(self):
        qr = build_query({"path": "/plone/folder"})
        # Built-in "path" dispatches to typed columns (#132)
        assert "path =" in qr["where"]
        assert "path LIKE" in qr["where"]
        assert "idx->>'path'" not in qr["where"]
        # LIKE pattern should end with /%
        like_val = [
            v for v in qr["params"].values() if isinstance(v, str) and v.endswith("/%")
        ]
        assert like_val

    def test_subtree_like_escapes_wildcards(self):
        # "_" is a LIKE wildcard; unescaped it matches /plone/my-folder/... (#314)
        qr = build_query({"path": "/plone/my_folder"})
        assert "/plone/my\\_folder/%" in qr["params"].values()
        assert "/plone/my_folder" in qr["params"].values()  # exact match stays

    def test_limited_like_escapes_wildcards(self):
        qr = build_query({"path": {"query": "/plone/my_folder", "depth": 2}})
        assert "/plone/my\\_folder/%" in qr["params"].values()

    def test_exact_depth_0(self):
        qr = build_query({"path": {"query": "/plone/folder", "depth": 0}})
        assert "path = " in qr["where"]
        assert "idx->>'path'" not in qr["where"]
        assert "LIKE" not in qr["where"]

    def test_children_depth_1(self):
        qr = build_query({"path": {"query": "/plone/folder", "depth": 1}})
        assert "parent_path =" in qr["where"]
        assert "idx->>'path_parent'" not in qr["where"]

    def test_limited_depth(self):
        qr = build_query({"path": {"query": "/plone/folder", "depth": 2}})
        assert "path LIKE" in qr["where"]
        assert "path_depth <=" in qr["where"]
        assert "idx->>'path'" not in qr["where"]
        assert "idx->>'path_depth'" not in qr["where"]

    def test_navtree_depth_1(self):
        qr = build_query(
            {"path": {"query": "/plone/folder/doc", "navtree": True, "depth": 1}}
        )
        assert "parent_path = ANY(" in qr["where"]
        assert "idx->>'path_parent'" not in qr["where"]

    def test_navtree_depth_0_breadcrumbs(self):
        qr = build_query(
            {"path": {"query": "/plone/folder/doc", "navtree": True, "depth": 0}}
        )
        assert "path = ANY(" in qr["where"]
        assert "idx->>'path'" not in qr["where"]

    def test_navtree_start(self):
        qr = build_query(
            {
                "path": {
                    "query": "/plone/folder/doc",
                    "navtree": True,
                    "depth": 1,
                    "navtree_start": 1,
                }
            }
        )
        # With navtree_start=1, should skip root level
        parents = _find_list_param(qr["params"])
        assert "/" not in parents

    def test_multiple_paths_subtree(self):
        qr = build_query({"path": {"query": ["/plone/folder1", "/plone/folder2"]}})
        assert "OR" in qr["where"]

    def test_invalid_path_dropped_like_zcatalog(self):
        qr = build_query(
            {"path": {"query": "/Plonehttp:/example.com/2026", "depth": 0}}
        )
        assert qr["params"] == {}
        assert "FALSE" in qr["where"].split(" AND ")
        assert qr["where"] != build_query({})["where"]

    def test_relative_path_normalized(self):
        qr = build_query({"path": {"query": "plone/folder", "depth": 0}})
        assert list(qr["params"].values()) == ["/plone/folder"]
        assert "FALSE" not in qr["where"].split(" AND ")

    def test_sql_injection_in_path_dropped(self):
        qr = build_query({"path": "/plone'; DROP TABLE object_state;--"})
        assert qr["params"] == {}
        assert "DROP TABLE" not in qr["where"]
        assert "FALSE" in qr["where"].split(" AND ")

    def test_valid_and_invalid_paths_keeps_only_valid(self):
        qr = build_query(
            {
                "path": {
                    "query": ["/plone/docs", "/Plonehttp:/example.com/2026"],
                    "depth": 0,
                }
            }
        )
        assert list(qr["params"].values()) == ["/plone/docs"]


# ---------------------------------------------------------------------------
# Sort
# ---------------------------------------------------------------------------


class TestSort:
    def test_sort_ascending(self):
        qr = build_query({"portal_type": "Document", "sort_on": "sortable_title"})
        assert qr["order_by"] == "idx->'sortable_title' ASC"

    def test_sort_field_uses_jsonb_operator(self):
        """FIELD sort must use `->` (jsonb) not `->>` (text) so numeric
        FieldIndexes sort numerically instead of lexicographically (#158)."""
        qr = build_query({"sort_on": "sortable_title"})
        assert "idx->'sortable_title'" in qr["order_by"]
        assert "idx->>'sortable_title'" not in qr["order_by"]

    def test_sort_descending(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": "modified",
                "sort_order": "descending",
            }
        )
        assert "DESC" in qr["order_by"]
        assert "pgcatalog_to_timestamptz" in qr["order_by"]

    def test_sort_reverse(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": "modified",
                "sort_order": "reverse",
            }
        )
        assert "DESC" in qr["order_by"]

    def test_sort_with_limit(self):
        qr = build_query(
            {"portal_type": "Document", "sort_on": "modified", "sort_limit": 50}
        )
        assert qr["limit"] == 50

    def test_sort_gopip_integer_cast(self):
        qr = build_query(
            {"portal_type": "Document", "sort_on": "getObjPositionInParent"}
        )
        assert "::integer" in qr["order_by"]

    def test_unknown_sort_ignored(self):
        qr = build_query({"portal_type": "Document", "sort_on": "nonexistent"})
        assert qr["order_by"] is None


# ---------------------------------------------------------------------------
# Multi-column sort (sort_on as list)
# ---------------------------------------------------------------------------


class TestMultiSort:
    def test_sort_on_list_two_fields(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": ["portal_type", "sortable_title"],
            }
        )
        assert qr["order_by"] == "idx->'portal_type' ASC, idx->'sortable_title' ASC"

    def test_sort_on_list_with_mixed_orders(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": ["sortable_title", "modified"],
                "sort_order": ["ascending", "descending"],
            }
        )
        assert qr["order_by"] is not None
        parts = qr["order_by"].split(", ")
        assert len(parts) == 2
        assert parts[0] == "idx->'sortable_title' ASC"
        assert "pgcatalog_to_timestamptz" in parts[1]
        assert "DESC" in parts[1]

    def test_sort_on_list_single_order_applies_to_all(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": ["portal_type", "sortable_title"],
                "sort_order": "descending",
            }
        )
        assert qr["order_by"] == "idx->'portal_type' DESC, idx->'sortable_title' DESC"

    def test_sort_on_list_with_unknown_index_skipped(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": ["nonexistent", "sortable_title"],
            }
        )
        assert qr["order_by"] == "idx->'sortable_title' ASC"

    def test_sort_on_list_all_unknown(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": ["nonexistent", "also_nonexistent"],
            }
        )
        assert qr["order_by"] is None

    def test_sort_on_single_string_still_works(self):
        """Backward compat: single string sort_on unchanged."""
        qr = build_query({"portal_type": "Document", "sort_on": "sortable_title"})
        assert qr["order_by"] == "idx->'sortable_title' ASC"


# ---------------------------------------------------------------------------
# Batch / Pagination
# ---------------------------------------------------------------------------


class TestBatch:
    def test_b_start(self):
        qr = build_query({"portal_type": "Document", "b_start": 10})
        assert qr["offset"] == 10

    def test_b_size(self):
        qr = build_query({"portal_type": "Document", "b_size": 30})
        assert qr["limit"] == 30

    def test_b_start_and_b_size(self):
        qr = build_query({"portal_type": "Document", "b_start": 20, "b_size": 10})
        assert qr["offset"] == 20
        assert qr["limit"] == 10

    def test_sort_limit_overrides_b_size(self):
        qr = build_query({"portal_type": "Document", "sort_limit": 50, "b_size": 30})
        assert qr["limit"] == 50


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------


class TestEdgeCases:
    def test_empty_query(self):
        qr = build_query({})
        assert "idx IS NOT NULL" in qr["where"]
        assert qr["order_by"] is None
        assert qr["limit"] is None
        assert qr["offset"] == 0

    def test_unknown_index_falls_back_to_jsonb_field(self):
        qr = build_query({"nonexistent_index": "value"})
        # Unregistered indexes fall back to JSONB field queries
        assert "nonexistent_index" in qr["where"]
        assert len(qr["params"]) > 0

    def test_unregistered_boolean_field_uses_json_format(self):
        """Boolean values in unregistered fields should use JSON format ('true'/'false')."""
        # Test True value
        qr = build_query({"show_in_sidecalendar": True})
        assert "show_in_sidecalendar" in qr["where"]
        param_val = _find_str_param(qr["params"])
        assert param_val == "true"  # JSON format, not Python "True"

        # Test False value
        qr = build_query({"show_in_sidecalendar": False})
        param_val = _find_str_param(qr["params"])
        assert param_val == "false"  # JSON format, not Python "False"

        # Test boolean in list
        qr = build_query({"some_boolean_field": [True, False]})
        param_vals = _find_list_param(qr["params"])
        assert set(param_vals) == {"true", "false"}

    def test_combined_query(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "review_state": "published",
                "is_folderish": False,
            }
        )
        assert qr["where"].count("AND") >= 3  # base + 3 conditions

    def test_all_params_parameterized(self):
        """No user values should appear directly in the WHERE clause."""
        qr = build_query(
            {
                "portal_type": "Document",
                "Subject": {"query": ["Python"], "operator": "or"},
                "SearchableText": "hello world",
            }
        )
        # "Document", "Python", "hello world" should NOT be in the SQL string
        assert "Document" not in qr["where"]
        assert "Python" not in qr["where"]
        assert "hello world" not in qr["where"]


# ---------------------------------------------------------------------------
# None query values (early return branches)
# ---------------------------------------------------------------------------


class TestNoneQueryValues:
    def test_keyword_none_query(self):
        qr = build_query({"Subject": {"query": None}})
        assert "?|" not in qr["where"]

    def test_date_none_query(self):
        qr = build_query({"modified": {"query": None}})
        assert "pgcatalog_to_timestamptz" not in qr["where"]

    def test_boolean_none_query(self):
        qr = build_query({"is_folderish": {"query": None}})
        assert "is_folderish" not in qr["where"]

    def test_date_range_none_query(self):
        qr = build_query({"effectiveRange": {"query": None}})
        assert "effective" not in qr["where"]

    def test_uuid_none_query(self):
        qr = build_query({"UID": {"query": None}})
        assert "UID" not in qr["where"]

    def test_path_none_query(self):
        qr = build_query({"path": {"query": None}})
        assert qr["where"] == "idx IS NOT NULL"


class TestSortEdgeCases:
    def test_sort_boolean_index(self):
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": "is_folderish",
            }
        )
        assert "::boolean" in qr["order_by"]

    def test_sort_effective_range_aliases_to_effective(self):
        """#157: sort_on=effectiveRange sorts by the effective date (range
        start) instead of being silently dropped."""
        qr = build_query(
            {
                "portal_type": "Document",
                "sort_on": "effectiveRange",
            }
        )
        assert qr["order_by"] == "pgcatalog_to_timestamptz(idx->>'effective') ASC"

    def test_sort_effective_range_honours_direction(self):
        qr = build_query({"sort_on": "effectiveRange", "sort_order": "descending"})
        assert qr["order_by"] == "pgcatalog_to_timestamptz(idx->>'effective') DESC"

    def test_sort_searchable_text_uses_rank_when_queried(self):
        """#157: sort_on=SearchableText sorts by relevance when a SearchableText
        term is present (reuses the auto-relevance rank)."""
        qr = build_query({"SearchableText": "hello", "sort_on": "SearchableText"})
        assert qr["order_by"] is not None
        assert "ts_rank_cd" in qr["order_by"]

    def test_sort_searchable_text_without_query_is_ignored(self):
        """No SearchableText term → no rank to sort by → ignored (a warning is
        logged instead of a silent drop)."""
        qr = build_query({"portal_type": "Document", "sort_on": "SearchableText"})
        assert qr["order_by"] is None

    def test_sort_dedicated_text_array_column_ignored(self):
        """#157: sorting on a dedicated TEXT[] column (allowedRolesAndUsers,
        object_provides) is a no-op (value not in idx JSONB) and is ignored
        rather than emitting a NULL ORDER BY."""
        for field in ("allowedRolesAndUsers", "object_provides"):
            qr = build_query({"portal_type": "Document", "sort_on": field})
            assert qr["order_by"] is None, field


class TestDateCoercion:
    def test_date_object_coerced_to_datetime(self):
        from datetime import date

        qr = build_query({"modified": {"query": date(2025, 6, 15), "range": "min"}})
        assert len(qr["params"]) >= 1

    def test_iso8601_duck_type(self):
        class FakeDateTime:
            def ISO8601(self):
                return "2025-06-15T00:00:00+00:00"

        qr = build_query({"modified": {"query": FakeDateTime(), "range": "min"}})
        param_vals = list(qr["params"].values())
        assert "2025-06-15" in str(param_vals)

    def test_string_date_passthrough(self):
        qr = build_query({"modified": {"query": "2025-06-15", "range": "min"}})
        param_vals = list(qr["params"].values())
        assert "2025-06-15" in str(param_vals)


# ---------------------------------------------------------------------------
# Additional PathIndex (tgpath — idx JSONB)
# ---------------------------------------------------------------------------


class TestAdditionalPathIndex:
    """PATH-type indexes with idx_key != None query against idx JSONB keys."""

    def test_tgpath_subtree(self):
        qr = build_query({"tgpath": "/uuid1/uuid2"})
        assert "idx->>'tgpath' =" in qr["where"]
        assert "idx->>'tgpath' LIKE" in qr["where"]
        like_val = [
            v for v in qr["params"].values() if isinstance(v, str) and v.endswith("/%")
        ]
        assert like_val

    def test_tgpath_exact(self):
        qr = build_query({"tgpath": {"query": "/uuid1/uuid2", "depth": 0}})
        assert "idx->>'tgpath' =" in qr["where"]
        assert "LIKE" not in qr["where"]

    def test_tgpath_children(self):
        qr = build_query({"tgpath": {"query": "/uuid1/uuid2", "depth": 1}})
        assert "idx->>'tgpath_parent' =" in qr["where"]

    def test_tgpath_limited_depth(self):
        qr = build_query({"tgpath": {"query": "/uuid1/uuid2", "depth": 2}})
        assert "idx->>'tgpath' LIKE" in qr["where"]
        assert "(idx->>'tgpath_depth')::integer <=" in qr["where"]

    def test_tgpath_navtree(self):
        qr = build_query(
            {"tgpath": {"query": "/uuid1/uuid2/uuid3", "navtree": True, "depth": 1}}
        )
        assert "idx->>'tgpath_parent' = ANY(" in qr["where"]

    def test_tgpath_breadcrumbs(self):
        qr = build_query(
            {"tgpath": {"query": "/uuid1/uuid2/uuid3", "navtree": True, "depth": 0}}
        )
        assert "idx->>'tgpath' = ANY(" in qr["where"]

    def test_tgpath_multiple_paths_subtree(self):
        qr = build_query({"tgpath": {"query": ["/uuid1/uuid2", "/uuid3/uuid4"]}})
        assert "OR" in qr["where"]
        assert "idx->>'tgpath'" in qr["where"]

    def test_tgpath_sort(self):
        qr = build_query({"tgpath": "/uuid1", "sort_on": "tgpath"})
        assert qr["order_by"] == "idx->'tgpath' ASC"

    def test_tgpath_sort_descending(self):
        qr = build_query(
            {"tgpath": "/uuid1", "sort_on": "tgpath", "sort_order": "descending"}
        )
        assert qr["order_by"] == "idx->'tgpath' DESC"

    def test_builtin_path_uses_typed_columns(self):
        """Built-in 'path' index dispatches to typed columns, not idx JSONB (#132)."""
        qr = build_query({"path": "/plone/folder"})
        assert "path =" in qr["where"]
        assert "path LIKE" in qr["where"]
        assert "idx->>'path'" not in qr["where"]

    def test_builtin_path_sort(self):
        """Built-in 'path' sort uses the typed `path` column, not idx JSONB (#132)."""
        qr = build_query({"path": "/plone", "sort_on": "path"})
        assert qr["order_by"] == "path ASC"
        assert "idx->>'path'" not in qr["order_by"]

    def test_builtin_path_sort_descending(self):
        """Built-in 'path' sort honors descending order on typed column (#132)."""
        qr = build_query(
            {"path": "/plone", "sort_on": "path", "sort_order": "descending"}
        )
        assert qr["order_by"] == "path DESC"
        assert "idx->>'path'" not in qr["order_by"]

    def test_combined_path_and_tgpath(self):
        """Built-in path uses typed columns; tgpath (custom) still uses idx JSONB (#132)."""
        qr = build_query(
            {
                "path": "/plone/folder",
                "tgpath": {"query": "/uuid1/uuid2", "depth": 1},
            }
        )
        where = qr["where"]
        # Built-in path dispatches to typed columns
        assert "path = " in where or "path LIKE" in where
        assert "idx->>'path'" not in where
        # Custom tgpath still uses idx JSONB
        assert "idx->>'tgpath_parent' =" in where


class TestPathValidation:
    def test_invalid_path_type_raises(self):
        from plone.pgcatalog.query import _validate_path

        import pytest

        with pytest.raises(ValueError, match="must be a string"):
            _validate_path(123)

    def test_too_many_paths_raises(self):
        """Path queries with more than _MAX_PATHS paths are rejected."""
        from plone.pgcatalog.query import _MAX_PATHS

        import pytest

        paths = [f"/plone/folder{i}" for i in range(_MAX_PATHS + 1)]
        with pytest.raises(ValueError, match="Too many paths"):
            build_query({"path": {"query": paths}})

    def test_exactly_max_paths_accepted(self):
        from plone.pgcatalog.query import _MAX_PATHS

        paths = [f"/plone/folder{i}" for i in range(_MAX_PATHS)]
        qr = build_query({"path": {"query": paths}})
        assert "idx" in qr["where"]


class TestNavtreeEdgeCases:
    def test_navtree_breadcrumbs_empty(self):
        """navtree_start beyond path length produces FALSE clause."""
        qr = build_query(
            {
                "path": {
                    "query": "/a",
                    "navtree": True,
                    "depth": 0,
                    "navtree_start": 10,
                },
            }
        )
        assert "FALSE" in qr["where"]

    def test_navtree_parents_empty(self):
        """navtree_start beyond path length with depth=1 produces FALSE clause."""
        qr = build_query(
            {
                "path": {
                    "query": "/a",
                    "navtree": True,
                    "depth": 1,
                    "navtree_start": 10,
                },
            }
        )
        assert "FALSE" in qr["where"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _find_json_param(params):
    """Find the first Json parameter value."""
    for v in params.values():
        if isinstance(v, Json):
            return v
    return None


def _find_list_param(params):
    """Find the first list parameter value."""
    for v in params.values():
        if isinstance(v, list):
            return v
    return None


def _find_str_param(params):
    """Find the first plain string parameter value."""
    for v in params.values():
        if isinstance(v, str):
            return v
    return None


def _find_bool_param(params):
    """Find the first bool parameter value."""
    for v in params.values():
        if isinstance(v, bool):
            return v
    return None


# ---------------------------------------------------------------------------
# Dynamic index tests — indexes registered at runtime via IndexRegistry
# ---------------------------------------------------------------------------


class TestDynamicFieldIndex:
    """FieldIndex dynamically registered via registry."""

    def test_dynamic_field_exact(self, populated_registry):
        """Query a dynamically registered FieldIndex."""
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_addon_field", IndexType.FIELD, "my_addon_field")

        qr = build_query({"my_addon_field": "some_value"})
        assert "idx->>'my_addon_field' =" in qr["where"]
        param = _find_str_param(qr["params"])
        assert param == "some_value"

    def test_dynamic_field_range(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_addon_field", IndexType.FIELD, "my_addon_field")

        qr = build_query({"my_addon_field": {"query": "b", "range": "min"}})
        assert "idx->>'my_addon_field' >=" in qr["where"]

    def test_dynamic_field_multi_value(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_addon_field", IndexType.FIELD, "my_addon_field")

        qr = build_query({"my_addon_field": {"query": ["a", "b"]}})
        assert "= ANY(" in qr["where"]


class TestFieldRangeNumeric:
    """Regression for #150 — FieldIndex range on numeric fields.

    Two stacked bugs the old ``_field_range`` had:

    1. No min/max normalization: caller-supplied ``[max, min]`` produced
       always-false SQL.  ``plone.app.querystring`` / ``collective.collectionfilter``
       pass values in URL order and do not sort.
    2. Lexicographic string comparison on ``idx->>'key'`` — wrong for
       numeric fields (``'46.1' <= '5.0' <= '49.0'`` returns true).

    Both shipped together — the map-widget bbox filter on a production site silently
    returned zero rows.
    """

    def _register(self, name):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register(name, IndexType.FIELD, name)

    def test_numeric_field_range_casts_to_numeric(self, populated_registry):
        self._register("latitude")
        qr = build_query({"latitude": {"query": [46.1, 49.0], "range": "minmax"}})
        assert "(idx->>'latitude')::numeric" in qr["where"]
        # min param gets the lower value, max param the upper — regardless
        # of the caller-supplied order.
        params = qr["params"]
        min_key = next(k for k in params if k.endswith("_min_1"))
        max_key = next(k for k in params if k.endswith("_max_2"))
        assert params[min_key] == 46.1
        assert params[max_key] == 49.0

    def test_numeric_field_range_normalizes_reversed_order(self, populated_registry):
        self._register("latitude")
        # Caller sends [max, min] — collective.collectionfilter's map
        # widget does this on every pan/zoom.
        qr = build_query({"latitude": {"query": [49.0, 46.1], "range": "minmax"}})
        params = qr["params"]
        min_key = next(k for k in params if k.endswith("_min_1"))
        max_key = next(k for k in params if k.endswith("_max_2"))
        assert params[min_key] == 46.1
        assert params[max_key] == 49.0

    def test_numeric_field_range_int(self, populated_registry):
        self._register("priority")
        qr = build_query({"priority": {"query": [5, 1], "range": "minmax"}})
        assert "(idx->>'priority')::numeric" in qr["where"]
        params = qr["params"]
        min_key = next(k for k in params if k.endswith("_min_1"))
        max_key = next(k for k in params if k.endswith("_max_2"))
        assert params[min_key] == 1
        assert params[max_key] == 5

    def test_numeric_field_range_min_only(self, populated_registry):
        self._register("latitude")
        qr = build_query({"latitude": {"query": 46.1, "range": "min"}})
        assert "(idx->>'latitude')::numeric >=" in qr["where"]

    def test_numeric_field_range_max_only(self, populated_registry):
        self._register("latitude")
        qr = build_query({"latitude": {"query": 49.0, "range": "max"}})
        assert "(idx->>'latitude')::numeric <=" in qr["where"]

    def test_string_field_range_keeps_text_comparison(self, populated_registry):
        """Non-numeric values continue to use plain ``idx->>'key'``
        comparison (correct for ISO-format dates and similar
        lexicographically-orderable strings).
        """
        self._register("getId")
        qr = build_query({"getId": {"query": ["a", "m"], "range": "minmax"}})
        assert "::numeric" not in qr["where"]
        assert "idx->>'getId' >=" in qr["where"]
        assert "idx->>'getId' <=" in qr["where"]

    def test_string_field_range_normalizes_order(self, populated_registry):
        """Normalization applies regardless of type — ``_field_range`` sorts
        caller-supplied values even for strings.
        """
        self._register("getId")
        qr = build_query({"getId": {"query": ["m", "a"], "range": "minmax"}})
        params = qr["params"]
        min_key = next(k for k in params if k.endswith("_min_1"))
        max_key = next(k for k in params if k.endswith("_max_2"))
        assert params[min_key] == "a"
        assert params[max_key] == "m"

    def test_numeric_field_range_min_list_uses_minimum(self, populated_registry):
        """Regression #200 — list value with ``range='min'`` resolves to
        ``min(values)`` (ZCatalog UnIndex semantics), not ``str(list)``."""
        self._register("latitude")
        qr = build_query({"latitude": {"query": [49.0, 46.1], "range": "min"}})
        assert "(idx->>'latitude')::numeric >=" in qr["where"]
        assert 46.1 in qr["params"].values()

    def test_numeric_field_range_max_list_uses_maximum(self, populated_registry):
        self._register("latitude")
        qr = build_query({"latitude": {"query": [46.1, 49.0], "range": "max"}})
        assert "(idx->>'latitude')::numeric <=" in qr["where"]
        assert 49.0 in qr["params"].values()

    def test_string_field_range_min_list_uses_minimum(self, populated_registry):
        self._register("getId")
        qr = build_query({"getId": {"query": ["m", "a"], "range": "min"}})
        assert "idx->>'getId' >=" in qr["where"]
        assert "a" in qr["params"].values()

    def test_field_range_min_empty_list_emits_no_clause(self, populated_registry):
        self._register("latitude")
        qr = build_query({"latitude": {"query": [], "range": "min"}})
        assert "latitude" not in qr["where"]


class TestDynamicKeywordIndex:
    """KeywordIndex dynamically registered via registry."""

    def test_dynamic_keyword_or(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_tags", IndexType.KEYWORD, "my_tags")

        qr = build_query({"my_tags": {"query": ["tag1", "tag2"], "operator": "or"}})
        assert "?|" in qr["where"]

    def test_dynamic_keyword_and(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_tags", IndexType.KEYWORD, "my_tags")

        qr = build_query({"my_tags": {"query": ["tag1", "tag2"], "operator": "and"}})
        assert "idx @>" in qr["where"]


class TestDynamicDateIndex:
    """DateIndex dynamically registered via registry."""

    def test_dynamic_date_exact(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("event_start", IndexType.DATE, "event_start")

        dt = datetime(2025, 6, 15, tzinfo=UTC)
        qr = build_query({"event_start": dt})
        assert "pgcatalog_to_timestamptz(idx->>'event_start')" in qr["where"]


class TestDynamicSort:
    """Sort on dynamically registered indexes."""

    def test_sort_dynamic_field(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("my_sort_field", IndexType.FIELD, "my_sort_field")

        qr = build_query({"sort_on": "my_sort_field"})
        assert qr["order_by"] == "idx->'my_sort_field' ASC"

    def test_sort_dynamic_date(self, populated_registry):
        from plone.pgcatalog.columns import get_registry
        from plone.pgcatalog.columns import IndexType

        get_registry().register("event_start", IndexType.DATE, "event_start")

        qr = build_query({"sort_on": "event_start", "sort_order": "descending"})
        assert "pgcatalog_to_timestamptz" in qr["order_by"]
        assert "DESC" in qr["order_by"]


class TestIPGIndexTranslatorQuery:
    """IPGIndexTranslator fallback for unknown index types in query builder."""

    def test_translator_query_called(self, populated_registry):
        """If an index is not in the registry, query looks up IPGIndexTranslator."""
        from plone.pgcatalog.interfaces import IPGIndexTranslator
        from zope.component import getSiteManager

        translator = mock.Mock()
        translator.query.return_value = (
            "idx->>'custom_range' BETWEEN %(cr_lo)s AND %(cr_hi)s",
            {"cr_lo": "2025-01-01", "cr_hi": "2025-12-31"},
        )

        sm = getSiteManager()
        sm.registerUtility(translator, IPGIndexTranslator, name="custom_range")
        try:
            qr = build_query({"custom_range": {"lo": "2025-01-01", "hi": "2025-12-31"}})
            translator.query.assert_called_once_with(
                "custom_range",
                {"lo": "2025-01-01", "hi": "2025-12-31"},
                mock.ANY,
            )
            assert "custom_range" in qr["where"]
        finally:
            sm.unregisterUtility(provided=IPGIndexTranslator, name="custom_range")

    def test_translator_sort_called(self, populated_registry):
        """IPGIndexTranslator.sort() is used when index not in registry."""
        from plone.pgcatalog.interfaces import IPGIndexTranslator
        from zope.component import getSiteManager

        translator = mock.Mock()
        translator.sort.return_value = "idx->>'custom_range'"

        sm = getSiteManager()
        sm.registerUtility(translator, IPGIndexTranslator, name="custom_range")
        try:
            qr = build_query({"sort_on": "custom_range"})
            translator.sort.assert_called_once_with("custom_range")
            assert "custom_range" in qr["order_by"]
        finally:
            sm.unregisterUtility(provided=IPGIndexTranslator, name="custom_range")

    def test_no_translator_falls_back_to_field(self, populated_registry):
        """Unknown index without translator falls back to JSONB field query."""
        qr = build_query({"totally_unknown_index": "val"})
        assert "totally_unknown_index" in qr["where"]

    def test_translator_sort_returns_none(self, populated_registry):
        """If translator.sort() returns None, no ORDER BY is added."""
        from plone.pgcatalog.interfaces import IPGIndexTranslator
        from zope.component import getSiteManager

        translator = mock.Mock()
        translator.sort.return_value = None

        sm = getSiteManager()
        sm.registerUtility(translator, IPGIndexTranslator, name="unsortable")
        try:
            qr = build_query({"sort_on": "unsortable"})
            assert qr["order_by"] is None
        finally:
            sm.unregisterUtility(provided=IPGIndexTranslator, name="unsortable")


# ---------------------------------------------------------------------------
# Helper Function Tests
# ---------------------------------------------------------------------------


class TestBoolToLowerStr:
    """Test the _bool_to_lower_str helper function."""

    def test_boolean_true(self):
        """Test True converts to 'true'."""
        assert _bool_to_lower_str(True) == "true"

    def test_boolean_false(self):
        """Test False converts to 'false'."""
        assert _bool_to_lower_str(False) == "false"

    def test_string_passthrough(self):
        """Test strings are passed through unchanged."""
        assert _bool_to_lower_str("hello") == "hello"
        assert _bool_to_lower_str("True") == "True"  # String "True" stays as-is
        assert _bool_to_lower_str("false") == "false"

    def test_number_conversion(self):
        """Test numbers are converted to strings."""
        assert _bool_to_lower_str(42) == "42"
        assert _bool_to_lower_str(3.14) == "3.14"

    def test_none_conversion(self):
        """Test None converts to 'None'."""
        assert _bool_to_lower_str(None) == "None"


# ---------------------------------------------------------------------------
# Built-in index fallback dispatch (#154)
# ---------------------------------------------------------------------------


class TestBuiltinIndexFallbackDispatch:
    """Regression for #154: `path`, `allowedRolesAndUsers`, `effectiveRange`,
    and `SearchableText` are core Plone indexes backed by dedicated typed
    columns in the pgcatalog schema.  When they are missing from the
    IndexRegistry (fresh install, sync-from-catalog gap, broken ZCatalog
    state), `_process_index` used to fall through to `_handle_field` which
    emits `idx->>'name'` — bypassing the dedicated column and its index.

    On a production site that produced ~9-second seq-scans on 450k-row
    object_state tables.  Built-in indexes must always route to the
    correct handler even without a registry entry.
    """

    def _unregister(self, names):
        """Temporarily remove *names* from the registry, returning a
        teardown callable that re-registers them.
        """
        from plone.pgcatalog.columns import get_registry

        registry = get_registry()
        saved = {}
        for name in names:
            entry = registry.get(name)
            if entry is not None:
                saved[name] = entry
                del registry._indexes[name]

        def restore():
            for name, entry in saved.items():
                idx_type, idx_key, source_attrs = entry
                registry.register(name, idx_type, idx_key, source_attrs)

        return restore

    def test_path_unregistered_hits_typed_column(self):
        """`{path: [...]}` must use the dedicated `path` column, not
        `idx->>'path'`.  The `path` column has an index; `idx->>'path'`
        triggers a seq-scan.
        """
        restore = self._unregister(["path"])
        try:
            qr = build_query({"path": {"query": "/plone/folder", "depth": -1}})
            assert "idx->>'path'" not in qr["where"]
            # _handle_path emits `path = 'x' OR path LIKE 'x/%'` for
            # subtree / depth=-1.
            assert "path" in qr["where"]
        finally:
            restore()

    def test_allowedRolesAndUsers_unregistered_hits_typed_column(self):
        """`{allowedRolesAndUsers: [...]}` must use `allowed_roles && %s::text[]`
        (GIN-indexed column), not `idx->>'allowedRolesAndUsers' = ANY(%s)`.
        """
        restore = self._unregister(["allowedRolesAndUsers"])
        try:
            qr = build_query(
                {
                    "allowedRolesAndUsers": {
                        "query": ["Anonymous"],
                        "operator": "or",
                    }
                }
            )
            assert "allowed_roles" in qr["where"]
            assert "&&" in qr["where"]
            assert "idx->>'allowedRolesAndUsers'" not in qr["where"]
        finally:
            restore()

    def test_effectiveRange_unregistered_hits_date_range_handler(self):
        """`{effectiveRange: <datetime>}` must use the composite effective
        <= now AND (expires >= now OR expires IS NULL) clause, not a
        `idx->>'effectiveRange' = <timestamp>` scalar equality.
        """
        from datetime import datetime
        from datetime import UTC

        restore = self._unregister(["effectiveRange"])
        try:
            now = datetime(2026, 6, 15, tzinfo=UTC)
            qr = build_query({"effectiveRange": now})
            where = qr["where"]
            # Composite shape from _handle_date_range.
            assert "idx->>'effective'" in where
            assert "idx->>'expires'" in where
            assert "IS NULL" in where
            assert "idx->>'effectiveRange'" not in where
        finally:
            restore()

    def test_searchable_text_unregistered_hits_text_handler(self):
        """`{SearchableText: "..."}` must use the dedicated `searchable_text`
        tsvector column (via `_handle_text`), not `idx->>'SearchableText' = ...`.
        """
        restore = self._unregister(["SearchableText"])
        try:
            qr = build_query({"SearchableText": "plone"})
            # _handle_text emits a `@@` tsquery match against
            # searchable_text.
            assert "searchable_text" in qr["where"]
            assert "@@" in qr["where"]
            assert "idx->>'SearchableText'" not in qr["where"]
        finally:
            restore()

    def test_explicit_registry_entry_still_wins(self):
        """Regression guard — the built-in fallback kicks in only when
        the registry misses.  An explicit registration (even a weird
        one) takes precedence so addons can override behavior.
        """
        qr = build_query({"path": {"query": "/plone/folder", "depth": -1}})
        # With registry populated via `populated_registry` fixture,
        # path is (PATH, None) → same typed-column path as the
        # fallback would produce.  The test here asserts the query
        # still works correctly on the hot path.
        assert "path" in qr["where"]

    def test_unknown_non_builtin_still_falls_through_to_field(self):
        """Regression guard — only known built-in names (the three
        Plone specials plus any ``TEXT[]``-typed ``ExtraIdxColumn``
        idx-keys) get the fallback treatment.  Any other unregistered
        name keeps the existing ``_handle_field`` behavior for
        addon-defined custom indexes (e.g. Language, TranslationGroup).
        """
        qr = build_query({"my_addon_field": "some_value"})
        assert "idx->>'my_addon_field' =" in qr["where"]

    def test_object_provides_unregistered_hits_typed_column(self):
        """``object_provides`` is a ``TEXT[]`` ExtraIdxColumn, so the
        built-in fallback picks it up via derivation from
        ``get_extra_idx_columns()`` — without needing a hardcoded
        entry.  Proves the derivation works end-to-end.
        """
        restore = self._unregister(["object_provides"])
        try:
            qr = build_query(
                {
                    "object_provides": {
                        "query": ["some.iface.IMark"],
                        "operator": "or",
                    }
                }
            )
            assert "object_provides" in qr["where"]
            assert "&&" in qr["where"]
            assert "idx->>'object_provides'" not in qr["where"]
        finally:
            restore()


class TestStripNonIndexKeys:
    """#168: query keys that don't match any catalog index are ignored,
    mirroring ZCatalog.searchResults, instead of being turned into a JSONB
    ``idx->>'key'`` filter that matches nothing and empties the result set.
    """

    def test_drops_unknown_non_index_key(self):
        from plone.pgcatalog.query import strip_non_index_keys

        cleaned = strip_non_index_keys(
            {"portal_type": "Document", "metadata_fields": ["Title", "Creator"]},
            ["portal_type", "review_state"],
        )
        assert cleaned == {"portal_type": "Document"}

    def test_keeps_meta_keys(self):
        from plone.pgcatalog.query import strip_non_index_keys

        q = {
            "sort_on": "effective",
            "sort_order": "descending",
            "sort_limit": 10,
            "b_start": 0,
            "b_size": 30,
            "portal_type": "Document",
        }
        assert strip_non_index_keys(q, ["portal_type"]) == q

    def test_keeps_known_index(self):
        from plone.pgcatalog.query import strip_non_index_keys

        cleaned = strip_non_index_keys({"Subject": "Python"}, ["Subject"])
        assert cleaned == {"Subject": "Python"}

    def test_keeps_builtin_index_absent_from_list(self):
        from plone.pgcatalog.query import strip_non_index_keys

        # path / effectiveRange / SearchableText resolve via _builtin_index_type
        # even when the passed index-name list doesn't contain them.
        cleaned = strip_non_index_keys(
            {"path": "/plone", "SearchableText": "x", "effectiveRange": "now"},
            [],
        )
        assert set(cleaned) == {"path", "SearchableText", "effectiveRange"}

    def test_empty_when_only_unknown_keys(self):
        from plone.pgcatalog.query import strip_non_index_keys

        assert (
            strip_non_index_keys({"metadata_fields": ["Title"]}, ["portal_type"]) == {}
        )


class TestSearchableTextCurrentLanguage:
    """#166: when the query has no Language, fall back to the current/site
    language for the search text-search configuration instead of 'simple'."""

    def test_uses_current_language_when_language_absent(self, monkeypatch):
        import plone.pgcatalog.query as q

        monkeypatch.setattr(q, "get_current_language", lambda *a, **k: "de")
        qr = build_query({"SearchableText": "hallo"})
        assert [v for v in qr["params"].values() if v == "de"], qr["params"]

    def test_explicit_language_wins_over_current_language(self, monkeypatch):
        import plone.pgcatalog.query as q

        monkeypatch.setattr(q, "get_current_language", lambda *a, **k: "de")
        qr = build_query({"SearchableText": "bonjour", "Language": "fr"})
        assert [v for v in qr["params"].values() if v == "fr"], qr["params"]
        assert not [v for v in qr["params"].values() if v == "de"], qr["params"]

    def test_no_request_falls_back_to_simple(self, monkeypatch):
        """No current language available → 'simple' config only."""
        import plone.pgcatalog.query as q

        monkeypatch.setattr(q, "get_current_language", lambda *a, **k: None)
        qr = build_query({"SearchableText": "hello"})
        assert "'simple'::regconfig" in qr["where"]
        assert "pgcatalog_lang_to_regconfig" not in qr["where"]


class TestGetCurrentLanguage:
    """Unit tests for the vendored get_current_language helper (#166)."""

    def test_returns_none_without_request(self, monkeypatch):
        import plone.pgcatalog.utils as u

        monkeypatch.setattr(u, "getRequest", lambda: None)
        assert u.get_current_language() is None

    def test_returns_request_language(self, monkeypatch):
        import plone.pgcatalog.utils as u

        monkeypatch.setattr(u, "getRequest", lambda: {"LANGUAGE": "eu"})
        assert u.get_current_language() == "eu"


# ---------------------------------------------------------------------------
# zoid / oid pseudo-index (object_state primary key)
# ---------------------------------------------------------------------------


class TestZoidIndex:
    """`zoid`/`oid` filter the object_state BIGINT primary key directly."""

    def test_single_int(self):
        qr = build_query({"zoid": 42})
        assert "zoid = ANY(" in qr["where"]
        assert "::bigint[]" in qr["where"]  # explicit cast (empty-list safe)
        assert _find_list_param(qr["params"]) == [42]

    def test_list_of_ints(self):
        qr = build_query({"zoid": [1, 2, 3]})
        assert "zoid = ANY(" in qr["where"]
        assert _find_list_param(qr["params"]) == [1, 2, 3]

    def test_explicit_query_spec(self):
        qr = build_query({"zoid": {"query": [7, 8]}})
        assert _find_list_param(qr["params"]) == [7, 8]

    def test_oid_bytes_converted(self):
        # 8-byte ZODB oid -> int.from_bytes big-endian (== extraction.obj_to_zoid)
        oid = (0xFF).to_bytes(8, "big")
        qr = build_query({"oid": [oid]})
        assert "zoid = ANY(" in qr["where"]
        assert _find_list_param(qr["params"]) == [0xFF]

    def test_oid_single_bytes_scalar(self):
        qr = build_query({"oid": (0x42).to_bytes(8, "big")})
        assert _find_list_param(qr["params"]) == [0x42]

    def test_digit_string_coerced(self):
        qr = build_query({"zoid": "123"})
        assert _find_list_param(qr["params"]) == [123]

    def test_bool_rejected(self):
        # bool is an int subclass but a boolean zoid is nonsensical — drop it
        qr = build_query({"zoid": [True, 5]})
        assert _find_list_param(qr["params"]) == [5]

    def test_non_coercible_dropped(self):
        qr = build_query({"zoid": ["nope", 9]})
        assert _find_list_param(qr["params"]) == [9]

    def test_empty_list_matches_nothing(self):
        # empty/all-dropped set -> ANY('{}') matches nothing, never the table
        qr = build_query({"zoid": []})
        assert "zoid = ANY(" in qr["where"]
        assert _find_list_param(qr["params"]) == []

    def test_too_many_raises(self):
        import pytest

        with pytest.raises(ValueError):
            build_query({"zoid": list(range(10001))})

    def test_composes_with_other_filters(self):
        qr = build_query({"zoid": [1, 2], "portal_type": "Document"})
        assert "zoid = ANY(" in qr["where"]
        assert "idx->>'portal_type'" in qr["where"]
        assert " AND " in qr["where"]

    def test_honored_by_strip_non_index_keys(self):
        from plone.pgcatalog.query import strip_non_index_keys

        cleaned = strip_non_index_keys(
            {"zoid": [1], "oid": [b"x"], "bogus": 1}, ["portal_type"]
        )
        assert "zoid" in cleaned
        assert "oid" in cleaned
        assert "bogus" not in cleaned


# ---------------------------------------------------------------------------
# Language value normalization (#225)
# ---------------------------------------------------------------------------


class TestLanguageCodes:
    def test_plain_string(self):
        assert language_codes("de") == ["de"]

    def test_uppercase_is_lowercased(self):
        assert language_codes("DE") == ["de"]

    def test_region_variant_reduced_to_root(self):
        assert language_codes("de-at") == ["de"]

    def test_underscore_variant_reduced_to_root(self):
        assert language_codes("de_AT") == ["de"]

    def test_list(self):
        assert language_codes(["de"]) == ["de"]

    def test_tuple(self):
        assert language_codes(("de",)) == ["de"]

    def test_list_of_variants_deduplicates(self):
        """de and de-at share a regconfig — one entry is enough."""
        assert language_codes(["de", "de-at"]) == ["de"]

    def test_list_of_distinct_languages_keeps_order(self):
        assert language_codes(["de", "en"]) == ["de", "en"]

    def test_record_holding_a_string(self):
        assert language_codes({"query": "fr"}) == ["fr"]

    def test_record_holding_a_list(self):
        assert language_codes({"query": ["de", "de-at"]}) == ["de"]

    def test_none(self):
        assert language_codes(None) == []

    def test_empty_string(self):
        assert language_codes("") == []

    def test_empty_list(self):
        assert language_codes([]) == []

    def test_record_without_query_key(self):
        assert language_codes({}) == []

    def test_empty_entries_are_dropped(self):
        assert language_codes(["", None, "de"]) == ["de"]

    def test_capped(self):
        many = ["de", "en", "fr", "it", "es", "nl", "pt"]
        assert len(language_codes(many)) == _MAX_SEARCH_LANGS


# ---------------------------------------------------------------------------
# ZCTextIndex glob parsing (#226)
# ---------------------------------------------------------------------------


class TestParseSearchTerms:
    def test_plain_term(self):
        assert parse_search_terms("architektur") == [("architektur", False)]

    def test_prefix_glob(self):
        assert parse_search_terms("archit*") == [("archit", True)]

    def test_multiple_terms(self):
        assert parse_search_terms("quick fox") == [("quick", False), ("fox", False)]

    def test_mixed_glob_and_plain(self):
        assert parse_search_terms("staufer* regierten") == [
            ("staufer", True),
            ("regierten", False),
        ]

    def test_leading_glob_is_not_a_prefix_match(self):
        """A suffix glob has no tsquery equivalent — the '*' is dropped."""
        assert parse_search_terms("*foo") == [("foo", False)]

    def test_surrounding_globs_keep_the_prefix_match(self):
        assert parse_search_terms("*foo*") == [("foo", True)]

    def test_bare_globs_are_no_search_term(self):
        """ZCTextIndex rejects a query without a single word."""
        with pytest.raises(ParseError):
            parse_search_terms("**")
        with pytest.raises(ParseError):
            parse_search_terms("*")

    def test_operators_are_not_terms(self):
        assert parse_search_terms("staufer AND regiert*") == [
            ("staufer", False),
            ("regiert", True),
        ]
        assert parse_search_terms("burgen or kloester") == [
            ("burgen", False),
            ("kloester", False),
        ]

    def test_negated_terms_are_left_out(self):
        assert parse_search_terms("staufer -welfen AND NOT burgen") == [
            ("staufer", False)
        ]

    def test_phrase_is_one_term(self):
        assert parse_search_terms('"ham and eggs" toast') == [
            ("ham and eggs", False),
            ("toast", False),
        ]

    def test_empty(self):
        assert parse_search_terms("") == []

    def test_whitespace_is_collapsed(self):
        assert parse_search_terms("  a   b  ") == [("a", False), ("b", False)]

    def test_capped(self):
        many = " ".join(f"term{i}" for i in range(_MAX_SEARCH_TERMS + 10))
        assert len(parse_search_terms(many)) == _MAX_SEARCH_TERMS


class TestParseTextQuery:
    """ZCTextIndex query syntax, parsed by ZCTextIndex's own parser (#298)."""

    def test_munge_output(self):
        """What plone.base's munge_search_term sends for 'staufer regiert'."""
        assert parse_text_query("staufer* AND regiert*") == (
            "AND",
            [("PREFIX", "staufer"), ("PREFIX", "regiert")],
        )

    def test_munge_quoted_operator_word_is_a_word(self):
        assert parse_text_query('rock* AND "and" AND roll*') == (
            "AND",
            [("PREFIX", "rock"), ("WORD", "and"), ("PREFIX", "roll")],
        )

    def test_munge_quoted_parentheses_are_ignored(self):
        assert parse_text_query('foo"("bar")"*') == (
            "AND",
            [("WORD", "foo"), ("WORD", "bar")],
        )

    def test_operators_in_any_case(self):
        assert parse_text_query("a and b") == parse_text_query("a AND b")
        assert parse_text_query("a or b") == ("OR", [("WORD", "a"), ("WORD", "b")])

    def test_adjacent_terms_are_anded(self):
        assert parse_text_query("a b") == ("AND", [("WORD", "a"), ("WORD", "b")])

    def test_not_and_minus(self):
        expected = ("AND", [("WORD", "a"), ("NOT", ("WORD", "b"))])
        assert parse_text_query("a AND NOT b") == expected
        assert parse_text_query("a -b") == expected

    def test_negated_terms_come_last(self):
        assert parse_text_query("a -b c") == (
            "AND",
            [("WORD", "a"), ("WORD", "c"), ("NOT", ("WORD", "b"))],
        )

    def test_parentheses(self):
        assert parse_text_query("a AND (b OR c)") == (
            "AND",
            [("WORD", "a"), ("OR", [("WORD", "b"), ("WORD", "c")])],
        )

    def test_quoted_phrase(self):
        assert parse_text_query('"ham and eggs"') == ("PHRASE", "ham and eggs")

    def test_negated_phrase(self):
        assert parse_text_query('toast -"ham and eggs"') == (
            "AND",
            [("WORD", "toast"), ("NOT", ("PHRASE", "ham and eggs"))],
        )

    def test_unquoted_punctuation_stays_one_word(self):
        """PostgreSQL splits 'foo-bar' itself, as plainto_tsquery did before."""
        assert parse_text_query("foo-bar") == ("WORD", "foo-bar")
        assert parse_text_query("foo-bar*") == ("PREFIX", "foo-bar")

    def test_leading_glob_is_dropped(self):
        assert parse_text_query("*foo") == ("WORD", "foo")
        assert parse_text_query("*foo*") == ("PREFIX", "foo")

    @pytest.mark.parametrize(
        "text",
        ["-a", "NOT a", "a AND", "a OR NOT b", "(a", "a)", "and", "*", "  "],
    )
    def test_rejected_like_zctextindex(self, text):
        with pytest.raises(ParseError):
            parse_text_query(text)

    def test_capped_in_tree_order(self):
        many = " ".join(f"t{i}" for i in range(_MAX_SEARCH_TERMS + 5))
        tree = parse_text_query(many + " -excluded")
        assert tree[0] == "AND"
        assert len(tree[1]) == _MAX_SEARCH_TERMS
        assert ("NOT", ("WORD", "excluded")) not in tree[1]

    def test_cap_shrinks_a_group_to_what_fits(self):
        """The budget runs out after 'y', so '(y -z)' shrinks to 'y'."""
        many = " ".join(f"t{i}" for i in range(_MAX_SEARCH_TERMS - 1))
        tree = parse_text_query(f"{many} OR (y -z)")
        assert tree[0] == "OR"
        assert tree[1][1] == ("WORD", "y")

    def test_cap_drops_a_negation_that_does_not_fit(self):
        """A partly kept NOT group would exclude more than the query says."""
        many = " ".join(f"t{i}" for i in range(_MAX_SEARCH_TERMS - 2))
        tree = parse_text_query(f"{many} AND NOT (x y z)")
        assert tree == (
            "AND",
            [("WORD", f"t{i}") for i in range(_MAX_SEARCH_TERMS - 2)],
        )

    def test_deep_nesting_is_a_parse_error(self):
        """ZCTextIndex's recursive parser would raise RecursionError."""
        with pytest.raises(ParseError):
            parse_text_query("(" * 400 + "a" + ")" * 400)


class TestLongTextQuery:
    """Search text is cut at ``_MAX_SEARCH_LENGTH`` before it is parsed.

    A cut can leave a dangling operator or an unclosed parenthesis that the
    user never typed.  That must not turn a valid query into a ParseError.
    """

    def test_cut_after_an_operator(self):
        text = "wort* AND " * 150
        tree = parse_text_query(text)
        assert tree[0] == "AND"
        assert set(tree[1]) == {("PREFIX", "wort")}

    def test_cut_inside_a_quoted_phrase(self):
        head = "wort " * 198 + "x "
        text = head + '"ham and eggs" AND toast'
        assert len(head) + len('"ham and') == _MAX_SEARCH_LENGTH
        tree = parse_text_query(text)
        assert tree[0] == "AND"
        assert set(tree[1]) == {("WORD", "wort")}

    def test_cut_inside_parentheses(self):
        text = "wort AND " * 110 + "(alpha OR beta)"
        cut = text[:_MAX_SEARCH_LENGTH]
        assert "(" in cut
        assert ")" not in cut
        tree = parse_text_query(text)
        assert tree[0] == "AND"
        assert set(tree[1]) == {("WORD", "wort")}

    def test_text_is_cut(self):
        tree = parse_text_query("a" * (_MAX_SEARCH_LENGTH + 500))
        assert tree == ("WORD", "a" * _MAX_SEARCH_LENGTH)

    def test_short_invalid_query_still_raises(self):
        with pytest.raises(ParseError):
            parse_text_query("foo AND")


class TestTsqueryPrefixOperand:
    def test_plain(self):
        assert _tsquery_prefix_operand("archit") == "'archit':*"

    def test_quote_is_doubled(self):
        assert _tsquery_prefix_operand("o'brie") == "'o''brie':*"

    def test_backslash_is_doubled(self):
        assert _tsquery_prefix_operand("foo\\bar") == "'foo\\\\bar':*"


# ---------------------------------------------------------------------------
# Unknown index keys leave a trace (#229)
# ---------------------------------------------------------------------------


class TestUnknownIndexWarning:
    @pytest.fixture(autouse=True)
    def _fresh(self):
        from plone.pgcatalog import query

        query._warned_unknown_keys.clear()
        yield
        query._warned_unknown_keys.clear()

    def test_warns_once_per_key(self, caplog):
        with caplog.at_level(logging.WARNING, logger="plone.pgcatalog.query"):
            build_query({"no_such_index": "x"})
            build_query({"no_such_index": "y"})
        assert len(caplog.records) == 1
        assert "'no_such_index'" in caplog.text
        assert "exact equality" in caplog.text

    def test_each_key_warns(self, caplog):
        with caplog.at_level(logging.WARNING, logger="plone.pgcatalog.query"):
            build_query({"unknown_a": "x"})
            build_query({"unknown_b": "x"})
        assert "unknown_a" in caplog.text
        assert "unknown_b" in caplog.text

    def test_registered_and_builtin_keys_do_not_warn(self, caplog):
        with caplog.at_level(logging.WARNING, logger="plone.pgcatalog.query"):
            build_query({"portal_type": "Document", "path": "/plone"})
        assert caplog.text == ""

    def test_mentions_empty_registry(self, caplog):
        from plone.pgcatalog.columns import IndexRegistry

        with (
            mock.patch(
                "plone.pgcatalog.query.get_registry", return_value=IndexRegistry()
            ),
            caplog.at_level(logging.WARNING, logger="plone.pgcatalog.query"),
        ):
            build_query({"portal_type": "Document"})
        assert "IndexRegistry is empty" in caplog.text
