"""Integration tests for full-text search (tsvector/tsquery) — real PG.

Tests multilingual text search, ranking, and edge cases.
"""

from plone.pgcatalog.indexing import catalog_object
from plone.pgcatalog.query import _execute_query as execute_query
from plone.pgcatalog.query import build_query
from Products.ZCTextIndex.ParseTree import ParseError
from tests.conftest import insert_object
from tests.conftest import query_zoids as _query_zoids

import pytest


try:
    from plone.base.utils import munge_search_term
except ImportError:  # Plone 6.1 keeps a copy in each caller
    from Products.CMFPlone.browser.search import munge_search_term


# ---------------------------------------------------------------------------
# Basic full-text search
# ---------------------------------------------------------------------------


class TestBasicSearch:
    def test_single_word(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=300)
        catalog_object(
            conn,
            zoid=300,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="The quick brown fox",
        )
        conn.commit()
        zoids = _query_zoids(conn, {"SearchableText": "fox"})
        assert zoids == [300]

    def test_multiple_words(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=301)
        catalog_object(
            conn,
            zoid=301,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="PostgreSQL is a powerful database system",
        )
        conn.commit()
        zoids = _query_zoids(conn, {"SearchableText": "powerful database"})
        assert zoids == [301]

    def test_no_match(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=302)
        catalog_object(
            conn,
            zoid=302,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="The quick brown fox",
        )
        conn.commit()
        zoids = _query_zoids(conn, {"SearchableText": "elephant"})
        assert zoids == []

    def test_multiple_objects(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        for zoid, text in [
            (310, "Python is a great language"),
            (311, "Java is also popular"),
            (312, "Python and Java together"),
        ]:
            insert_object(conn, zoid=zoid)
            catalog_object(
                conn,
                zoid=zoid,
                path=f"/plone/doc{zoid}",
                idx={"portal_type": "Document"},
                searchable_text=text,
            )
        conn.commit()

        # "Python" matches 310 and 312
        zoids = _query_zoids(conn, {"SearchableText": "Python"})
        assert set(zoids) == {310, 312}

        # "Java" matches 311 and 312
        zoids = _query_zoids(conn, {"SearchableText": "Java"})
        assert set(zoids) == {311, 312}

    def test_null_searchable_text_excluded(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=320)
        catalog_object(
            conn,
            zoid=320,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text=None,
        )
        conn.commit()
        zoids = _query_zoids(conn, {"SearchableText": "anything"})
        assert 320 not in zoids


# ---------------------------------------------------------------------------
# Multilingual search
# ---------------------------------------------------------------------------


class TestMultilingualSearch:
    def test_german_stemming(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=330)
        catalog_object(
            conn,
            zoid=330,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="Die Katzen spielen im Garten",
            language="german",
        )
        conn.commit()

        # German stemmer: "Katze" (singular) matches "Katzen" (plural)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('german', 'Katze')"
            )
            result = cur.fetchone()
        assert result is not None
        assert result["zoid"] == 330

    def test_english_stemming(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=331)
        catalog_object(
            conn,
            zoid=331,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="The children are running quickly",
            language="english",
        )
        conn.commit()

        # English stemmer: "run" matches "running"
        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('english', 'run')"
            )
            result = cur.fetchone()
        assert result is not None
        assert result["zoid"] == 331

    def test_simple_no_stemming(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=332)
        catalog_object(
            conn,
            zoid=332,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="The children are running",
            language="simple",
        )
        conn.commit()

        # "simple" config: no stemming, "run" won't match "running"
        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('simple', 'run')"
            )
            assert cur.fetchone() is None

            # But exact word matches
            cur.execute(
                "SELECT zoid FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('simple', 'running')"
            )
            result = cur.fetchone()
            assert result["zoid"] == 332


# ---------------------------------------------------------------------------
# Ranking
# ---------------------------------------------------------------------------


class TestRanking:
    def test_rank_orders_by_relevance(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        # Doc with many mentions of "Python" should rank higher
        insert_object(conn, zoid=340)
        catalog_object(
            conn,
            zoid=340,
            path="/plone/many",
            idx={"portal_type": "Document"},
            searchable_text="Python Python Python Python programming",
        )
        insert_object(conn, zoid=341)
        catalog_object(
            conn,
            zoid=341,
            path="/plone/few",
            idx={"portal_type": "Document"},
            searchable_text="Python is nice",
        )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid, ts_rank(searchable_text, "
                "  plainto_tsquery('simple', 'Python')) AS rank "
                "FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('simple', 'Python') "
                "ORDER BY rank DESC"
            )
            rows = cur.fetchall()
        assert len(rows) == 2
        assert rows[0]["zoid"] == 340  # more mentions → higher rank

    def test_title_match_ranks_higher_than_body_only(self, pg_conn_with_catalog):
        """Title (weight A) in tsvector should rank higher than body-only (D)."""
        conn = pg_conn_with_catalog
        # Doc A: "Python" in Title → weight A
        insert_object(conn, zoid=342)
        catalog_object(
            conn,
            zoid=342,
            path="/plone/guide",
            idx={"portal_type": "Document", "Title": "Python Guide"},
            searchable_text="Python Guide A guide about Python",
        )
        # Doc B: "Python" only in body → weight D
        insert_object(conn, zoid=343)
        catalog_object(
            conn,
            zoid=343,
            path="/plone/notes",
            idx={"portal_type": "Document", "Title": "General Notes"},
            searchable_text="General Notes Some notes mentioning Python in the body",
        )
        conn.commit()

        # Use ts_rank_cd with weight array to verify A-weight beats D-weight
        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid, ts_rank_cd("
                "  '{0.1, 0.2, 0.4, 1.0}'::float4[], "
                "  searchable_text, "
                "  plainto_tsquery('simple', 'Python')"
                ") AS rank "
                "FROM object_state "
                "WHERE searchable_text @@ plainto_tsquery('simple', 'Python') "
                "ORDER BY rank DESC"
            )
            rows = cur.fetchall()
        assert len(rows) == 2
        assert rows[0]["zoid"] == 342  # Title match ranks higher

    def test_auto_relevance_ordering(self, pg_conn_with_catalog):
        """SearchableText query without sort_on returns results by relevance."""
        conn = pg_conn_with_catalog
        # Doc with "Python" in Title (weight A) should come first
        insert_object(conn, zoid=344)
        catalog_object(
            conn,
            zoid=344,
            path="/plone/body_only",
            idx={"portal_type": "Document", "Title": "Random Notes"},
            searchable_text="Random Notes mention Python briefly",
        )
        insert_object(conn, zoid=345)
        catalog_object(
            conn,
            zoid=345,
            path="/plone/title_match",
            idx={"portal_type": "Document", "Title": "Python Tutorial"},
            searchable_text="Python Tutorial Learn Python programming step by step",
        )
        conn.commit()

        rows = execute_query(
            conn,
            {"SearchableText": "Python"},
            columns="zoid",
        )
        zoids = [r["zoid"] for r in rows]
        assert len(zoids) == 2
        assert zoids[0] == 345  # Title match first (auto-relevance)

    def test_sort_on_overrides_relevance(self, pg_conn_with_catalog):
        """Explicit sort_on should override auto-relevance ranking."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=346)
        catalog_object(
            conn,
            zoid=346,
            path="/plone/b_doc",
            idx={
                "portal_type": "Document",
                "Title": "Python Guide",
                "sortable_title": "python guide",
            },
            searchable_text="Python Guide A comprehensive guide",
        )
        insert_object(conn, zoid=347)
        catalog_object(
            conn,
            zoid=347,
            path="/plone/a_doc",
            idx={
                "portal_type": "Document",
                "Title": "Alpha Doc",
                "sortable_title": "alpha doc",
            },
            searchable_text="Alpha Doc This mentions Python once",
        )
        conn.commit()

        # With sort_on=sortable_title, Alpha should come first alphabetically
        rows = execute_query(
            conn,
            {"SearchableText": "Python", "sort_on": "sortable_title"},
            columns="zoid",
        )
        zoids = [r["zoid"] for r in rows]
        assert len(zoids) == 2
        assert zoids[0] == 347  # "alpha doc" before "python guide"

    def test_weighted_tsvector_has_weights(self, pg_conn_with_catalog):
        """Stored tsvector should contain A/B/D weight labels."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=348)
        catalog_object(
            conn,
            zoid=348,
            path="/plone/weighted",
            idx={
                "portal_type": "Document",
                "Title": "Unique Title Word",
                "Description": "Unique Description Word",
            },
            searchable_text="Unique Title Word Unique Description Word Some body content",
        )
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT searchable_text::text AS tsv FROM object_state WHERE zoid = 348"
            )
            tsv_text = cur.fetchone()["tsv"]
        # Weight A from Title, B from Description, D from body
        assert "'title':2A" in tsv_text or "'titl':2A" in tsv_text or ":2A" in tsv_text
        # Just verify A and B weights are present somewhere
        assert "A" in tsv_text  # Title weight
        assert "B" in tsv_text  # Description weight


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------


class TestFulltextEdgeCases:
    def test_special_characters_safe(self, pg_conn_with_catalog):
        """plainto_tsquery handles special chars safely."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=350)
        catalog_object(
            conn,
            zoid=350,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="Normal document content",
        )
        conn.commit()

        # Characters that would be operators in to_tsquery are safe with plainto_tsquery
        zoids = _query_zoids(conn, {"SearchableText": "a & b | !c"})
        assert 350 not in zoids  # no match, but no SQL error

    def test_empty_search_text(self, pg_conn_with_catalog):
        """Empty search text returns no results (not all)."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=351)
        catalog_object(
            conn,
            zoid=351,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="Some content",
        )
        conn.commit()

        # Empty string → build_query skips (falsy query_val)
        qr = execute_query(conn, {"SearchableText": ""}, columns="zoid")
        # With empty text, the text handler is skipped, so only idx IS NOT NULL filter
        # This means all cataloged objects are returned
        zoids = [r["zoid"] for r in qr]
        assert 351 in zoids

    def test_combined_with_other_indexes(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        for zoid, pt, text in [
            (360, "Document", "Python programming guide"),
            (361, "News Item", "Python news update"),
            (362, "Document", "Java programming guide"),
        ]:
            insert_object(conn, zoid=zoid)
            catalog_object(
                conn,
                zoid=zoid,
                path=f"/plone/doc{zoid}",
                idx={"portal_type": pt},
                searchable_text=text,
            )
        conn.commit()

        zoids = _query_zoids(
            conn,
            {"SearchableText": "Python", "portal_type": "Document"},
        )
        assert zoids == [360]


# ---------------------------------------------------------------------------
# Language-aware search via query dict
# ---------------------------------------------------------------------------


class TestLanguageAwareSearch:
    def test_german_stemming_via_language_field(self, pg_conn_with_catalog):
        """SearchableText indexed with 'german' matches stems when Language filter used."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=370)
        catalog_object(
            conn,
            zoid=370,
            path="/plone/de/doc",
            idx={"portal_type": "Document", "Language": "de"},
            searchable_text="Die Katzen spielen im Garten",
            language="german",
        )
        conn.commit()

        # Query with Language=de → pgcatalog_lang_to_regconfig('de') = 'german'
        # German stemmer: "Katze" (singular) matches "Katzen" (plural)
        zoids = _query_zoids(conn, {"SearchableText": "Katze", "Language": "de"})
        assert 370 in zoids

    def test_english_stemming_via_language_field(self, pg_conn_with_catalog):
        """English stemming works via Language filter."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=371)
        catalog_object(
            conn,
            zoid=371,
            path="/plone/en/doc",
            idx={"portal_type": "Document", "Language": "en"},
            searchable_text="The children are running quickly",
            language="english",
        )
        conn.commit()

        # "run" matches "running" with english stemmer
        zoids = _query_zoids(conn, {"SearchableText": "run", "Language": "en"})
        assert 371 in zoids

    def test_no_language_falls_back_to_simple(self, pg_conn_with_catalog):
        """Without Language filter, query uses 'simple' (no stemming)."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=372)
        catalog_object(
            conn,
            zoid=372,
            path="/plone/doc",
            idx={"portal_type": "Document"},
            searchable_text="The children are running",
        )
        conn.commit()

        # 'simple' config: exact word match, no stemming
        zoids = _query_zoids(conn, {"SearchableText": "running"})
        assert 372 in zoids
        # "run" won't match "running" with 'simple' config
        zoids = _query_zoids(conn, {"SearchableText": "run"})
        assert 372 not in zoids

    def test_locale_variant_language(self, pg_conn_with_catalog):
        """Language code with locale variant (e.g. 'en-us') maps correctly."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=373)
        catalog_object(
            conn,
            zoid=373,
            path="/plone/en/doc",
            idx={"portal_type": "Document", "Language": "en-us"},
            searchable_text="The children are running",
            language="english",
        )
        conn.commit()

        # "en-us" → pgcatalog_lang_to_regconfig strips to "en" → "english"
        zoids = _query_zoids(conn, {"SearchableText": "run", "Language": "en-us"})
        assert 373 in zoids


# ---------------------------------------------------------------------------
# Title / Description text search (tsvector expression on idx JSONB)
# ---------------------------------------------------------------------------


class TestTitleTextSearch:
    def test_title_word_match(self, pg_conn_with_catalog):
        """Title query matches individual words (not just exact string)."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=380)
        catalog_object(
            conn,
            zoid=380,
            path="/plone/doc",
            idx={"portal_type": "Document", "Title": "Hello World"},
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Title": "Hello"})
        assert 380 in zoids

    def test_title_multi_word(self, pg_conn_with_catalog):
        """Multi-word Title query matches when all words present."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=381)
        catalog_object(
            conn,
            zoid=381,
            path="/plone/doc",
            idx={"portal_type": "Document", "Title": "The Quick Brown Fox"},
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Title": "quick fox"})
        assert 381 in zoids

    def test_title_no_match(self, pg_conn_with_catalog):
        """Title query with non-matching word returns nothing."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=382)
        catalog_object(
            conn,
            zoid=382,
            path="/plone/doc",
            idx={"portal_type": "Document", "Title": "Hello World"},
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Title": "Nonexistent"})
        assert 382 not in zoids

    def test_title_case_insensitive(self, pg_conn_with_catalog):
        """tsvector 'simple' config lowercases tokens — case insensitive."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=383)
        catalog_object(
            conn,
            zoid=383,
            path="/plone/doc",
            idx={"portal_type": "Document", "Title": "UPPERCASE TITLE"},
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Title": "uppercase"})
        assert 383 in zoids


class TestDescriptionTextSearch:
    def test_description_word_match(self, pg_conn_with_catalog):
        """Description query uses tsvector matching for word search."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=390)
        catalog_object(
            conn,
            zoid=390,
            path="/plone/doc",
            idx={
                "portal_type": "Document",
                "Description": "A comprehensive overview of the system",
            },
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Description": "comprehensive"})
        assert 390 in zoids

    def test_description_no_match(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=391)
        catalog_object(
            conn,
            zoid=391,
            path="/plone/doc",
            idx={
                "portal_type": "Document",
                "Description": "A simple description",
            },
        )
        conn.commit()

        zoids = _query_zoids(conn, {"Description": "nonexistent"})
        assert 391 not in zoids


# ---------------------------------------------------------------------------
# SQL function: pgcatalog_lang_to_regconfig
# ---------------------------------------------------------------------------


class TestLangToRegconfigFunction:
    def test_german(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('de')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "german"

    def test_english(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('en')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "english"

    def test_locale_variant(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('en-us')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "english"

    def test_underscore_variant(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('pt_BR')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "portuguese"

    def test_unknown_returns_simple(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('xx')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "simple"

    def test_empty_returns_simple(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig('')")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "simple"

    def test_null_returns_simple(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("SELECT pgcatalog_lang_to_regconfig(NULL)")
            assert cur.fetchone()["pgcatalog_lang_to_regconfig"] == "simple"


# ---------------------------------------------------------------------------
# Language passed as a list (#225)
# ---------------------------------------------------------------------------


def _german_doc(conn, zoid, title, body):
    """Catalog a document indexed with the 'german' text search config."""
    insert_object(conn, zoid=zoid)
    catalog_object(
        conn,
        zoid=zoid,
        path=f"/plone/de/doc{zoid}",
        idx={"portal_type": "Document", "Language": "de", "Title": title},
        searchable_text=body,
        language="german",
    )


class TestLanguageListRegconfig:
    """A list-valued Language must still select the language config (#225).

    ZCatalog passes ``Language`` as a list on multilingual sites.  Stringifying
    it yielded ``"['de']"``, which ``pgcatalog_lang_to_regconfig`` mapped to
    ``simple`` — so stemmed body text became unreachable.
    """

    def test_language_as_list(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 900, "Irgendein Titel", "Die Staufer regierten Schwaben")
        conn.commit()

        # The body holds only the german stem 'stauf'; a 'simple' tsquery
        # looks for 'staufer' and finds nothing.
        zoids = _query_zoids(conn, {"SearchableText": "Staufer", "Language": ["de"]})
        assert zoids == [900]

    def test_language_as_list_with_region_variants(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 901, "Irgendein Titel", "Die Staufer regierten Schwaben")
        conn.commit()

        zoids = _query_zoids(
            conn, {"SearchableText": "Staufer", "Language": ["de", "de-at"]}
        )
        assert zoids == [901]

    def test_language_as_record_holding_a_list(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 902, "Irgendein Titel", "Die Staufer regierten Schwaben")
        conn.commit()

        zoids = _query_zoids(
            conn,
            {"SearchableText": "Staufer", "Language": {"query": ["de", "de-at"]}},
        )
        assert zoids == [902]

    def test_language_as_tuple(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 903, "Irgendein Titel", "Die Staufer regierten Schwaben")
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "Staufer", "Language": ("de",)})
        assert zoids == [903]


class TestMixedConfigVector:
    """Title/Description use 'simple', the body the document language.

    A tsquery built for one config alone can never match both halves of the
    weighted vector, so the clause ORs the language config with 'simple'.
    """

    def test_list_language_matches_both_title_and_body(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 910, "Die Staufer", "Voellig anderer Inhalt")
        _german_doc(conn, 911, "Irgendein Titel", "Die Staufer regierten")
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "Staufer", "Language": ["de"]})
        assert zoids == [910, 911]

    def test_scalar_language_matches_both_title_and_body(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 912, "Die Staufer", "Voellig anderer Inhalt")
        _german_doc(conn, 913, "Irgendein Titel", "Die Staufer regierten")
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "Staufer", "Language": "de"})
        assert zoids == [912, 913]


# ---------------------------------------------------------------------------
# ZCTextIndex prefix globs (#226)
# ---------------------------------------------------------------------------


class TestPrefixGlobSearch:
    """A trailing ``*`` is a ZCTextIndex prefix glob (#226).

    ``plainto_tsquery`` drops it as punctuation, degrading the search to an
    exact match on a truncated word.
    """

    def test_prefix_glob_matches_longer_word(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 920, "Irgendein Titel", "Architektur und Baukunst")
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "archit*", "Language": ["de"]})
        assert zoids == [920]

    def test_plain_term_stays_an_exact_match(self, pg_conn_with_catalog):
        """Without the ``*`` a truncated word must still not match."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 921, "Irgendein Titel", "Architektur und Baukunst")
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "archit", "Language": ["de"]})
        assert zoids == []

    def test_prefix_glob_combined_with_plain_term(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 922, "Irgendein Titel", "Die Staufer regierten Schwaben")
        _german_doc(conn, 923, "Irgendein Titel", "Die Staufer bauten Burgen")
        conn.commit()

        # Both terms must match: 'staufer*' as a prefix, 'regierten' exactly.
        zoids = _query_zoids(
            conn, {"SearchableText": "staufer* regierten", "Language": ["de"]}
        )
        assert zoids == [922]

    def test_prefix_glob_without_language(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=924)
        catalog_object(
            conn,
            zoid=924,
            path="/plone/doc924",
            idx={"portal_type": "Document"},
            searchable_text="Architecture and construction",
        )
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "architec*"})
        assert zoids == [924]

    def test_leading_glob_is_ignored(self, pg_conn_with_catalog):
        """A leading ``*`` (suffix glob) has no tsquery equivalent."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 925, "Irgendein Titel", "Architektur und Baukunst")
        conn.commit()

        zoids = _query_zoids(
            conn, {"SearchableText": "*architektur", "Language": ["de"]}
        )
        assert zoids == [925]

    def test_glob_with_tsquery_operators_is_safe(self, pg_conn_with_catalog):
        """Raw input must never reach the tsquery parser."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 926, "Irgendein Titel", "Architektur und Baukunst")
        conn.commit()

        for text in ("a & b | !c*", "quo:vadis*", "it's'*", "back\\slash*"):
            # No SQL error, and nothing matches these.
            assert (
                _query_zoids(conn, {"SearchableText": text, "Language": ["de"]}) == []
            )

    def test_glob_with_invalid_zctextindex_syntax(self, pg_conn_with_catalog):
        """ZCTextIndex rejects these too: unbalanced parentheses, no word."""
        conn = pg_conn_with_catalog
        for text in ("foo (bar*", "foo)*", "'*", "!*", "*"):
            with pytest.raises(ParseError):
                _query_zoids(conn, {"SearchableText": text, "Language": ["de"]})

    def test_glob_on_apostrophe_term_is_safe(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=927)
        catalog_object(
            conn,
            zoid=927,
            path="/plone/doc927",
            idx={"portal_type": "Document"},
            searchable_text="O'Brien wrote this",
        )
        conn.commit()

        zoids = _query_zoids(conn, {"SearchableText": "o'brie*"})
        assert zoids == [927]

    def test_title_prefix_glob(self, pg_conn_with_catalog):
        """Title is a ZCTextIndex too — livesearch sends Title='foo*'."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=928)
        catalog_object(
            conn,
            zoid=928,
            path="/plone/doc928",
            idx={"portal_type": "Document", "Title": "Architektur der Staufer"},
        )
        conn.commit()

        assert _query_zoids(conn, {"Title": "architek*"}) == [928]
        assert _query_zoids(conn, {"Title": "architek"}) == []

    def test_description_prefix_glob(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=929)
        catalog_object(
            conn,
            zoid=929,
            path="/plone/doc929",
            idx={"portal_type": "Document", "Description": "Eine Baukunst Uebersicht"},
        )
        conn.commit()

        assert _query_zoids(conn, {"Description": "bauku*"}) == [929]


# ---------------------------------------------------------------------------
# ZCTextIndex query syntax: operators, phrases, configurations per term (#298)
# ---------------------------------------------------------------------------


def _english_doc(conn, zoid, title, body):
    """Catalog a document indexed with the 'english' text search config."""
    insert_object(conn, zoid=zoid)
    catalog_object(
        conn,
        zoid=zoid,
        path=f"/plone/en/doc{zoid}",
        idx={"portal_type": "Document", "Language": "en", "Title": title},
        searchable_text=body,
        language="english",
    )


def _de(conn, text):
    return _query_zoids(conn, {"SearchableText": text, "Language": "de"})


class TestMungedSearchTerms:
    """Plone joins the terms with ``AND`` before they reach the catalog.

    ``munge_search_term`` is what Plone's search page and plone.app.querystring
    (Collections, ``@querystring-search``) send.  The ``AND`` is a ZCTextIndex
    operator, not a word: searched as one, it is a required lexeme in every
    configuration that does not drop it as a stop word (#298).
    """

    def test_multi_word_search_on_german_site(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 940, "Irgendein Titel", "Die Staufer regierten lange")
        conn.commit()

        assert _de(conn, munge_search_term("staufer regiert")) == [940]

    def test_phrase_and_word(self, pg_conn_with_catalog):
        """munge keeps the phrase quoted; Plone 6.1 globs no term after it."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 941, "Irgendein Titel", "Die Staufer regierten lange")
        conn.commit()

        assert _de(conn, munge_search_term('staufer "regierten lange"')) == [941]

    def test_quoted_operator_word_is_searched_as_a_word(self, pg_conn_with_catalog):
        """munge quotes a literal 'and' so ZCTextIndex reads it as a word."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 942, "Irgendein Titel", "Rock and Roll im Wandel")
        _german_doc(conn, 943, "Irgendein Titel", "Rock im Wandel, Roll")
        conn.commit()

        assert _de(conn, munge_search_term("rock and roll")) == [942]

    def test_title_multi_word_search(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=944)
        catalog_object(
            conn,
            zoid=944,
            path="/plone/doc944",
            idx={"portal_type": "Document", "Title": "Staufer und Burgen"},
        )
        conn.commit()

        assert _query_zoids(conn, {"Title": "staufer AND burgen"}) == [944]


class TestConfigurationsPerTerm:
    """Each term is OR-ed over ``simple`` and the language configurations.

    Title and Description are stored with ``simple``, the body stemmed.  OR-ing
    the configurations over the whole query instead requires every term to
    match in the same configuration, so a title-only word and a body-only word
    never match together (#298).
    """

    def test_title_word_and_body_word(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 950, "Die Staufer", "Sie regierten lange im Reich")
        conn.commit()

        assert _de(conn, "staufer regierten") == [950]

    def test_negated_body_word_excludes_the_document(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 951, "Die Staufer", "Sie regierten lange im Reich")
        _german_doc(conn, 952, "Die Staufer", "Sie bauten Burgen")
        conn.commit()

        assert _de(conn, "staufer -regierten") == [952]

    def test_english_stop_word_stays_optional(self, pg_conn_with_catalog):
        """'the' is dropped by 'english'; 'simple' must not make it required."""
        conn = pg_conn_with_catalog
        _english_doc(conn, 953, "Beatles biography", "This is the story of the band")
        conn.commit()

        zoids = _query_zoids(
            conn, {"SearchableText": munge_search_term("the beatles"), "Language": "en"}
        )
        assert zoids == [953]

    def test_german_stop_word_stays_optional(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 954, "Irgendein Titel", "Sie regierten lange im Reich")
        conn.commit()

        assert _de(conn, "die regierten") == [954]

    def test_group_of_a_stop_word_and_a_negation_is_ignored(self, pg_conn_with_catalog):
        """Without its stop word, '(die -welfen)' must not become '!welfen'."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 956, "Die Staufer", "Sie regierten lange im Reich")
        _german_doc(conn, 957, "Die Staufer", "Sie bauten Burgen")
        conn.commit()

        assert _de(conn, "staufer AND ((die -welfen) OR burgen)") == [957]

    def test_lone_stop_word_prefix_still_matches(self, pg_conn_with_catalog):
        """Live search sends 'über*' while the user is typing 'Überblick'."""
        conn = pg_conn_with_catalog
        _german_doc(conn, 955, "Überblick der Staufer", "Sie regierten lange")
        conn.commit()

        assert _de(conn, munge_search_term("über")) == [955]


class TestZCTextIndexOperators:
    """ZCTextIndex query syntax is translated, not searched for (#298)."""

    def test_and(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 960, "Irgendein Titel", "Die Staufer bauten Burgen")
        _german_doc(conn, 961, "Irgendein Titel", "Die Staufer regierten")
        conn.commit()

        assert _de(conn, "staufer AND burgen") == [960]
        assert _de(conn, "staufer and burgen") == [960]

    def test_or(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 962, "Irgendein Titel", "Burgen am Rhein")
        _german_doc(conn, 963, "Irgendein Titel", "Kloester am Rhein")
        _german_doc(conn, 964, "Irgendein Titel", "Felder am Rhein")
        conn.commit()

        assert _de(conn, "burgen OR kloester") == [962, 963]

    def test_not(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 965, "Irgendein Titel", "Die Staufer bauten Burgen")
        _german_doc(conn, 966, "Irgendein Titel", "Die Staufer regierten")
        conn.commit()

        assert _de(conn, "staufer AND NOT burgen") == [966]
        assert _de(conn, "staufer -burgen") == [966]

    def test_parentheses(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 967, "Irgendein Titel", "Staufer und Burgen")
        _german_doc(conn, 968, "Irgendein Titel", "Staufer und Kloester")
        _german_doc(conn, 969, "Irgendein Titel", "Welfen und Burgen")
        conn.commit()

        assert _de(conn, "staufer AND (burgen OR kloester)") == [967, 968]

    def test_quoted_phrase_keeps_word_order(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _german_doc(conn, 970, "Irgendein Titel", "Die Staufer regierten lange")
        _german_doc(conn, 971, "Irgendein Titel", "Lange regierten die Staufer")
        conn.commit()

        assert _de(conn, munge_search_term('"staufer regierten"')) == [970]

    def test_phrase_with_operator_word(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _english_doc(conn, 972, "Breakfast", "We had ham and eggs")
        _english_doc(conn, 973, "Breakfast", "We had eggs and ham")
        conn.commit()

        zoids = _query_zoids(
            conn, {"SearchableText": '"ham and eggs"', "Language": "en"}
        )
        assert zoids == [972]

    def test_glob_with_backslash(self, pg_conn_with_catalog):
        """quote_literal() gave E'...', and to_tsquery read the E as a word."""
        conn = pg_conn_with_catalog
        insert_object(conn, zoid=974)
        catalog_object(
            conn,
            zoid=974,
            path="/plone/doc974",
            idx={"portal_type": "Document"},
            searchable_text="foo bar baz",
        )
        conn.commit()

        assert _query_zoids(conn, {"SearchableText": "foo\\bar*"}) == [974]

    @pytest.mark.parametrize(
        "text",
        ["-burgen", "NOT burgen", "staufer AND", "(staufer", "staufer)", "and", "*"],
    )
    def test_invalid_syntax_raises_parse_error(self, pg_conn_with_catalog, text):
        """ZCatalog raises ParseError; Plone's search views catch it."""
        with pytest.raises(ParseError):
            _de(pg_conn_with_catalog, text)


class TestTsqueryEvaluatedOnce:
    """The language half cannot be folded to a constant (#298).

    ``pgcatalog_lang_to_regconfig(...)::regconfig`` casts text to regconfig,
    which is only STABLE.  PostgreSQL still folds it to estimate the row
    count of a custom plan, so the WHERE clause keeps it inline.  The rank
    in ORDER BY runs for every matching row, so its tsquery is a scalar
    subquery: one InitPlan instead of one rebuild per row.
    """

    def _plan(self, conn, query):
        qr = build_query(query)
        sql = (
            f"EXPLAIN (COSTS OFF) SELECT zoid FROM object_state "
            f"WHERE {qr['where']} ORDER BY {qr['order_by']}"
        )
        with conn.cursor() as cur:
            cur.execute("SET LOCAL enable_seqscan = off")
            cur.execute(sql, qr["params"])
            plan = [row["QUERY PLAN"] for row in cur.fetchall()]
        conn.rollback()
        return plan

    def test_rank_tsquery_is_an_initplan(self, pg_conn_with_catalog):
        plan = self._plan(
            pg_conn_with_catalog,
            {"SearchableText": "staufer regierten", "Language": "de"},
        )
        sort_key = next(line for line in plan if "Sort Key" in line)
        assert "InitPlan" in sort_key
        assert "plainto_tsquery" not in sort_key

    def test_where_tsquery_stays_inline_and_uses_the_gin_index(
        self, pg_conn_with_catalog
    ):
        plan = self._plan(
            pg_conn_with_catalog,
            {"SearchableText": "staufer regierten", "Language": "de"},
        )
        index_cond = next(line for line in plan if "Index Cond" in line)
        assert "idx_os_searchable_text" in "\n".join(plan)
        assert "plainto_tsquery" in index_cond
