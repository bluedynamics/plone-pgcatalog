"""Words joined by a slash are found by their parts (#308).

PostgreSQL's text search parser classifies ``word/word`` as one ``file``
token and stores it as a single lexeme.  ``pgcatalog_normalize_search_text()``
replaces a slash between two word characters with a space before the parser
sees the text, at index time and at query time.
"""

from plone.pgcatalog.backends import _WEIGHTED_TSVECTOR_EXPR
from plone.pgcatalog.backends import BM25Backend
from plone.pgcatalog.columns import get_registry
from plone.pgcatalog.columns import IndexType
from plone.pgcatalog.indexing import _WEIGHTED_TSVECTOR
from plone.pgcatalog.indexing import catalog_object
from plone.pgcatalog.query import build_query
from plone.pgcatalog.schema import CATALOG_SEARCH_TEXT_FUNCTION
from plone.pgcatalog.schema import TSVECTOR_MERGE_FUNCTION
from tests.conftest import insert_object
from tests.conftest import query_zoids as _query_zoids


def _doc(
    conn,
    zoid,
    *,
    title=None,
    description=None,
    body=None,
    language="simple",
    idx=None,
):
    insert_object(conn, zoid=zoid)
    idx = dict(idx or {})
    idx.setdefault("portal_type", "Document")
    if title is not None:
        idx["Title"] = title
    if description is not None:
        idx["Description"] = description
    catalog_object(
        conn,
        zoid=zoid,
        path=f"/plone/doc{zoid}",
        idx=idx,
        searchable_text=body,
        language=language,
    )
    conn.commit()


class TestNormalizeSearchTextFunction:
    def test_issue_example(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        row = conn.execute(
            "SELECT pgcatalog_normalize_search_text(%s) AS t",
            (
                "Reisepass/Personalausweis und/oder km/h 2026/27 "
                "https://example.org/de/seite",
            ),
        ).fetchone()
        assert row["t"] == (
            "Reisepass Personalausweis und oder km h 2026 27 "
            "https://example.org de seite"
        )

    def test_leading_slash_and_spaces_stay(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        row = conn.execute(
            "SELECT pgcatalog_normalize_search_text(%s) AS t",
            ("/usr / usr/ und a//b",),
        ).fetchone()
        assert row["t"] == "/usr / usr/ und a//b"

    def test_unicode_words(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        row = conn.execute(
            "SELECT pgcatalog_normalize_search_text(%s) AS t",
            ("München/Bayern Straße/Gasse",),
        ).fetchone()
        assert row["t"] == "München Bayern Straße Gasse"

    def test_null_and_empty(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        row = conn.execute(
            "SELECT pgcatalog_normalize_search_text(NULL) AS n, "
            "pgcatalog_normalize_search_text('') AS e"
        ).fetchone()
        assert row["n"] is None
        assert row["e"] == ""

    def test_immutable_and_parallel_safe(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        row = conn.execute(
            "SELECT provolatile, proparallel FROM pg_proc "
            "WHERE proname = 'pgcatalog_normalize_search_text'"
        ).fetchone()
        assert row["provolatile"] == "i"
        assert row["proparallel"] == "s"


class TestSlashIndexing:
    def test_body_words_found_by_parts(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            500,
            body="Reisepass/Personalausweis mitbringen",
            language="german",
            idx={"Language": "de"},
        )

        for term in (
            "Reisepass",
            "Personalausweis",
            "Reisepass/Personalausweis",
        ):
            assert _query_zoids(conn, {"SearchableText": term, "Language": "de"}) == [
                500
            ], term

    def test_german_stemming_of_slash_words(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            501,
            body="Katzen/Hunde",
            language="german",
            idx={"Language": "de"},
        )

        assert _query_zoids(conn, {"SearchableText": "Katze", "Language": "de"}) == [
            501
        ]
        assert _query_zoids(conn, {"SearchableText": "Hund", "Language": "de"}) == [501]

    def test_title_and_description_words_found_by_parts(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            502,
            title="Reisepass/Personalausweis",
            description="Bozen/Bolzano",
            body="body text",
        )

        assert _query_zoids(conn, {"SearchableText": "Personalausweis"}) == [502]
        assert _query_zoids(conn, {"SearchableText": "Bolzano"}) == [502]
        assert _query_zoids(conn, {"SearchableText": "Reisepass/Personalausweis"}) == [
            502
        ]

        row = conn.execute(
            "SELECT ts_filter(searchable_text, '{a}')::text AS a, "
            "ts_filter(searchable_text, '{b}')::text AS b, "
            "searchable_text::text AS all FROM object_state WHERE zoid = 502"
        ).fetchone()
        assert "'reisepass'" in row["a"]
        assert "'personalausweis'" in row["a"]
        assert "'bozen'" in row["b"]
        assert "'bolzano'" in row["b"]
        assert "/" not in row["all"]

    def test_url_and_leading_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            503,
            body="Siehe https://example.org/de/seite und /usr",
        )

        # The host name stays a token and path segments are searchable.
        assert _query_zoids(conn, {"SearchableText": "example.org"}) == [503]
        assert _query_zoids(conn, {"SearchableText": "seite"}) == [503]
        assert _query_zoids(
            conn, {"SearchableText": "https://example.org/de/seite"}
        ) == [503]
        # A leading slash is not a word separator.
        assert _query_zoids(conn, {"SearchableText": "/usr"}) == [503]


class TestSlashQuerySyntax:
    def test_typed_slash_matches(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(conn, 510, body="Reisepass/Personalausweis mitbringen")

        assert _query_zoids(conn, {"SearchableText": "Reisepass/Personalausweis"}) == [
            510
        ]

    def test_quoted_phrase_with_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(conn, 511, body="Reisepass/Personalausweis mitbringen")

        assert _query_zoids(
            conn, {"SearchableText": '"Reisepass/Personalausweis"'}
        ) == [511]
        assert _query_zoids(
            conn, {"SearchableText": '"Personalausweis mitbringen"'}
        ) == [511]
        assert (
            _query_zoids(
                conn,
                {"SearchableText": '"mitbringen Reisepass/Personalausweis"'},
            )
            == []
        )

    def test_prefix_glob_with_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(conn, 512, body="Reisepass/Personalausweis mitbringen")

        assert _query_zoids(conn, {"SearchableText": "Reisepass/Personal*"}) == [512]


class TestSlashTitleDescriptionQueries:
    def test_title_and_description_parts_and_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            520,
            title="Reisepass/Personalausweis",
            description="Bozen/Bolzano",
            body="body text",
        )

        for query in (
            {"Title": "Personalausweis"},
            {"Title": "Reisepass/Personalausweis"},
            {"Title": "Reisepass AND Personalausweis"},
            {"Description": "Bolzano"},
            {"Description": "Bozen/Bolzano"},
        ):
            assert _query_zoids(conn, query) == [520], query

    def test_title_prefix_with_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _doc(
            conn,
            521,
            title="Reisepass/Personalausweis",
            body="body text",
        )

        assert _query_zoids(conn, {"Title": "Reisepass/Pers*"}) == [521]

    def test_title_query_uses_gin_expression_index(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        qr = build_query({"Title": "Reisepass/Personalausweis"})
        with conn.cursor() as cur:
            cur.execute("SET LOCAL enable_seqscan = off")
            cur.execute(
                f"EXPLAIN (COSTS OFF) SELECT zoid FROM object_state "
                f"WHERE {qr['where']}",
                qr["params"],
            )
            plan = "\n".join(row["QUERY PLAN"] for row in cur.fetchall())
        conn.rollback()
        assert "idx_os_cat_title_tsv" in plan

    def test_addon_text_index_uses_normalizer(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        registry = get_registry()
        registry.register("zz_slash_field", IndexType.TEXT, "zz_slash_field")
        try:
            _doc(conn, 522, idx={"zz_slash_field": "Alpha/Beta"})

            assert _query_zoids(conn, {"zz_slash_field": "Beta"}) == [522]
            assert _query_zoids(conn, {"zz_slash_field": "Alpha/Beta"}) == [522]
        finally:
            registry._indexes.pop("zz_slash_field", None)


class TestSlashExtractedText:
    def test_merge_splits_slash(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        conn.execute(TSVECTOR_MERGE_FUNCTION)
        conn.commit()
        _doc(
            conn,
            530,
            body="Dokument",
            language="german",
            idx={"Language": "de"},
        )

        conn.execute(
            "SELECT pgcatalog_merge_extracted_text(%s, %s)",
            (530, "Reisepass/Personalausweis"),
        )
        conn.commit()

        assert _query_zoids(
            conn, {"SearchableText": "Personalausweis", "Language": "de"}
        ) == [530]
        row = conn.execute(
            "SELECT ts_filter(searchable_text, '{c}')::text AS c "
            "FROM object_state WHERE zoid = 530"
        ).fetchone()
        assert "'reisepass'" in row["c"]
        assert "'personalausweis'" in row["c"]


class TestSlashSqlTemplates:
    def test_tsvector_templates_normalize_all_three_sources(self):
        assert _WEIGHTED_TSVECTOR.count("pgcatalog_normalize_search_text") == 3
        assert _WEIGHTED_TSVECTOR_EXPR.count("pgcatalog_normalize_search_text") == 3
        assert "pgcatalog_normalize_search_text" in CATALOG_SEARCH_TEXT_FUNCTION
        assert (
            "pgcatalog_normalize_search_text(COALESCE(p_text, ''))"
            in TSVECTOR_MERGE_FUNCTION
        )
        bm25_sql = BM25Backend(languages=[]).get_extraction_update_sql()
        assert "pgcatalog_normalize_search_text(COALESCE(p_text, ''))" in bm25_sql

    def test_build_tsquery_normalizes_terms(self):
        qr = build_query({"SearchableText": "Reisepass/Personalausweis"})
        assert "pgcatalog_normalize_search_text(%(p_term_1)s)" in qr["where"]
        assert qr["params"]["p_term_1"] == "Reisepass/Personalausweis"

    def test_title_query_normalizes_field_expression(self):
        qr = build_query({"Title": "Reisepass/Personalausweis"})
        assert (
            "pgcatalog_normalize_search_text(COALESCE(idx->>'Title', ''))"
            in qr["where"]
        )
        assert "pgcatalog_normalize_search_text(%(p_term_1)s)" in qr["where"]
