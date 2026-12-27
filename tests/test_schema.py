"""Tests for plone.pgcatalog schema extension on object_state."""

from plone.pgcatalog.schema import EXPECTED_COLUMNS
from plone.pgcatalog.schema import EXPECTED_INDEXES
from plone.pgcatalog.schema import EXPECTED_STATISTICS
from plone.pgcatalog.schema import install_catalog_schema


class TestSchemaInstallation:
    """Test that ALTER TABLE DDL installs correctly on object_state."""

    def test_columns_created(self, pg_conn_with_catalog):
        """All catalog columns exist with correct types after install."""
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_name = 'object_state'
                  AND column_name = ANY(%(cols)s)
                ORDER BY column_name
                """,
                {"cols": list(EXPECTED_COLUMNS.keys())},
            )
            rows = cur.fetchall()

        found = {row["column_name"]: row["data_type"] for row in rows}
        for col_name, col_type in EXPECTED_COLUMNS.items():
            assert col_name in found, f"Column {col_name} not found"
            assert found[col_name] == col_type, (
                f"Column {col_name}: expected {col_type}, got {found[col_name]}"
            )

    def test_indexes_created(self, pg_conn_with_catalog):
        """All catalog indexes exist after install."""
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE tablename = 'object_state'
                  AND indexname = ANY(%(idxs)s)
                """,
                {"idxs": EXPECTED_INDEXES},
            )
            rows = cur.fetchall()

        found = {row["indexname"] for row in rows}
        for idx_name in EXPECTED_INDEXES:
            assert idx_name in found, f"Index {idx_name} not found"

    def test_statistics_created(self, pg_conn_with_catalog):
        """All extended statistics objects exist after install.

        Multivariate statistics on JSONB-expression pairs let the
        planner estimate joint selectivity correctly so it picks
        Bitmap-AND with GIN indexes instead of falling back to a
        composite-index scan + heap filter.  Regression guard for #122.
        """
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT stxname
                FROM pg_statistic_ext
                WHERE stxrelid = 'object_state'::regclass
                """
            )
            found = {row["stxname"] for row in cur.fetchall()}

        for stat_name in EXPECTED_STATISTICS:
            assert stat_name in found, f"Statistics {stat_name} not found"

    def test_object_provides_statistics_target_bumped(self, pg_conn_with_catalog):
        """object_provides carries a raised statistics target (#133).

        Rare/mid-frequency marker interfaces sit below the default
        array-element MCE floor, so the planner underestimates their
        selectivity and flips to plans that heap-scan hundreds of
        thousands of rows.  A higher per-column statistics target
        doubles the MCV/MCE list and stabilises those plans.
        """
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                "SELECT attstattarget FROM pg_attribute "
                "WHERE attrelid = 'object_state'::regclass "
                "  AND attname = 'object_provides'"
            )
            row = cur.fetchone()
        assert row is not None
        assert row["attstattarget"] == 2000

    def test_legacy_events_upcoming_index_self_heals(self, pg_conn_with_catalog):
        """#131: the project-specific idx_os_cat_events_upcoming is removed
        and self-heals (DROP) on existing installs that still have it."""
        conn = pg_conn_with_catalog
        # Simulate a legacy install that still carries the old index.
        with conn.cursor() as cur:
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_os_cat_events_upcoming "
                "ON object_state (pgcatalog_to_timestamptz(idx->>'end') DESC) "
                "WHERE idx IS NOT NULL "
                "  AND (idx->>'portal_type') = 'Event' "
                "  AND (idx->>'show_in_sidecalendar')::boolean = true"
            )
        conn.commit()

        # Re-running the schema must drop it.
        install_catalog_schema(conn)
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_indexes "
                "WHERE indexname = 'idx_os_cat_events_upcoming'"
            )
            assert cur.fetchone() is None
        assert "idx_os_cat_events_upcoming" not in EXPECTED_INDEXES

    def test_text_tsv_indexes_use_slash_normalizer(self, pg_conn_with_catalog):
        """Title/Description GIN indexes normalize word/word (#308)."""
        conn = pg_conn_with_catalog
        names = ["idx_os_cat_title_tsv", "idx_os_cat_description_tsv"]
        with conn.cursor() as cur:
            cur.execute(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE tablename = 'object_state' AND indexname = ANY(%(names)s)",
                {"names": names},
            )
            defs = {row["indexname"]: row["indexdef"] for row in cur.fetchall()}
        for name in names:
            assert name in defs
            assert "pgcatalog_normalize_search_text" in defs[name]
            assert "COALESCE" in defs[name]

    def test_old_text_tsv_index_expression_self_heals(self, pg_conn_with_catalog):
        """An index with the pre-#308 expression is replaced on install."""
        conn = pg_conn_with_catalog
        with conn.cursor() as cur:
            cur.execute("DROP INDEX IF EXISTS idx_os_cat_title_tsv")
            cur.execute(
                "CREATE INDEX idx_os_cat_title_tsv ON object_state "
                "USING gin (to_tsvector('simple'::regconfig, "
                "COALESCE(idx->>'Title', ''))) WHERE idx IS NOT NULL"
            )
        conn.commit()

        install_catalog_schema(conn)
        conn.commit()

        with conn.cursor() as cur:
            cur.execute(
                "SELECT indexdef FROM pg_indexes "
                "WHERE indexname = 'idx_os_cat_title_tsv'"
            )
            indexdef = cur.fetchone()["indexdef"]
        assert "pgcatalog_normalize_search_text" in indexdef

    def test_idempotent(self, pg_conn_with_catalog):
        """Running install_catalog_schema twice does not error."""
        # Already installed by the fixture — run again
        install_catalog_schema(pg_conn_with_catalog)
        pg_conn_with_catalog.commit()

        # Verify columns still correct
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'object_state'
                  AND column_name = ANY(%(cols)s)
                """,
                {"cols": list(EXPECTED_COLUMNS.keys())},
            )
            rows = cur.fetchall()

        assert len(rows) == len(EXPECTED_COLUMNS)

    def test_non_catalog_rows_unaffected(self, pg_conn_with_catalog):
        """Rows without catalog data have NULL in catalog columns."""
        with pg_conn_with_catalog.cursor() as cur:
            # Insert a base transaction + object (simulating zodb-pgjsonb)
            cur.execute("INSERT INTO transaction_log (tid) VALUES (1)")
            cur.execute(
                """
                INSERT INTO object_state
                    (zoid, tid, class_mod, class_name, state, state_size)
                VALUES (1, 1, 'myapp', 'Foo', '{"title": "hello"}'::jsonb, 42)
                """
            )
        pg_conn_with_catalog.commit()

        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                "SELECT path, parent_path, path_depth, idx, searchable_text "
                "FROM object_state WHERE zoid = 1"
            )
            row = cur.fetchone()

        assert row["path"] is None
        assert row["parent_path"] is None
        assert row["path_depth"] is None
        assert row["idx"] is None
        assert row["searchable_text"] is None

    def test_base_columns_preserved(self, pg_conn_with_catalog):
        """Original object_state columns still exist after catalog extension."""
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'object_state'
                ORDER BY ordinal_position
                """
            )
            rows = cur.fetchall()

        col_names = [row["column_name"] for row in rows]
        # Base columns from zodb-pgjsonb
        for base_col in [
            "zoid",
            "tid",
            "class_mod",
            "class_name",
            "state",
            "state_size",
            "refs",
        ]:
            assert base_col in col_names, f"Base column {base_col} missing"

    def test_catalog_columns_nullable(self, pg_conn_with_catalog):
        """Catalog columns allow NULL (non-cataloged objects)."""
        with pg_conn_with_catalog.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, is_nullable
                FROM information_schema.columns
                WHERE table_name = 'object_state'
                  AND column_name = ANY(%(cols)s)
                """,
                {"cols": list(EXPECTED_COLUMNS.keys())},
            )
            rows = cur.fetchall()

        for row in rows:
            assert row["is_nullable"] == "YES", (
                f"Column {row['column_name']} should be nullable"
            )
