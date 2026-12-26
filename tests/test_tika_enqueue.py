"""Tests for Tika extraction enqueue logic in CatalogStateProcessor."""

from datetime import datetime
from datetime import UTC
from plone.pgcatalog.processor import _should_extract
from plone.pgcatalog.processor import CatalogStateProcessor
from plone.pgcatalog.processor import TIKA_URL
from plone.pgcatalog.schema import TEXT_EXTRACTION_QUEUE
from psycopg.rows import dict_row
from tests.conftest import DSN
from tests.conftest import insert_object
from unittest import mock

import json
import psycopg.errors
import pytest


class TestMimeTypeFromIdx:
    """Test content_type extraction from idx.mime_type (#90).

    Pure unit tests — no PG or TIKA_URL needed.
    """

    def test_mime_type_from_idx(self):
        """MIME type is read from idx.mime_type for Tika enqueue."""
        from plone.pgcatalog.pending import set_pending

        proc = CatalogStateProcessor()
        proc._tika_candidates = []

        with mock.patch("plone.pgcatalog.processor.TIKA_URL", "http://tika:9998"):
            zoid = 600
            set_pending(
                zoid,
                {
                    "path": "/plone/test.pdf",
                    "idx": {"portal_type": "File", "mime_type": "application/pdf"},
                    "searchable_text": "",
                },
            )

            state = json.dumps({"file": {"_blob": {"@ref": "00000000000003e8"}}})
            proc.process(zoid, "plone.app.contenttypes.content", "File", state)

        assert len(proc._tika_candidates) == 1
        assert proc._tika_candidates[0]["content_type"] == "application/pdf"

    def test_no_mime_type_no_candidate(self):
        """No mime_type in idx → no Tika candidate (e.g. Document, no blob)."""
        from plone.pgcatalog.pending import set_pending

        proc = CatalogStateProcessor()
        proc._tika_candidates = []

        with mock.patch("plone.pgcatalog.processor.TIKA_URL", "http://tika:9998"):
            zoid = 601
            set_pending(
                zoid,
                {
                    "path": "/plone/page",
                    "idx": {"portal_type": "Document"},
                    "searchable_text": "text",
                },
            )

            state = json.dumps({"title": "A page"})
            proc.process(zoid, "plone.app.contenttypes.content", "Document", state)

        assert len(proc._tika_candidates) == 0

    def test_non_extractable_mime_type(self):
        """text/html mime_type → not extractable, no candidate."""
        from plone.pgcatalog.pending import set_pending

        proc = CatalogStateProcessor()
        proc._tika_candidates = []

        with mock.patch("plone.pgcatalog.processor.TIKA_URL", "http://tika:9998"):
            zoid = 602
            set_pending(
                zoid,
                {
                    "path": "/plone/page.html",
                    "idx": {"portal_type": "Document", "mime_type": "text/html"},
                    "searchable_text": "",
                },
            )

            state = json.dumps({"title": "HTML page"})
            proc.process(zoid, "plone.app.contenttypes.content", "Document", state)

        assert len(proc._tika_candidates) == 0


# Skip if no PG available
pytestmark = pytest.mark.skipif(not DSN, reason="No PostgreSQL DSN configured")


@pytest.fixture
def pg_conn_with_queue(pg_conn_with_catalog):
    """Database with catalog schema + extraction queue table."""
    conn = pg_conn_with_catalog
    # Drop and recreate to ensure clean state between tests
    conn.execute("DROP TABLE IF EXISTS text_extraction_queue, blob_state CASCADE")
    conn.commit()
    conn.execute(TEXT_EXTRACTION_QUEUE)
    conn.commit()
    conn.execute(
        "CREATE TABLE IF NOT EXISTS blob_state ("
        "  zoid BIGINT NOT NULL,"
        "  tid BIGINT NOT NULL,"
        "  blob_size BIGINT NOT NULL DEFAULT 0,"
        "  data BYTEA,"
        "  s3_key TEXT,"
        "  PRIMARY KEY (zoid, tid)"
        ")"
    )
    conn.commit()
    return conn


class TestShouldExtract:
    """Test content type filtering."""

    def test_pdf(self):
        assert _should_extract("application/pdf") is True

    def test_docx(self):
        assert (
            _should_extract(
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            )
            is True
        )

    def test_jpeg(self):
        assert _should_extract("image/jpeg") is True

    def test_png(self):
        assert _should_extract("image/png") is True

    def test_html_not_extracted(self):
        assert _should_extract("text/html") is False

    def test_none_not_extracted(self):
        assert _should_extract(None) is False

    def test_empty_not_extracted(self):
        assert _should_extract("") is False


class TestEnqueueLogic:
    """Test that finalize() enqueues jobs for blobs."""

    def _insert_blob(self, conn, zoid, tid, data=b"fake-pdf-data"):
        """Insert a blob_state row."""
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO blob_state (zoid, tid, blob_size, data) "
                "VALUES (%(zoid)s, %(tid)s, %(size)s, %(data)s) "
                "ON CONFLICT DO NOTHING",
                {"zoid": zoid, "tid": tid, "size": len(data), "data": data},
            )
        conn.commit()

    def _get_queue(self, conn):
        """Return all rows from text_extraction_queue."""
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM text_extraction_queue ORDER BY id")
            return cur.fetchall()

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_enqueue_blob_with_tika_url(self, pg_conn_with_queue):
        """When TIKA_URL is set and object has a blob, job is enqueued.

        The content object (zoid=100) references a separate blob object
        (zoid=999) via @ref in its state.  The queue must store both.
        """
        conn = pg_conn_with_queue
        content_zoid, blob_zoid, tid = 100, 999, 1

        insert_object(conn, content_zoid, tid)
        self._insert_blob(conn, blob_zoid, tid)

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": content_zoid,
                "content_type": "application/pdf",
                "blob_refs": [blob_zoid],
            }
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        rows = self._get_queue(conn)
        assert len(rows) == 1
        assert rows[0]["zoid"] == content_zoid
        assert rows[0]["blob_zoid"] == blob_zoid
        assert rows[0]["tid"] == tid
        assert rows[0]["content_type"] == "application/pdf"
        assert rows[0]["status"] == "pending"

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_no_enqueue_without_blob(self, pg_conn_with_queue):
        """When referenced oids have no blob_state entry, no job is enqueued."""
        conn = pg_conn_with_queue
        content_zoid, tid = 200, 1

        insert_object(conn, content_zoid, tid)

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": content_zoid,
                "content_type": "application/pdf",
                "blob_refs": [9999],  # no blob_state entry for this ref
            }
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        rows = self._get_queue(conn)
        assert len(rows) == 0

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_no_enqueue_without_refs(self, pg_conn_with_queue):
        """Candidates with empty blob_refs don't query blob_state."""
        conn = pg_conn_with_queue

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {"zoid": 200, "content_type": "application/pdf", "blob_refs": []}
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        assert self._get_queue(conn) == []

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_idempotent_enqueue(self, pg_conn_with_queue):
        """Duplicate enqueue for same blob_zoid+tid is ignored."""
        conn = pg_conn_with_queue
        content_zoid, blob_zoid, tid = 300, 888, 1

        insert_object(conn, content_zoid, tid)
        self._insert_blob(conn, blob_zoid, tid)

        proc = CatalogStateProcessor()

        for _ in range(2):
            proc._tika_candidates = [
                {
                    "zoid": content_zoid,
                    "content_type": "application/pdf",
                    "blob_refs": [blob_zoid],
                }
            ]
            with conn.cursor(row_factory=dict_row) as cur:
                proc._enqueue_tika_jobs(cur)
            conn.commit()

        rows = self._get_queue(conn)
        assert len(rows) == 1

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_enqueue_resolves_wrapper_oid(self, pg_conn_with_queue):
        """Dexterity NamedBlobFile wrapper: one-level hop to inner Blob.

        Content state @ref points at wrapper (object_state), wrapper
        state @ref points at Blob (blob_state).  Queue must store the
        inner Blob OID, not the wrapper.
        """
        conn = pg_conn_with_queue
        content_zoid, wrapper_zoid, blob_zoid, tid = 700, 701, 702, 1

        # Content object has no direct blob entry; its ref points at the
        # NamedBlobFile wrapper.
        insert_object(conn, content_zoid, tid)
        # The wrapper is a persistent object whose state carries the
        # real Blob @ref.
        wrapper_state = json.dumps(
            {
                "_blob": {
                    "@ref": [f"{blob_zoid:016x}", "ZODB.blob.Blob"],
                },
                "filename": "sample.pdf",
                "contentType": "application/pdf",
            }
        )
        insert_object(
            conn,
            wrapper_zoid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state=wrapper_state,
        )
        self._insert_blob(conn, blob_zoid, tid)

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": content_zoid,
                "content_type": "application/pdf",
                "blob_refs": [wrapper_zoid],  # wrapper only, no direct blob
            }
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        rows = self._get_queue(conn)
        assert len(rows) == 1
        assert rows[0]["zoid"] == content_zoid
        assert rows[0]["blob_zoid"] == blob_zoid  # inner, NOT wrapper_zoid
        assert rows[0]["tid"] == tid
        assert rows[0]["content_type"] == "application/pdf"

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_enqueue_mixed_flat_and_wrapper(self, pg_conn_with_queue):
        """Mix: one candidate has direct blob ref, another has wrapper ref.

        Both should enqueue against the correct inner OID.
        """
        conn = pg_conn_with_queue

        # Flat: content 800 -> blob 801 (direct)
        flat_content, flat_blob, tid = 800, 801, 1
        insert_object(conn, flat_content, tid)
        self._insert_blob(conn, flat_blob, tid)

        # Wrapped: content 810 -> wrapper 811 -> blob 812
        wrap_content, wrap_oid, wrap_blob = 810, 811, 812
        insert_object(conn, wrap_content, tid)
        insert_object(
            conn,
            wrap_oid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobImage",
            state=json.dumps(
                {"_blob": {"@ref": [f"{wrap_blob:016x}", "ZODB.blob.Blob"]}}
            ),
        )
        self._insert_blob(conn, wrap_blob, tid)

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": flat_content,
                "content_type": "application/pdf",
                "blob_refs": [flat_blob],
            },
            {
                "zoid": wrap_content,
                "content_type": "image/png",
                "blob_refs": [wrap_oid],
            },
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        rows = {r["zoid"]: r for r in self._get_queue(conn)}
        assert rows[flat_content]["blob_zoid"] == flat_blob
        assert rows[wrap_content]["blob_zoid"] == wrap_blob
        assert rows[wrap_content]["content_type"] == "image/png"

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_enqueue_wrapper_with_missing_inner_blob(self, pg_conn_with_queue):
        """Wrapper exists in object_state but inner blob is missing."""
        conn = pg_conn_with_queue
        content_zoid, wrapper_zoid, tid = 820, 821, 1
        missing_blob = 99999

        insert_object(conn, content_zoid, tid)
        insert_object(
            conn,
            wrapper_zoid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state=json.dumps(
                {"_blob": {"@ref": [f"{missing_blob:016x}", "ZODB.blob.Blob"]}}
            ),
        )
        # no blob_state row for missing_blob

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": content_zoid,
                "content_type": "application/pdf",
                "blob_refs": [wrapper_zoid],
            }
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        assert self._get_queue(conn) == []

    @pytest.mark.skipif(not TIKA_URL, reason="PGCATALOG_TIKA_URL not set")
    def test_enqueue_ignores_unresolvable_refs(self, pg_conn_with_queue):
        """Ref with neither blob_state nor object_state entry is a noop."""
        conn = pg_conn_with_queue
        content_zoid, tid = 830, 1
        ghost_ref = 0xDEADBEEF

        insert_object(conn, content_zoid, tid)

        proc = CatalogStateProcessor()
        proc._tika_candidates = [
            {
                "zoid": content_zoid,
                "content_type": "application/pdf",
                "blob_refs": [ghost_ref],
            }
        ]

        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()

        assert self._get_queue(conn) == []

    def test_process_accumulates_candidates_with_blob_refs(self, pg_conn_with_queue):
        """process() accumulates tika candidates with blob_refs from state."""
        from plone.pgcatalog.pending import set_pending

        proc = CatalogStateProcessor()
        proc._tika_candidates = []

        if not TIKA_URL:
            pytest.skip("PGCATALOG_TIKA_URL not set")

        zoid = 400
        set_pending(
            zoid,
            {
                "path": "/plone/test",
                "idx": {"portal_type": "File", "mime_type": "application/pdf"},
                "searchable_text": "test document",
            },
        )

        # State with a blob @ref
        state = {"file": {"_blob": {"@ref": "00000000000003e8"}}}
        proc.process(zoid, "plone.app.contenttypes.content", "File", state)
        assert len(proc._tika_candidates) == 1
        assert proc._tika_candidates[0]["zoid"] == zoid
        assert proc._tika_candidates[0]["content_type"] == "application/pdf"
        assert proc._tika_candidates[0]["blob_refs"] == [0x3E8]

    def test_process_skips_candidate_without_refs(self, pg_conn_with_queue):
        """process() does not accumulate candidate if state has no @ref."""
        from plone.pgcatalog.pending import set_pending

        proc = CatalogStateProcessor()
        proc._tika_candidates = []

        if not TIKA_URL:
            pytest.skip("PGCATALOG_TIKA_URL not set")

        zoid = 500
        set_pending(
            zoid,
            {
                "path": "/plone/test2",
                "idx": {"portal_type": "File", "mime_type": "application/pdf"},
                "searchable_text": "",
            },
        )

        # State with no blob references
        state = {"title": "No blob here"}
        proc.process(zoid, "plone.app.contenttypes.content", "File", state)
        assert len(proc._tika_candidates) == 0


class TestEnqueueUnit:
    """_enqueue_tika_jobs + _insert_queue_row against a real dict_row cursor.

    Rewritten for #125: the previous version mocked the cursor and stubbed
    ``fetchall()`` with hand-built row shapes — precisely the contract that
    drifted and shipped a ``KeyError`` to production (#124). Driving these
    through the real PG schema means the row shapes come from psycopg itself
    and cannot silently diverge again. No ``TIKA_URL`` gate, so the
    wrapper-resolution path still runs in CI (only a DSN is required, via the
    module-level skip).
    """

    def _insert_blob(self, conn, zoid, tid, data=b"fake-pdf-data"):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO blob_state (zoid, tid, blob_size, data) "
                "VALUES (%(zoid)s, %(tid)s, %(size)s, %(data)s) "
                "ON CONFLICT DO NOTHING",
                {"zoid": zoid, "tid": tid, "size": len(data), "data": data},
            )
        conn.commit()

    def _get_queue(self, conn):
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM text_extraction_queue ORDER BY id")
            return cur.fetchall()

    def _enqueue(self, conn, candidates):
        proc = CatalogStateProcessor()
        proc._tika_candidates = candidates
        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()
        return self._get_queue(conn)

    def test_empty_candidates_is_noop(self, pg_conn_with_queue):
        assert self._enqueue(pg_conn_with_queue, []) == []

    def test_direct_blob_ref_inserts_row(self, pg_conn_with_queue):
        conn = pg_conn_with_queue
        insert_object(conn, 100, 1)
        self._insert_blob(conn, 999, 1)

        rows = self._enqueue(
            conn,
            [{"zoid": 100, "content_type": "application/pdf", "blob_refs": [999]}],
        )

        assert len(rows) == 1
        assert rows[0]["zoid"] == 100
        assert rows[0]["blob_zoid"] == 999
        assert rows[0]["tid"] == 1
        assert rows[0]["content_type"] == "application/pdf"

    def test_wrapper_oid_hops_through_object_state(self, pg_conn_with_queue):
        """Wrapper ref -> object_state -> inner Blob ref -> blob_state."""
        conn = pg_conn_with_queue
        content_zoid, wrapper_oid, inner_blob_oid, tid = 700, 701, 702, 1
        insert_object(conn, content_zoid, tid)
        wrapper_state = json.dumps(
            {"_blob": {"@ref": [f"{inner_blob_oid:016x}", "ZODB.blob.Blob"]}}
        )
        insert_object(
            conn,
            wrapper_oid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state=wrapper_state,
        )
        self._insert_blob(conn, inner_blob_oid, tid)

        rows = self._enqueue(
            conn,
            [
                {
                    "zoid": content_zoid,
                    "content_type": "application/pdf",
                    "blob_refs": [wrapper_oid],
                }
            ],
        )

        assert len(rows) == 1
        assert rows[0]["zoid"] == content_zoid
        assert rows[0]["blob_zoid"] == inner_blob_oid  # inner Blob, NOT wrapper
        assert rows[0]["tid"] == tid

    def test_unresolved_ref_without_wrapper_state_is_silent_skip(
        self, pg_conn_with_queue
    ):
        """Ref has neither blob_state nor object_state row — no row, no error."""
        conn = pg_conn_with_queue
        insert_object(conn, 800, 1)

        rows = self._enqueue(
            conn,
            [{"zoid": 800, "content_type": "application/pdf", "blob_refs": [9999]}],
        )

        assert rows == []

    def test_wrapper_state_without_inner_refs_is_silent_skip(self, pg_conn_with_queue):
        """Wrapper exists in object_state but its state has no @ref."""
        conn = pg_conn_with_queue
        content_zoid, wrapper_oid, tid = 810, 811, 1
        insert_object(conn, content_zoid, tid)
        insert_object(
            conn,
            wrapper_oid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state=json.dumps({"filename": "empty.pdf"}),  # no @ref
        )

        rows = self._enqueue(
            conn,
            [
                {
                    "zoid": content_zoid,
                    "content_type": "application/pdf",
                    "blob_refs": [wrapper_oid],
                }
            ],
        )

        assert rows == []

    def test_insert_queue_row_inserts_and_is_idempotent(self, pg_conn_with_queue):
        conn = pg_conn_with_queue
        proc = CatalogStateProcessor()
        with conn.cursor(row_factory=dict_row) as cur:
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="image/png"
            )
            # Duplicate (blob_zoid, tid) must be ignored by ON CONFLICT.
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="image/png"
            )
        conn.commit()

        rows = self._get_queue(conn)
        assert len(rows) == 1
        assert rows[0]["zoid"] == 42
        assert rows[0]["blob_zoid"] == 43
        assert rows[0]["tid"] == 7
        assert rows[0]["content_type"] == "image/png"
        assert rows[0]["status"] == "pending"

    @pytest.mark.parametrize("status", ["done", "failed", "processing"])
    def test_insert_queue_row_repends_finished_rows(self, pg_conn_with_queue, status):
        """A full reindex rewrote searchable_text, so the job must run again."""
        conn = pg_conn_with_queue
        proc = CatalogStateProcessor()
        with conn.cursor(row_factory=dict_row) as cur:
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="application/pdf"
            )
            cur.execute(
                "UPDATE text_extraction_queue SET status = %s, attempts = 3, "
                "deferrals = 2, error = 'x', not_before = now() + interval '1 hour'",
                (status,),
            )
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="application/pdf"
            )
        conn.commit()

        (row,) = self._get_queue(conn)
        assert row["status"] == "pending"
        assert (row["attempts"], row["deferrals"], row["error"]) == (0, 0, None)
        assert row["not_before"] <= datetime.now(UTC)

    @pytest.mark.parametrize("status", ["pending", "skipped"])
    def test_insert_queue_row_leaves_pending_and_skipped_alone(
        self, pg_conn_with_queue, status
    ):
        conn = pg_conn_with_queue
        proc = CatalogStateProcessor()
        with conn.cursor(row_factory=dict_row) as cur:
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="image/png"
            )
            cur.execute(
                "UPDATE text_extraction_queue SET status = %s, attempts = 2, "
                "error = 'kept'",
                (status,),
            )
            proc._insert_queue_row(
                cur, zoid=42, blob_zoid=43, tid=7, content_type="image/png"
            )
        conn.commit()

        (row,) = self._get_queue(conn)
        assert (row["status"], row["attempts"], row["error"]) == (status, 2, "kept")


class TestPerBlobContentTypes:
    """Per-blob MIME gating and queue content_type (#184)."""

    def _insert_blob(self, conn, zoid, tid=1, data=b"fake-pdf-data"):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO blob_state (zoid, tid, blob_size, data) "
                "VALUES (%(zoid)s, %(tid)s, %(size)s, %(data)s) "
                "ON CONFLICT DO NOTHING",
                {"zoid": zoid, "tid": tid, "size": len(data), "data": data},
            )
        conn.commit()

    def _insert_wrapper(self, conn, wrapper_oid, blob_oid, content_type=None, tid=1):
        state = {
            "_blob": {"@ref": [f"{blob_oid:016x}", "ZODB.blob.Blob"]},
            "filename": f"file-{wrapper_oid}",
        }
        if content_type is not None:
            state["contentType"] = content_type
        insert_object(
            conn,
            wrapper_oid,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state=state,
        )
        self._insert_blob(conn, blob_oid, tid)

    def _ref(self, wrapper_oid):
        return {
            "@ref": [
                f"{wrapper_oid:016x}",
                "plone.namedfile.file.NamedBlobFile",
            ]
        }

    def _get_queue(self, conn):
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT * FROM text_extraction_queue ORDER BY id")
            return cur.fetchall()

    def _process_and_enqueue(self, conn, zoid, idx, state, monkeypatch, tid=1):
        from plone.pgcatalog.pending import set_pending

        insert_object(conn, zoid, tid)
        monkeypatch.setattr(
            "plone.pgcatalog.processor.TIKA_URL", "http://tika.invalid:9998"
        )
        set_pending(
            zoid,
            {
                "path": f"/plone/test-{zoid}",
                "idx": idx,
                "searchable_text": "",
            },
        )
        proc = CatalogStateProcessor()
        proc.process(zoid, "myapp.types", "CustomBlobContainer", state)
        with conn.cursor(row_factory=dict_row) as cur:
            proc._enqueue_tika_jobs(cur)
        conn.commit()
        return self._get_queue(conn)

    def test_secondary_extractable_blob_enqueued_when_primary_is_not(
        self, pg_conn_with_queue, monkeypatch
    ):
        """Non-extractable primary blob must not hide an extractable secondary."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1000, 1
        primary_wrapper, primary_blob = 1001, 1002
        secondary_wrapper, secondary_blob = 1003, 1004
        self._insert_wrapper(conn, primary_wrapper, primary_blob, "text/html", tid)
        self._insert_wrapper(
            conn, secondary_wrapper, secondary_blob, "application/pdf", tid
        )
        state = {
            "primary_file": self._ref(primary_wrapper),
            "attachment": self._ref(secondary_wrapper),
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "text/html"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, secondary_blob, "application/pdf")]

    def test_secondary_extractable_blob_enqueued_without_primary_blob(
        self, pg_conn_with_queue, monkeypatch
    ):
        """An object with no mime_type at all still enqueues its blob field."""
        conn = pg_conn_with_queue
        content_zoid, wrapper_oid, blob_oid, tid = 1010, 1011, 1012, 1
        self._insert_wrapper(conn, wrapper_oid, blob_oid, "application/pdf", tid)
        state = json.dumps({"attachment": self._ref(wrapper_oid)})

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, blob_oid, "application/pdf")]

    def test_multiple_extractable_blobs_use_their_own_content_types(
        self, pg_conn_with_queue, monkeypatch
    ):
        """Every extractable blob gets its own row with its own MIME type."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1020, 1
        wrapper_oid, wrapper_blob = 1021, 1022
        inline_blob = 1024
        self._insert_wrapper(conn, wrapper_oid, wrapper_blob, "application/pdf", tid)
        self._insert_blob(conn, inline_blob, tid)
        state = {
            "document": self._ref(wrapper_oid),
            "image": {
                "@cls": ["plone.namedfile.file", "NamedBlobFile"],
                "_blob": {"@ref": [f"{inline_blob:016x}", "ZODB.blob.Blob"]},
                "contentType": "image/png",
                "filename": "cover.png",
            },
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert len(rows) == 2
        assert {row["blob_zoid"]: row["content_type"] for row in rows} == {
            wrapper_blob: "application/pdf",
            inline_blob: "image/png",
        }

    def test_non_extractable_secondary_blob_skipped(
        self, pg_conn_with_queue, monkeypatch
    ):
        """An extractable primary blob does not drag a non-extractable secondary in."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1030, 1
        primary_wrapper, primary_blob = 1031, 1032
        secondary_wrapper, secondary_blob = 1033, 1034
        self._insert_wrapper(
            conn, primary_wrapper, primary_blob, "application/pdf", tid
        )
        self._insert_wrapper(conn, secondary_wrapper, secondary_blob, "text/plain", tid)
        state = {
            "document": self._ref(primary_wrapper),
            "notes": self._ref(secondary_wrapper),
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, primary_blob, "application/pdf")]

    def test_all_non_extractable_blobs_skipped(self, pg_conn_with_queue, monkeypatch):
        """No queue row when every blob's own type is outside the allowlist."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1040, 1
        primary_wrapper, primary_blob = 1041, 1042
        secondary_wrapper, secondary_blob = 1043, 1044
        self._insert_wrapper(conn, primary_wrapper, primary_blob, "text/html", tid)
        self._insert_wrapper(conn, secondary_wrapper, secondary_blob, "text/plain", tid)
        state = {
            "primary_file": self._ref(primary_wrapper),
            "attachment": self._ref(secondary_wrapper),
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "text/html"},
            state,
            monkeypatch,
            tid,
        )

        assert rows == []

    def test_non_extractable_inline_blob_skipped(self, pg_conn_with_queue, monkeypatch):
        """An inline blob's own type wins over an extractable object mime_type."""
        conn = pg_conn_with_queue
        content_zoid, blob_oid, tid = 1080, 1081, 1
        self._insert_blob(conn, blob_oid, tid)
        state = {
            "file": {
                "_blob": {"@ref": [f"{blob_oid:016x}", "ZODB.blob.Blob"]},
                "contentType": "text/plain",
                "filename": "notes.txt",
            }
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert rows == []

    def test_primary_blob_without_wrapper_type_uses_object_mime_type(
        self, pg_conn_with_queue, monkeypatch
    ):
        """Existing primary-blob fallback is preserved when wrapper has no type."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1050, 1
        wrapper_oid, blob_oid = 1051, 1052
        self._insert_wrapper(conn, wrapper_oid, blob_oid, None, tid)
        state = {"file": self._ref(wrapper_oid)}

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "File", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, blob_oid, "application/pdf")]

    def test_legacy_direct_blob_ref_uses_object_mime_type(
        self, pg_conn_with_queue, monkeypatch
    ):
        """Legacy compact direct blob refs keep working off idx.mime_type."""
        conn = pg_conn_with_queue
        content_zoid, blob_oid, tid = 1060, 1061, 1
        self._insert_blob(conn, blob_oid, tid)
        state = {"file": {"_blob": {"@ref": f"{blob_oid:016x}"}}}

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "File", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, blob_oid, "application/pdf")]

    def test_duplicate_refs_enqueue_one_row_per_blob(
        self, pg_conn_with_queue, monkeypatch
    ):
        """Repeated refs and shared blobs produce a single queue row."""
        conn = pg_conn_with_queue
        content_zoid, tid = 1070, 1
        first_wrapper, second_wrapper, blob_oid = 1071, 1073, 1072
        self._insert_wrapper(conn, first_wrapper, blob_oid, "application/pdf", tid)
        # Second wrapper shares the same inner Blob OID.
        insert_object(
            conn,
            second_wrapper,
            tid,
            class_mod="plone.namedfile.file",
            class_name="NamedBlobFile",
            state={
                "_blob": {"@ref": [f"{blob_oid:016x}", "ZODB.blob.Blob"]},
                "contentType": "application/pdf",
                "filename": "shared.pdf",
            },
        )
        state = {
            "first": self._ref(first_wrapper),
            "duplicate": self._ref(first_wrapper),
            "second": self._ref(second_wrapper),
        }

        rows = self._process_and_enqueue(
            conn,
            content_zoid,
            {"portal_type": "CustomBlobContainer", "mime_type": "application/pdf"},
            state,
            monkeypatch,
            tid,
        )

        assert [
            (row["zoid"], row["blob_zoid"], row["content_type"]) for row in rows
        ] == [(content_zoid, blob_oid, "application/pdf")]


class TestQueueSchema:
    """Test the queue table schema."""

    def test_queue_table_exists(self, pg_conn_with_queue):
        conn = pg_conn_with_queue
        with conn.cursor() as cur:
            cur.execute(
                "SELECT EXISTS ("
                "  SELECT FROM information_schema.tables "
                "  WHERE table_name = 'text_extraction_queue'"
                ")"
            )
            assert cur.fetchone()["exists"] is True

    def test_unique_constraint_on_blob_zoid_tid(self, pg_conn_with_queue):
        conn = pg_conn_with_queue
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO text_extraction_queue (zoid, blob_zoid, tid) "
                "VALUES (1, 10, 1)"
            )
            conn.commit()
            # Same blob_zoid+tid should conflict
            with pytest.raises(psycopg.errors.UniqueViolation):
                cur.execute(
                    "INSERT INTO text_extraction_queue (zoid, blob_zoid, tid) "
                    "VALUES (2, 10, 1)"
                )
            conn.rollback()

    def test_different_content_same_blob_allowed(self, pg_conn_with_queue):
        """Different content zoids with same blob_zoid+tid still conflict."""
        conn = pg_conn_with_queue
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO text_extraction_queue (zoid, blob_zoid, tid) "
                "VALUES (1, 10, 1)"
            )
            conn.commit()
            # Different zoid, same blob_zoid+tid — still unique violation
            with pytest.raises(psycopg.errors.UniqueViolation):
                cur.execute(
                    "INSERT INTO text_extraction_queue (zoid, blob_zoid, tid) "
                    "VALUES (99, 10, 1)"
                )
            conn.rollback()

    def test_notify_trigger_exists(self, pg_conn_with_queue):
        conn = pg_conn_with_queue
        with conn.cursor() as cur:
            cur.execute(
                "SELECT tgname FROM pg_trigger WHERE tgname = 'trg_notify_extraction'"
            )
            row = cur.fetchone()
            assert row is not None
