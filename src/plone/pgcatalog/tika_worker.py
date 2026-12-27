"""Standalone Tika text extraction worker.

Dequeues jobs from ``text_extraction_queue``, fetches blob data from
PG bytea or S3, sends to Apache Tika for extraction, and updates
``searchable_text`` (+ BM25 columns) on ``object_state``.

No Zope/Plone dependency -- only ``psycopg`` and ``httpx``.

Usage (standalone)::

    pgcatalog-tika-worker

    # or
    python -m plone.pgcatalog.tika_worker

Environment variables:

    TIKA_WORKER_DSN           PostgreSQL DSN (required)
    TIKA_WORKER_URL           Tika server URL (required)
    TIKA_WORKER_S3_BUCKET     S3 bucket name (optional, for S3-tiered blobs)
    TIKA_WORKER_S3_ENDPOINT_URL  S3 endpoint (optional)
    TIKA_WORKER_S3_REGION     S3 region (optional)
    TIKA_WORKER_S3_ACCESS_KEY S3 access key id (optional; falls back to boto3's
                              default credential chain when unset)
    TIKA_WORKER_S3_SECRET_KEY S3 secret access key (optional; see above)
    TIKA_WORKER_POLL_INTERVAL Seconds between polls when idle (default: 5)
    TIKA_WORKER_HTTP_TIMEOUT  Seconds to wait for a Tika HTTP response
                              (default: 120; raise it for OCR of large scanned
                              PDFs, which can exceed the default)
"""

from plone.pgcatalog.mimetypes import CONTENT_TYPES_ENV
from plone.pgcatalog.mimetypes import content_types_from_env
from plone.pgcatalog.mimetypes import matches
from plone.pgcatalog.tika_rmeta import extract_text
from plone.pgcatalog.tika_rmeta import MAX_RESPONSE_BYTES
from plone.pgcatalog.tika_rmeta import metadata_fields_from_env
from psycopg.rows import dict_row

import contextlib
import logging
import os
import psycopg
import signal
import sys
import threading
import time


# ``httpx`` (and ``boto3``, imported lazily in ``_get_s3_client``) ship only
# via the optional ``tika`` / ``tika-s3`` extras, but the
# ``pgcatalog-tika-worker`` console script is registered unconditionally.
# Import httpx defensively so the module stays importable without the extra;
# the worker fails fast with a clear hint instead of a bare
# ModuleNotFoundError.  See https://github.com/bluedynamics/plone-pgcatalog/issues/171
try:
    import httpx
except ModuleNotFoundError:  # pragma: no cover - exercised in a subprocess
    httpx = None


__all__ = ["TikaWorker", "main"]


log = logging.getLogger(__name__)


MISSING_EXTRA_HINT = (
    "pgcatalog-tika-worker requires extra dependencies that are not "
    "installed. Install the worker extra:\n"
    "    pip install plone-pgcatalog[tika]      # PG bytea blobs\n"
    "    pip install plone-pgcatalog[tika-s3]   # + S3-tiered blobs"
)

# Chunk size for streaming S3 blobs into the Tika request body (#189).
_S3_STREAM_CHUNK = 1024 * 1024  # 1 MiB


# Transport deferral ladder, in seconds (#222).  Three attempts inside one
# second cannot bridge a pod restart, which is how 102 transient failures
# became `failed` rows needing a manual SQL reset.
BACKOFF_LADDER = (5, 30, 120)

# Failures that say nothing about the job: the server was not there to
# have an opinion.  Everything else counts as an attempt.
#
# Built conditionally because this module must import without httpx (#171):
# an empty tuple makes the isinstance check always false, which is the right
# answer when no extraction can happen in the first place.
_TRANSPORT_ERRORS = (
    (
        httpx.ConnectError,
        httpx.ConnectTimeout,
        httpx.RemoteProtocolError,
    )
    if httpx is not None
    else ()
)


class TikaWorker:
    """PostgreSQL-backed text extraction worker using Apache Tika."""

    def __init__(
        self,
        dsn,
        tika_url,
        s3_config=None,
        poll_interval=5,
        http_timeout=120.0,
        metadata_fields=None,
        max_embedded_resources=1000,
        content_types=None,
    ):
        self.dsn = dsn
        self.tika_url = tika_url.rstrip("/")
        self.s3_config = s3_config
        self.poll_interval = poll_interval
        self.http_timeout = http_timeout
        self.metadata_fields = (
            metadata_fields
            if metadata_fields is not None
            else metadata_fields_from_env(os.environ)
        )
        self.max_embedded_resources = max_embedded_resources
        # Same allowlist and same meaning of "unset" as the enqueue side
        # (#235).  The in-process worker inherits Zope's environment; the
        # standalone one needs PGCATALOG_TIKA_CONTENT_TYPES set too, and
        # main() warns when it is not.
        self.content_types = (
            content_types
            if content_types is not None
            else content_types_from_env(os.environ)
        )
        self._shutdown = threading.Event()
        self._s3_client = None

    def run(self):
        """Main loop: LISTEN for notifications, process jobs.

        The polling fallback is load-bearing and must not be "optimised"
        away.  ``trg_notify_extraction`` sends no notification for a job
        whose ``not_before`` is in the future, so a job deferred by
        :meth:`_defer` gets no notification when its ``not_before``
        passes; the poll is what picks it up.
        """
        with psycopg.connect(self.dsn, autocommit=True) as listen_conn:
            listen_conn.execute("LISTEN text_extraction_ready")
            log.info(
                "Tika worker started (tika=%s, poll=%ds)",
                self.tika_url,
                self.poll_interval,
            )

            while not self._shutdown.is_set():
                # Drain all available jobs
                while not self._shutdown.is_set() and self._process_one():
                    pass

                if self._shutdown.is_set():
                    break

                # Wait for notification or poll interval
                try:
                    gen = listen_conn.notifies(timeout=self.poll_interval)
                    for _notify in gen:
                        break  # got notification, loop back to process
                except psycopg.OperationalError:
                    if not self._shutdown.is_set():
                        log.warning("LISTEN connection lost, reconnecting...")
                        time.sleep(1)
                        try:
                            listen_conn.close()
                        except Exception:
                            pass
                        return self.run()  # reconnect

        log.info("Tika worker shutting down")

    def _process_one(self):
        """Dequeue and process one job. Returns True if work was done."""
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                # Atomic dequeue: claim one pending job
                cur.execute(
                    "UPDATE text_extraction_queue SET "
                    "  status = 'processing', "
                    "  attempts = attempts + 1, "
                    "  updated_at = now() "
                    "WHERE id = ("
                    "  SELECT id FROM text_extraction_queue "
                    "  WHERE status = 'pending' "
                    "    AND attempts < max_attempts "
                    "    AND not_before <= now() "
                    "  ORDER BY id "
                    "  FOR UPDATE SKIP LOCKED "
                    "  LIMIT 1"
                    ") RETURNING id, zoid, blob_zoid, tid, content_type, "
                    "            deferrals"
                )
                row = cur.fetchone()
                if row is None:
                    conn.rollback()
                    return False
                conn.commit()

            job_id = row["id"]
            zoid = row["zoid"]
            blob_zoid = row["blob_zoid"] or row["zoid"]  # fallback for old rows
            tid = row["tid"]
            content_type = row["content_type"]

            if not matches(content_type, self.content_types):
                # Queued under an older, wider allowlist, or requeued by
                # hand.  Refuse before the blob fetch, which is the cost.
                self._skip(
                    conn,
                    job_id,
                    f"skipped: content-type-not-allowed: {content_type or 'none'}",
                )
                return True

            try:
                text = self._extract(conn, blob_zoid, tid, content_type)
                # One transaction, object_state first and the queue row
                # second: the same lock order as a Zope commit (row write in
                # tpc_vote, queue upsert in finalize), so the two cannot
                # deadlock.  A full reindex during extraction re-pended the
                # job (#244); then the guard matches nothing and the merge is
                # rolled back, and the job runs again on the fresh column.
                self._update_searchable_text(conn, zoid, text)
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE text_extraction_queue SET "
                        "  status = 'done', error = NULL, updated_at = now() "
                        "WHERE id = %(id)s AND status = 'processing'",
                        {"id": job_id},
                    )
                    finished = cur.rowcount == 1
                if not finished:
                    conn.rollback()
                    log.info(
                        "Job %d was re-queued during extraction; result dropped",
                        job_id,
                    )
                    return True
                conn.commit()
                log.info(
                    "Extracted text for zoid=%d blob_zoid=%d tid=%d (%d chars, job %d)",
                    zoid,
                    blob_zoid,
                    tid,
                    len(text) if text else 0,
                    job_id,
                )
            except Exception as exc:
                # Drop a half-done merge and leave an aborted transaction,
                # so the status updates below can run.  A lost connection
                # makes rollback() raise too; that must not end the loop.
                with contextlib.suppress(psycopg.Error):
                    conn.rollback()
                if httpx is not None and isinstance(exc, _TRANSPORT_ERRORS):
                    delay = BACKOFF_LADDER[
                        min(row["deferrals"], len(BACKOFF_LADDER) - 1)
                    ]
                    log.info(
                        "Tika unreachable, deferring job %d by %ds: %s",
                        job_id,
                        delay,
                        exc,
                    )
                    self._defer(conn, job_id, delay, f"deferred: {exc}")
                    return True
                log.warning(
                    "Extraction failed for zoid=%d blob_zoid=%d tid=%d (job %d): %s",
                    zoid,
                    blob_zoid,
                    tid,
                    job_id,
                    exc,
                )
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE text_extraction_queue SET "
                            "  status = CASE WHEN attempts >= max_attempts "
                            "    THEN 'failed' ELSE 'pending' END, "
                            "  error = %(error)s, updated_at = now() "
                            "WHERE id = %(id)s AND status = 'processing'",
                            {"error": str(exc)[:1000], "id": job_id},
                        )
                        conn.commit()
                except Exception:
                    log.error("Failed to update queue status for job %d", job_id)
            return True

    def _extract(self, conn, zoid, tid, content_type):
        """Fetch blob and send to Tika, return extracted text.

        Uses ``/rmeta/text`` rather than ``/tika`` for two measured
        reasons: ``/tika`` returns body text only, so an image without OCR
        yields nothing even when it carries an EXIF caption, and on Tika 4
        ``/tika`` returns Markdown, which puts link targets into
        ``searchable_text``.  See ``tika_rmeta``.

        S3-tiered blobs are streamed straight from S3 into the Tika request
        body in chunks, so the worker never holds the whole blob in memory
        (#189).  PG-bytea blobs are sub-threshold (small) and sent as bytes.
        """
        if httpx is None:
            raise RuntimeError(MISSING_EXTRA_HINT)
        headers = {
            "Accept": "application/json",
            # One JSON entry per embedded resource, so a 500-page PDF full
            # of images is not bounded by the source size.  Cap it at the
            # server rather than parsing an unbounded body.
            "X-Tika-MaxEmbeddedResources": str(self.max_embedded_resources),
        }
        if content_type:
            headers["Content-Type"] = content_type

        source = self._blob_source(conn, zoid, tid)
        with httpx.Client(timeout=self.http_timeout) as client:
            if source["kind"] == "s3":
                # Stream S3 -> Tika without buffering the whole blob.  An
                # explicit Content-Length (from get_object) lets us avoid
                # chunked transfer-encoding.
                obj = self._get_s3_client().get_object(
                    Bucket=self.s3_config["bucket_name"], Key=source["s3_key"]
                )
                headers["Content-Length"] = str(obj["ContentLength"])
                content = obj["Body"].iter_chunks(chunk_size=_S3_STREAM_CHUNK)
            else:
                content = source["data"]
            resp = client.put(
                f"{self.tika_url}/rmeta/text",
                content=content,
                headers=headers,
            )
            resp.raise_for_status()
            declared = int(resp.headers.get("content-length") or 0)
            if declared > MAX_RESPONSE_BYTES:
                raise ValueError(
                    f"Tika response too large: {declared} bytes > {MAX_RESPONSE_BYTES}"
                )
            return extract_text(resp.json(), self.metadata_fields)

    def _blob_source(self, conn, zoid, tid):
        """Locate a blob without materializing S3 data.

        Returns ``{"kind": "bytes", "data": ...}`` for inline PG-bytea blobs
        or ``{"kind": "s3", "s3_key": ...}`` for S3-tiered blobs.
        """
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT data, s3_key FROM blob_state "
                "WHERE zoid = %(zoid)s AND tid = %(tid)s",
                {"zoid": zoid, "tid": tid},
            )
            row = cur.fetchone()
        if row is None:
            raise ValueError(f"No blob for zoid={zoid} tid={tid}")
        if row["data"] is not None:
            return {"kind": "bytes", "data": bytes(row["data"])}
        if row["s3_key"]:
            return {"kind": "s3", "s3_key": row["s3_key"]}
        raise ValueError(f"Blob row has neither data nor s3_key for zoid={zoid}")

    def _fetch_blob(self, conn, zoid, tid):
        """Fetch blob bytes from PG bytea or S3 (materializes the blob).

        Used by callers that need the bytes in hand; ``_extract`` streams S3
        instead (see #189).
        """
        source = self._blob_source(conn, zoid, tid)
        if source["kind"] == "bytes":
            return source["data"]
        return self._fetch_from_s3(source["s3_key"])

    def _fetch_from_s3(self, s3_key):
        """Download a full blob from S3 into memory."""
        import io

        client = self._get_s3_client()
        buf = io.BytesIO()
        client.download_fileobj(self.s3_config["bucket_name"], s3_key, buf)
        return buf.getvalue()

    def _get_s3_client(self):
        if self._s3_client is None:
            if not self.s3_config:
                raise ValueError("S3 blob requested but no S3 config provided")
            try:
                import boto3
            except ModuleNotFoundError:
                raise RuntimeError(
                    "S3-tiered blobs require the 'tika-s3' extra:\n"
                    "    pip install plone-pgcatalog[tika-s3]"
                ) from None

            # aws_access_key_id / aws_secret_access_key default to None when not
            # configured; boto3 treats None as "not provided" and falls back to
            # its default credential provider chain (env, ~/.aws, IAM role), so
            # this stays backward-compatible with ambient-credential setups.
            self._s3_client = boto3.client(
                "s3",
                endpoint_url=self.s3_config.get("endpoint_url"),
                region_name=self.s3_config.get("region_name"),
                aws_access_key_id=self.s3_config.get("access_key"),
                aws_secret_access_key=self.s3_config.get("secret_key"),
            )
        return self._s3_client

    def _skip(self, conn, job_id, reason):
        """Mark a job refused on purpose.

        ``skipped`` is terminal and is not an error: a reset of stuck work
        must target ``failed`` only, or it would requeue rows that will be
        refused again.  *reason* starts with ``skipped: <code>:`` so that a
        status shared by several refusal causes can still be partitioned.
        """
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE text_extraction_queue SET "
                "  status = 'skipped', error = %(reason)s, updated_at = now() "
                "WHERE id = %(id)s AND status = 'processing'",
                {"reason": reason[:1000], "id": job_id},
            )
            conn.commit()
        log.info("Skipped job %d: %s", job_id, reason)

    def _defer(self, conn, job_id, delay, reason):
        """Re-queue a job later without spending one of its attempts.

        A Tika that is absent, restarting or mid-deploy says nothing about
        the job, so counting it as an attempt is what turned 102 transient
        failures into ``failed`` rows in #222.  ``attempts`` is decremented
        because the claim query already incremented it, and ``GREATEST``
        keeps it from going negative.
        """
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE text_extraction_queue SET "
                "  status = 'pending', "
                "  attempts = GREATEST(attempts - 1, 0), "
                "  deferrals = deferrals + 1, "
                "  not_before = now() + make_interval(secs => %(delay)s), "
                "  error = %(reason)s, updated_at = now() "
                "WHERE id = %(id)s AND status = 'processing'",
                {"delay": delay, "reason": reason[:1000], "id": job_id},
            )
            conn.commit()

    def _update_searchable_text(self, conn, zoid, extracted_text):
        """Merge extracted text into searchable_text via PL/pgSQL function.

        Does not commit: the caller commits together with the job's
        ``done`` status, or rolls both back.

        PostgreSQL text values cannot hold NUL, which some PDFs yield
        (#278).  The catalog stores every value without it (#305).  This
        module imports no Zope or Plone code, so it does not use
        ``plone.pgcatalog.utils.strip_nul`` for the one string.
        """
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pgcatalog_merge_extracted_text(%(zoid)s, %(text)s)",
                {"zoid": zoid, "text": extracted_text.replace("\x00", "")},
            )

    def shutdown(self):
        """Signal the worker to stop."""
        self._shutdown.set()


def main():
    """CLI entry point for standalone worker."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if httpx is None:
        logging.error(MISSING_EXTRA_HINT)
        sys.exit(1)

    dsn = os.environ.get("TIKA_WORKER_DSN")
    tika_url = os.environ.get("TIKA_WORKER_URL")
    if not dsn or not tika_url:
        logging.error(
            "TIKA_WORKER_DSN and TIKA_WORKER_URL environment variables are required.",
        )
        sys.exit(1)

    s3_config = None
    bucket = os.environ.get("TIKA_WORKER_S3_BUCKET")
    if bucket:
        s3_config = {
            "bucket_name": bucket,
            "endpoint_url": os.environ.get("TIKA_WORKER_S3_ENDPOINT_URL"),
            "region_name": os.environ.get("TIKA_WORKER_S3_REGION"),
            "access_key": os.environ.get("TIKA_WORKER_S3_ACCESS_KEY"),
            "secret_key": os.environ.get("TIKA_WORKER_S3_SECRET_KEY"),
        }

    if CONTENT_TYPES_ENV not in os.environ:
        log.warning(
            "%s is not set for the worker; using the default allowlist, "
            "which includes image types. Set it to the same value the Zope "
            "processes use, or rows they would no longer queue still get "
            "extracted here.",
            CONTENT_TYPES_ENV,
        )
    max_embedded = int(os.environ.get("TIKA_WORKER_MAX_EMBEDDED_RESOURCES", "1000"))
    poll_interval = int(os.environ.get("TIKA_WORKER_POLL_INTERVAL", "5"))
    http_timeout = float(os.environ.get("TIKA_WORKER_HTTP_TIMEOUT", "120"))

    worker = TikaWorker(
        dsn=dsn,
        tika_url=tika_url,
        s3_config=s3_config,
        poll_interval=poll_interval,
        max_embedded_resources=max_embedded,
        http_timeout=http_timeout,
    )

    def handle_signal(_sig, _frame):
        log.info("Received shutdown signal")
        worker.shutdown()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    worker.run()


if __name__ == "__main__":
    main()
