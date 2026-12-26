"""CatalogStateProcessor for zodb-pgjsonb integration.

Integrates with zodb-pgjsonb's state processor infrastructure to write
catalog index data as extra PG columns atomically alongside the object
state during tpc_vote.
"""

from plone.pgcatalog import undo
from plone.pgcatalog.backends import get_backend
from plone.pgcatalog.columns import compute_path_info
from plone.pgcatalog.columns import extract_extra_idx_columns
from plone.pgcatalog.columns import get_extra_idx_columns
from plone.pgcatalog.columns import subtree_like
from plone.pgcatalog.gopip import sync_folder_ranks
from plone.pgcatalog.mimetypes import content_types_from_env
from plone.pgcatalog.mimetypes import matches
from plone.pgcatalog.pending import _MISSING
from plone.pgcatalog.pending import pop_all_partial_pending
from plone.pgcatalog.pending import pop_all_pending_gopip
from plone.pgcatalog.pending import pop_all_pending_moves
from plone.pgcatalog.pending import pop_pending
from plone.pgcatalog.schema import CATALOG_CHANGE_SEQ
from plone.pgcatalog.schema import CATALOG_COLUMNS
from plone.pgcatalog.schema import CATALOG_FUNCTIONS
from plone.pgcatalog.schema import CATALOG_INDEXES
from plone.pgcatalog.schema import CATALOG_LANG_FUNCTION
from plone.pgcatalog.schema import RRULE_FUNCTIONS
from plone.pgcatalog.schema import SLOW_QUERY_TABLE
from plone.pgcatalog.schema import TEXT_EXTRACTION_QUEUE
from plone.pgcatalog.schema import UNDO_QUEUE
from plone.pgcatalog.utils import strip_nul
from psycopg.types.json import Json
from zodb_pgjsonb import ExtraColumn

import json
import logging
import os


__all__ = ["ANNOTATION_KEY", "CatalogStateProcessor"]


log = logging.getLogger(__name__)

# ── Tika configuration (opt-in via env vars) ─────────────────────────

TIKA_URL = os.environ.get("PGCATALOG_TIKA_URL", "").strip()

# Built from the shared definition in mimetypes.py, which the worker uses
# too.  The name stays here because catalog.py and the tests import it.
TIKA_CONTENT_TYPES = content_types_from_env(os.environ)


def _should_extract(content_type):
    """Check if a content type should be sent to Tika for extraction."""
    return matches(content_type, TIKA_CONTENT_TYPES)


def _collect_ref_oids(state):
    """Extract integer zoids from all ``@ref`` markers in a JSON state.

    *state* may be a dict (already parsed) or a JSON string (from the
    ``decode_zodb_record_for_pg_json`` fast path).

    Returns a list of int zoids found in the state.  Handles both
    compact forms: ``{"@ref": "hex_oid"}`` and
    ``{"@ref": ["hex_oid", "mod.Cls"]}``.
    """
    if isinstance(state, str):
        try:
            state = json.loads(state)
        except (json.JSONDecodeError, TypeError):
            return []

    refs = []

    def _walk(obj):
        if isinstance(obj, dict):
            ref = obj.get("@ref")
            if ref is not None:
                hex_oid = ref[0] if isinstance(ref, list) else ref
                if isinstance(hex_oid, str) and len(hex_oid) == 16:
                    try:
                        refs.append(int(hex_oid, 16))
                    except ValueError:
                        pass
            else:
                for v in obj.values():
                    _walk(v)
        elif isinstance(obj, list):
            for item in obj:
                _walk(item)

    _walk(state)
    return refs


def _parse_ref_marker(obj):
    """Return ``(zoid, class_name)`` for a persistent ref object, else None."""
    if not isinstance(obj, dict):
        return None
    ref = obj.get("@ref")
    if ref is None:
        return None
    if isinstance(ref, list):
        hex_oid = ref[0] if ref else None
        class_name = ref[1] if len(ref) > 1 and isinstance(ref[1], str) else None
    else:
        hex_oid, class_name = ref, None
    if not isinstance(hex_oid, str) or len(hex_oid) != 16:
        return None
    try:
        return int(hex_oid, 16), class_name
    except ValueError:
        return None


def _inline_named_blob_type(obj):
    """Content type of an inline NamedBlob* value object, else None."""
    cls = obj.get("@cls")
    parts = cls if isinstance(cls, list) else [cls]
    if "_blob" not in obj and not any(
        isinstance(part, str) and "NamedBlob" in part for part in parts
    ):
        return None
    content_type = obj.get("contentType")
    if isinstance(content_type, str) and content_type.strip():
        return content_type
    return None


def _collect_ref_details(state):
    """Extract @ref markers with their class name and inline content type.

    Unlike :func:`_collect_ref_oids`, this keeps the metadata needed to
    gate each blob by its own MIME type (#184).  A persistent NamedBlob*
    wrapper ref carries only its class name here; its ``contentType`` lives
    in the wrapper state, read during enqueue.  An inline NamedBlob* value
    object (a dict with ``_blob`` and ``contentType``) carries its type
    next to the blob ref, so it is attached here.

    Returns a list of dicts with ``zoid``, ``class_name`` and
    ``content_type`` (the latter None when unknown).
    """
    if isinstance(state, str):
        try:
            state = json.loads(state)
        except (json.JSONDecodeError, TypeError):
            return []
    if not isinstance(state, (dict, list)):
        return []

    details = []

    def _walk(obj, inline_type=None):
        if isinstance(obj, dict):
            parsed = _parse_ref_marker(obj)
            if parsed is not None:
                zoid, class_name = parsed
                details.append(
                    {
                        "zoid": zoid,
                        "class_name": class_name,
                        "content_type": inline_type,
                    }
                )
                return
            own_type = _inline_named_blob_type(obj)
            if own_type is not None:
                inline_type = own_type
            for value in obj.values():
                _walk(value, inline_type)
        elif isinstance(obj, list):
            for item in obj:
                _walk(item, inline_type)

    _walk(state)
    return details


def _looks_like_blob_ref(class_name):
    """Whether an @ref class name names a blob or NamedBlob* wrapper."""
    return isinstance(class_name, str) and (
        "NamedBlob" in class_name or "Blob" in class_name
    )


def _ref_is_extractable(detail, object_extractable):
    """Cheap process()-time prefilter before wrapper states are fetched."""
    own_type = detail["content_type"]
    if own_type is not None:
        return _should_extract(own_type)
    if object_extractable:
        return True
    class_name = detail["class_name"]
    # Without a class name a compact ref cannot be ruled out cheaply; the
    # wrapper state or object-level fallback decides during enqueue.
    return class_name is None or _looks_like_blob_ref(class_name)


def _select_tika_refs(state, object_type):
    """Blob refs worth resolving, with inline content types by ref OID.

    The object-level ``mime_type`` remains a fallback for legacy direct
    blob refs that carry no own type, but it no longer gates secondary
    fields.  Refs that already carry a non-extractable inline type are
    dropped; the rest are gated per blob once wrapper states are read.
    """
    object_extractable = _should_extract(object_type)
    blob_refs = []
    ref_content_types = {}
    seen = set()
    for detail in _collect_ref_details(state):
        if not _ref_is_extractable(detail, object_extractable):
            continue
        zoid = detail["zoid"]
        if zoid in seen:
            if detail["content_type"] is not None:
                ref_content_types.setdefault(zoid, detail["content_type"])
            continue
        seen.add(zoid)
        blob_refs.append(zoid)
        if detail["content_type"] is not None:
            ref_content_types[zoid] = detail["content_type"]
    return blob_refs, ref_content_types


def _wrapper_content_type(state):
    """The MIME type recorded on a NamedBlob* wrapper state, or None."""
    if isinstance(state, str):
        try:
            state = json.loads(state)
        except (json.JSONDecodeError, TypeError):
            return None
    if not isinstance(state, dict):
        return None
    content_type = state.get("contentType")
    if isinstance(content_type, str) and content_type.strip():
        return content_type
    return None


# Annotation key set by catalog_object() on persistent objects.
# The processor pops it from the JSON state before writing to PG.
ANNOTATION_KEY = "_pgcatalog_pending"


def _partial_meta_update(idx_updates):
    """Pop ``@meta`` from a partial update; return its SET clause and params.

    The ``@meta`` of a partial update is a patch for the ``meta`` column
    (#296): keys with a value are set, keys with ``None`` are removed, all
    other keys of the stored value stay.
    """
    patch = idx_updates.pop("@meta", None)
    if not patch:
        return "", {}
    return (
        ", meta = (COALESCE(meta, '{}'::jsonb) - %(meta_removed)s::text[])"
        " || %(meta_patch)s::jsonb",
        {
            "meta_removed": [name for name, value in patch.items() if value is None],
            "meta_patch": Json(
                {name: value for name, value in patch.items() if value is not None}
            ),
        },
    )


_PATH_MOVE_SQL = """
    UPDATE object_state SET
        path = %(new)s || substring(path FROM length(%(old)s) + 1),
        parent_path = %(new)s || substring(parent_path FROM length(%(old)s) + 1),
        path_depth = path_depth + %(dd)s
    WHERE path LIKE %(like)s
"""


def _apply_path_move(cursor, old_prefix, new_prefix, depth_delta):
    """Move the rows strictly below ``old_prefix`` to ``new_prefix``.

    One UPDATE per moved subtree; the moved object itself is reindexed
    separately.  Touches the typed path columns only, idx carries no
    path keys (#132).  The LIKE pattern is escaped: an unescaped ``_``
    in ``old_prefix`` also matched siblings such as ``my-folder`` (#314).
    """
    cursor.execute(
        _PATH_MOVE_SQL,
        {
            "old": old_prefix,
            "new": new_prefix,
            "dd": depth_delta,
            "like": subtree_like(old_prefix),
        },
    )


class CatalogStateProcessor:
    """Extracts ``_pgcatalog_pending`` from object state -> extra PG columns.

    Works with zodb-pgjsonb's state processor infrastructure.
    When ``_pgcatalog_pending`` is a dict, catalog data is written.
    When it is ``None`` (sentinel), all catalog columns are NULLed (uncatalog).
    """

    def get_extra_columns(self):
        extra = [
            ExtraColumn(col.column_name, col.value_expr)
            for col in get_extra_idx_columns()
        ]
        return [
            ExtraColumn("path", "%(path)s"),
            ExtraColumn("parent_path", "%(parent_path)s"),
            ExtraColumn("path_depth", "%(path_depth)s"),
            ExtraColumn("idx", "%(idx)s"),
            *extra,
            *get_backend().get_extra_columns(),
        ]

    def get_schema_sql(self):
        """Return DDL for catalog columns, functions, and indexes.

        Applied by PGJsonbStorage.register_state_processor() using
        the storage's own connection -- no REPEATABLE READ lock conflicts.
        Includes rrule_plpgsql functions for DateRecurringIndex support.
        Appends backend-specific DDL (e.g. BM25 column + index).
        When Tika is configured, also includes queue table + merge function.
        """
        backend = get_backend()
        base = (
            CATALOG_COLUMNS
            + CATALOG_FUNCTIONS
            + CATALOG_LANG_FUNCTION
            + CATALOG_INDEXES
            + RRULE_FUNCTIONS
            + backend.get_schema_sql()
        )
        base += CATALOG_CHANGE_SEQ
        base += SLOW_QUERY_TABLE
        base += UNDO_QUEUE
        if TIKA_URL:
            base += TEXT_EXTRACTION_QUEUE
            base += backend.get_extraction_update_sql()
        return base

    def __init__(self):
        # Accumulated per-transaction Tika extraction candidates.
        # Populated during process(), consumed during finalize().
        self._tika_candidates = []
        # Flag: did this transaction modify catalog data?
        # Set by process() when it returns column data.
        # Consumed by finalize() to increment pgcatalog_change_seq.
        self._catalog_changed = False

    def process(self, zoid, class_mod, class_name, state):
        # Look up pending data from the thread-local store (set by
        # catalog_object / uncatalog_object via set_pending).
        pending = pop_pending(zoid)
        if pending is _MISSING:
            # Also check state dict for backward compat / direct use.
            # state may be a JSON string (from decode_zodb_record_for_pg_json)
            # or a dict (from decode_zodb_record_for_pg).
            state_dict = state
            if isinstance(state, str):
                try:
                    state_dict = json.loads(state)
                except (json.JSONDecodeError, TypeError):
                    return None
            if isinstance(state_dict, dict) and ANNOTATION_KEY in state_dict:
                pending = state_dict.pop(ANNOTATION_KEY)
            else:
                return None

        log.debug(
            "CatalogStateProcessor.process: zoid=%d class=%s.%s",
            zoid,
            class_mod,
            class_name,
        )

        self._catalog_changed = True

        if pending is None:
            # Uncatalog sentinel: NULL all catalog columns
            result = {
                "path": None,
                "parent_path": None,
                "path_depth": None,
                "idx": None,
                "searchable_text": None,
            }
            for col in get_extra_idx_columns():
                result[col.column_name] = None
            result.update(get_backend().uncatalog_extra())
            return result

        # PostgreSQL text and jsonb values cannot hold NUL (#305).  Every
        # column below is computed from ``pending``, BM25 text included.
        pending = strip_nul(pending)

        # Accumulate Tika extraction candidates.  The object-level
        # mime_type from idx JSONB (#90) is only a fallback for legacy
        # blob refs without their own type; secondary blob fields are
        # gated per blob against each blob's own content type (#184).
        if TIKA_URL:
            idx_data = pending.get("idx")
            content_type = idx_data.get("mime_type") if idx_data else None
            blob_refs, ref_content_types = _select_tika_refs(state, content_type)
            if blob_refs:
                candidate = {
                    "zoid": zoid,
                    "content_type": content_type,
                    "blob_refs": blob_refs,
                }
                if ref_content_types:
                    candidate["ref_content_types"] = ref_content_types
                self._tika_candidates.append(candidate)

        # Normal catalog: extract registered extra idx columns
        idx = pending.get("idx")
        extra_values = extract_extra_idx_columns(idx)

        # Path data lives in typed columns only.  parent_path and path_depth
        # are derived from the canonical `path` field — not from idx.
        # See: docs/plans/2026-04-15-strip-path-from-idx-jsonb.md (#132)
        path = pending.get("path")
        if path:
            parent_path, path_depth = compute_path_info(path)
        else:
            parent_path, path_depth = None, None

        result = {
            "path": path,
            "parent_path": parent_path,
            "path_depth": path_depth,
            "idx": Json(idx) if idx else None,
            "searchable_text": pending.get("searchable_text"),
            **extra_values,
        }
        result.update(get_backend().process_search_data(pending))
        return result

    def finalize(self, cursor):
        """Execute partial idx updates, bulk path moves, and enqueue Tika jobs.

        Called by zodb-pgjsonb after batch object writes, using the
        same cursor (same PG transaction).  Partial updates are
        registered by ``reindexObject(idxs=[...])`` for objects that
        don't need full ZODB serialization.

        Bulk path moves are registered by the move optimization wrappers
        (``plone.pgcatalog.move``) and executed here as single SQL UPDATEs
        per moved subtree.

        When Tika is configured, also checks which committed zoids have
        associated blobs and enqueues them for text extraction.
        """
        partial = pop_all_partial_pending()
        if partial:
            for zoid, raw_updates in partial.items():
                # PostgreSQL text and jsonb values cannot hold NUL (#305).
                idx_updates = strip_nul(raw_updates)
                meta_set, meta_params = _partial_meta_update(idx_updates)
                # Extract extra idx columns before merging into idx JSONB
                extra = extract_extra_idx_columns(idx_updates)
                extra_set = "".join(
                    f", {col} = %({col})s"
                    for col, val in extra.items()
                    if val is not None
                )
                extra_params = {
                    col: val for col, val in extra.items() if val is not None
                }
                cursor.execute(
                    "UPDATE object_state SET "
                    "idx = COALESCE(idx, '{}'::jsonb) || %(patch)s::jsonb"
                    f"{meta_set}{extra_set} "
                    "WHERE zoid = %(zoid)s AND idx IS NOT NULL",
                    {
                        "zoid": zoid,
                        "patch": Json(idx_updates),
                        **meta_params,
                        **extra_params,
                    },
                )

        # Execute bulk path moves (one SQL per moved subtree).
        # Touches typed columns only — idx no longer carries path keys.
        # See: docs/plans/2026-04-15-strip-path-from-idx-jsonb.md (#132)
        moves = pop_all_pending_moves()
        for old_prefix, new_prefix, depth_delta in moves:
            _apply_path_move(cursor, old_prefix, new_prefix, depth_delta)
            log.info(
                "Bulk path update: %s -> %s (%+d depth)",
                old_prefix,
                new_prefix,
                depth_delta,
            )

        # Resync getObjPositionInParent ranks for containers whose ordering
        # changed (#216).  Registered by the gopip subscriber via a
        # beforeCommitHook; one read + minimal-write UPDATE per container.
        # Must run after the bulk path moves so parent_path is final.
        gopip_rows = 0
        for parent_path, ordered_ids in pop_all_pending_gopip().items():
            gopip_rows += sync_folder_ranks(cursor, parent_path, ordered_ids)
        if gopip_rows:
            log.debug("gopip resync: %d rank rows updated", gopip_rows)

        # Enqueue Tika extraction jobs for blobs in this transaction
        if TIKA_URL and self._tika_candidates:
            self._enqueue_tika_jobs(cursor)

        # Increment catalog change counter if any catalog data was modified.
        # Used by the query cache instead of MAX(tid) — avoids invalidation
        # on non-catalog ZODB writes (scales, sessions, etc.) (#94).
        catalog_changed = self._catalog_changed or partial or moves or gopip_rows
        self._catalog_changed = False
        if catalog_changed:
            try:
                cursor.execute("SELECT nextval('pgcatalog_change_seq')")
            except Exception:
                pass  # sequence may not exist yet (first startup)

    def undone(self, cursor, tid, restored, deleted, entries=None):
        """zodb-pgjsonb hook: transaction *tid* is being undone.

        Called in the undo's PG transaction before anything is written.
        Hides the affected catalog rows and queues them for the follow-up
        (see :mod:`plone.pgcatalog.undo`).  ``process()`` answers None for
        the restored states, so the hidden columns stay hidden; the flag
        makes ``finalize()`` bump the query cache counter in the same
        transaction.
        """
        if undo.hide_undone(cursor, tid, restored, deleted, entries):
            self._catalog_changed = True

    def _enqueue_tika_jobs(self, cursor):
        """Enqueue text extraction jobs for blobs committed in this txn.

        Content objects (File/Image) reference blobs either directly
        (legacy/Archetypes: content state carries a ``ZODB.blob.Blob``
        ``@ref``) or via a wrapper (Dexterity NamedBlobFile/Image:
        content state ``@ref`` points at the wrapper, whose own state
        carries the ``ZODB.blob.Blob`` ``@ref``).

        Resolution is two-step:
        1. Look up all candidate refs in ``blob_state``.
        2. For refs with no blob row, fetch their ``object_state`` row
           (the wrapper), extract inner ``@ref`` OIDs and the wrapper's
           own ``contentType``, look those OIDs up in ``blob_state``.

        The queue row stores the *inner* Blob OID as ``blob_zoid`` —
        the worker fetches blob data from ``blob_state`` using it.
        Each blob is gated and queued with its own MIME type (#184);
        the object-level ``content_type`` is only the legacy fallback.
        """
        candidates = self._tika_candidates
        self._tika_candidates = []

        # Collect all referenced oids across all candidates
        all_refs = set()
        for c in candidates:
            all_refs.update(c["blob_refs"])
        if not all_refs:
            return

        # Step 1: direct lookup in blob_state
        cursor.execute(
            "SELECT DISTINCT ON (zoid) zoid, tid FROM blob_state "
            "WHERE zoid = ANY(%(zoids)s) ORDER BY zoid, tid DESC",
            {"zoids": list(all_refs)},
        )
        blob_rows = {row["zoid"]: row["tid"] for row in cursor.fetchall()}

        # Step 2: resolve wrapper refs via object_state second hop
        wrapper_to_inner, wrapper_types = self._resolve_wrapper_refs(
            cursor, all_refs - set(blob_rows), blob_rows
        )

        if not blob_rows:
            return

        seen_blobs = set()
        for c in candidates:
            self._enqueue_candidate(
                cursor, c, blob_rows, wrapper_to_inner, wrapper_types, seen_blobs
            )

    def _resolve_wrapper_refs(self, cursor, unresolved, blob_rows):
        """Second hop: resolve wrapper OIDs to inner Blob OIDs and types.

        (Dexterity NamedBlobFile/Image: content -> wrapper -> blob.)
        Extends *blob_rows* with the inner Blob rows found and returns
        ``(wrapper_to_inner, wrapper_types)``: the mapping of
        ``wrapper_oid -> list[inner_oid]`` and the wrapper's own
        ``contentType`` per wrapper OID.  The content type comes from the
        wrapper state so each blob can be gated and queued with its own
        type (#184).
        """
        wrapper_to_inner = {}
        wrapper_types = {}
        if not unresolved:
            return wrapper_to_inner, wrapper_types

        cursor.execute(
            "SELECT DISTINCT ON (zoid) zoid, state FROM object_state "
            "WHERE zoid = ANY(%(zoids)s) ORDER BY zoid, tid DESC",
            {"zoids": list(unresolved)},
        )
        inner_refs = set()
        for row in cursor.fetchall():
            wrapper_oid, wrapper_state = row["zoid"], row["state"]
            inner = list(dict.fromkeys(_collect_ref_oids(wrapper_state)))
            if inner:
                wrapper_to_inner[wrapper_oid] = inner
                inner_refs.update(inner)
            wrapper_types[wrapper_oid] = _wrapper_content_type(wrapper_state)

        if inner_refs:
            cursor.execute(
                "SELECT DISTINCT ON (zoid) zoid, tid FROM blob_state "
                "WHERE zoid = ANY(%(zoids)s) ORDER BY zoid, tid DESC",
                {"zoids": list(inner_refs)},
            )
            for row in cursor.fetchall():
                blob_rows[row["zoid"]] = row["tid"]
        return wrapper_to_inner, wrapper_types

    def _enqueue_candidate(
        self, cursor, candidate, blob_rows, wrapper_to_inner, wrapper_types, seen_blobs
    ):
        """Insert queue rows for one content candidate's blob refs.

        Each blob's effective content type is its inline type, the
        wrapper's own ``contentType``, or the legacy object-level
        ``mime_type`` fallback, in that order.  Blobs whose effective
        type is not in the allowlist are skipped (#184).
        """
        content_zoid = candidate["zoid"]
        fallback_type = candidate.get("content_type")
        ref_types = candidate.get("ref_content_types") or {}
        for ref_zoid in candidate["blob_refs"]:
            if ref_zoid in blob_rows:
                # Direct hit: content ref is a Blob OID
                content_type = ref_types.get(ref_zoid) or fallback_type
                self._enqueue_blob(
                    cursor,
                    content_zoid,
                    ref_zoid,
                    blob_rows,
                    content_type,
                    seen_blobs,
                )
            elif ref_zoid in wrapper_to_inner:
                # Wrapper hit: content ref is a NamedBlob* wrapper;
                # enqueue for each resolvable inner Blob OID.
                content_type = (
                    ref_types.get(ref_zoid)
                    or wrapper_types.get(ref_zoid)
                    or fallback_type
                )
                for inner_zoid in wrapper_to_inner[ref_zoid]:
                    if inner_zoid in blob_rows:
                        self._enqueue_blob(
                            cursor,
                            content_zoid,
                            inner_zoid,
                            blob_rows,
                            content_type,
                            seen_blobs,
                        )

    def _enqueue_blob(
        self, cursor, content_zoid, blob_zoid, blob_rows, content_type, seen_blobs
    ):
        """Gate one resolved blob by type and insert its queue row once."""
        if blob_zoid in seen_blobs or not _should_extract(content_type):
            return
        seen_blobs.add(blob_zoid)
        self._insert_queue_row(
            cursor,
            content_zoid,
            blob_zoid,
            blob_rows[blob_zoid],
            content_type,
        )

    def _insert_queue_row(self, cursor, zoid, blob_zoid, tid, content_type):
        # A full reindex rewrote searchable_text without the extracted text,
        # so a finished job for the same blob version has to run again (#244).
        # pending: already queued.  skipped: the allowlist would refuse it
        # again.  Replaced by a stored extraction column in #247.
        cursor.execute(
            "INSERT INTO text_extraction_queue "
            "  (zoid, blob_zoid, tid, content_type) "
            "VALUES (%(zoid)s, %(blob_zoid)s, %(tid)s, %(ct)s) "
            "ON CONFLICT (blob_zoid, tid) DO UPDATE SET "
            "  zoid = EXCLUDED.zoid, content_type = EXCLUDED.content_type, "
            "  status = 'pending', attempts = 0, deferrals = 0, error = NULL, "
            "  not_before = now(), updated_at = now() "
            "WHERE text_extraction_queue.status NOT IN ('pending', 'skipped')",
            {
                "zoid": zoid,
                "blob_zoid": blob_zoid,
                "tid": tid,
                "ct": content_type,
            },
        )
