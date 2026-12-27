"""Startup initialization for plone.pgcatalog.

IDatabaseOpenedWithRoot subscriber that:
1. Detects the best search backend (BM25 or tsvector)
2. Registers the CatalogStateProcessor on the PGJsonbStorage
3. Syncs the IndexRegistry from each Plone site's portal_catalog
4. Creates GIN expression indexes for dynamically discovered TEXT indexes
5. Registers IPGIndexTranslator utilities for DateRecurringIndex instances
6. Registers IPGIndexTranslator utilities for DateRangeInRangeIndex instances
"""

from contextlib import nullcontext
from plone.pgcatalog import undo
from plone.pgcatalog.addons_compat.driri import DateRangeInRangeIndexTranslator
from plone.pgcatalog.backends import detect_and_set_backend
from plone.pgcatalog.columns import get_registry
from plone.pgcatalog.columns import IndexRegistry
from plone.pgcatalog.columns import IndexType
from plone.pgcatalog.columns import validate_identifier
from plone.pgcatalog.dri import DateRecurringIndexTranslator
from plone.pgcatalog.interfaces import IPGIndexTranslator
from plone.pgcatalog.processor import CatalogStateProcessor
from zope.component import provideUtility
from zope.component.hooks import site as site_context
from zope.component.interfaces import ISite

import hashlib
import inspect
import logging
import os
import psycopg
import threading
import transaction


__all__ = ["register_catalog_processor"]


log = logging.getLogger(__name__)

# In-process Tika worker thread reference (for testing/shutdown)
_worker_thread = None


def _get_main_storage(db):
    """Unwrap the main PGJsonbStorage from a ZODB.DB."""
    storage = db.storage
    # MVCC: db.storage may be the main storage or a wrapper
    main = getattr(storage, "_main", storage)
    return main


def _get_bm25_languages(db):
    """Read BM25 language configuration.

    Reads from ``PGCATALOG_BM25_LANGUAGES`` env var:
    - Comma-separated language codes (e.g. "en,de,fr,zh")
    - ``"auto"`` to detect from portal_languages at startup
    - Default: ``"en"`` (backward compatible with Phase 2)

    Returns:
        list of ISO 639-1 language codes, or None for default.
    """
    env_val = os.environ.get("PGCATALOG_BM25_LANGUAGES", "").strip()
    if not env_val:
        return None  # default to ["en"] in BM25Backend

    if env_val.lower() == "auto":
        return _detect_languages_from_db(db)

    return [lang.strip() for lang in env_val.split(",") if lang.strip()]


def _detect_languages_from_db(db):  # pragma: no cover
    """Read supported languages from portal_languages in the ZODB.

    Opens a temporary connection, finds Plone sites, reads their
    supported languages.  Falls back to None (default) on failure.
    """
    try:
        conn = db.open()
        try:
            root = conn.root()
            app = root.get("Application", root)
            for obj in app.values():
                portal_registry = getattr(obj, "portal_registry", None)
                if portal_registry is not None:
                    langs = portal_registry.get("plone.available_languages", [])
                    if langs:
                        log.info(
                            "Auto-detected BM25 languages from %s: %s",
                            getattr(obj, "getId", lambda: "?")(),
                            langs,
                        )
                        return langs
        finally:
            # Abort the implicit transaction before closing -- traversal
            # may have joined the connection to a transaction, and ZODB
            # refuses to close joined connections.
            try:
                transaction.abort()
            except Exception:
                pass
            conn.close()
    except Exception:
        log.debug("Could not auto-detect BM25 languages from ZODB", exc_info=True)
    return None


_DOCS_LOCALE_URL = (
    "https://plone-pgcatalog.cloudbrine.org/how-to/"
    "deploy-production.html#database-locale"
)


def _ctype_is_c(datctype):
    """Mirror PostgreSQL's ``lc_ctype_is_c()``: only these two names."""
    return datctype in ("C", "POSIX")


def check_lc_ctype(dsn):
    """Log an ERROR when the database's LC_CTYPE is C or POSIX (#228).

    With a C ctype the text search parser treats every non-ASCII character
    as a letter, so punctuation such as ``»``, ``–`` or ``…`` sticks to the
    neighbouring word and full-text queries silently miss.  Only
    ``datctype`` matters: a database with the builtin locale provider and
    ``LC_CTYPE 'C'`` looks correctly configured and is still affected.

    Does not stop the startup: an affected database keeps working, with
    incomplete full-text results, until it is migrated.

    Returns:
        the offending ``datctype``, or None when it is fine or unknown.
    """
    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            (datctype,) = conn.execute(
                "SELECT datctype FROM pg_database WHERE datname = current_database()"
            ).fetchone()
    except Exception:
        log.warning("Could not check the database lc_ctype", exc_info=True)
        return None
    if not _ctype_is_c(datctype):
        return None
    log.error(
        "The database has lc_ctype %r. Full-text search silently returns "
        "incomplete results: non-ASCII punctuation such as '»', '–' or '…' "
        "is glued to the adjacent word. Move the data to a database created "
        "with LC_CTYPE 'C.UTF-8' (the collation can stay 'C') and recatalog "
        "all content afterwards. See %s",
        datctype,
        _DOCS_LOCALE_URL,
    )
    return datctype


def register_catalog_processor(event):
    """IDatabaseOpenedWithRoot subscriber: register the processor.

    Called once at Zope startup when the database is opened.
    Detects the best search backend (BM25 or tsvector), then registers
    the CatalogStateProcessor on the PGJsonbStorage.
    The processor's ``get_schema_sql()`` provides DDL which is applied
    by the storage using its own connection (no REPEATABLE READ lock
    conflicts).

    Finally, syncs the IndexRegistry from each Plone site's
    portal_catalog so dynamic indexes are available before
    the first request.
    """
    db = event.database
    storage = _get_main_storage(db)
    if hasattr(storage, "register_state_processor"):
        # Detect search backend before registering (affects schema DDL)
        dsn = getattr(storage, "_dsn", None)
        languages = _get_bm25_languages(db)
        detect_and_set_backend(dsn, languages=languages)
        if dsn:
            check_lc_ctype(dsn)
            undo.warn_if_queue_not_empty(dsn)

        processor = CatalogStateProcessor()
        storage.register_state_processor(processor)
        log.info("Registered CatalogStateProcessor on %s", storage)
        undo.check_hook_support(storage)
        _sync_registry_from_db(db)
        # Defer index creation to first write transaction (#100).
        # At this point a ZODB Connection holds an open REPEATABLE READ
        # snapshot (ACCESS SHARE), which would block CREATE INDEX (needs
        # ACCESS EXCLUSIVE).  defer_startup_action() queues the work for
        # tpc_begin() when the read snapshot has been committed.
        _defer_index_actions(storage, processor)
        _backfill_extra_idx_columns(storage)

        # Enable refs prefetch for cataloged content objects only.
        # Non-content objects (BTrees, PersistentMappings, etc.) have
        # idx IS NULL and won't trigger prefetch.
        if hasattr(storage, "register_prefetch_refs_expr"):
            storage.register_prefetch_refs_expr(
                "CASE WHEN idx IS NOT NULL THEN refs END"
            )

        # Install move/rename optimization handlers
        from plone.pgcatalog.move import install_move_handlers

        install_move_handlers()

        # Optionally start in-process Tika extraction worker
        tika_url = os.environ.get("PGCATALOG_TIKA_URL", "").strip()
        tika_inprocess = os.environ.get("PGCATALOG_TIKA_INPROCESS", "").strip().lower()
        if tika_url and tika_inprocess in ("1", "true", "yes"):
            _start_inprocess_worker(dsn, tika_url, storage)
    else:
        log.debug("Storage %s does not support state processors", storage)


def _text_index_targets():
    """Return ``[(name, idx_key), ...]`` for dynamic TEXT indexes.

    These are the GIN expression indexes ``_make_ensure_text_indexes_action``
    would create (SearchableText, with ``idx_key=None``, is excluded).
    """
    registry = get_registry()
    return [
        (name, idx_key)
        for name, (idx_type, idx_key, _) in registry.items()
        if idx_type == IndexType.TEXT and idx_key is not None
    ]


def _field_index_targets():
    """Return ``[(name, idx_type, idx_key), ...]`` for dynamic btree indexes."""
    registry = get_registry()
    return [
        (name, idx_type, idx_key)
        for name, (idx_type, idx_key, _) in registry.items()
        if idx_type in _BTREE_INDEX_TYPES
        and idx_key is not None
        and idx_key not in _HARDCODED_IDX_KEYS
    ]


# Version of the expression used by the dynamic TEXT GIN indexes.  Bump when
# the expression in _text_index_expression() changes, so existing installs
# rebuild their indexes even when the IndexRegistry itself is unchanged.
# v2: slash normalization (#308).
_TEXT_INDEX_EXPRESSION_VERSION = "2"


def _index_set_version(targets):
    """Return a stable ``sha256:`` version for a set of index targets.

    The hash is order-independent and changes whenever the set of indexes
    (names, types, keys) changes, so the startup schema-version gate
    re-runs the deferred index action only when the registry changed (#78).
    """
    payload = "\n".join(sorted("|".join(str(part) for part in t) for t in targets))
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _text_index_version():
    """Version tag for the deferred TEXT index action.

    Combines the live registry targets with
    ``_TEXT_INDEX_EXPRESSION_VERSION``: a change to the index expression
    must re-run the action as well (#308).
    """
    return _index_set_version(
        [*_text_index_targets(), ("__expression__", _TEXT_INDEX_EXPRESSION_VERSION)]
    )


def _text_index_name(idx_key):
    """Name of the GIN expression index for a TEXT field."""
    return f"idx_os_cat_{idx_key.lower()}_tsv"


def _text_index_expression(idx_key):
    """SQL expression of the GIN index for a TEXT field.

    The query builder uses the same expression in :mod:`query`; both sides
    normalize words joined by a slash (#308).
    """
    from psycopg import sql as pgsql

    return pgsql.SQL(
        "to_tsvector('simple'::regconfig, "
        "pgcatalog_normalize_search_text(COALESCE(idx->>{idx_key}, '')))"
    ).format(idx_key=pgsql.Literal(idx_key))


def _drop_stale_text_index(conn, idx_name):
    """Drop *idx_name* when it was built without the slash normalizer.

    ``CREATE INDEX IF NOT EXISTS`` keeps an index with an older expression
    under the same name, which the changed query expression would no longer
    use.  Existing current indexes stay untouched (#308).
    """
    from psycopg import sql as pgsql

    with conn.cursor() as cur:
        cur.execute("SELECT pg_get_indexdef(to_regclass(%s))", (idx_name,))
        row = cur.fetchone()
    if not row or not row[0] or "pgcatalog_normalize_search_text" in row[0]:
        return
    conn.execute(
        pgsql.SQL("DROP INDEX IF EXISTS {}").format(pgsql.Identifier(idx_name))
    )
    log.info("Replacing text index %s with the slash-normalized expression", idx_name)


def _schema_sql_version(processor):
    """Return a ``sha256:`` version of the processor's catalog DDL.

    Used to tag the deferred ANALYZE: the extended statistics it populates
    are defined in ``get_schema_sql()``, so the ANALYZE should re-run exactly
    when that DDL changes.
    """
    sql = processor.get_schema_sql() or ""
    return "sha256:" + hashlib.sha256(sql.encode("utf-8")).hexdigest()


def _defer_supports_version(func):
    """Return True if *func* accepts a ``version`` keyword argument.

    Lets us tag deferred actions when running against a zodb-pgjsonb that
    supports the schema-version gate, while staying compatible with older
    releases whose ``defer_startup_action`` has no ``version`` parameter.
    """
    try:
        return "version" in inspect.signature(func).parameters
    except (TypeError, ValueError):
        return False


def _defer_index_actions(storage, processor):
    """Queue the deferred index/ANALYZE startup actions, version-tagged.

    Each action carries a version so the storage's double-checked
    schema-version gate (#78) lets replicas whose work is already current
    skip the startup advisory lock entirely.  Text/field index versions
    track the live IndexRegistry; the ANALYZE version tracks the catalog
    DDL.  Falls back to immediate creation when the storage has no
    ``defer_startup_action`` at all.
    """
    if not hasattr(storage, "defer_startup_action"):
        # Fallback for older zodb-pgjsonb without defer_startup_action.
        _ensure_text_indexes(storage)
        _ensure_field_indexes(storage)
        return

    use_version = _defer_supports_version(storage.defer_startup_action)

    def _defer(action, name, version):
        if use_version:
            storage.defer_startup_action(action, name, version=version)
        else:
            storage.defer_startup_action(action, name)

    _defer(
        _make_ensure_text_indexes_action(),
        "ensure_text_indexes",
        _text_index_version(),
    )
    _defer(
        _make_ensure_field_indexes_action(),
        "ensure_field_indexes",
        _index_set_version(_field_index_targets()),
    )
    _defer(
        _make_analyze_object_state_action(),
        "analyze_object_state",
        _schema_sql_version(processor),
    )
    _defer(
        _make_autovacuum_settings_action(),
        "autovacuum_settings",
        _AUTOVACUUM_SETTINGS_VERSION,
    )


def _make_ensure_text_indexes_action():
    """Return a callable(dsn) that creates text indexes when invoked.

    Captures the current IndexRegistry state.  The callable is passed
    to ``storage.defer_startup_action()`` and executed during the first
    write transaction when REPEATABLE READ locks are released.
    """
    text_indexes = _text_index_targets()
    if not text_indexes:
        return lambda dsn: None

    def _action(dsn):  # pragma: no cover
        try:
            from psycopg import sql as pgsql

            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("SET lock_timeout = '30s'")
                for name, idx_key in text_indexes:
                    validate_identifier(idx_key)
                    idx_name = _text_index_name(idx_key)
                    _drop_stale_text_index(conn, idx_name)
                    stmt = pgsql.SQL(
                        "CREATE INDEX IF NOT EXISTS {idx_name} "
                        "ON object_state USING gin ({expr}) "
                        "WHERE idx IS NOT NULL"
                    ).format(
                        idx_name=pgsql.Identifier(idx_name),
                        expr=_text_index_expression(idx_key),
                    )
                    conn.execute(stmt)
                    log.info("Ensured GIN text index %s for %s", idx_name, name)
        except Exception:
            log.warning(
                "Failed to create text expression indexes "
                "(lock timeout or other error) — "
                "text field queries may be slow until indexes are created. "
                "Indexes will be retried on next startup.",
                exc_info=True,
            )

    return _action


def _make_ensure_field_indexes_action():
    """Return a callable(dsn) that creates field indexes when invoked.

    Captures the current IndexRegistry state.  The callable is passed
    to ``storage.defer_startup_action()`` and executed during the first
    write transaction when REPEATABLE READ locks are released.
    """
    candidates = _field_index_targets()
    if not candidates:
        return lambda dsn: None

    def _action(dsn):  # pragma: no cover
        try:
            from psycopg import sql as pgsql

            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("SET lock_timeout = '30s'")
                for name, idx_type, idx_key in candidates:
                    validate_identifier(idx_key)
                    idx_name = f"idx_os_cat_{idx_key.lower()}"

                    if idx_type == IndexType.DATE:
                        expr = pgsql.SQL(
                            "pgcatalog_to_timestamptz(idx->>{key})"
                        ).format(key=pgsql.Literal(idx_key))
                    else:
                        expr = pgsql.SQL("(idx->>{key})").format(
                            key=pgsql.Literal(idx_key)
                        )

                    stmt = pgsql.SQL(
                        "CREATE INDEX IF NOT EXISTS {idx_name} "
                        "ON object_state ({expr}) "
                        "WHERE idx IS NOT NULL"
                    ).format(idx_name=pgsql.Identifier(idx_name), expr=expr)
                    conn.execute(stmt)
                    log.info(
                        "Ensured btree index %s for %s (%s)",
                        idx_name,
                        name,
                        idx_type.value,
                    )
        except Exception:
            log.warning(
                "Failed to create field expression indexes "
                "(lock timeout or other error) — "
                "custom field queries may be slow until indexes are created. "
                "Indexes will be retried on next startup.",
                exc_info=True,
            )

    return _action


# Bump when _AUTOVACUUM_SETTINGS changes, so replicas re-run the action.
_AUTOVACUUM_SETTINGS_VERSION = "1"
_AUTOVACUUM_SETTINGS = (
    "autovacuum_analyze_scale_factor = 0.01, autovacuum_analyze_threshold = 5000"
)


def _make_autovacuum_settings_action():
    """Return a callable(dsn) that tunes autoanalyze for object_state (#224).

    The default scale factor (10 %) is far too coarse for this table: it
    holds every ZODB object, and a recatalog changes the catalog columns of
    a minority of rows while JSONB/GIN plans depend on them heavily.  Keeps
    any ``autovacuum_analyze_*`` setting an operator made.

    The ALTER needs SHARE UPDATE EXCLUSIVE, which waits for a running
    (auto)vacuum.  This runs before the first write transaction, so it gives
    up after two seconds and tries again at the next startup.
    """

    def _action(dsn):
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                (options,) = conn.execute(
                    "SELECT coalesce(reloptions, '{}') FROM pg_class "
                    "WHERE oid = 'object_state'::regclass"
                ).fetchone()
                if any(o.startswith("autovacuum_analyze_") for o in options):
                    log.debug("object_state has its own autoanalyze settings")
                    return
                conn.execute("SET lock_timeout = '2s'")
                conn.execute(f"ALTER TABLE object_state SET ({_AUTOVACUUM_SETTINGS})")
                log.info("object_state autoanalyze set to %s", _AUTOVACUUM_SETTINGS)
        except Exception:
            log.warning(
                "Could not set the autovacuum settings of object_state; "
                "trying again at the next startup.",
                exc_info=True,
            )

    return _action


def _make_analyze_object_state_action():
    """Return a callable(dsn) that runs ANALYZE on object_state.

    PostgreSQL's planner needs ANALYZE to populate extended statistics
    objects (CREATE STATISTICS) created by CATALOG_INDEXES.  On fresh
    installs the first autovacuum cycle handles this.  On existing
    installs the table already has data when the new statistics are
    declared, so we run ANALYZE explicitly to make them effective
    immediately rather than waiting hours for autovacuum.

    Skips the ANALYZE if the extended statistics object already has
    populated data (running ANALYZE on a 100k-row table takes several
    seconds -- don't do it on every startup).

    Multi-pod note: ANALYZE is always safe to run concurrently.
    The skip check makes the typical case a single SELECT.
    """

    def _action(dsn):
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                # Skip if our marker stats object is already populated.
                # pg_stats_ext.n_distinct is NULL until the first ANALYZE
                # populates the object.
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT n_distinct FROM pg_stats_ext "
                        "WHERE tablename = 'object_state' "
                        "AND statistics_name = 'stts_os_type_state'"
                    )
                    row = cur.fetchone()
                if row is not None and row[0] is not None:
                    log.debug(
                        "ANALYZE object_state: stts_os_type_state already "
                        "populated -- skipping"
                    )
                    return

                log.info(
                    "ANALYZE object_state: populating extended statistics "
                    "(may take a few seconds on large tables)"
                )
                conn.execute("ANALYZE object_state")
                log.info("ANALYZE object_state: complete")
        except Exception:
            log.warning(
                "ANALYZE object_state failed -- extended statistics will "
                "be populated by autovacuum on the next cycle.",
                exc_info=True,
            )

    return _action


def _ensure_text_indexes(storage):  # pragma: no cover
    """Create GIN expression indexes for dynamically discovered TEXT indexes.

    For each TEXT-type index with idx_key != None (not SearchableText),
    creates a GIN expression index on to_tsvector('simple',
    pgcatalog_normalize_search_text(COALESCE(idx->>'{key}', ''))) if it
    doesn't already exist, replacing an index with an older expression.
    Uses an autocommit connection to avoid REPEATABLE READ lock conflicts.
    """
    registry = get_registry()
    text_indexes = [
        (name, idx_key)
        for name, (idx_type, idx_key, _) in registry.items()
        if idx_type == IndexType.TEXT and idx_key is not None
    ]
    if not text_indexes:
        return

    dsn = getattr(storage, "_dsn", None)
    if not dsn:
        return

    try:
        from psycopg import sql as pgsql

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET lock_timeout = '5s'")
            for name, idx_key in text_indexes:
                validate_identifier(idx_key)
                idx_name = _text_index_name(idx_key)
                _drop_stale_text_index(conn, idx_name)
                stmt = pgsql.SQL(
                    "CREATE INDEX IF NOT EXISTS {idx_name} "
                    "ON object_state USING gin ({expr}) "
                    "WHERE idx IS NOT NULL"
                ).format(
                    idx_name=pgsql.Identifier(idx_name),
                    expr=_text_index_expression(idx_key),
                )
                conn.execute(stmt)
                log.info("Ensured GIN text index %s for %s", idx_name, name)
    except Exception:
        log.warning(
            "Failed to create text expression indexes "
            "(lock timeout or other error) — "
            "text field queries may be slow until indexes are created. "
            "Indexes will be retried on next startup.",
            exc_info=True,
        )


# Hardcoded index names from schema.py — skip these in auto-creation
_HARDCODED_IDX_KEYS = frozenset(
    {
        "path",
        "path_parent",
        "path_depth",
        "modified",
        "created",
        "effective",
        "expires",
        "sortable_title",
        "portal_type",
        "review_state",
        "UID",
    }
)

# Index types that benefit from a btree expression index
_BTREE_INDEX_TYPES = frozenset(
    {IndexType.FIELD, IndexType.DATE, IndexType.BOOLEAN, IndexType.UUID}
)


def _ensure_field_indexes(storage):  # pragma: no cover
    """Create btree expression indexes for dynamically discovered catalog indexes.

    For each FIELD/DATE/BOOLEAN/UUID index with an idx_key not already
    covered by hardcoded indexes in schema.py, creates a btree expression
    index on ``(idx->>'{key}')``.  DATE indexes use the
    ``pgcatalog_to_timestamptz()`` wrapper for proper ordering.

    KEYWORD indexes are skipped --- they use GIN ``?|`` queries which are
    handled by the existing GIN index on ``idx``.

    Uses an autocommit connection to avoid REPEATABLE READ lock conflicts.
    """
    registry = get_registry()
    candidates = [
        (name, idx_type, idx_key)
        for name, (idx_type, idx_key, _) in registry.items()
        if idx_type in _BTREE_INDEX_TYPES
        and idx_key is not None
        and idx_key not in _HARDCODED_IDX_KEYS
    ]
    if not candidates:
        return

    dsn = getattr(storage, "_dsn", None)
    if not dsn:
        return

    try:
        from psycopg import sql as pgsql

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET lock_timeout = '5s'")
            for name, idx_type, idx_key in candidates:
                validate_identifier(idx_key)
                idx_name = f"idx_os_cat_{idx_key.lower()}"

                if idx_type == IndexType.DATE:
                    expr = pgsql.SQL("pgcatalog_to_timestamptz(idx->>{key})").format(
                        key=pgsql.Literal(idx_key)
                    )
                else:
                    expr = pgsql.SQL("(idx->>{key})").format(key=pgsql.Literal(idx_key))

                stmt = pgsql.SQL(
                    "CREATE INDEX IF NOT EXISTS {idx_name} "
                    "ON object_state ({expr}) "
                    "WHERE idx IS NOT NULL"
                ).format(idx_name=pgsql.Identifier(idx_name), expr=expr)
                conn.execute(stmt)
                log.info(
                    "Ensured btree index %s for %s (%s)",
                    idx_name,
                    name,
                    idx_type.value,
                )
    except Exception:
        log.warning(
            "Failed to create field expression indexes "
            "(lock timeout or other error) --- "
            "custom field queries may be slow until indexes are created. "
            "Indexes will be retried on next startup.",
            exc_info=True,
        )


_BACKFILL_BATCH = 5000


def _array_from_idx(key):
    """SQL for a TEXT[] from the JSON array under *key*; ``{}`` when empty.

    ``array_agg()`` over no rows is NULL, and the batch loop would select
    a row with an empty array again forever (#301).
    """
    return (
        "COALESCE((SELECT array_agg(value) "
        f"FROM jsonb_array_elements_text(idx->'{key}')), '{{}}')"
    )


# (column, idx key, JSON type the value must have, SQL for the value)
_BACKFILLS = (
    ("object_provides", "object_provides", "array", _array_from_idx("object_provides")),
    (
        "allowed_roles",
        "allowedRolesAndUsers",
        "array",
        _array_from_idx("allowedRolesAndUsers"),
    ),
    ("meta", "@meta", "object", "idx->'@meta'"),
)


def _backfill_column(conn, col_name, idx_key, json_type, value_sql):
    """Fill *col_name* from idx in batches.

    Only rows whose value has the expected JSON type are selected.  Rows
    from early betas carry ``object_provides: null``, which
    ``jsonb_array_elements_text()`` rejects; they need a recatalog,
    which upgrade step 10 does (#301).
    """
    # Check if column exists (may not if DDL hasn't run yet)
    try:
        conn.execute(f"SELECT 1 FROM object_state WHERE {col_name} IS NULL LIMIT 1")
    except Exception:
        return

    where = (
        "idx IS NOT NULL AND idx ? %(key)s "
        "AND jsonb_typeof(idx->%(key)s) = %(type)s "
        f"AND {col_name} IS NULL"
    )
    params = {"key": idx_key, "type": json_type, "batch": _BACKFILL_BATCH}
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS cnt FROM object_state WHERE {where}", params)
        total = cur.fetchone()[0]
    if total == 0:
        return

    log.info(
        "Backfilling %s for %d rows (batch size %d)",
        col_name,
        total,
        _BACKFILL_BATCH,
    )
    done = 0
    while True:
        with conn.cursor() as cur:
            cur.execute(
                f"UPDATE object_state SET {col_name} = {value_sql} "
                "WHERE zoid IN ("
                f"  SELECT zoid FROM object_state WHERE {where} LIMIT %(batch)s"
                ")",
                params,
            )
            updated = cur.rowcount
        if updated == 0:
            break
        done += updated
        log.info("Backfill %s: %d / %d rows", col_name, done, total)
    log.info("Backfill %s complete: %d rows", col_name, done)


def _backfill_extra_idx_columns(storage):
    """Backfill dedicated columns from idx JSONB for extracted keys.

    Runs at startup after schema DDL.  Processes rows where the dedicated
    column is NULL but the key exists in idx JSONB.  Each batch is a small
    UPDATE with autocommit (short lock, no long transactions).
    Safe to re-run (idempotent via IS NULL check).  A failing column does
    not stop the others.
    """
    dsn = getattr(storage, "_dsn", None)
    if not dsn:
        return

    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET lock_timeout = '5s'")
            for col_name, idx_key, json_type, value_sql in _BACKFILLS:
                try:
                    _backfill_column(conn, col_name, idx_key, json_type, value_sql)
                except Exception:
                    log.warning(
                        "Failed to backfill %s from idx (lock timeout or other "
                        "error). Will retry on next startup.",
                        col_name,
                        exc_info=True,
                    )
    except Exception:
        log.warning(
            "Failed to backfill extra idx columns (cannot connect). "
            "Will retry on next startup.",
            exc_info=True,
        )


def _register_dri_translators(catalog):  # pragma: no cover
    """Discover DateRecurringIndex instances and register IPGIndexTranslator utilities.

    Called during startup after sync_from_catalog.  Reads per-index config
    (recurdef_attr, until_attr) from the ZCatalog index objects and registers
    a DateRecurringIndexTranslator utility for each.

    NOTE: DRI fields are also in META_TYPE_MAP as IndexType.DATE, so they
    appear in the IndexRegistry and get auto-created btree indexes via
    _ensure_field_indexes.  The query builder checks for an IPGIndexTranslator
    FIRST, so the rrule query logic takes priority over _handle_date.
    """
    try:
        indexes = catalog._catalog.indexes
    except AttributeError:
        return

    for name, index_obj in indexes.items():
        if getattr(index_obj, "meta_type", None) != "DateRecurringIndex":
            continue
        translator = DateRecurringIndexTranslator(
            date_attr=name,
            recurdef_attr=getattr(index_obj, "attr_recurdef", ""),
            until_attr=getattr(index_obj, "attr_until", ""),
        )
        provideUtility(translator, IPGIndexTranslator, name=name)
        log.info(
            "Registered DRI translator for index %r (recurdef=%r)",
            name,
            translator.recurdef_attr,
        )


def _register_driri_translators(catalog):  # pragma: no cover
    """Discover DateRangeInRangeIndex instances and register IPGIndexTranslator utilities.

    Called during startup after sync_from_catalog.  Reads startindex/endindex
    config from the ZCatalog index objects and registers a
    DateRangeInRangeIndexTranslator utility for each.
    """
    try:
        indexes = catalog._catalog.indexes
    except AttributeError:
        return

    for name, index_obj in indexes.items():
        if getattr(index_obj, "meta_type", None) != "DateRangeInRangeIndex":
            continue
        startindex = getattr(index_obj, "startindex", None)
        endindex = getattr(index_obj, "endindex", None)
        if not startindex or not endindex:
            log.warning(
                "DateRangeInRangeIndex %r missing startindex/endindex config",
                name,
            )
            continue
        translator = DateRangeInRangeIndexTranslator(
            startindex=startindex,
            endindex=endindex,
        )
        provideUtility(translator, IPGIndexTranslator, name=name)
        log.info(
            "Registered DRIRI translator for index %r (start=%r, end=%r)",
            name,
            startindex,
            endindex,
        )


def _child_id(obj):
    """Id of a Zope root child for log messages, '?' if it has none."""
    try:
        return str(obj.getId())
    except Exception:
        return "?"


_registry_sync_lock = threading.Lock()


def _sync_catalog(registry, catalog):
    """Fill *registry* from *catalog* and register its index translators."""
    registry.sync_from_catalog(catalog)
    _register_dri_translators(catalog)
    _register_driri_translators(catalog)


def _site_hook(obj):
    """Set *obj* as the site while its catalog is read, if it is one.

    A ``_catalog`` without ``__parent__`` (a site whose 1 -> 2 upgrade step
    ran on a ghost) finds its catalog only through ``getSite()`` (#301).
    """
    if ISite.providedBy(obj):
        return site_context(obj)
    return nullcontext()


def ensure_registry(catalog):
    """Sync an empty IndexRegistry from *catalog*; True if it has indexes.

    The startup sync can fail.  An idx extracted from an empty registry
    is ``{}``, which the processor stores as NULL: the write would remove
    the object from the catalog (#301).  The registry is filled as a fresh
    instance and swapped in, so a concurrent writer never extracts from a
    half-filled one.
    """
    registry = get_registry()
    if len(registry):
        return True
    with _registry_sync_lock:
        if len(registry):
            return True
        fresh = IndexRegistry()
        try:
            _sync_catalog(fresh, catalog)
        except Exception:
            log.error("Cannot sync the empty IndexRegistry", exc_info=True)
            return False
        if not len(fresh):
            return False
        registry.replace_from(fresh)
    log.warning(
        "IndexRegistry was empty; synced it from portal_catalog on the first "
        "catalog write (%d indexes, %d metadata).  The startup log tells why "
        "the startup sync failed (#301).",
        len(registry),
        len(registry.metadata),
    )
    return True


def _sync_registry_from_db(db):  # pragma: no cover
    """Populate the IndexRegistry from portal_catalog at startup.

    Opens a temporary ZODB connection, traverses the root to find
    Plone sites with portal_catalog, and syncs the registry from
    each catalog's registered indexes and metadata.
    """
    registry = get_registry()
    conn = db.open()
    try:
        root = conn.root()
        app = root.get("Application", root)
        children = list(app.values())
        synced = 0
        for obj in children:
            catalog = getattr(obj, "portal_catalog", None)
            if catalog is not None and hasattr(catalog, "_catalog"):
                synced += 1
                try:
                    with _site_hook(obj):
                        _sync_catalog(registry, catalog)
                    log.info(
                        "IndexRegistry synced from %s/portal_catalog (%d indexes, %d metadata)",
                        getattr(obj, "getId", lambda: "?")(),
                        len(registry),
                        len(registry.metadata),
                    )
                except Exception:
                    log.error(
                        "Failed to sync IndexRegistry from portal_catalog — "
                        "catalog queries may return incorrect results until next restart",
                        exc_info=True,
                    )
        if not synced:
            log.warning(
                "IndexRegistry: no portal_catalog found among the children of "
                "the Zope root (%s); it stays empty, so queries on any index "
                "but the builtin ones fall back to exact equality on idx and "
                "can return wrong results. Restart once the Plone site exists "
                "(#229).",
                ", ".join(_child_id(obj) for obj in children) or "none",
            )
    except Exception:
        log.error(
            "Could not sync IndexRegistry from ZODB — "
            "catalog queries may return incorrect results until next restart",
            exc_info=True,
        )
    finally:
        # Abort the implicit transaction before closing -- traversal
        # may have joined the connection to a transaction, and ZODB
        # refuses to close joined connections.
        try:
            transaction.abort()
        except Exception:
            pass
        conn.close()


def _start_inprocess_worker(dsn, tika_url, storage):  # pragma: no cover
    """Start Tika extraction worker as a daemon thread inside the Zope process.

    The thread opens its own PG connection and HTTP client -- it shares
    nothing with Zope's ZODB connections.  Marked ``daemon=True`` so it
    dies automatically when Zope shuts down.
    """
    global _worker_thread

    if not dsn:
        log.warning("Cannot start in-process Tika worker: no DSN available")
        return

    try:
        from plone.pgcatalog.tika_worker import TikaWorker
    except ImportError:
        log.warning(
            "Cannot start in-process Tika worker: "
            "httpx not installed (pip install plone.pgcatalog[tika])"
        )
        return

    # Build S3 config from storage if available
    s3_config = None
    s3_client = getattr(storage, "_s3_client", None)
    if s3_client is not None:
        s3_config = {
            "bucket_name": getattr(s3_client, "_bucket_name", None),
            "endpoint_url": getattr(s3_client, "_endpoint_url", None),
            "region_name": getattr(s3_client, "_region_name", None),
        }

    worker = TikaWorker(dsn=dsn, tika_url=tika_url, s3_config=s3_config)
    thread = threading.Thread(
        target=worker.run,
        name="tika-extraction-worker",
        daemon=True,
    )
    thread.start()
    _worker_thread = thread
    log.info("Started in-process Tika extraction worker (tika=%s)", tika_url)
