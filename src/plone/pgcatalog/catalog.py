"""PlonePGCatalogTool — PostgreSQL-backed catalog for Plone.

Standalone catalog tool (no ZCatalog inheritance) that delegates index
extraction to plone.indexer and obtains its PG connection from the
zodb-pgjsonb storage's connection pool.  Registered as ``portal_catalog``
via GenericSetup.

Index extraction uses the dynamic ``IndexRegistry`` from ``columns.py``,
which is populated at startup from each Plone site's ZCatalog indexes
(via ``sync_from_catalog()``).  Custom index types not in the registry
can be handled by ``IPGIndexTranslator`` utilities.

Module structure:
- ``extraction.py`` — index value extraction from content objects
- ``maintenance.py`` — standalone PG maintenance ops, compat shims
- ``search.py`` — core search executor (``_run_search``)
"""

from AccessControl import ClassSecurityInfo
from AccessControl import getSecurityManager
from AccessControl.class_init import InitializeClass
from AccessControl.Permissions import manage_zcatalog_entries
from AccessControl.Permissions import manage_zcatalog_indexes
from AccessControl.Permissions import search_zcatalog
from Acquisition import aq_base
from App.special_dtml import DTMLFile
from collections import deque
from contextlib import contextmanager
from OFS.Folder import Folder
from plone.pgcatalog import undo
from plone.pgcatalog.backends import BM25Backend
from plone.pgcatalog.backends import get_backend
from plone.pgcatalog.brain import CatalogSearchResults
from plone.pgcatalog.brain import PGCatalogBrain
from plone.pgcatalog.columns import DERIVED_INDEX_KEYS
from plone.pgcatalog.columns import get_registry
from plone.pgcatalog.extraction import extract_from_translators
from plone.pgcatalog.extraction import extract_idx
from plone.pgcatalog.extraction import extract_searchable_text
from plone.pgcatalog.extraction import obj_to_zoid
from plone.pgcatalog.extraction import wrap_object
from plone.pgcatalog.gopip import register_parent
from plone.pgcatalog.indexing import uncatalog_object as _sql_uncatalog
from plone.pgcatalog.interfaces import IPGCatalogTool
from plone.pgcatalog.interfaces import IPGIndexTranslator
from plone.pgcatalog.maintenance import _CatalogCompat
from plone.pgcatalog.maintenance import _commit_and_minimize
from plone.pgcatalog.maintenance import _is_catalogable
from plone.pgcatalog.maintenance import _make_unsupported
from plone.pgcatalog.maintenance import _REBUILD_BATCH
from plone.pgcatalog.maintenance import _traverse
from plone.pgcatalog.maintenance import _UNSUPPORTED
from plone.pgcatalog.maintenance import analyze_object_state
from plone.pgcatalog.maintenance import clear_catalog_data
from plone.pgcatalog.pending import _get_pending
from plone.pgcatalog.pending import _local
from plone.pgcatalog.pending import note_pool
from plone.pgcatalog.pending import set_partial_pending
from plone.pgcatalog.pending import set_pending
from plone.pgcatalog.pgindex import PGCatalogIndexes
from plone.pgcatalog.pool import discard_request_connection
from plone.pgcatalog.pool import get_pool
from plone.pgcatalog.pool import get_request_connection
from plone.pgcatalog.pool import get_storage_connection
from plone.pgcatalog.processor import ANNOTATION_KEY
from plone.pgcatalog.query import _MAX_PATHS
from plone.pgcatalog.query import apply_security_filters
from plone.pgcatalog.search import _build_results
from plone.pgcatalog.search import _PendingBrain
from plone.pgcatalog.search import _run_search
from plone.pgcatalog.startup import ensure_registry
from Products.CMFCore.indexing import filterTemporaryItems
from Products.CMFCore.permissions import AccessInactivePortalContent
from Products.CMFCore.utils import _checkPermission
from Products.CMFCore.utils import UniqueObject
from Products.ZCatalog.interfaces import IZCatalog
from urllib.parse import quote_plus
from zExceptions import BadRequest
from zExceptions import Unauthorized
from ZODB.utils import p64
from zope.component import queryUtility
from zope.component.hooks import getSite
from zope.interface import implementer

import logging
import warnings


log = logging.getLogger(__name__)

# getAllBrains() reads the committed rows in batches of this size (#276).
_ALL_BRAINS_BATCH = 1000

# class_mod prefixes that are never content objects — safe to skip during
# catalog rebuild.  These cover ~96% of rows in a typical Plone database.
_EXCLUDE_CLASS_MODS = (
    "BTrees.",
    "ZODB.blob",
    "persistent.mapping",
    "persistent.list",
    "Persistence.mapping",
    "plone.namedfile.file",
    "z3c.relationfield.relation",
    "plone.scale.storage",
    "plone.contentrules.engine.assignments",
    "plone.app.textfield.value",
)


# ---------------------------------------------------------------------------
# PlonePGCatalogTool
# ---------------------------------------------------------------------------


@implementer(IPGCatalogTool, IZCatalog)
class PlonePGCatalogTool(UniqueObject, Folder):
    """PostgreSQL-backed catalog tool for Plone.

    Standalone implementation (no ZCatalog inheritance) that stores all
    catalog data in PostgreSQL via the ``idx`` JSONB column.  PG connections
    are borrowed from the zodb-pgjsonb storage's connection pool.
    """

    id = "portal_catalog"
    meta_type = "PG Catalog Tool"
    security = ClassSecurityInfo()
    # Default roles match ZCatalog: search is public, management is Manager-only
    security.setPermissionDefault(manage_zcatalog_entries, ("Manager",))
    security.setPermissionDefault(manage_zcatalog_indexes, ("Manager",))
    security.setPermissionDefault(search_zcatalog, ("Anonymous", "Manager"))

    # -- Read access: Search ZCatalog ----------------------------------------
    security.declareProtected(search_zcatalog, "searchResults")
    security.declareProtected(search_zcatalog, "__call__")
    security.declareProtected(search_zcatalog, "indexes")
    security.declareProtected(search_zcatalog, "schema")
    security.declareProtected(search_zcatalog, "getpath")
    security.declareProtected(search_zcatalog, "getrid")
    security.declareProtected(search_zcatalog, "getIndexDataForRID")
    security.declareProtected(search_zcatalog, "uniqueValuesFor")
    security.declareProtected(search_zcatalog, "search")
    security.declareProtected(search_zcatalog, "all_meta_types")
    # Unsupported stubs — same permission as ZCatalog so callers get
    # NotImplementedError, not Unauthorized.
    # Methods MUST be defined in the class body (not via post-hoc setattr)
    # because ObjectManager.__class_init__ calls InitializeClass at class
    # creation time, before module-level code after the class block runs.
    security.declareProtected(search_zcatalog, "getAllBrains")
    searchAll = _make_unsupported("searchAll", _UNSUPPORTED["searchAll"])
    security.declareProtected(search_zcatalog, "searchAll")
    getobject = _make_unsupported("getobject", _UNSUPPORTED["getobject"])
    security.declareProtected(search_zcatalog, "getobject")
    getMetadataForUID = _make_unsupported(
        "getMetadataForUID", _UNSUPPORTED["getMetadataForUID"]
    )
    security.declareProtected(search_zcatalog, "getMetadataForUID")
    getMetadataForRID = _make_unsupported(
        "getMetadataForRID", _UNSUPPORTED["getMetadataForRID"]
    )
    security.declareProtected(search_zcatalog, "getMetadataForRID")
    getIndexDataForUID = _make_unsupported(
        "getIndexDataForUID", _UNSUPPORTED["getIndexDataForUID"]
    )
    security.declareProtected(search_zcatalog, "getIndexDataForUID")
    index_objects = _make_unsupported("index_objects", _UNSUPPORTED["index_objects"])
    security.declareProtected(search_zcatalog, "index_objects")

    # -- Write access: Manage ZCatalog Entries -------------------------------
    security.declareProtected(manage_zcatalog_entries, "catalog_object")
    security.declareProtected(manage_zcatalog_entries, "uncatalog_object")
    security.declareProtected(manage_zcatalog_entries, "refreshCatalog")
    security.declareProtected(manage_zcatalog_entries, "reindexIndex")
    security.declareProtected(manage_zcatalog_entries, "clearFindAndRebuild")
    security.declareProtected(manage_zcatalog_entries, "manage_catalogClear")
    security.declareProtected(manage_zcatalog_entries, "manage_catalogReindex")
    security.declareProtected(manage_zcatalog_entries, "manage_catalogRebuild")

    # -- Index management: Manage ZCatalogIndex Entries ----------------------
    security.declareProtected(manage_zcatalog_indexes, "addIndex")
    security.declareProtected(manage_zcatalog_indexes, "delIndex")
    security.declareProtected(manage_zcatalog_indexes, "addColumn")
    security.declareProtected(manage_zcatalog_indexes, "delColumn")
    security.declareProtected(manage_zcatalog_indexes, "getIndexObjects")

    # -- ZMI pages: Manage ZCatalog Entries ----------------------------------
    security.declareProtected(manage_zcatalog_entries, "manage_catalogView")
    security.declareProtected(manage_zcatalog_entries, "manage_catalogAdvanced")
    security.declareProtected(manage_zcatalog_entries, "manage_objectInformation")
    security.declareProtected(
        manage_zcatalog_entries, "manage_catalogIndexesAndMetadata"
    )
    security.declareProtected(manage_zcatalog_entries, "manage_reindexIndex")
    security.declareProtected(manage_zcatalog_entries, "manage_get_tika_status")
    security.declareProtected(manage_zcatalog_entries, "manage_slowQueries")
    security.declareProtected(manage_zcatalog_entries, "manage_get_slow_query_stats")
    security.declareProtected(
        manage_zcatalog_entries, "manage_get_slow_query_threshold"
    )
    security.declareProtected(manage_zcatalog_entries, "manage_clear_slow_queries")
    security.declareProtected(manage_zcatalog_entries, "manage_get_managed_indexes")
    security.declareProtected(manage_zcatalog_entries, "manage_explain_slow_query")
    security.declareProtected(manage_zcatalog_entries, "manage_apply_index")
    security.declareProtected(manage_zcatalog_entries, "manage_drop_index")
    security.declareProtected(manage_zcatalog_entries, "manage_get_cache_stats")
    security.declareProtected(manage_zcatalog_entries, "manage_clear_cache")
    security.declareProtected(manage_zcatalog_entries, "manage_get_catalog_summary")
    security.declareProtected(manage_zcatalog_entries, "manage_processUndoQueue")
    security.declareProtected(manage_zcatalog_entries, "manage_get_catalog_objects")
    security.declareProtected(manage_zcatalog_entries, "manage_get_object_detail")
    security.declareProtected(
        manage_zcatalog_entries, "manage_get_indexes_and_metadata"
    )

    # -- Private methods (Python-only, no through-the-web access) ------------
    security.declarePrivate("allow_inactive")
    security.declarePrivate("unrestrictedSearchResults")
    security.declarePrivate("_unrestrictedSearchResults")
    security.declarePrivate("_listAllowedRolesAndUsers")
    security.declarePrivate("_increment_counter")
    security.declarePrivate("indexObject")
    security.declarePrivate("unindexObject")
    security.declarePrivate("reindexObject")
    security.declarePrivate("_indexObject")
    security.declarePrivate("_unindexObject")
    security.declarePrivate("_reindexObject")

    _counter = None

    manage_options = (
        {"action": "manage_catalogView", "label": "Catalog"},
        {"action": "manage_catalogAdvanced", "label": "Advanced"},
        {"action": "manage_catalogIndexesAndMetadata", "label": "Indexes & Metadata"},
        {"action": "manage_slowQueries", "label": "Slow Queries"},
    )

    # Simplified Advanced tab: only Update Catalog and Clear and Rebuild.
    # ZCatalog's subtransactions and progress logging don't apply to PG.
    manage_catalogAdvanced = DTMLFile("www/catalogAdvanced", globals())

    # PG-backed Catalog tab and object detail view.
    manage_catalogView = DTMLFile("www/catalogView", globals())
    manage_objectInformation = DTMLFile("www/catalogObjectInformation", globals())

    # Merged Indexes & Metadata tab.
    manage_catalogIndexesAndMetadata = DTMLFile(
        "www/catalogIndexesAndMetadata", globals()
    )

    # Slow Queries tab.
    manage_slowQueries = DTMLFile("www/catalogSlowQueries", globals())

    # Wrap each index with PGIndex — provides PG-backed _index and uniqueValues().
    Indexes = PGCatalogIndexes()

    def __init__(self, id=None):  # noqa: A002
        if id is not None:
            self.id = id
        # Pass parent=self so _CatalogCompat's `indexes` view can find
        # this tool even through bare attribute access (see #137).
        self._catalog = _CatalogCompat(parent=self)

    # -- Methods copied from CMFPlone.CatalogTool (group-aware security) ----

    def _listAllowedRolesAndUsers(self, user):
        """Return roles + groups for security filtering (from CMFPlone)."""
        result = user.getRoles()
        if "Anonymous" in result:
            return ["Anonymous"]
        result = list(result)
        if hasattr(aq_base(user), "getGroups"):
            groups = [f"user:{x}" for x in user.getGroups()]
            if groups:
                result = result + groups
        result.insert(0, f"user:{user.getId()}")
        result.append("Anonymous")
        return result

    def _increment_counter(self):
        pass  # no-op: counter is derived from MAX(tid)

    @security.private
    def getCounter(self):
        """Return a monotonically increasing counter for cache invalidation.

        Uses ``pgcatalog_change_seq`` — only increments on actual catalog
        writes (catalog_object, uncatalog_object, reindex, move).
        Non-catalog ZODB writes (scales, sessions, etc.) don't affect it.
        """
        try:
            conn = self._get_pg_read_connection()
            with conn.cursor() as cur:
                cur.execute("SELECT last_value FROM pgcatalog_change_seq")
                row = cur.fetchone()
            return row["last_value"] if row and row["last_value"] else 0
        except Exception:
            return 0

    # -- ZCatalog-compatible API (PG-backed) --------------------------------

    def indexes(self):
        """Return list of index names (from _catalog.indexes)."""
        return list(self._catalog.indexes.keys())

    def schema(self):
        """Return list of metadata column names (from IndexRegistry)."""
        return sorted(get_registry().metadata)

    def addIndex(self, name, index_type, extra=None):
        """Add an index object to _catalog.indexes and sync IndexRegistry.

        Args:
            name: index name
            index_type: either a string (meta_type like 'FieldIndex')
                        or an index object implementing IPluggableIndex
            extra: extra configuration (passed to index constructor)
        """
        from Products.PluginIndexes.interfaces import IPluggableIndex

        if isinstance(index_type, str):
            # Resolve type string to index class via Products.meta_types
            # (same approach as ZCatalog.addIndex — query all_meta_types
            # with IPluggableIndex filter)
            products = self.all_meta_types(interfaces=(IPluggableIndex,))
            base = None
            for info in products:
                if info.get("name") == index_type:
                    base = info.get("instance")
                    break

            if base is None:
                raise ValueError(f"Unknown index type: {index_type!r}")

            # Each index type has its own constructor signature —
            # inspect to pass the right args (same as ZCatalog)
            varnames = base.__init__.__code__.co_varnames
            if "extra" in varnames:
                index_obj = base(name, extra=extra, caller=self)
            elif "caller" in varnames:
                index_obj = base(name, caller=self)
            else:
                index_obj = base(name)
        elif IPluggableIndex.providedBy(index_type):
            index_obj = index_type
        else:
            raise ValueError(f"Invalid index_type: {index_type!r}")

        self._catalog.indexes[name] = index_obj

        # Sync to IndexRegistry
        from plone.pgcatalog.columns import META_TYPE_MAP
        from plone.pgcatalog.columns import SPECIAL_INDEXES

        meta_type = getattr(index_obj, "meta_type", None)
        idx_type = META_TYPE_MAP.get(meta_type) if meta_type else None
        if idx_type is not None:
            idx_key = None if name in SPECIAL_INDEXES else name
            source_attrs = None
            if hasattr(index_obj, "getIndexSourceNames"):
                try:
                    source_attrs = list(index_obj.getIndexSourceNames())
                except Exception:
                    pass
            if not source_attrs:
                source_attrs = [name]
            get_registry().register(name, idx_type, idx_key, source_attrs)

    def delIndex(self, name):
        """Remove an index from _catalog.indexes."""
        if name in self._catalog.indexes:
            del self._catalog.indexes[name]

    def addColumn(self, name, default_value=None):
        """Register a metadata column in the IndexRegistry."""
        get_registry().add_metadata(name)
        # Persist in _catalog.schema so sync_from_catalog() finds it on restart
        self._catalog.schema[name] = len(self._catalog.schema)

    def delColumn(self, name):
        """Remove a metadata column from the IndexRegistry."""
        get_registry().metadata.discard(name)
        self._catalog.schema.pop(name, None)

    def getIndexObjects(self):
        """Return list of index objects (wrapped via PGCatalogIndexes)."""
        result = []
        for name in self._catalog.indexes:
            idx = self.Indexes._getOb(name, None)
            if idx is not None:
                result.append(idx)
        return result

    def getIndexDataForRID(self, rid):
        """Return idx JSONB dict for a record ID (ZOID)."""
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT idx FROM object_state WHERE zoid = %(zoid)s",
                {"zoid": int(rid)},
            )
            row = cur.fetchone()
        if row is None:
            return {}
        return row["idx"] or {}

    def manage_catalogClear(self, REQUEST=None, RESPONSE=None, URL1=None):
        """Clear all catalog data (ZMI action)."""
        with self._pg_connection() as conn:
            clear_catalog_data(conn)
        if RESPONSE is not None:
            RESPONSE.redirect(
                URL1 + "/manage_catalogAdvanced?manage_tabs_message=Catalog+cleared."
            )

    def manage_catalogReindex(self, REQUEST=None, RESPONSE=None, URL1=None):
        """Re-catalog all currently indexed objects (ZMI action)."""
        self.refreshCatalog(clear=0)
        if RESPONSE is not None:
            RESPONSE.redirect(
                URL1 + "/manage_catalogAdvanced?manage_tabs_message=Catalog+updated."
            )

    def manage_catalogRebuild(self, REQUEST=None, RESPONSE=None, URL1=None):
        """Clear and rebuild all catalog data (ZMI action)."""
        self.clearFindAndRebuild()
        if RESPONSE is not None:
            RESPONSE.redirect(
                URL1 + "/manage_catalogAdvanced?manage_tabs_message=Catalog+rebuilt."
            )

    def uniqueValuesFor(self, name):
        """Return unique values for the given index name."""
        return tuple(self.Indexes._getOb(name).uniqueValues())

    # -- Deprecated proxy methods -------------------------------------------

    def search(self, *args, **kw):
        """Deprecated: use searchResults() instead."""
        warnings.warn(
            "portal_catalog.search() is deprecated, use searchResults() instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.searchResults(*args, **kw)

    @contextmanager
    def _pg_connection(self):
        """Get a connection, preferring request-scoped reuse.

        If a request-scoped connection exists (created by a prior call
        in the same Zope request), reuses it without pool overhead.
        Otherwise, borrows from the pool and returns it at context exit.

        ``searchResults()`` calls ``get_request_connection()`` to
        establish the thread-local conn; subsequent ``_pg_connection()``
        calls within the same request find and reuse it.
        """
        # Check for request-scoped connection (set by searchResults)
        existing = getattr(_local, "pgcat_conn", None)
        if existing is not None and not existing.closed:
            yield existing
            return
        if existing is not None:
            # Closed server-side: free its pool slot before borrowing (#246)
            discard_request_connection()

        # Fallback: borrow from pool (tests, maintenance, no request)
        pool = get_pool(self)
        conn = pool.getconn()
        try:
            yield conn
        finally:
            pool.putconn(conn)

    def _get_pg_read_connection(self):
        """Get PG connection for catalog read queries.

        Prefers the ZODB storage instance's connection so catalog queries
        share the same REPEATABLE READ snapshot as object loads.
        Falls back to a pool connection for tests/scripts without ZODB.
        """
        conn = get_storage_connection(self)
        if conn is not None:
            return conn

        # Fallback: pool connection (tests, scripts, non-ZODB contexts)
        pool = get_pool(self)
        return get_request_connection(pool)

    # -- Write path (PG annotation only, no ZCatalog BTrees) -----------------

    def _set_pg_annotation(self, obj, uid=None):
        """Register pending catalog data for a persistent object.

        Stores catalog data in a thread-local registry (not on the
        object itself) to avoid CMFEditions version copies inheriting
        the annotation.  The CatalogStateProcessor reads from the
        same registry during tpc_vote.

        Must be called DURING the request (before ZODB serializes the
        object), not from the IndexQueue's before_commit hook.

        Returns True if data was registered, False otherwise.
        """
        if uid is None:
            try:
                uid = "/".join(obj.getPhysicalPath())
            except AttributeError:
                log.warning(
                    "_set_pg_annotation: no getPhysicalPath on %s", type(obj).__name__
                )
                return False

        if not uid.startswith("/"):
            log.warning(
                "_set_pg_annotation: refusing non-rooted path %r for %s; "
                "detached object reindexed? (#290)",
                uid,
                type(obj).__name__,
            )
            return False

        if not ensure_registry(self):
            log.error(
                "_set_pg_annotation: IndexRegistry is empty, not cataloging %s: "
                "an idx from an empty registry removes it from the catalog (#301)",
                uid,
            )
            return False

        zoid = self._obj_to_zoid(obj)

        wrapper = self._wrap_object(obj)
        idx = self._extract_idx(wrapper)
        searchable_text = self._extract_searchable_text(wrapper)

        # Path data lives in typed columns only.  The typed `path` column
        # is set below via pending_data["path"]; parent_path and path_depth
        # are derived from it by CatalogStateProcessor.
        # See: docs/plans/2026-04-15-strip-path-from-idx-jsonb.md (#132)

        pending_data = {
            "path": uid,
            "idx": idx,
            "searchable_text": searchable_text,
        }

        if zoid is None:
            # New object: _p_oid not yet assigned by ZODB (OIDs are assigned
            # during Connection.commit(), after before-commit hooks run).
            # Store catalog data directly in the object's __dict__ as
            # ANNOTATION_KEY.  When ZODB later calls storage.store() for this
            # object, CatalogStateProcessor.process() finds and pops the key
            # from the JSON state before writing to PG, so it does not persist
            # in the database.  Safe for new objects because CMFEditions does
            # not version content at creation time.
            log.debug(
                "_set_pg_annotation: no _p_oid on %s at %s, using __dict__ fallback",
                type(obj).__name__,
                uid,
            )
            try:
                obj.__dict__[ANNOTATION_KEY] = pending_data
            except AttributeError:
                log.warning(
                    "_set_pg_annotation: can't store annotation on %s (no __dict__)",
                    type(obj).__name__,
                )
                return False
            return True

        set_pending(zoid, pending_data)
        # Mark the object as dirty so ZODB stores it (triggering the processor)
        obj._p_changed = True
        # The indexer wrote the dense position; let the folder's rank sync
        # put the row back in order (#245).
        register_parent(obj)
        log.debug(
            "_set_pg_annotation: SET on %s zoid=%d path=%s",
            type(obj).__name__,
            zoid,
            uid,
        )
        return True

    def _partial_reindex(self, obj, idxs):
        """Perform a lightweight partial reindex for specific indexes.

        Extracts only the requested index values and registers a JSONB
        merge update.  Does NOT set ``_p_changed`` — avoids ZODB
        serialization.

        Args:
            obj: persistent object
            idxs: list/tuple of index names to reindex

        Returns:
            True if partial reindex was registered, False otherwise
            (caller should fall through to full reindex).
        """
        zoid = self._obj_to_zoid(obj)
        if zoid is None:
            return False
        # A detached object falls through so that _set_pg_annotation refuses
        # it with the single non-rooted-path warning (#290).
        if not self.__url(obj).startswith("/"):
            return False
        # An empty registry extracts nothing; the full path refuses (#301).
        if not ensure_registry(self):
            return False

        # effectiveRange is a view on the effective and expires keys and is
        # reindexed through them.  SearchableText and path need a full
        # reindex because they use dedicated columns, not idx JSONB (#284).
        registry = get_registry()
        names = []
        for name in idxs:
            names.extend(DERIVED_INDEX_KEYS.get(name, (name,)))
        for name in names:
            entry = registry.get(name)
            if entry is not None and entry[1] is None:  # idx_key is None
                return False

        wrapper = self._wrap_object(obj)
        idx_updates = self._extract_idx(wrapper, idxs=names)

        if not idx_updates:
            return True  # Nothing to update, but partial path handled it

        set_partial_pending(zoid, idx_updates)
        # A transaction with only partial updates never reaches the storage;
        # the pending data manager then applies them through this pool (#249).
        try:
            note_pool(get_pool(self))
        except RuntimeError:
            log.debug("no PG pool for %r; partial-only commit cannot apply", self)
        if "getObjPositionInParent" in idx_updates:
            register_parent(obj)  # dense position, see _set_pg_annotation
        return True

    def __url(self, ob):
        return "/".join(ob.getPhysicalPath())

    def indexObject(self, object):  # noqa: A002
        """Queue-aware: enqueue index request (or direct if queue disabled).

        ``CatalogAware.indexObject()`` calls this for newly-added
        content.  We set the annotation NOW because the IndexQueue
        defers the actual ``catalog_object()`` call to ``before_commit``
        which is too late (ZODB has already serialized the object).

        Does NOT delegate to ZCatalog — all catalog data flows to
        PostgreSQL via CatalogStateProcessor during tpc_vote.

        During move operations, returns immediately — descendants' paths
        will be fixed by a single bulk SQL UPDATE in finalize().

        Detached, request-parented and no-longer-contained objects are
        skipped, mirroring CMFCore's queue-aware ``indexObject`` (#290).
        """
        from plone.pgcatalog.move import is_move_in_progress

        if is_move_in_progress():
            return
        obj = filterTemporaryItems(object)
        if obj is None:
            log.debug(
                "indexObject: skipping detached or temporary %s", type(object).__name__
            )
            return
        self._set_pg_annotation(obj)

    def unindexObject(self, object):  # noqa: A002
        """Queue-aware: enqueue unindex request.

        During move operations, returns immediately — no need to NULL
        paths that will be bulk-updated.

        Detached and request-parented objects are skipped, mirroring
        CMFCore's queue-aware ``unindexObject`` (#290).  The containment
        check is off (``checkId=False``) so a late unindex of an object
        already removed from its parent still uncatalogs.
        """
        from plone.pgcatalog.move import is_move_in_progress

        if is_move_in_progress():
            return
        obj = filterTemporaryItems(object, checkId=False)
        if obj is None:
            log.debug(
                "unindexObject: skipping detached or temporary %s",
                type(object).__name__,
            )
            return
        url = self.__url(obj)
        self.uncatalog_object(url)

    def reindexObject(self, object, idxs=None, update_metadata=1, uid=None):  # noqa: A002
        """Reindex an object, optionally only specific indexes.

        When ``idxs`` is a non-empty list, performs a lightweight partial
        reindex: extracts only the requested index values and registers
        a JSONB merge update (no ZODB serialization, no ``_p_changed``).

        When ``idxs`` is empty/None, performs a full reindex.

        Detached, request-parented and no-longer-contained objects are
        skipped before any work, mirroring CMFCore's queue-aware
        ``reindexObject`` (#290).
        """
        obj = filterTemporaryItems(object)
        if obj is None:
            log.debug(
                "reindexObject: skipping detached or temporary %s",
                type(object).__name__,
            )
            return
        if idxs and self._partial_reindex(obj, idxs):
            return
        self._set_pg_annotation(obj, uid)

    # -- Direct (non-queued) methods called by CMFCore.indexing.PortalCatalogProcessor

    def _indexObject(self, object):  # noqa: A002
        """Direct index — called by IndexQueue processor."""
        url = self.__url(object)
        self.catalog_object(object, url)

    def _unindexObject(self, object):  # noqa: A002
        """Direct unindex — called by IndexQueue processor."""
        url = self.__url(object)
        self.uncatalog_object(url)

    def _reindexObject(self, object, idxs=None, update_metadata=1, uid=None):  # noqa: A002
        """Direct reindex — called by IndexQueue processor."""
        if uid is None:
            uid = self.__url(object)
        if idxs:
            idxs = [i for i in idxs if i in self._catalog.indexes]
        self.catalog_object(object, uid, idxs, update_metadata)

    def catalog_object(
        self,
        object,  # noqa: A002
        uid=None,
        idxs=None,
        update_metadata=1,
        pghandler=None,
    ):
        """Index an object via PG annotation.

        When ``idxs`` is a non-empty list, attempts partial reindex.
        Falls through to full reindex if partial fails (e.g. no _p_oid).
        """
        if idxs and self._partial_reindex(object, idxs):
            return
        self._set_pg_annotation(object, uid)

    def uncatalog_object(self, uid):
        """Remove catalog data from PG.

        Registers a ``None`` sentinel in the pending store so the
        state processor NULLs all catalog columns during ZODB commit.

        Does NOT delegate to ZCatalog — BTree writes are skipped.
        """
        try:
            obj = self.unrestrictedTraverse(uid, None)
        except Exception:
            obj = None

        if obj is not None and getattr(obj, "_p_oid", None) is not None:
            from ZODB.utils import u64

            set_pending(u64(obj._p_oid), None)
            obj._p_changed = True
        else:
            try:
                with self._pg_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT zoid FROM object_state WHERE path = %(path)s",
                            {"path": uid},
                        )
                        row = cur.fetchone()
                    if row:
                        _sql_uncatalog(conn, zoid=row["zoid"])
            except Exception:
                log.debug("PG uncatalog_object failed for %s", uid, exc_info=True)

    # -- Read path (PG only) ------------------------------------------------

    def allow_inactive(self, query_kw):
        """Check whether the user may see inactive content.

        Ported from ``Products.CMFPlone.CatalogTool.allow_inactive`` so
        that pgcatalog keeps ZCatalog semantics:

        1. check the ``AccessInactivePortalContent`` permission site-wide,
           i.e. on the catalog tool itself;
        2. otherwise, if the query carries a ``path``, check the permission
           on each of those objects.  A *local* role — assigned directly or
           through a group, e.g. on a subsite — only ever shows up here,
           because the tool sits right below the portal root.

        Conservative: as soon as one path is disallowed the answer is
        ``False``.  Paths that cannot be traversed are ignored, and a query
        without a ``path`` yields ``False``.
        """
        if _checkPermission(AccessInactivePortalContent, self):
            return True

        paths = query_kw.get("path", False)
        if not paths:
            return False

        if isinstance(paths, dict):
            # {"path": {"depth": 0, "query": ["/plone/events"]}}
            # or {"path": {"depth": 0, "query": "/plone/events"}}
            paths = paths.get("query", [])

        if isinstance(paths, str):
            paths = [paths]
        paths = list(paths)

        # Drop blank paths the same way the query builder does.  It adds no
        # path filter for them, so the results would not be restricted at
        # all — while traversal resolves "" to the portal root and would
        # happily grant on it.
        paths = [p for p in paths if p and p.strip()]
        if not paths:
            return False

        # Bound the traversal work.  A query with more paths than this is
        # rejected by build_query() anyway, so no legitimate query reaches
        # the limit, and refusing is the conservative direction.
        if len(paths) > _MAX_PATHS:
            return False

        objs = []
        site = getSite()
        for path in paths:
            try:
                site_path = "/".join(site.getPhysicalPath())
                parts = path[len(site_path) + 1 :].split("/")
                parent = site.unrestrictedTraverse("/".join(parts[:-1]))
                objs.append(parent.restrictedTraverse(parts[-1]))
            except (KeyError, AttributeError, Unauthorized):
                # Unresolvable path — ignore it, like CMFPlone does
                pass

        if not objs:
            return False

        return all(_checkPermission(AccessInactivePortalContent, ob) for ob in objs)

    def searchResults(self, query=None, **kw):
        """Search using PG instead of ZCatalog BTrees.

        ``show_inactive`` follows ``Products.CMFPlone.CatalogTool``: when
        passed explicitly it wins, so ``True`` reveals inactive content to
        users without the permission and ``False`` suppresses it even for
        those who have it.  When absent, ``allow_inactive()`` decides.
        """
        # NOTE: No application-level rate limiting is applied to search queries.
        # Deploy a reverse proxy (e.g. nginx, HAProxy) with rate limiting on
        # search endpoints (@@search, @@search-results) for production use.
        query = {} if query is None else dict(query)
        query.update(kw)

        # Security: inject allowedRolesAndUsers
        user = getSecurityManager().getUser()
        roles = self._listAllowedRolesAndUsers(user)

        show_inactive = query.pop("show_inactive", None)
        if show_inactive is None:
            show_inactive = self.allow_inactive(query)

        query = apply_security_filters(query, roles, show_inactive=show_inactive)

        conn = self._get_pg_read_connection()
        return _run_search(conn, query, catalog=self, lazy_conn=conn)

    __call__ = searchResults

    def unrestrictedSearchResults(self, REQUEST=None, **kw):
        """Search without security filters."""
        if REQUEST is None:
            REQUEST = {}
        REQUEST.update(kw)

        conn = self._get_pg_read_connection()
        results = _run_search(conn, REQUEST, catalog=self, lazy_conn=conn)

        # Extend results with pending objects for path queries.
        # Needed for reindexObjectSecurity: newly created objects are
        # only in the pending store (not yet committed to PG), so a
        # normal PG query won't find them.
        path_query = REQUEST.get("path")
        if path_query is not None:
            pending_brains = self._pending_brains_for_path(
                path_query, {b.getPath() for b in results}
            )
            if pending_brains:
                all_brains = list(results) + pending_brains
                results = CatalogSearchResults(all_brains)

        return results

    def getAllBrains(self):
        # Every cataloged object, without security filtering, as in
        # ZCatalog.getAllBrains() (#276).  No docstring on purpose: like
        # ZCatalog's method, it must not be published over the web.
        #
        # Catalog data of this transaction reaches PostgreSQL only at
        # commit.  A copy of the pending store, taken at the first step,
        # stands in for it: a zoid with an entry is skipped among the
        # committed rows, an uncatalog sentinel drops the object, and a
        # catalog entry is yielded last, with its current path.  The copy
        # holds its own ``idx`` dicts: a commit during the iteration
        # empties the store, and the processor pops keys from each ``idx``.
        pending = {
            zoid: None
            if data is None
            else (data.get("path"), dict(data.get("idx") or {}))
            for zoid, data in _get_pending().items()
        }
        # Committed rows by keyset, ``zoid, path`` only: ``idx`` and
        # ``meta`` load per block when a caller reads metadata.  The
        # connection is fetched per batch because the caller may commit
        # between two batches, as plone.exportimport does.
        last = -1
        while True:
            conn = self._get_pg_read_connection()
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT zoid, path FROM object_state"
                    " WHERE idx IS NOT NULL AND zoid > %(last)s"
                    " ORDER BY zoid LIMIT %(limit)s",
                    {"last": last, "limit": _ALL_BRAINS_BATCH},
                    prepare=True,
                )
                rows = cur.fetchall()
            if not rows:
                break
            last = rows[-1]["zoid"]
            rows = [row for row in rows if row["zoid"] not in pending]
            yield from _build_results(rows, len(rows), self, conn)
        for zoid, entry in pending.items():
            if entry is not None and entry[0]:
                path, idx = entry
                yield PGCatalogBrain({"zoid": zoid, "path": path, "idx": idx})

    def _unrestrictedSearchResults(self, REQUEST=None, **kw):
        """Like unrestrictedSearchResults, without processQueue().

        Provided for forward compatibility with Products.CMFCore PR #155
        which uses this method in reindexObjectSecurity.  Our implementation
        is identical to unrestrictedSearchResults since we have no queue.
        """
        return self.unrestrictedSearchResults(REQUEST, **kw)

    def _pending_brains_for_path(self, path_query, found_paths):
        """Return synthetic brains for pending objects matching a path query.

        Scans the thread-local pending store for objects whose path
        matches ``path_query`` and that are not already in ``found_paths``.
        Each object is resolved by traversing its stored path, so that
        ``reindexObjectSecurity`` gets a wrapped object, as it does for
        committed brains.  Entries that do not resolve to the pending zoid
        are skipped (#291).  Fast item traversal comes first, OFS traversal
        is the fallback for containers with custom traversal, as five.intid
        does.
        """
        pending = _get_pending()
        if not pending:
            return []

        # Normalize path query to a prefix string
        if isinstance(path_query, str):
            prefix = path_query
        elif isinstance(path_query, dict):
            prefix = path_query.get("query", "")
        else:
            return []

        if not prefix:
            return []

        try:
            root = self.getPhysicalRoot()
        except Exception:
            log.debug("_pending_brains_for_path: no physical root", exc_info=True)
            return []

        brains = []
        for zoid, data in pending.items():
            if data is None:
                continue  # uncatalog sentinel
            obj_path = data.get("path")
            if obj_path is None or obj_path in found_paths:
                continue
            # Path match: exact or starts-with (subtree)
            if obj_path != prefix and not obj_path.startswith(prefix + "/"):
                continue
            obj = _traverse(root, obj_path)
            if obj is None:
                try:
                    obj = self.unrestrictedTraverse(obj_path, None)
                except Exception:
                    log.debug(
                        "_pending_brains_for_path: traversal failed for %s",
                        obj_path,
                        exc_info=True,
                    )
                    obj = None
            if obj is not None and getattr(aq_base(obj), "_p_oid", None) == p64(zoid):
                brains.append(_PendingBrain(obj_path, obj))

        return brains

    # -- Maintenance ---------------------------------------------------------

    def refreshCatalog(self, clear=0, pghandler=None):
        """Re-catalog objects from ZODB, optionally clearing first.

        With ``clear=1``: equivalent to ``clearFindAndRebuild()``
        (traverses the entire portal tree).

        With ``clear=0``: re-catalogs only objects already known
        to the PG catalog by resolving each path from ZODB and
        re-extracting index values.

        ``pghandler`` is accepted for ZCatalog API compatibility
        but ignored.
        """
        if clear:
            return self.clearFindAndRebuild()

        # Re-index objects already in the PG catalog
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT path FROM object_state "
                "WHERE path IS NOT NULL AND idx IS NOT NULL"
            )
            rows = cur.fetchall()

        jar = self._p_jar
        count = 0
        for row in rows:
            path = row["path"]
            try:
                obj = self.unrestrictedTraverse(path, None)
                if obj is not None:
                    self.catalog_object(obj, path)
                    count += 1
                    if count % _REBUILD_BATCH == 0:
                        _commit_and_minimize(jar)
                        log.info("refreshCatalog: %d objects indexed", count)
            except Exception:
                log.warning("Failed to recatalog %s", path, exc_info=True)

        log.info("refreshCatalog: re-indexed %d objects", count)
        return count

    def _reindex_names(self, name):
        """Normalize the ``name`` argument of ``reindexIndex`` to a list.

        ZCatalog takes an index name or a sequence of names.  A name that
        is neither an index nor a metadata column raises ``KeyError``, as
        in ZCatalog; it used to be reported as reindexed (#284).
        """
        names = [name] if isinstance(name, str) else list(name)
        registry = get_registry()
        for index_name in names:
            if not (
                index_name in registry
                or index_name in registry.metadata
                or queryUtility(IPGIndexTranslator, name=index_name) is not None
                or index_name in self._catalog.indexes
            ):
                raise KeyError(index_name)
        return names

    def reindexIndex(self, name, REQUEST=None, pghandler=None):
        """Re-extract one or more indexes from all cataloged ZODB objects.

        ``name`` is an index name or a sequence of names, as in ZCatalog.

        Iterates all cataloged paths and loads each object via
        ``unrestrictedTraverse``.  Indexes stored as keys of the ``idx``
        JSONB get a JSONB merge update without a ZODB write; that includes
        ``effectiveRange``, which is the ``effective`` and ``expires`` keys.
        ``SearchableText`` and ``path`` live in dedicated columns that
        only a full reindex writes, so a request that names one of them
        reindexes each object completely (#284).  Commits every
        ``_REBUILD_BATCH`` objects to keep memory flat.

        ``pghandler`` is accepted for ZCatalog API compatibility
        but ignored.
        """
        names = self._reindex_names(name)
        jar = self._p_jar
        if jar is None:
            return 0

        # Get all cataloged paths (see clearFindAndRebuild for fetchall()
        # memory trade-off note — same reasoning applies here).
        pool = get_pool(self)
        pg_conn = pool.getconn()
        try:
            with pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT path FROM object_state "
                    "WHERE path IS NOT NULL AND idx IS NOT NULL "
                    "ORDER BY zoid"
                )
                all_paths = [row["path"] for row in cur.fetchall()]
        finally:
            pool.putconn(pg_conn)

        count = 0
        for path in all_paths:
            try:
                obj = self.unrestrictedTraverse(path, None)
            except Exception:
                continue
            if obj is None:
                continue

            # Not partial: SearchableText or path was requested, which only
            # a full reindex of the object writes (#284).
            if not (self._partial_reindex(obj, names) or self._set_pg_annotation(obj)):
                continue
            count += 1
            if count % _REBUILD_BATCH == 0:
                _commit_and_minimize(jar)
                log.info("reindexIndex(%r): %d objects re-indexed", names, count)

        if count > 0:
            _commit_and_minimize(jar)
        log.info("reindexIndex(%r): %d objects re-indexed total", names, count)
        return count

    def manage_reindexIndex(
        self, ids=None, REQUEST=None, RESPONSE=None, URL1=None, name=None
    ):
        """ZMI action: re-extract one or more indexes from all objects.

        ``ids`` is ZCatalog's argument, an index name or a list of names.
        ``name`` is what the Indexes tab of pgcatalog sends.
        """
        names = ids or name
        if not names:
            raise BadRequest("No items specified")
        if isinstance(names, str):
            names = [names]
        count = self.reindexIndex(names)
        if REQUEST is not None:
            msg = quote_plus(f"Re-indexed {count} objects for index {', '.join(names)}")
            REQUEST.RESPONSE.redirect(
                f"{self.absolute_url()}/manage_catalogIndexesAndMetadata"
                f"?manage_tabs_message={msg}"
            )
        return count

    def clearFindAndRebuild(self):
        """Clear all catalog data and rebuild by traversing the Plone site.

        Traverses the ISiteRoot breadth-first, re-indexing every content
        object (including discussion items).  Like Plone's rebuild, it
        walks into every object but catalogs only CMF-catalog-aware ones,
        never the catalog itself: no tools, no PAS plugins, no actions
        (#20, #279).  This is the authoritative
        "rebuild from scratch" operation: it works regardless of whether
        ``object_state.path`` is populated, so fresh installs on existing
        ZODB databases also index correctly (#112).

        Memory management
        -----------------
        The BFS queue holds **only path strings** (not objects), so memory
        is flat in the number of known paths.  Objects are loaded on
        demand via ``unrestrictedTraverse`` and ghosted by
        ``cacheMinimize()`` after every ``_REBUILD_BATCH`` commits.

        Explicit ``_p_deactivate()`` is NOT called on processed objects:
        ``catalog_object`` marks them dirty (``_p_changed = True``) so the
        ZODB state-processor writes the catalog data during commit.
        Deactivating before the commit would drop the dirty flag and
        silently lose the index data.  ``cacheMinimize()`` after the
        commit handles the cleanup efficiently in one pass.
        """
        jar = self._p_jar
        if jar is None:
            # Added in the current transaction: the batch commits below
            # would commit that transaction halfway, and the pool is found
            # through the jar (#277).
            log.warning(
                "clearFindAndRebuild: the catalog is not stored in the ZODB "
                "yet, nothing rebuilt; commit the transaction that added it, "
                "then run clearFindAndRebuild() again"
            )
            return

        site = self._find_site_root()
        if site is None:
            log.warning(
                "clearFindAndRebuild: no ISiteRoot found via acquisition chain, "
                "aborting (nothing to traverse)"
            )
            return

        with self._pg_connection() as conn:
            clear_catalog_data(conn)

        count = 0
        for obj, path in self._walk_site_content(site):
            self.catalog_object(obj, path)
            count += 1
            if count % _REBUILD_BATCH == 0:
                _commit_and_minimize(jar)
                log.info("clearFindAndRebuild: %d objects indexed", count)

        log.info("clearFindAndRebuild: %d objects indexed total", count)
        # Commit the last batch too, so ANALYZE sees the rebuilt rows (#224).
        _commit_and_minimize(jar)
        with self._pg_connection() as conn:
            analyze_object_state(conn)

    # -- Traversal helpers for clearFindAndRebuild --------------------------

    def _walk_site_content(self, site):
        """Yield ``(obj, path)`` for every object Plone's rebuild catalogs.

        That is every object below *site* that passes ``_is_catalogable``,
        the site root and discussion items included.  The install step
        uses it too (#277).
        """
        for obj, path in self._walk_site_paths(site):
            if _is_catalogable(obj, self):
                yield obj, path

    def _find_site_root(self):
        """Walk the acquisition chain up to the Plone ISiteRoot.

        Returns the site-root object, or None if no ISiteRoot is reachable
        (e.g. when the catalog is used outside Plone).
        """
        from Acquisition import aq_parent
        from Products.CMFCore.interfaces import ISiteRoot

        obj = self
        for _ in range(20):  # depth guard
            if ISiteRoot.providedBy(obj):
                return obj
            parent = aq_parent(obj)
            if parent is None or parent is obj:
                return None
            obj = parent
        return None

    def _walk_site_paths(self, site):
        """Yield ``(obj, path)`` for every content object below *site*.

        Breadth-first traversal using a queue of path strings (not
        objects) to keep memory flat on large sites.  Each path is
        resolved via ``unrestrictedTraverse`` at yield time.

        Includes discussion items on content objects when
        ``plone.app.discussion`` is installed.  Silently no-ops for
        content without conversations.
        """
        site_path = "/".join(site.getPhysicalPath())
        queue = deque([site_path])
        seen = set()  # guard against acquisition-based loops

        while queue:
            path = queue.popleft()
            if path in seen:
                continue
            seen.add(path)

            try:
                obj = self.unrestrictedTraverse(path, None)
            except Exception:
                log.debug("Traversal failed for %s", path, exc_info=True)
                continue
            if obj is None:
                continue

            yield obj, path

            # Enqueue direct children (IDs only — cheap strings).
            try:
                child_ids = obj.objectIds()
            except Exception:
                child_ids = ()
            for child_id in child_ids:
                queue.append(f"{path}/{child_id}")

            # Yield discussion items for this object (if any).
            yield from self._walk_discussions(obj)

    def _walk_discussions(self, obj):
        """Yield ``(comment, path)`` for discussion items on *obj*.

        No-op when ``plone.app.discussion`` is not installed, or when
        *obj* has no conversation adapter, or when the conversation is
        empty.  Errors from individual comments are swallowed and logged
        so one broken comment does not abort the rebuild.
        """
        try:
            from plone.app.discussion.interfaces import IConversation
        except ImportError:
            return
        from zope.component import queryAdapter

        conversation = queryAdapter(obj, IConversation)
        if conversation is None:
            return
        try:
            comments = conversation.getComments()
        except Exception:
            log.debug("getComments failed on %r", obj, exc_info=True)
            return
        for comment in comments:
            try:
                yield comment, "/".join(comment.getPhysicalPath())
            except Exception:
                log.debug("Comment path resolution failed", exc_info=True)
                continue

    # -- ZCatalog internal API (PG-backed) ----------------------------------

    def getpath(self, rid):
        """Return the path for a record ID (ZOID).

        Replaces ZCatalog's ``_catalog.paths[rid]`` BTree lookup.
        Used by ``plone.app.uuid.uuidToPhysicalPath()`` and others.
        Raises ``KeyError`` if the rid is not found (matching ZCatalog).
        """
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT path FROM object_state WHERE zoid = %(zoid)s",
                {"zoid": int(rid)},
            )
            row = cur.fetchone()
        if row is None or row["path"] is None:
            raise KeyError(rid)
        return row["path"]

    def getrid(self, path, default=None):
        """Return the record ID (ZOID) for a path.

        Replaces ZCatalog's ``_catalog.uids.get(path)`` BTree lookup.
        Used by ``plone.app.vocabularies`` for content validation.
        Returns ``default`` if the path is not found.
        """
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT zoid FROM object_state WHERE path = %(path)s",
                {"path": path},
            )
            row = cur.fetchone()
        return row["zoid"] if row else default

    # -- ZMI helpers ---------------------------------------------------------

    _ZMI_PAGE_SIZE = 20

    def manage_get_catalog_summary(self):
        """Return summary dict for the Catalog tab header."""
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS cnt FROM object_state WHERE idx IS NOT NULL"
            )
            row = cur.fetchone()
        object_count = row["cnt"] if row else 0
        try:
            undo_queue = undo.queue_length(conn)
        except (KeyError, TypeError):
            undo_queue = None

        registry = get_registry()
        backend = get_backend()
        has_bm25 = isinstance(backend, BM25Backend)
        return {
            "object_count": object_count,
            "undo_queue": undo_queue,
            "index_count": len(registry),
            "metadata_count": len(registry.metadata),
            "backend_name": "BM25" if has_bm25 else "Tsvector",
            "has_bm25": has_bm25,
            "bm25_languages": list(getattr(backend, "languages", [])),
        }

    def manage_processUndoQueue(self, REQUEST=None):
        """ZMI action: run the undo follow-up (#265), up to the request budget."""
        result = undo.process_queue(self, undo.followup_limit())
        if REQUEST is not None:
            msg = (
                f"Undo+follow-up:+{result.processed}+processed,+"
                f"{result.dropped}+dropped,+{result.failed}+failed,+"
                f"{result.remaining}+remaining"
            )
            REQUEST.RESPONSE.redirect(
                f"{self.absolute_url()}/manage_catalogView?manage_tabs_message={msg}"
            )
        return result

    def manage_get_tika_status(self):
        """Return Tika extraction status dict for the Advanced tab."""
        import os

        tika_url = os.environ.get("PGCATALOG_TIKA_URL", "").strip()
        if not tika_url:
            return {"enabled": False}

        tika_inprocess = os.environ.get("PGCATALOG_TIKA_INPROCESS", "").strip().lower()
        worker_mode = (
            "in-process thread"
            if tika_inprocess in ("1", "true", "yes")
            else "external worker"
        )

        from plone.pgcatalog.processor import TIKA_CONTENT_TYPES

        # Queue stats
        queue_stats = {}
        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                with pg_conn.cursor() as cur:
                    cur.execute(
                        "SELECT status, COUNT(*) AS cnt "
                        "FROM text_extraction_queue "
                        "GROUP BY status"
                    )
                    for row in cur.fetchall():
                        queue_stats[row["status"]] = row["cnt"]
            finally:
                pool.putconn(pg_conn)
        except Exception:
            pass

        return {
            "enabled": True,
            "tika_url": tika_url,
            "worker_mode": worker_mode,
            "content_types": sorted(TIKA_CONTENT_TYPES),
            "queue_pending": queue_stats.get("pending", 0),
            "queue_processing": queue_stats.get("processing", 0),
            "queue_done": queue_stats.get("done", 0),
            "queue_failed": queue_stats.get("failed", 0),
        }

    def manage_get_slow_query_threshold(self):
        """Return the slow query threshold in ms (for ZMI display)."""
        import os

        return os.environ.get("PGCATALOG_SLOW_QUERY_MS", "10")

    def manage_get_slow_query_stats(self):
        """Return aggregated slow query stats for the Slow Queries tab."""
        from plone.pgcatalog.suggestions import _reset_probe_cache
        from plone.pgcatalog.suggestions import get_existing_indexes
        from plone.pgcatalog.suggestions import suggest_indexes

        _reset_probe_cache()
        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                registry = get_registry()
                existing = get_existing_indexes(pg_conn)

                with pg_conn.cursor() as cur:
                    cur.execute(
                        "SELECT grp.query_keys, "
                        "  grp.cnt, "
                        "  grp.avg_ms, "
                        "  grp.max_ms, "
                        "  grp.last_seen, "
                        "  slowest.params AS representative_params "
                        "FROM ( "
                        "  SELECT query_keys, "
                        "    COUNT(*) AS cnt, "
                        "    ROUND(AVG(duration_ms)::numeric, 1) AS avg_ms, "
                        "    ROUND(MAX(duration_ms)::numeric, 1) AS max_ms, "
                        "    MAX(created_at) AS last_seen "
                        "  FROM pgcatalog_slow_queries "
                        "  GROUP BY query_keys "
                        "  ORDER BY max_ms DESC "
                        "  LIMIT 50 "
                        ") grp "
                        "LEFT JOIN LATERAL ( "
                        "  SELECT params "
                        "  FROM pgcatalog_slow_queries s "
                        "  WHERE s.query_keys = grp.query_keys "
                        "  ORDER BY s.duration_ms DESC "
                        "  LIMIT 1 "
                        ") slowest ON TRUE "
                        "ORDER BY grp.max_ms DESC"
                    )
                    rows = cur.fetchall()

                result = []
                for row in rows:
                    keys = row["query_keys"]
                    params = row["representative_params"]
                    bundles = suggest_indexes(
                        keys, params, registry, existing, conn=pg_conn
                    )
                    flat_suggestions = []
                    for bundle in bundles:
                        for member in bundle.members:
                            flat_suggestions.append(
                                {
                                    "fields": member.fields,
                                    "field_types": member.field_types,
                                    "ddl": member.ddl,
                                    "status": member.status,
                                    "reason": member.reason,
                                }
                            )
                    result.append(
                        {
                            "query_keys": ", ".join(keys),
                            "count": row["cnt"],
                            "avg_ms": float(row["avg_ms"]),
                            "max_ms": float(row["max_ms"]),
                            "last_seen": str(row["last_seen"])[:19],
                            "suggestions": flat_suggestions,
                            "suggestions_bundles": [
                                {
                                    "name": b.name,
                                    "rationale": b.rationale,
                                    "shape_classification": b.shape_classification,
                                    "members": [
                                        {
                                            "ddl": m.ddl,
                                            "fields": m.fields,
                                            "field_types": m.field_types,
                                            "status": m.status,
                                            "role": m.role,
                                            "reason": m.reason,
                                        }
                                        for m in b.members
                                    ],
                                }
                                for b in bundles
                            ],
                        }
                    )
            finally:
                pool.putconn(pg_conn)
        except Exception:
            return []

        return result

    def manage_get_managed_indexes(self):  # pragma: no cover
        """Return list of idx_os_sug_* indexes for ZMI display."""
        from plone.pgcatalog.suggestions import get_existing_indexes

        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                existing = get_existing_indexes(pg_conn)
            finally:
                pool.putconn(pg_conn)
        except Exception:
            return []

        return [
            {"name": name, "definition": defn}
            for name, defn in sorted(existing.items())
            if name.startswith("idx_os_sug_")
        ]

    def manage_explain_slow_query(self, query_id, REQUEST=None):  # pragma: no cover
        """ZMI action: run EXPLAIN on a slow query and return the plan."""
        from plone.pgcatalog.suggestions import explain_query

        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                with pg_conn.cursor() as cur:
                    cur.execute(
                        "SELECT query_text, params FROM pgcatalog_slow_queries "
                        "WHERE id = %(id)s",
                        {"id": int(query_id)},
                    )
                    row = cur.fetchone()
                if row and row["query_text"]:
                    return explain_query(pg_conn, row["query_text"], row["params"])
            finally:
                pool.putconn(pg_conn)
        except Exception as exc:
            return {"error": str(exc)}
        return {"error": "Query not found"}

    def manage_apply_index(self, ddl, REQUEST=None):  # pragma: no cover
        """ZMI action: create a suggested index."""
        from plone.pgcatalog.suggestions import apply_index

        msg = "No action taken"
        success = False
        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                success, msg, _duration = apply_index(pg_conn, ddl)
            finally:
                pool.putconn(pg_conn)
        except Exception as exc:
            msg = f"Error: {exc}"

        if REQUEST is not None:
            from urllib.parse import quote

            if success:
                REQUEST.RESPONSE.redirect(
                    f"{self.absolute_url()}/manage_slowQueries"
                    f"?manage_tabs_message={quote(msg)}"
                )
            else:
                REQUEST.RESPONSE.redirect(
                    f"{self.absolute_url()}/manage_slowQueries?index_error={quote(msg)}"
                )
        return msg

    def manage_drop_index(self, index_name, REQUEST=None):  # pragma: no cover
        """ZMI action: drop a suggestion-system index."""
        from plone.pgcatalog.suggestions import drop_index

        msg = "No action taken"
        success = False
        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                success, msg, _duration = drop_index(pg_conn, index_name)
            finally:
                pool.putconn(pg_conn)
        except Exception as exc:
            msg = f"Error: {exc}"

        if REQUEST is not None:
            from urllib.parse import quote

            if success:
                REQUEST.RESPONSE.redirect(
                    f"{self.absolute_url()}/manage_slowQueries"
                    f"?manage_tabs_message={quote(msg)}"
                )
            else:
                REQUEST.RESPONSE.redirect(
                    f"{self.absolute_url()}/manage_slowQueries?index_error={quote(msg)}"
                )
        return msg

    def manage_clear_slow_queries(self, REQUEST=None):
        """ZMI action: clear all slow query records."""
        try:
            pool = get_pool(self)
            pg_conn = pool.getconn()
            try:
                pg_conn.execute("DELETE FROM pgcatalog_slow_queries")
            finally:
                pool.putconn(pg_conn)
        except Exception:
            pass
        if REQUEST is not None:
            REQUEST.RESPONSE.redirect(
                f"{self.absolute_url()}/manage_slowQueries"
                "?manage_tabs_message=Slow+query+stats+cleared"
            )

    def manage_get_cache_stats(self):
        """Return query cache statistics for ZMI display."""
        from plone.pgcatalog.cache import get_query_cache

        return get_query_cache().stats()

    def manage_clear_cache(self, REQUEST=None):
        """ZMI action: clear the query result cache."""
        from plone.pgcatalog.cache import get_query_cache

        get_query_cache().clear()
        if REQUEST is not None:
            REQUEST.RESPONSE.redirect(
                f"{self.absolute_url()}/manage_slowQueries"
                "?manage_tabs_message=Query+cache+cleared"
            )

    def manage_get_catalog_objects(self, batch_start=0, filterpath=""):
        """Return paginated list of cataloged objects for the Catalog tab."""
        batch_start = int(batch_start)
        conn = self._get_pg_read_connection()

        params = {}
        where = "idx IS NOT NULL"
        if filterpath:
            where += " AND path LIKE %(prefix)s"
            # Escape LIKE wildcards in user input, then add trailing %
            safe = (
                filterpath.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            )
            params["prefix"] = safe + "%"

        sql = (
            "SELECT zoid, path, idx->>'portal_type' AS portal_type, "
            "COUNT(*) OVER() AS _total "
            f"FROM object_state WHERE {where} "
            "ORDER BY path "
            f"LIMIT {self._ZMI_PAGE_SIZE} OFFSET %(offset)s"
        )
        params["offset"] = batch_start

        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()

        total = rows[0]["_total"] if rows else 0
        objects = [
            {
                "zoid": r["zoid"],
                "path": r["path"],
                "portal_type": r["portal_type"] or "",
            }
            for r in rows
        ]
        return {"objects": objects, "total": total, "batch_start": batch_start}

    def manage_get_object_detail(self, zoid):
        """Return detail dict for a single cataloged object.

        Returns idx_items as a pre-sorted list of {"key", "value"} dicts
        so the DTML template doesn't need isinstance/sorted (restricted).
        """
        zoid = int(zoid)
        conn = self._get_pg_read_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT path, idx, "
                "searchable_text IS NOT NULL AS has_searchable_text, "
                "left(searchable_text::text, 200) AS searchable_text_preview "
                "FROM object_state WHERE zoid = %(zoid)s",
                {"zoid": zoid},
            )
            row = cur.fetchone()
        if row is None:
            return None
        idx = row["idx"] or {}
        idx_items = []
        for k in sorted(idx):
            v = idx[k]
            if isinstance(v, list):
                display = ", ".join(str(i) for i in v)
            elif v is None:
                display = ""
            elif isinstance(v, bool):
                display = "true" if v else "false"
            else:
                display = str(v)
            idx_items.append({"key": k, "value": display, "is_none": v is None})
        return {
            "path": row["path"],
            "idx_items": idx_items,
            "has_searchable_text": row["has_searchable_text"],
            "searchable_text_preview": row["searchable_text_preview"] or "",
        }

    def manage_get_indexes_and_metadata(self):
        """Return indexes and metadata from the IndexRegistry for ZMI display.

        Returns a dict with:
        - indexes: sorted list of dicts with name, index_type, storage info
        - metadata: sorted list of metadata column names
        - index_count / metadata_count: totals
        """
        registry = get_registry()
        indexes = []
        for name, (idx_type, idx_key, source_attrs) in sorted(registry.items()):
            indexes.append(
                {
                    "name": name,
                    "index_type": idx_type.value,
                    "idx_key": idx_key or "",
                    "is_special": idx_key is None,
                    "storage": "dedicated column" if idx_key is None else "idx JSONB",
                    "source_attrs": ", ".join(source_attrs),
                }
            )
        metadata = sorted(registry.metadata)
        return {
            "indexes": indexes,
            "metadata": metadata,
            "index_count": len(indexes),
            "metadata_count": len(metadata),
        }

    # -- Helpers (delegated to extraction.py) --------------------------------

    def _wrap_object(self, obj):
        """Wrap an object with IIndexableObject for plone.indexer."""
        return wrap_object(obj, self)

    @staticmethod
    def _obj_to_zoid(obj):
        """Extract the integer zoid from a persistent object's _p_oid."""
        return obj_to_zoid(obj)

    def _extract_idx(self, wrapper, idxs=None):
        """Extract all idx values from a wrapped indexable object."""
        return extract_idx(wrapper, idxs=idxs)

    def _extract_from_translators(self, wrapper, idx, idxs=None):
        """Call IPGIndexTranslator.extract() for all registered translators."""
        return extract_from_translators(wrapper, idx, idxs=idxs)

    @staticmethod
    def _extract_searchable_text(wrapper):
        """Extract SearchableText from a wrapped indexable object."""
        return extract_searchable_text(wrapper)


InitializeClass(PlonePGCatalogTool)
