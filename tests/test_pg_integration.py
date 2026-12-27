"""End-to-end integration tests using PG-backed Plone layer.

Tests the full catalog pipeline: content creation → ZODB commit →
PG catalog columns → SQL catalog queries. Uses PGJsonbStorage
instead of DemoStorage so catalog writes actually reach PostgreSQL.

These tests verify what DemoStorage-based tests cannot: that data
actually arrives in PostgreSQL with correct catalog columns, paths,
and searchable text.
"""

from Acquisition import aq_base
from DateTime import DateTime
from datetime import UTC
from plone.app.testing import login
from plone.app.testing import logout
from plone.app.testing import setRoles
from plone.app.testing import TEST_USER_ID
from plone.app.testing import TEST_USER_NAME
from plone.folder.default import DefaultOrdering
from plone.pgcatalog.testing import PGCATALOG_PG_FIXTURE
from z3c.relationfield.relation import RelationValue
from zc.relation.interfaces import ICatalog
from zExceptions import BadRequest
from zope.component import getUtility
from zope.event import notify
from zope.intid.interfaces import IIntIds
from zope.lifecycleevent import ObjectModifiedEvent
from zope.pytestlayer import fixture

import inspect
import pytest
import transaction


# Use the PG fixture directly (NOT wrapped in FunctionalTesting).
# FunctionalTesting stacks a DemoStorage which intercepts writes,
# defeating the purpose of PG-backed testing.  PGCatalogPGFixture
# handles per-test isolation itself via PGTestDB.restore().
globals().update(
    fixture.create(
        PGCATALOG_PG_FIXTURE,
        session_fixture_name="pg_functional_session",
        class_fixture_name="pg_functional_class",
        function_fixture_name="pg_functional",
    )
)


class _PGLayerTest:
    """Base for every test class in this module.

    zope.pytestlayer keeps a layer set up between two test classes only
    when the next class carries a ``layer`` attribute.  Without it, the
    layer is torn down after each class and the next one builds a new
    test database and Plone site, which takes several seconds every time.
    Per-test isolation does not depend on that: ``testSetUp`` restores
    the database snapshot.
    """

    layer = PGCATALOG_PG_FIXTURE


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _query_pg(pg_functional, sql, params=None):
    """Execute a SQL query against the test database and return all rows."""
    test_db = pg_functional["pgTestDB"]
    with test_db.connection.cursor() as cur:
        cur.execute(sql, params or ())
        return cur.fetchall()


def _query_object_by_path_suffix(pg_functional, suffix):
    """Find an object_state row where path ends with the given suffix."""
    rows = _query_pg(
        pg_functional,
        "SELECT path, parent_path, path_depth, idx, searchable_text "
        "FROM object_state WHERE path LIKE %s AND idx IS NOT NULL",
        (f"%{suffix}",),
    )
    return rows[0] if rows else None


# ---------------------------------------------------------------------------
# Layer basics
# ---------------------------------------------------------------------------


class TestPGLayerBasics(_PGLayerTest):
    """Verify the PG-backed layer sets up correctly."""

    def test_portal_exists(self, pg_functional):
        """Plone site is accessible in the PG-backed layer."""
        portal = pg_functional["portal"]
        assert portal is not None
        assert portal.getId() == "plone"

    def test_app_exists(self, pg_functional):
        """Zope app is accessible."""
        app = pg_functional["app"]
        assert app is not None

    def test_pg_test_db_exposed(self, pg_functional):
        """pgTestDB resource is available for child layers."""
        test_db = pg_functional["pgTestDB"]
        assert test_db is not None
        assert test_db.depth >= 1  # At least one snapshot level


# ---------------------------------------------------------------------------
# Content creation → PG
# ---------------------------------------------------------------------------


class TestContentCreationInPG(_PGLayerTest):
    """Test that content creation writes to PostgreSQL."""

    def test_create_document_and_commit(self, pg_functional):
        """Creating and committing a Document writes to PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "test-doc", title="Test Document")
        transaction.commit()

        assert "test-doc" in portal.objectIds()

    def test_created_content_has_oid(self, pg_functional):
        """Committed content gets a ZODB OID (stored in PG)."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "oid-test", title="OID Test")
        transaction.commit()

        doc = portal["oid-test"]
        assert doc._p_oid is not None


# ---------------------------------------------------------------------------
# Test isolation
# ---------------------------------------------------------------------------


class TestIsolationBetweenTests(_PGLayerTest):
    """Verify that per-test snapshot restore provides isolation."""

    def test_create_content_a(self, pg_functional):
        """Create content in test A — should not leak to test B."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "isolation-a", title="Isolation A")
        transaction.commit()
        assert "isolation-a" in portal.objectIds()

    def test_content_a_not_visible(self, pg_functional):
        """Content from test A should NOT be visible in test B."""
        portal = pg_functional["portal"]
        assert "isolation-a" not in portal.objectIds()

    def test_pg_rows_also_isolated(self, pg_functional):
        """PG rows from test A are also rolled back for test B."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "pg-iso-check", title="PG Isolation")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/pg-iso-check")
        assert row is not None

    def test_pg_rows_from_previous_not_visible(self, pg_functional):
        """PG rows from previous test should NOT be visible."""
        row = _query_object_by_path_suffix(pg_functional, "/pg-iso-check")
        assert row is None


# ---------------------------------------------------------------------------
# Catalog columns in PG
# ---------------------------------------------------------------------------


class TestCatalogColumnsInPG(_PGLayerTest):
    """Test that catalog columns are written to PG object_state."""

    def test_path_column_written(self, pg_functional):
        """Committed content has path column set in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "path-doc", title="Path Test")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/path-doc")
        assert row is not None
        path, parent_path, path_depth, idx, _ = row
        assert path.endswith("/path-doc")
        assert parent_path.endswith("/plone")
        assert path_depth >= 2

    def test_idx_contains_title(self, pg_functional):
        """idx JSONB column contains Title from the content object."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "title-doc", title="My Unique Title")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/title-doc")
        assert row is not None
        _, _, _, idx, _ = row
        assert idx["Title"] == "My Unique Title"

    def test_idx_contains_portal_type(self, pg_functional):
        """idx JSONB column contains portal_type."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "type-doc", title="Type Test")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/type-doc")
        assert row is not None
        _, _, _, idx, _ = row
        assert idx["portal_type"] == "Document"

    def test_idx_contains_uid(self, pg_functional):
        """idx JSONB column contains UID."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "uid-doc", title="UID Test")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/uid-doc")
        assert row is not None
        _, _, _, idx, _ = row
        assert "UID" in idx
        assert idx["UID"] is not None

    def test_folder_is_folderish(self, pg_functional):
        """Folders have is_folderish=True in idx."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "folder-test", title="Folder Test")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/folder-test")
        assert row is not None
        _, _, _, idx, _ = row
        assert idx.get("is_folderish") is True

    def test_nested_content_paths(self, pg_functional):
        """Nested content has correct path hierarchy in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "parent-f", title="Parent")
        portal["parent-f"].invokeFactory("Document", "child-d", title="Child")
        transaction.commit()

        parent_row = _query_object_by_path_suffix(pg_functional, "/parent-f")
        child_row = _query_object_by_path_suffix(pg_functional, "/parent-f/child-d")

        assert parent_row is not None
        assert child_row is not None

        # Child's parent_path should be parent's path
        child_path, child_parent, child_depth, _, _ = child_row
        parent_path = parent_row[0]
        assert child_parent == parent_path
        assert child_depth == parent_row[2] + 1

    def test_searchable_text_written(self, pg_functional):
        """searchable_text column populated for content with title."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "search-doc", title="Searchable Content")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/search-doc")
        assert row is not None
        _, _, _, _, searchable_text = row
        assert searchable_text is not None
        assert "Searchable" in searchable_text or "searchable" in searchable_text

    def test_keyword_index_in_idx(self, pg_functional):
        """Subject keywords are stored in idx JSONB."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "kw-doc", title="Keywords")
        doc = portal["kw-doc"]
        doc.setSubject(["python", "testing"])
        doc.reindexObject()
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/kw-doc")
        assert row is not None
        _, _, _, idx, _ = row
        subject = idx.get("Subject")
        assert subject is not None
        assert "python" in subject
        assert "testing" in subject


# ---------------------------------------------------------------------------
# Move / rename → PG path updates
# ---------------------------------------------------------------------------


class TestRenameUpdatesPGPaths(_PGLayerTest):
    """Rename content and verify paths are updated in PostgreSQL."""

    def test_rename_folder_updates_path(self, pg_functional, monkeypatch):
        """Renaming a folder updates its path in PG."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "old-name", title="Rename Me")
        transaction.commit()

        # Verify initial path
        row = _query_object_by_path_suffix(pg_functional, "/old-name")
        assert row is not None

        portal.manage_renameObject("old-name", "new-name")
        transaction.commit()

        # Old path gone, new path present
        assert _query_object_by_path_suffix(pg_functional, "/old-name") is None
        row = _query_object_by_path_suffix(pg_functional, "/new-name")
        assert row is not None
        assert row[0].endswith("/new-name")

    def test_rename_updates_descendant_paths(self, pg_functional, monkeypatch):
        """Renaming a folder updates all descendant paths in PG."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "top")
        portal["top"].invokeFactory("Folder", "mid")
        portal["top"]["mid"].invokeFactory("Document", "leaf", title="Leaf")
        transaction.commit()

        portal.manage_renameObject("top", "top-renamed")
        transaction.commit()

        # All descendants should have updated paths
        row = _query_object_by_path_suffix(pg_functional, "/top-renamed/mid")
        assert row is not None

        row = _query_object_by_path_suffix(pg_functional, "/top-renamed/mid/leaf")
        assert row is not None
        _, _, _, idx, _ = row
        assert idx["Title"] == "Leaf"  # non-path idx preserved

    def test_rename_preserves_searchable_text(self, pg_functional, monkeypatch):
        """Rename must NOT null out searchable_text on descendants."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "st-folder")
        portal["st-folder"].invokeFactory("Document", "st-doc", title="Preserved Text")
        transaction.commit()

        # Verify searchable_text exists before rename
        row = _query_object_by_path_suffix(pg_functional, "/st-folder/st-doc")
        assert row is not None
        assert row[4] is not None  # searchable_text

        portal.manage_renameObject("st-folder", "st-folder-renamed")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/st-folder-renamed/st-doc")
        assert row is not None
        assert row[4] is not None  # searchable_text preserved


class TestMoveUpdatesPGPaths(_PGLayerTest):
    """Move content between containers and verify PG paths."""

    def test_move_folder_to_subfolder(self, pg_functional, monkeypatch):
        """Moving a folder into another updates paths and depth in PG."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "source")
        portal["source"].invokeFactory("Document", "doc-a", title="Doc A")
        portal.invokeFactory("Folder", "target")
        transaction.commit()

        clipboard = portal.manage_cutObjects(["source"])
        portal["target"].manage_pasteObjects(clipboard)
        transaction.commit()

        # Source should be under target now
        row = _query_object_by_path_suffix(pg_functional, "/target/source")
        assert row is not None

        # Child doc should also be updated
        row = _query_object_by_path_suffix(pg_functional, "/target/source/doc-a")
        assert row is not None
        path, parent_path, path_depth, idx, _ = row
        assert path.endswith("/target/source/doc-a")
        assert parent_path.endswith("/target/source")
        assert idx["Title"] == "Doc A"

    def test_move_up_decreases_depth(self, pg_functional, monkeypatch):
        """Moving from deep to shallow decreases path_depth in PG."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "deep1")
        portal["deep1"].invokeFactory("Folder", "deep2")
        portal["deep1"]["deep2"].invokeFactory("Folder", "item")
        portal["deep1"]["deep2"]["item"].invokeFactory(
            "Document", "leaf", title="Deep Leaf"
        )
        transaction.commit()

        # Get original depth
        row = _query_object_by_path_suffix(pg_functional, "/deep1/deep2/item/leaf")
        assert row is not None
        original_depth = row[2]

        # Move item to portal root
        clipboard = portal["deep1"]["deep2"].manage_cutObjects(["item"])
        portal.manage_pasteObjects(clipboard)
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/item/leaf")
        assert row is not None
        assert row[2] < original_depth  # depth decreased

    def test_move_does_not_affect_siblings(self, pg_functional, monkeypatch):
        """Moving one folder does not affect its siblings in PG."""
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "sibling-a")
        portal.invokeFactory("Folder", "sibling-b")
        portal["sibling-b"].invokeFactory("Document", "b-doc", title="B Doc")
        portal.invokeFactory("Folder", "dest")
        transaction.commit()

        clipboard = portal.manage_cutObjects(["sibling-a"])
        portal["dest"].manage_pasteObjects(clipboard)
        transaction.commit()

        # sibling-b should be unchanged
        row = _query_object_by_path_suffix(pg_functional, "/sibling-b/b-doc")
        assert row is not None
        _, _, _, idx, _ = row
        assert idx["Title"] == "B Doc"


# ---------------------------------------------------------------------------
# Move optimization is active in the test layer (#270)
# ---------------------------------------------------------------------------


def _handler_registrations(handler_name):
    """Return (registry name, required, handler) for matching handlers.

    Walks all registries stacked below the current global one, as
    plone.testing keeps OFS's handlers in a lower stack level.
    """
    from zope.component import getGlobalSiteManager

    found = []
    seen = []
    todo = [getGlobalSiteManager()]
    while todo:
        registry = todo.pop()
        if registry in seen:
            continue
        seen.append(registry)
        todo.extend(registry.__bases__)
        for reg in registry.registeredHandlers():
            if reg.handler.__name__ == handler_name:
                found.append((registry.__name__, reg.required, reg.handler))
    return found


def _tids(pg_functional, prefix):
    """Map path -> tid for the object at ``prefix`` and its descendants."""
    rows = _query_pg(
        pg_functional,
        "SELECT path, tid FROM object_state WHERE path LIKE %s AND idx IS NOT NULL",
        (f"/plone{prefix}%",),
    )
    return dict(rows)


def _allowed_roles(pg_functional, path):
    rows = _query_pg(
        pg_functional,
        "SELECT allowed_roles FROM object_state WHERE path = %s",
        (path,),
    )
    return rows[0][0]


def _warm_up_move(container, name):
    """Rename ``name`` away and back once, then commit.

    The first move of any object makes plone.contentrules create its
    ``plone.contentrules.localassignments`` annotation on every descendant,
    which writes them regardless of the catalog.  Do that up front so the
    tests below only see writes caused by the catalog itself.
    """
    container.manage_renameObject(name, f"{name}-tmp")
    container.manage_renameObject(f"{name}-tmp", name)
    transaction.commit()


class TestMoveOptimizationActive(_PGLayerTest):
    """The move wrappers replace the OFS dispatchers, as in production."""

    def test_one_wrapper_per_event_and_no_original(self, pg_functional):
        for event_name in (
            "WillBeMovedEvent",
            "MovedEvent",
        ):
            wrapped = _handler_registrations(f"_wrapped_dispatchObject{event_name}")
            original = _handler_registrations(f"dispatchObject{event_name}")
            assert len(wrapped) == 1, wrapped
            assert original == [], original

    def test_install_move_handlers_is_idempotent(self, pg_functional):
        from plone.pgcatalog.move import install_move_handlers

        install_move_handlers()
        install_move_handlers()
        for event_name in ("WillBeMovedEvent", "MovedEvent"):
            wrapped = _handler_registrations(f"_wrapped_dispatchObject{event_name}")
            assert len(wrapped) == 1, wrapped

    def test_rename_does_not_write_descendants(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "top")
        portal["top"].invokeFactory("Folder", "mid")
        portal["top"]["mid"].invokeFactory("Document", "leaf", title="Leaf")
        transaction.commit()
        _warm_up_move(portal, "top")

        before = _tids(pg_functional, "/top/mid")
        assert sorted(before) == ["/plone/top/mid", "/plone/top/mid/leaf"]

        portal.manage_renameObject("top", "top-renamed")
        transaction.commit()

        after = _tids(pg_functional, "/top-renamed/mid")
        # Paths were updated, but the descendants were not written.
        assert sorted(after) == [
            "/plone/top-renamed/mid",
            "/plone/top-renamed/mid/leaf",
        ]
        assert [before[p] for p in sorted(before)] == [after[p] for p in sorted(after)]

    def _cross_container_move(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "src")
        portal.invokeFactory("Folder", "dst")
        # Only content below src is restricted and grants a local role.
        portal["src"].manage_setLocalRoles("someuser", ["Reader"])
        portal["src"].manage_permission(
            "Access contents information", ["Manager", "Reader"], acquire=0
        )
        portal["src"].invokeFactory("Folder", "folder")
        portal["src"]["folder"].invokeFactory("Folder", "mid")
        portal["src"]["folder"]["mid"].invokeFactory("Document", "leaf", title="L")
        transaction.commit()
        _warm_up_move(portal["src"], "folder")

        leaf = "/plone/src/folder/mid/leaf"
        assert "user:someuser" in _allowed_roles(pg_functional, leaf)
        assert "Anonymous" not in _allowed_roles(pg_functional, leaf)
        before = _tids(pg_functional, "/src/folder/mid")

        clipboard = portal["src"].manage_cutObjects(["folder"])
        portal["dst"].manage_pasteObjects(clipboard)
        transaction.commit()
        return before, _tids(pg_functional, "/dst/folder/mid")

    def test_cross_container_move_does_not_write_descendants(self, pg_functional):
        before, after = self._cross_container_move(pg_functional)
        assert sorted(after) == [
            "/plone/dst/folder/mid",
            "/plone/dst/folder/mid/leaf",
        ]
        assert [before[p] for p in sorted(before)] == [after[p] for p in sorted(after)]

    def test_cross_container_move_updates_descendant_security(self, pg_functional):
        self._cross_container_move(pg_functional)
        roles = _allowed_roles(pg_functional, "/plone/dst/folder/mid/leaf")
        assert "user:someuser" not in roles
        assert "Anonymous" in roles

    def test_move_into_restricted_container_hides_descendants(self, pg_functional):
        """Open -> restricted: the leaf must neither keep Anonymous nor be found.

        The content is created by the (Manager) test user, who is therefore
        Owner of it.  The search runs as another user, so that Owner does
        not grant access through the back door.
        """
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.acl_users.source_users.addUser("plain", "plain", "secret")
        portal.invokeFactory("Folder", "open")
        portal.invokeFactory("Folder", "closed")
        portal["closed"].manage_permission(
            "Access contents information", ["Manager"], acquire=0
        )
        portal["open"].invokeFactory("Folder", "folder")
        portal["open"]["folder"].invokeFactory("Folder", "mid")
        portal["open"]["folder"]["mid"].invokeFactory("Document", "leaf", title="L")
        transaction.commit()
        _warm_up_move(portal["open"], "folder")

        def found_as_plain():
            login(portal, "plain")
            try:
                results = portal.portal_catalog.searchResults(
                    portal_type="Document", id="leaf"
                )
                return [b.getPath() for b in results]
            finally:
                logout()
                login(portal, TEST_USER_NAME)

        assert found_as_plain() == ["/plone/open/folder/mid/leaf"]
        before = _tids(pg_functional, "/open/folder/mid")

        clipboard = portal["open"].manage_cutObjects(["folder"])
        portal["closed"].manage_pasteObjects(clipboard)
        transaction.commit()

        roles = _allowed_roles(pg_functional, "/plone/closed/folder/mid/leaf")
        assert "Anonymous" not in roles
        assert found_as_plain() == []
        after = _tids(pg_functional, "/closed/folder/mid")
        assert [before[p] for p in sorted(before)] == [after[p] for p in sorted(after)]


# ---------------------------------------------------------------------------
# SQL queryability
# ---------------------------------------------------------------------------


class TestSQLQueryability(_PGLayerTest):
    """Verify that catalog data in PG is queryable with SQL."""

    def test_query_by_portal_type(self, pg_functional):
        """Can find objects by portal_type via SQL JSONB query."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "sql-doc", title="SQL Test")
        portal.invokeFactory("Folder", "sql-folder", title="SQL Folder")
        transaction.commit()

        rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state "
            'WHERE idx @> \'{"portal_type": "Document"}\' '
            "AND path LIKE %s",
            ("%/sql-doc",),
        )
        assert len(rows) == 1
        assert rows[0][0].endswith("/sql-doc")

    def test_query_by_path_prefix(self, pg_functional):
        """Can find descendant objects by path prefix via SQL."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Folder", "tree")
        portal["tree"].invokeFactory("Document", "d1", title="D1")
        portal["tree"].invokeFactory("Document", "d2", title="D2")
        transaction.commit()

        site_path = "/".join(portal.getPhysicalPath())
        rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state "
            "WHERE path LIKE %s AND idx IS NOT NULL "
            "AND path != %s",
            (f"{site_path}/tree%", f"{site_path}/tree"),
        )
        assert len(rows) == 2
        paths = {r[0] for r in rows}
        assert any(p.endswith("/d1") for p in paths)
        assert any(p.endswith("/d2") for p in paths)


# ---------------------------------------------------------------------------
# Catalog searchResults() end-to-end
# ---------------------------------------------------------------------------


class TestSearchResultsEndToEnd(_PGLayerTest):
    """Test searchResults() through the Plone catalog API."""

    def test_search_by_portal_type(self, pg_functional):
        """searchResults(portal_type=...) returns matching content."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "sr-doc", title="SR Doc")
        portal.invokeFactory("Folder", "sr-folder", title="SR Folder")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/sr-doc") for p in paths)
        assert not any(p.endswith("/sr-folder") for p in paths)

    def test_search_by_multiple_types(self, pg_functional):
        """searchResults with list of portal_types."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "mt-doc", title="MT Doc")
        portal.invokeFactory("Folder", "mt-folder", title="MT Folder")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type=["Document", "Folder"])
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/mt-doc") for p in paths)
        assert any(p.endswith("/mt-folder") for p in paths)

    def test_search_returns_catalog_search_results(self, pg_functional):
        """searchResults returns CatalogSearchResults instance."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "csr-doc", title="CSR Doc")
        transaction.commit()

        from plone.pgcatalog.brain import CatalogSearchResults

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        assert isinstance(results, CatalogSearchResults)

    def test_search_empty_result(self, pg_functional):
        """searchResults with no matches returns empty results."""
        portal = pg_functional["portal"]
        catalog = portal["portal_catalog"]

        results = catalog.unrestrictedSearchResults(portal_type="NonExistentType")
        assert len(results) == 0


# ---------------------------------------------------------------------------
# Uncatalog / delete flow
# ---------------------------------------------------------------------------


class TestUncatalogDeleteFlow(_PGLayerTest):
    """Test that deleting content NULLs catalog columns in PG."""

    def test_delete_folder_with_relation_to_own_child_leaves_no_row(
        self, pg_functional
    ):
        """#290: RelationBrokenEvent reindexes the detached source during the delete."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "f", title="F")
        folder = portal["f"]
        folder.invokeFactory("Image", "img", title="Img")
        intids = getUtility(IIntIds)
        folder.relatedItems = [RelationValue(intids.getId(folder["img"]))]
        notify(ObjectModifiedEvent(folder))
        transaction.commit()
        folder_uid = folder.UID()
        folder_zoid = int.from_bytes(folder._p_oid, "big")
        assert list(
            getUtility(ICatalog).findRelations({"to_id": intids.getId(folder["img"])})
        )

        portal.manage_delObjects(["f"])
        transaction.commit()

        assert (
            _query_pg(
                pg_functional,
                "SELECT zoid, path FROM object_state WHERE path IS NOT NULL AND path NOT LIKE '/%%'",
            )
            == []
        )
        assert _query_pg(
            pg_functional,
            "SELECT path, idx FROM object_state WHERE zoid = %s",
            (folder_zoid,),
        ) == [(None, None)]
        assert (
            list(portal["portal_catalog"].unrestrictedSearchResults(UID=folder_uid))
            == []
        )

    def test_delete_nulls_catalog_columns(self, pg_functional):
        """Deleting content sets idx to NULL in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "del-doc", title="Delete Me")
        transaction.commit()

        # Verify it's cataloged
        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/del-doc") for p in paths)

        # Delete and commit
        portal.manage_delObjects(["del-doc"])
        transaction.commit()

        # Should no longer appear in search
        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/del-doc") for p in paths)

    def test_delete_preserves_other_content(self, pg_functional):
        """Deleting one object does not affect sibling catalog entries."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "keep-doc", title="Keep Me")
        portal.invokeFactory("Document", "remove-doc", title="Remove Me")
        transaction.commit()

        portal.manage_delObjects(["remove-doc"])
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/keep-doc") for p in paths)
        assert not any(p.endswith("/remove-doc") for p in paths)


# ---------------------------------------------------------------------------
# Partial reindex (reindexObject with idxs)
# ---------------------------------------------------------------------------


class TestReindex(_PGLayerTest):
    """Test reindexObject() updates idx fields in PG."""

    def test_reindex_title_updates_idx(self, pg_functional):
        """Changing title and full reindexing updates idx in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "ri-doc", title="Original Title")
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/ri-doc")
        assert row is not None
        assert row[3]["Title"] == "Original Title"

        # Change title and full reindex (the normal Plone path)
        portal["ri-doc"].setTitle("Updated Title")
        portal["ri-doc"].reindexObject()
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/ri-doc")
        assert row is not None
        assert row[3]["Title"] == "Updated Title"

    def test_reindex_preserves_other_fields(self, pg_functional):
        """Reindexing after title change preserves portal_type."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "pr-doc", title="Preserve Test")
        transaction.commit()

        portal["pr-doc"].setTitle("New Title")
        portal["pr-doc"].reindexObject()
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/pr-doc")
        assert row is not None
        assert row[3]["Title"] == "New Title"
        assert row[3]["portal_type"] == "Document"

    def test_reindex_subject_keywords(self, pg_functional):
        """Changing Subject and reindexing updates keywords in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        portal.invokeFactory("Document", "kw-ri", title="Keywords Reindex")
        transaction.commit()

        portal["kw-ri"].setSubject(["new-tag", "updated"])
        portal["kw-ri"].reindexObject()
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/kw-ri")
        assert row is not None
        subject = row[3].get("Subject")
        assert "new-tag" in subject
        assert "updated" in subject


# ---------------------------------------------------------------------------
# Full-text search with weight-based relevance
# ---------------------------------------------------------------------------


class TestFullTextSearchWeighted(_PGLayerTest):
    """Test SearchableText queries with tsvector weight ranking."""

    def test_searchable_text_finds_content(self, pg_functional):
        """SearchableText query finds content matching title."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "fts-doc", title="Elephants in Africa")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(SearchableText="Elephants")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/fts-doc") for p in paths)

    def test_searchable_text_no_match(self, pg_functional):
        """SearchableText query returns nothing for non-matching term."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "fts-no", title="Elephants Only")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(SearchableText="Xylophone")
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/fts-no") for p in paths)

    def test_title_match_ranks_higher_than_description(self, pg_functional):
        """Content matching in Title (weight A) ranks above Description (B).

        Verifies that PG tsvector weights are applied correctly so
        title-matching results appear before description-only matches.
        """
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        # "Quantum" in title only
        portal.invokeFactory(
            "Document",
            "title-match",
            title="Quantum Computing Breakthrough",
            description="Recent advances in technology",
        )
        # "Quantum" in description only
        portal.invokeFactory(
            "Document",
            "desc-match",
            title="Technology News Today",
            description="Quantum computing is advancing rapidly",
        )
        transaction.commit()

        results = catalog.unrestrictedSearchResults(
            SearchableText="Quantum",
            sort_on="relevance",
        )
        paths = [b.getPath() for b in results]
        matching = [p for p in paths if "title-match" in p or "desc-match" in p]
        assert len(matching) == 2
        # Title match should come first (higher weight)
        assert matching[0].endswith("/title-match")
        assert matching[1].endswith("/desc-match")

    def test_multi_word_search(self, pg_functional):
        """Multi-word SearchableText finds content with all terms."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory(
            "Document",
            "multi-doc",
            title="Python Web Development Guide",
        )
        portal.invokeFactory(
            "Document",
            "partial-doc",
            title="Python Snake Facts",
        )
        transaction.commit()

        # Both words must match (AND semantics)
        results = catalog.unrestrictedSearchResults(SearchableText="Python Development")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/multi-doc") for p in paths)
        # partial-doc should NOT match (has "Python" but not "Development")
        assert not any(p.endswith("/partial-doc") for p in paths)

    def test_slash_joined_words_found_by_parts(self, pg_functional):
        """Words joined by a slash are searchable by their parts (#308)."""
        from plone.app.textfield.value import RichTextValue

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory(
            "Document",
            "slash-doc",
            title="Reisepass/Personalausweis",
            description="Bozen/Bolzano",
        )
        doc = portal["slash-doc"]
        doc.text = RichTextValue(
            "<p>Reisepass/Personalausweis mitbringen</p>",
            "text/html",
            "text/plain",
        )
        doc.reindexObject()
        transaction.commit()

        for query in (
            {"SearchableText": "Personalausweis"},
            {"SearchableText": "Bolzano"},
            {"SearchableText": "Reisepass/Personalausweis"},
            {"SearchableText": "mitbringen"},
            {"Title": "Personalausweis"},
            {"Title": "Reisepass/Personalausweis"},
            {"Description": "Bolzano"},
            {"Description": "Bozen/Bolzano"},
        ):
            results = catalog.unrestrictedSearchResults(**query)
            paths = [b.getPath() for b in results]
            assert any(p.endswith("/slash-doc") for p in paths), query


# ---------------------------------------------------------------------------
# Path queries via searchResults
# ---------------------------------------------------------------------------


class TestPathQueries(_PGLayerTest):
    """Test path-based queries through the catalog API."""

    def test_path_subtree_query(self, pg_functional):
        """path query finds all descendants of a folder."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Folder", "pq-folder")
        portal["pq-folder"].invokeFactory("Document", "pq-a", title="A")
        portal["pq-folder"].invokeFactory("Document", "pq-b", title="B")
        portal.invokeFactory("Document", "pq-outside", title="Outside")
        transaction.commit()

        site_path = "/".join(portal.getPhysicalPath())
        results = catalog.unrestrictedSearchResults(
            path=f"{site_path}/pq-folder",
            portal_type="Document",
        )
        paths = [b.getPath() for b in results]
        assert len(paths) == 2
        assert any(p.endswith("/pq-a") for p in paths)
        assert any(p.endswith("/pq-b") for p in paths)

    def test_path_depth_one(self, pg_functional):
        """path query with depth=1 finds only direct children."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Folder", "d1-parent")
        portal["d1-parent"].invokeFactory("Folder", "d1-child")
        portal["d1-parent"]["d1-child"].invokeFactory(
            "Document", "d1-grandchild", title="Grandchild"
        )
        transaction.commit()

        site_path = "/".join(portal.getPhysicalPath())
        results = catalog.unrestrictedSearchResults(
            path={"query": f"{site_path}/d1-parent", "depth": 1},
        )
        paths = [b.getPath() for b in results]
        # Should find only direct child, not grandchild or parent itself
        assert any(p.endswith("/d1-child") for p in paths)
        assert not any(p.endswith("/d1-grandchild") for p in paths)

    def test_path_exact_match(self, pg_functional):
        """path query with depth=0 finds only the exact object."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Folder", "exact-folder")
        portal["exact-folder"].invokeFactory("Document", "exact-doc", title="Exact")
        transaction.commit()

        site_path = "/".join(portal.getPhysicalPath())
        results = catalog.unrestrictedSearchResults(
            path={"query": f"{site_path}/exact-folder", "depth": 0},
        )
        paths = [b.getPath() for b in results]
        assert len(paths) == 1
        assert paths[0].endswith("/exact-folder")


# ---------------------------------------------------------------------------
# Sort + pagination via catalog API
# ---------------------------------------------------------------------------


class TestSortAndPagination(_PGLayerTest):
    """Test sort_on, sort_order, and b_start/b_size."""

    def test_sort_by_sortable_title(self, pg_functional):
        """Results sorted by sortable_title ascending."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "sort-c", title="Charlie")
        portal.invokeFactory("Document", "sort-a", title="Alpha")
        portal.invokeFactory("Document", "sort-b", title="Bravo")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(
            portal_type="Document",
            sort_on="sortable_title",
            sort_order="ascending",
        )
        titles = [b.Title for b in results]
        # Filter to our test docs (site may have other content)
        our_titles = [t for t in titles if t in ("Alpha", "Bravo", "Charlie")]
        assert our_titles == ["Alpha", "Bravo", "Charlie"]

    def test_sort_descending(self, pg_functional):
        """Results sorted by sortable_title descending."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "sd-a", title="Alpha")
        portal.invokeFactory("Document", "sd-b", title="Bravo")
        portal.invokeFactory("Document", "sd-c", title="Charlie")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(
            portal_type="Document",
            sort_on="sortable_title",
            sort_order="descending",
        )
        titles = [b.Title for b in results]
        our_titles = [t for t in titles if t in ("Alpha", "Bravo", "Charlie")]
        assert our_titles == ["Charlie", "Bravo", "Alpha"]

    def test_pagination_b_start_b_size(self, pg_functional):
        """b_start and b_size limit returned results."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        for i in range(5):
            portal.invokeFactory("Document", f"page-{i}", title=f"Page {i}")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(
            portal_type="Document",
            sort_on="sortable_title",
            b_start=0,
            b_size=2,
        )
        assert len(list(results)) == 2

    def test_pagination_offset(self, pg_functional):
        """b_start > 0 skips initial results."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        for i in range(5):
            portal.invokeFactory("Document", f"off-{i}", title=f"Off {i:02d}")
        transaction.commit()

        page1 = catalog.unrestrictedSearchResults(
            portal_type="Document",
            sort_on="sortable_title",
            b_start=0,
            b_size=3,
        )
        page2 = catalog.unrestrictedSearchResults(
            portal_type="Document",
            sort_on="sortable_title",
            b_start=3,
            b_size=3,
        )
        paths1 = {b.getPath() for b in page1}
        paths2 = {b.getPath() for b in page2}
        # No overlap between pages
        assert paths1.isdisjoint(paths2)


# ---------------------------------------------------------------------------
# Brain attribute access from real search
# ---------------------------------------------------------------------------


class TestBrainAttributes(_PGLayerTest):
    """Test PGCatalogBrain attributes from real catalog search."""

    def test_brain_get_path(self, pg_functional):
        """brain.getPath() returns correct physical path."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "brain-doc", title="Brain Test")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        brain = next(b for b in results if b.getPath().endswith("/brain-doc"))
        assert brain.getPath().endswith("/plone/brain-doc")

    def test_brain_title(self, pg_functional):
        """brain.Title returns the title from idx JSONB."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "bt-doc", title="My Brain Title")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        brain = next(b for b in results if b.getPath().endswith("/bt-doc"))
        assert brain.Title == "My Brain Title"

    def test_brain_portal_type(self, pg_functional):
        """brain.portal_type returns the correct type."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Folder", "bpt-folder", title="Type Test")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Folder")
        brain = next(b for b in results if b.getPath().endswith("/bpt-folder"))
        assert brain.portal_type == "Folder"

    def test_brain_get_object(self, pg_functional):
        """brain.getObject() returns the actual persistent object."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "go-doc", title="Get Object")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        brain = next(b for b in results if b.getPath().endswith("/go-doc"))
        obj = brain.getObject()
        assert obj.getId() == "go-doc"
        assert obj.Title() == "Get Object"

    def test_brain_get_rid(self, pg_functional):
        """brain.getRID() returns an integer ZOID."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "rid-doc", title="RID Test")
        transaction.commit()

        results = catalog.unrestrictedSearchResults(portal_type="Document")
        brain = next(b for b in results if b.getPath().endswith("/rid-doc"))
        rid = brain.getRID()
        assert isinstance(rid, int)
        assert rid > 0


class TestQueryCacheStaysSlim(_PGLayerTest):
    """Metadata loaded by brains never ends up in the query cache (#280)."""

    def test_block_loading_and_slim_cache_rows(self, pg_functional):
        from plone.pgcatalog.cache import QueryCache
        from unittest import mock

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]
        for i in range(5):
            portal.invokeFactory("Document", f"slim-{i}", title=f"Slim {i}")
        transaction.commit()

        cache = QueryCache(max_entries=10)
        query = {"portal_type": "Document", "sort_on": "id"}
        with (
            mock.patch("plone.pgcatalog.cache._query_cache", cache),
            mock.patch("plone.pgcatalog.brain._IDX_BATCH", 2),
        ):
            first = catalog.unrestrictedSearchResults(**query)
            titles = [b.Title for b in first if b.getId.startswith("slim-")]
            second = catalog.unrestrictedSearchResults(**query)
            assert [b.Title for b in second if b.getId.startswith("slim-")] == titles

        assert titles == [f"Slim {i}" for i in range(5)]
        stats = cache.stats()
        assert stats["hits"] == 1
        assert stats["current_rows"] == len(first)
        [entry] = cache._cache.values()
        assert {key for row in entry["rows"] for key in row} == {"zoid", "path"}


# ---------------------------------------------------------------------------
# Security filtering (allowedRolesAndUsers)
# ---------------------------------------------------------------------------


class TestSecurityFiltering(_PGLayerTest):
    """Test that searchResults applies security filters.

    Uses effective_date (publication date) to test visibility:
    - Content with future effective_date is hidden from anonymous
      (effectiveRange filter) but visible to Managers who have
      AccessInactivePortalContent permission.
    """

    def test_manager_finds_all_content(self, pg_functional):
        """Manager user finds content via searchResults."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "sec-doc", title="Secured")
        transaction.commit()

        # Search as Manager (current user)
        results = catalog.searchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/sec-doc") for p in paths)

    def test_anonymous_cannot_see_future_content(self, pg_functional):
        """Anonymous cannot see content with future effective date."""
        from datetime import datetime

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "future-doc", title="Future")
        transaction.commit()

        # Set effective date far in the future
        doc = portal["future-doc"]
        doc.effective_date = datetime(2099, 1, 1, tzinfo=UTC)
        doc.reindexObject()
        transaction.commit()

        # Anonymous cannot see future-dated content (effectiveRange)
        logout()
        results = catalog.searchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/future-doc") for p in paths)

    def test_manager_sees_future_content(self, pg_functional):
        """Manager sees content with future effective date."""
        from datetime import datetime

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "mgr-future", title="Manager Future")
        transaction.commit()

        doc = portal["mgr-future"]
        doc.effective_date = datetime(2099, 1, 1, tzinfo=UTC)
        doc.reindexObject()
        transaction.commit()

        # Manager has AccessInactivePortalContent → sees it
        results = catalog.searchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/mgr-future") for p in paths)

    def test_mixed_visibility(self, pg_functional):
        """Manager sees all; anonymous sees only currently effective content."""
        from datetime import datetime

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        # Public content (no effective date restriction)
        portal.invokeFactory("Document", "mix-pub", title="Public Mix")
        # Future content (not yet effective)
        portal.invokeFactory("Document", "mix-future", title="Future Mix")
        transaction.commit()

        doc = portal["mix-future"]
        doc.effective_date = datetime(2099, 1, 1, tzinfo=UTC)
        doc.reindexObject()
        transaction.commit()

        # Manager sees both
        results = catalog.searchResults(portal_type="Document")
        manager_paths = [b.getPath() for b in results]
        assert any(p.endswith("/mix-pub") for p in manager_paths)
        assert any(p.endswith("/mix-future") for p in manager_paths)

        # Anonymous sees only public (effective now or unset)
        logout()
        results = catalog.searchResults(portal_type="Document")
        anon_paths = [b.getPath() for b in results]
        assert any(p.endswith("/mix-pub") for p in anon_paths)
        assert not any(p.endswith("/mix-future") for p in anon_paths)

    def test_unrestricted_bypasses_security(self, pg_functional):
        """unrestrictedSearchResults ignores all security filters."""
        from datetime import datetime

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "unr-doc", title="Unrestricted")
        transaction.commit()

        doc = portal["unr-doc"]
        doc.effective_date = datetime(2099, 1, 1, tzinfo=UTC)
        doc.reindexObject()
        transaction.commit()

        # Even as anonymous, unrestricted search finds future content
        logout()
        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/unr-doc") for p in paths)


# ---------------------------------------------------------------------------
# Path-scoped AccessInactivePortalContent (#232)
# ---------------------------------------------------------------------------


INACTIVE_PERMISSION = "Access inactive portal content"


def _setup_subtree_editor(portal):
    """Build two branches with expired content and a local Editor.

    Mirrors the common production setup: the permission to see inactive
    content is granted to the ``Editor`` role at the portal root, but the
    test user holds that role only *locally*, on ``/plone/subsite``.  The
    second branch, ``/plone/elsewhere``, carries an expired document that
    has to stay hidden from them.

    ``Owner`` is deliberately left out of the rolemap: Plone grants it
    the permission by default, and since the owner of this content is the
    site owner the local Editor role is the only thing under test.

    This layer runs without a workflow, so all content is anonymously
    viewable — ``allowedRolesAndUsers`` is not the subject of these tests.
    """
    from datetime import datetime

    portal.invokeFactory("Folder", "subsite", title="Subsite")
    subsite = portal["subsite"]
    subsite.invokeFactory("Folder", "section", title="Section")
    subsite["section"].invokeFactory("Document", "expired-doc", title="Expired Inside")

    portal.invokeFactory("Folder", "elsewhere", title="Elsewhere")
    elsewhere = portal["elsewhere"]
    elsewhere.invokeFactory("Document", "expired-other", title="Expired Outside")
    transaction.commit()

    expired = datetime(2001, 1, 1, tzinfo=UTC)
    for obj in (subsite["section"]["expired-doc"], elsewhere["expired-other"]):
        obj.expiration_date = expired
        obj.reindexObject()

    # Site policy: Editor may see inactive content ...
    portal.manage_permission(
        INACTIVE_PERMISSION,
        roles=["Manager", "Site Administrator", "Editor"],
        acquire=True,
    )
    # ... but this user is Editor only inside the subsite, and plain
    # Member everywhere else.
    subsite.manage_setLocalRoles(TEST_USER_ID, ["Editor"])
    setRoles(portal, TEST_USER_ID, ["Member"])
    transaction.commit()


class TestPathScopedInactiveContent(_PGLayerTest):
    """searchResults honours path-scoped AccessInactivePortalContent.

    Regression tests for #232: the permission was only ever checked on
    the catalog tool itself, so a user holding it through a local or
    group role never saw inactive content — not even when the query was
    restricted to exactly the path where the role applies.
    """

    def test_local_editor_sees_inactive_in_own_subtree(self, pg_functional):
        """Editor by local role + query inside that path → expired shown."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]
        site_path = "/".join(portal.getPhysicalPath())

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(
            portal_type="Document",
            path=f"{site_path}/subsite/section",
        )
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/expired-doc") for p in paths), paths

    def test_local_editor_sees_inactive_via_path_dict(self, pg_functional):
        """The same, with the dict form of the path query."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]
        site_path = "/".join(portal.getPhysicalPath())

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(
            portal_type="Document",
            path={"query": f"{site_path}/subsite", "depth": -1},
        )
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/expired-doc") for p in paths), paths

    def test_local_editor_cannot_see_inactive_outside_subtree(self, pg_functional):
        """Query path outside the local role → expired stays hidden."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]
        site_path = "/".join(portal.getPhysicalPath())

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(
            portal_type="Document",
            path=f"{site_path}/elsewhere",
        )
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/expired-other") for p in paths), paths

    def test_local_editor_without_path_sees_no_inactive(self, pg_functional):
        """No path in the query → no path-scoped grant, nothing shown."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/expired-doc") for p in paths), paths
        assert not any(p.endswith("/expired-other") for p in paths), paths

    def test_mixed_paths_are_conservative(self, pg_functional):
        """One disallowed path in the query hides inactive content for all."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]
        site_path = "/".join(portal.getPhysicalPath())

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(
            portal_type="Document",
            path=[f"{site_path}/subsite/section", f"{site_path}/elsewhere"],
        )
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/expired-doc") for p in paths), paths
        assert not any(p.endswith("/expired-other") for p in paths), paths

    def test_show_inactive_false_suppresses_for_privileged_user(self, pg_functional):
        """Explicit show_inactive=False wins over the site-wide permission."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]

        # Still logged in as the site owner — Manager, so site-wide allowed.
        results = catalog.searchResults(portal_type="Document")
        assert any(b.getPath().endswith("/expired-doc") for b in results)

        results = catalog.searchResults(portal_type="Document", show_inactive=False)
        paths = [b.getPath() for b in results]
        assert not any(p.endswith("/expired-doc") for p in paths), paths

    def test_show_inactive_true_overrides_missing_permission(self, pg_functional):
        """Explicit show_inactive=True still works without any permission."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]

        login(portal, TEST_USER_NAME)
        results = catalog.searchResults(portal_type="Document", show_inactive=True)
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/expired-doc") for p in paths), paths
        assert any(p.endswith("/expired-other") for p in paths), paths

    def test_query_dict_is_not_mutated(self, pg_functional):
        """searchResults leaves the caller's query dict untouched."""
        portal = pg_functional["portal"]
        _setup_subtree_editor(portal)
        catalog = portal["portal_catalog"]

        query = {"portal_type": "Document", "show_inactive": False}
        catalog.searchResults(query)
        assert query == {"portal_type": "Document", "show_inactive": False}


# ---------------------------------------------------------------------------
# uniqueValuesFor
# ---------------------------------------------------------------------------


class TestUniqueValuesFor(_PGLayerTest):
    """Test uniqueValuesFor() queries PG for distinct index values."""

    def test_unique_portal_types(self, pg_functional):
        """uniqueValuesFor('portal_type') returns distinct types."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "uv-doc", title="UV Doc")
        portal.invokeFactory("Folder", "uv-folder", title="UV Folder")
        transaction.commit()

        values = catalog.uniqueValuesFor("portal_type")
        assert "Document" in values
        assert "Folder" in values

    def test_unique_review_states(self, pg_functional):
        """uniqueValuesFor returns distinct values for field indexes."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "uv-doc1", title="UV Doc 1")
        portal.invokeFactory("Folder", "uv-fold1", title="UV Folder 1")
        transaction.commit()

        # portal_type is a field index with atomic values
        values = catalog.uniqueValuesFor("portal_type")
        assert "Document" in values
        assert "Folder" in values


# ---------------------------------------------------------------------------
# Maintenance operations
# ---------------------------------------------------------------------------


class TestMaintenanceOps(_PGLayerTest):
    """Test refreshCatalog, reindexIndex, clearFindAndRebuild."""

    def test_refresh_catalog_recatalogs_existing(self, pg_functional):
        """refreshCatalog() re-indexes objects already in PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "rc-doc", title="Original")
        transaction.commit()

        # Verify original title
        row = _query_object_by_path_suffix(pg_functional, "/rc-doc")
        assert row is not None
        assert row[3]["Title"] == "Original"

        # Change title in memory only; refreshCatalog must pick it up from ZODB
        portal["rc-doc"].setTitle("Refreshed")

        # refreshCatalog re-catalogs from live ZODB objects
        catalog.refreshCatalog(clear=0)
        transaction.commit()

        row = _query_object_by_path_suffix(pg_functional, "/rc-doc")
        assert row is not None
        assert row[3]["Title"] == "Refreshed"

    def test_clear_find_and_rebuild(self, pg_functional):
        """clearFindAndRebuild() clears then re-indexes all content."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "cfr-doc", title="Rebuild Me")
        transaction.commit()

        # Verify it's cataloged
        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/cfr-doc") for p in paths)

        # Clear and rebuild
        catalog.clearFindAndRebuild()
        transaction.commit()

        # Should still be findable after rebuild
        results = catalog.unrestrictedSearchResults(portal_type="Document")
        paths = [b.getPath() for b in results]
        assert any(p.endswith("/cfr-doc") for p in paths)

    def test_clear_find_and_rebuild_hierarchy(self, pg_functional):
        """clearFindAndRebuild() re-indexes ALL content in a hierarchy.

        Regression test for a bug where only the Plone root was re-indexed
        because path iteration failed — e.g. when the ``path`` column on
        ``object_state`` is not populated for content objects (only root),
        or when the snapshot query excludes real content.

        Creates a non-trivial hierarchy (folder + documents), runs
        clearFindAndRebuild, and verifies EVERY object is findable again.
        """
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        # Build a small hierarchy: folder with two documents inside.
        portal.invokeFactory("Folder", "a-folder", title="A Folder")
        folder = portal["a-folder"]
        folder.invokeFactory("Document", "doc-1", title="Document One")
        folder.invokeFactory("Document", "doc-2", title="Document Two")
        portal.invokeFactory("Document", "top-doc", title="Top Level Document")
        transaction.commit()

        # Capture the expected path set BEFORE rebuild.
        expected_paths = {
            "/plone/a-folder",
            "/plone/a-folder/doc-1",
            "/plone/a-folder/doc-2",
            "/plone/top-doc",
        }
        before_rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE path IS NOT NULL AND path LIKE %s",
            ("/plone/%",),
        )
        before_paths = {r[0] for r in before_rows}
        assert expected_paths <= before_paths, (
            f"Pre-rebuild: missing {expected_paths - before_paths}"
        )

        # Rebuild.
        catalog.clearFindAndRebuild()
        transaction.commit()

        # Verify ALL objects are back, not just the Plone root.
        after_rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE path IS NOT NULL AND path LIKE %s",
            ("/plone/%",),
        )
        after_paths = {r[0] for r in after_rows}
        missing = expected_paths - after_paths
        assert not missing, (
            f"Post-rebuild: these paths were NOT re-indexed: {missing}. "
            f"Got only: {after_paths}"
        )

        # Also verify each object has a non-NULL idx (fully indexed, not
        # just path stub).
        idx_rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE idx IS NOT NULL AND path LIKE %s",
            ("/plone/a-folder%",),
        )
        idx_paths = {r[0] for r in idx_rows}
        for expected in ("/plone/a-folder", "/plone/a-folder/doc-1"):
            assert expected in idx_paths, f"{expected} has no idx after rebuild"

    def test_clear_find_and_rebuild_survives_missing_path_column(self, pg_functional):
        """clearFindAndRebuild() must re-index even if object_state.path is
        empty at the start (simulates a refactoring where path is no longer
        populated for content objects).

        This is a regression guard for the scenario from the production
        issue: only the Plone root was indexed because the path-snapshot
        query returned an empty result set, so the rebuild loop had
        nothing to traverse.
        """
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        # Create a few content objects.
        portal.invokeFactory("Document", "doc-a", title="Doc A")
        portal.invokeFactory("Document", "doc-b", title="Doc B")
        transaction.commit()

        # Simulate refactoring: NULL out the path column for all content
        # (but keep idx intact — so the rows still exist).
        test_db = pg_functional["pgTestDB"]
        with test_db.connection.cursor() as cur:
            cur.execute(
                "UPDATE object_state SET path = NULL WHERE path LIKE %s",
                ("/plone/doc-%",),
            )
        # Note: autocommit=True on test_db.connection, so no commit needed.

        # Sanity: paths are now NULL for our docs.
        rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE path LIKE %s",
            ("/plone/doc-%",),
        )
        # The rows still exist but path column is NULL.
        assert not rows, "Expected no rows with non-NULL path after UPDATE"

        # Rebuild should still succeed — EITHER via fallback traversal
        # OR should log/raise loud enough for operators to notice.
        catalog.clearFindAndRebuild()
        transaction.commit()

        # Post-rebuild: expect paths to be re-populated OR the test fails
        # loudly so we know the current impl doesn't handle this case.
        after_rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE path IS NOT NULL AND path LIKE %s",
            ("/plone/doc-%",),
        )
        after_paths = {r[0] for r in after_rows}
        expected = {"/plone/doc-a", "/plone/doc-b"}
        assert expected <= after_paths, (
            f"clearFindAndRebuild did not recover from missing path column. "
            f"Missing after rebuild: {expected - after_paths}. "
            f"Got: {after_paths}"
        )

    def test_clear_find_and_rebuild_indexes_discussion_items(self, pg_functional):
        """clearFindAndRebuild indexes discussion items on content.

        Discussion items live in IAnnotations under ``++conversation++default``
        and are not reachable via ``objectValues()``.  The rebuild walker
        must yield them explicitly via the ``IConversation`` adapter.

        Skipped when ``plone.app.discussion`` is not available.
        """
        pytest.importorskip("plone.app.discussion")
        from plone.app.discussion.interfaces import IConversation
        from zope.component import queryAdapter

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        # Create a document and a comment on it.
        portal.invokeFactory("Document", "disc-doc", title="Discussed")
        doc = portal["disc-doc"]
        conversation = queryAdapter(doc, IConversation)
        assert conversation is not None, "IConversation adapter missing"

        from plone.app.discussion.comment import CommentFactory

        comment = CommentFactory()
        comment.text = "This is a comment"
        comment.author_username = TEST_USER_ID
        conversation.addComment(comment)
        transaction.commit()

        # Rebuild from scratch.
        catalog.clearFindAndRebuild()
        transaction.commit()

        # The Comment should be in the catalog (class_name='Comment'
        # in plone.app.discussion).
        rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state "
            "WHERE path IS NOT NULL "
            "AND path LIKE %s "
            "AND class_name = 'Comment'",
            ("/plone/disc-doc/++conversation++default/%",),
        )
        assert rows, "Comment was not indexed by clearFindAndRebuild"

    def test_manage_catalog_clear(self, pg_functional):
        """manage_catalogClear() removes all catalog data from PG."""
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        catalog = portal["portal_catalog"]

        portal.invokeFactory("Document", "clr-doc", title="Clear Me")
        transaction.commit()

        # Verify it's cataloged
        row = _query_object_by_path_suffix(pg_functional, "/clr-doc")
        assert row is not None

        catalog.manage_catalogClear()

        # After clear, idx should be NULL in PG
        rows = _query_pg(
            pg_functional,
            "SELECT idx FROM object_state WHERE path LIKE %s",
            ("%/clr-doc",),
        )
        # Either no rows with path (path NULLed) or idx is None
        assert not rows or rows[0][0] is None


# ===========================================================================
# KeywordsVocabulary — end-to-end tag autocomplete via PGIndex (#146)
# ===========================================================================


class TestKeywordsVocabulary(_PGLayerTest):
    """Regression for #146: typing into the tag/Schlagwort autocomplete
    offers individual keywords, not serialized JSON arrays or nothing."""

    def test_keywords_vocabulary_returns_individual_keywords(self, pg_functional):
        from plone.app.vocabularies.catalog import KeywordsVocabularyFactory

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        # Create two Documents with distinct Subject keywords.
        doc1 = portal.invokeFactory(
            "Document",
            "kv-doc1",
            title="D1",
            subject=("alpha", "beta"),
        )
        doc2 = portal.invokeFactory(
            "Document",
            "kv-doc2",
            title="D2",
            subject=("beta", "gamma"),
        )
        portal[doc1].reindexObject()
        portal[doc2].reindexObject()
        transaction.commit()

        vocab = KeywordsVocabularyFactory(portal)
        tokens = {term.value for term in vocab}
        assert tokens == {"alpha", "beta", "gamma"}

    def test_keywords_vocabulary_survives_missing_parent(self, pg_functional):
        """Regression guard for the __parent__-missing production case:
        clear __parent__ on the compat, fetch vocabulary — ``getIndex``
        still finds the tool via ``_resolve_catalog``'s ``getSite``
        branch and the vocabulary returns correct tokens.

        Persistent self-heal of ``__parent__`` is tested separately
        against the ``.indexes`` property (Task 2).  The ``getIndex``
        code path used by the vocabulary doesn't persist via self-heal
        — it relies on the lookup fallback each time.  Both behaviors
        are correct and complementary.
        """
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])

        doc_id = portal.invokeFactory(
            "Document",
            "kv-doc-x",
            title="X",
            subject=("AT26",),
        )
        portal[doc_id].reindexObject()
        transaction.commit()

        # Simulate production state: wipe __parent__ from the compat.
        compat = portal.portal_catalog._catalog
        compat.__dict__.pop("__parent__", None)

        from plone.app.vocabularies.catalog import KeywordsVocabularyFactory

        vocab = KeywordsVocabularyFactory(portal)
        tokens = {term.value for term in vocab}
        assert "AT26" in tokens


# ---------------------------------------------------------------------------
# getObjPositionInParent resync after reorderings (#216)
# ---------------------------------------------------------------------------
#
# plone.folder's GopipIndex is a *fake* index: ZCatalog resolves the
# position at sort time from the container's ordering, which is why Plone
# never reindexes siblings after a reordering.  pgcatalog sorts on the
# stored snapshot ``(idx->>'getObjPositionInParent')::integer`` in SQL, so
# it has to maintain that snapshot itself (subscriber + finalize resync,
# see gopip.py).
#
# The stored values are sparse *ranks*, not dense ordinals — only their
# order is observable (ZCatalog's GopipIndex is a StubIndex; the value is
# neither queryable nor metadata).  Assertions here therefore check order,
# plus the minimal-write guarantee that makes the design cheap on large
# folders.


def _stored_ranks(pg_functional, folder_path):
    """{id: rank} for getObjPositionInParent as stored in PostgreSQL."""
    rows = _query_pg(
        pg_functional,
        "SELECT path, (idx->>'getObjPositionInParent')::integer AS rank "
        "FROM object_state WHERE parent_path = %s AND idx IS NOT NULL",
        (folder_path,),
    )
    return {row[0].rsplit("/", 1)[-1]: row[1] for row in rows}


def _stored_order(pg_functional, folder_path):
    """Child ids ordered by their stored rank."""
    ranks = _stored_ranks(pg_functional, folder_path)
    return sorted(ranks, key=lambda cid: ranks[cid])


def _make_gopip_folder(portal, object_ids=("one", "two", "three")):
    setRoles(portal, TEST_USER_ID, ["Manager"])
    portal.invokeFactory("Folder", "gopip")
    folder = portal["gopip"]
    for obj_id in object_ids:
        folder.invokeFactory("Document", obj_id, title=obj_id)
    transaction.commit()
    return folder, "/".join(folder.getPhysicalPath())


class TestGopipAfterReorder(_PGLayerTest):
    def test_move_to_top_syncs_order(self, pg_functional):
        folder, folder_path = _make_gopip_folder(pg_functional["portal"])
        before = _stored_ranks(pg_functional, folder_path)

        folder.getOrdering().moveObjectsToTop(["three"])
        transaction.commit()

        assert folder.objectIds() == ["three", "one", "two"]  # sanity
        assert _stored_order(pg_functional, folder_path) == ["three", "one", "two"]
        # minimal-write guarantee: only the moved row was rewritten
        after = _stored_ranks(pg_functional, folder_path)
        changed = {cid for cid in after if after[cid] != before[cid]}
        assert changed == {"three"}

    def test_move_by_delta_syncs_order(self, pg_functional):
        folder, folder_path = _make_gopip_folder(pg_functional["portal"])

        folder.getOrdering().moveObjectsDown(["one"])
        transaction.commit()

        assert folder.objectIds() == ["two", "one", "three"]  # sanity
        assert _stored_order(pg_functional, folder_path) == ["two", "one", "three"]

    def test_delete_keeps_order_without_writes(self, pg_functional):
        folder, folder_path = _make_gopip_folder(pg_functional["portal"])
        before = _stored_ranks(pg_functional, folder_path)

        folder.manage_delObjects(["one"])
        transaction.commit()

        assert _stored_order(pg_functional, folder_path) == ["two", "three"]
        # deletes shift dense positions in ZODB terms, but ranks keep
        # their gaps: the remaining siblings must not have been rewritten
        after = _stored_ranks(pg_functional, folder_path)
        assert after == {cid: before[cid] for cid in ("two", "three")}

    def test_sort_on_gopip_query_order(self, pg_functional):
        portal = pg_functional["portal"]
        folder, folder_path = _make_gopip_folder(portal)
        catalog = portal["portal_catalog"]

        folder.getOrdering().moveObjectsToTop(["two"])
        transaction.commit()

        results = catalog.unrestrictedSearchResults(
            path={"query": folder_path, "depth": 1},
            sort_on="getObjPositionInParent",
        )
        assert [b.getId for b in results] == ["two", "one", "three"]

        results = catalog.unrestrictedSearchResults(
            path={"query": folder_path, "depth": 1},
            sort_on="getObjPositionInParent",
            sort_order="descending",
        )
        assert [b.getId for b in results] == ["three", "one", "two"]

    def test_rename_keeps_position(self, pg_functional):
        folder, folder_path = _make_gopip_folder(pg_functional["portal"])

        folder.manage_renameObject("two", "renamed")
        transaction.commit()

        assert folder.objectIds() == ["one", "renamed", "three"]  # sanity
        assert _stored_order(pg_functional, folder_path) == [
            "one",
            "renamed",
            "three",
        ]


class _PrependOrdering(DefaultOrdering):
    """Inserts new items at the top, like an add-on's "prepend" ordering."""

    def notifyAdded(self, id):  # noqa: A002
        order = self._order(True)
        pos = self._pos(True)
        order.insert(0, id)
        pos.clear()
        for n, oid in enumerate(order):
            pos[oid] = n


def _renumbered_gopip_folder(portal):
    """Folder a, d, b, c whose ranks went through a full renumber.

    Moving d between a and b cannot fit into the gap between the dense
    ranks 0 and 1, so assign_ranks renumbers: a=0, d=1024, b=2048, c=3072.
    The indexer's dense position of c is 3, which would sort it before d.
    """
    folder, folder_path = _make_gopip_folder(portal, ("a", "b", "c", "d"))
    folder.getOrdering().moveObjectsByDelta(["d"], -2)
    transaction.commit()
    assert folder.objectIds() == ["a", "d", "b", "c"]  # sanity
    return folder, folder_path


class TestGopipSurvivesReindex(_PGLayerTest):
    """A reindex of a child must not break the folder's rank order (#245)."""

    def test_full_reindex_after_renumber(self, pg_functional):
        folder, folder_path = _renumbered_gopip_folder(pg_functional["portal"])

        folder["c"].reindexObject()
        transaction.commit()

        assert _stored_order(pg_functional, folder_path) == ["a", "d", "b", "c"]

    def test_partial_reindex_of_position_after_renumber(self, pg_functional):
        folder, folder_path = _renumbered_gopip_folder(pg_functional["portal"])

        folder["c"].reindexObject(idxs=["getObjPositionInParent"])
        # With a ZODB write in the same transaction the storage applies the
        # partial update; TestPartialOnlyTransactions covers the case without.
        folder.setTitle("changed")
        transaction.commit()

        assert _stored_order(pg_functional, folder_path) == ["a", "d", "b", "c"]

    def test_repaired_child_keeps_its_place(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal = pg_functional["portal"]
        folder, folder_path = _renumbered_gopip_folder(portal)
        _wipe_catalog_row(pg_functional, f"{folder_path}/c")

        result = repair_uncataloged(portal["portal_catalog"], portal)

        assert f"{folder_path}/c" in result.paths
        assert _stored_order(pg_functional, folder_path) == ["a", "d", "b", "c"]

    def test_prepend_ordering_new_item_stays_first(self, pg_functional):
        from zope.component import getGlobalSiteManager

        gsm = getGlobalSiteManager()
        gsm.registerAdapter(_PrependOrdering, name="prepend")
        try:
            portal = pg_functional["portal"]
            setRoles(portal, TEST_USER_ID, ["Manager"])
            portal.invokeFactory("Folder", "news")
            folder = portal["news"]
            folder.setOrdering("prepend")
            for item_id in ("first", "second", "third"):
                folder.invokeFactory("Document", item_id, title=item_id)
                transaction.commit()
            assert folder.objectIds() == ["third", "second", "first"]  # sanity
            folder_path = "/".join(folder.getPhysicalPath())

            # the editor saves the newest item once more
            folder["third"].reindexObject()
            transaction.commit()

            assert _stored_order(pg_functional, folder_path) == [
                "third",
                "second",
                "first",
            ]
        finally:
            gsm.unregisterAdapter(_PrependOrdering, name="prepend")


class TestGopipMaintenanceResync(_PGLayerTest):
    def test_resync_heals_stale_ranks(self, pg_functional):
        """maintenance.resync_gopip heals folders corrupted before the fix.

        Staleness is simulated by corrupting a rank directly in PG — no
        ZODB transaction, so no event and no subscriber resync.
        """
        from plone.pgcatalog.maintenance import resync_gopip
        from psycopg.rows import dict_row
        from zodb_pgjsonb.testing import get_test_dsn

        import psycopg

        portal = pg_functional["portal"]
        folder, folder_path = _make_gopip_folder(portal)

        test_db = pg_functional["pgTestDB"]
        with test_db.connection.cursor() as cur:
            cur.execute(
                "UPDATE object_state "
                "SET idx = jsonb_set(idx, '{getObjPositionInParent}', '9999') "
                "WHERE path = %s",
                (folder_path + "/one",),
            )
            assert cur.rowcount == 1
        assert _stored_order(pg_functional, folder_path) == ["two", "three", "one"]

        root = portal.getPhysicalRoot()
        with psycopg.connect(
            get_test_dsn(), autocommit=True, row_factory=dict_row
        ) as conn:
            folders, rows = resync_gopip(root, conn)

        assert folders >= 1
        assert _stored_order(pg_functional, folder_path) == ["one", "two", "three"]

    def test_resync_is_noop_when_in_sync(self, pg_functional):
        from plone.pgcatalog.maintenance import resync_gopip
        from psycopg.rows import dict_row
        from zodb_pgjsonb.testing import get_test_dsn

        import psycopg

        portal = pg_functional["portal"]
        folder, folder_path = _make_gopip_folder(portal)
        before = _stored_ranks(pg_functional, folder_path)

        with psycopg.connect(
            get_test_dsn(), autocommit=True, row_factory=dict_row
        ) as conn:
            folders, rows = resync_gopip(portal.getPhysicalRoot(), conn)

        assert (folders, rows) == (0, 0)
        assert _stored_ranks(pg_functional, folder_path) == before


# ---------------------------------------------------------------------------
# Repair of content uncataloged by zodb-pgjsonb#120 (#244)
# ---------------------------------------------------------------------------


def _wipe_catalog_row(pg_functional, path):
    """Simulate zodb-pgjsonb#120 damage: catalog columns NULL, row kept."""
    test_db = pg_functional["pgTestDB"]
    with test_db.connection.cursor() as cur:
        cur.execute(
            "UPDATE object_state SET path = NULL, parent_path = NULL, "
            "path_depth = NULL, idx = NULL, searchable_text = NULL "
            "WHERE path = %s",
            (path,),
        )
        assert cur.rowcount == 1


def _row_by_zoid(pg_functional, obj):
    from ZODB.utils import u64

    rows = _query_pg(
        pg_functional,
        "SELECT path, idx IS NOT NULL, tid FROM object_state WHERE zoid = %s",
        (u64(obj._p_oid),),
    )
    return rows[0]


class TestRepairUncataloged(_PGLayerTest):
    def _setup(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "rep-folder", title="Folder")
        portal["rep-folder"].invokeFactory("Document", "broken", title="Broken")
        portal.invokeFactory("Document", "intact", title="Intact")
        transaction.commit()
        _wipe_catalog_row(pg_functional, "/plone/rep-folder/broken")
        return portal, portal["portal_catalog"]

    def test_repairs_only_damaged_content(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        intact_before = _row_by_zoid(pg_functional, portal["intact"])

        result = repair_uncataloged(catalog, portal)
        transaction.commit()

        assert result.paths == ["/plone/rep-folder/broken"]
        assert result.failed == []
        assert result.checked >= 3
        path, has_idx, _ = _row_by_zoid(pg_functional, portal["rep-folder"]["broken"])
        assert (path, has_idx) == ("/plone/rep-folder/broken", True)
        # intact content is not rewritten
        assert _row_by_zoid(pg_functional, portal["intact"]) == intact_before

    def test_second_run_repairs_nothing(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        repair_uncataloged(catalog, portal)
        transaction.commit()
        assert repair_uncataloged(catalog, portal).paths == []

    def test_dry_run_writes_nothing(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        result = repair_uncataloged(catalog, portal, dry_run=True)
        transaction.commit()

        assert result.paths == ["/plone/rep-folder/broken"]
        path, has_idx, _ = _row_by_zoid(pg_functional, portal["rep-folder"]["broken"])
        assert (path, has_idx) == (None, False)

    def test_all_objects_recatalogs_intact_content_too(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        result = repair_uncataloged(catalog, portal, all_objects=True)
        transaction.commit()

        assert "/plone/intact" in result.paths
        assert "/plone/rep-folder/broken" in result.paths

    def test_never_catalogs_tools_or_the_catalog(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        result = repair_uncataloged(catalog, portal, all_objects=True, dry_run=True)

        for tool in ("portal_catalog", "portal_setup", "acl_users"):
            assert not any(p.startswith(f"/plone/{tool}") for p in result.paths), tool

    def test_one_failing_object_does_not_abort(self, pg_functional, monkeypatch):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = self._setup(pg_functional)
        _wipe_catalog_row(pg_functional, "/plone/intact")
        from Acquisition import aq_base

        tool_class = type(aq_base(catalog))
        original = tool_class.catalog_object

        def flaky(self, obj, uid=None, *args, **kw):
            if uid == "/plone/rep-folder/broken":
                raise RuntimeError("boom")
            return original(self, obj, uid, *args, **kw)

        monkeypatch.setattr(tool_class, "catalog_object", flaky)
        result = repair_uncataloged(catalog, portal)
        transaction.commit()

        assert result.failed == ["/plone/rep-folder/broken"]
        assert result.paths == ["/plone/intact"]


class TestDetachedRowsUpgradeStep(_PGLayerTest):
    def test_upgrade_step_uncatalogs_non_rooted_rows(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_7 import uncatalog_detached_rows

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "upg-detached", title="Detached")
        transaction.commit()
        doc_uid = portal["upg-detached"].UID()
        # simulate the #290 damage: bare id as path, as the bug wrote it
        with pg_functional["pgTestDB"].connection.cursor() as cur:
            cur.execute(
                "UPDATE object_state SET path = 'upg-detached', "
                "parent_path = '/', path_depth = 1 "
                "WHERE path = '/plone/upg-detached'"
            )
            assert cur.rowcount == 1
        pg_functional["pgTestDB"].connection.commit()

        uncatalog_detached_rows(portal["portal_setup"])
        transaction.commit()

        assert (
            _query_pg(
                pg_functional,
                "SELECT path, idx FROM object_state "
                "WHERE idx->>'UID' = %s OR path = 'upg-detached'",
                (doc_uid,),
            )
            == []
        )
        assert (
            list(portal["portal_catalog"].unrestrictedSearchResults(UID=doc_uid)) == []
        )


class TestManagerOnlyUpgradeStep(_PGLayerTest):
    def test_upgrade_step_recomputes_manager_only_rows(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_8 import recompute_manager_only_security

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        wft = portal["portal_workflow"]
        wft.setChainForPortalTypes(("Folder",), "simple_publication_workflow")
        portal.invokeFactory("Folder", "f", title="F")  # private initial state
        portal["f"].invokeFactory("Image", "img", title="Img")
        transaction.commit()
        # simulate rc8..rc10 damage
        with pg_functional["pgTestDB"].connection.cursor() as cur:
            cur.execute(
                "UPDATE object_state SET allowed_roles = ARRAY['Manager'] "
                "WHERE path = '/plone/f/img'"
            )
            assert cur.rowcount == 1
        pg_functional["pgTestDB"].connection.commit()

        recompute_manager_only_security(portal["portal_setup"])
        transaction.commit()

        img = set(_allowed_roles(pg_functional, "/plone/f/img"))
        assert img == set(_allowed_roles(pg_functional, "/plone/f"))
        assert img != {"Manager"}


def _cataloged_paths(pg_functional):
    rows = _query_pg(
        pg_functional,
        "SELECT path FROM object_state "
        "WHERE path IS NOT NULL AND idx IS NOT NULL ORDER BY path",
    )
    return [row[0] for row in rows]


class TestRebuildCatalogsContentOnly(_PGLayerTest):
    """#279: clearFindAndRebuild() skips what Plone's rebuild skips (#20)."""

    def _rebuild(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "rb-folder", title="Folder")
        portal["rb-folder"].invokeFactory("Document", "rb-doc", title="Doc")
        transaction.commit()
        portal["portal_catalog"].clearFindAndRebuild()
        transaction.commit()
        return portal

    def test_rebuild_catalogs_no_tools(self, pg_functional):
        self._rebuild(pg_functional)
        assert _cataloged_paths(pg_functional) == [
            "/plone",
            "/plone/rb-folder",
            "/plone/rb-folder/rb-doc",
        ]

    def test_depth_one_query_on_the_site_root_finds_content_only(self, pg_functional):
        portal = self._rebuild(pg_functional)
        brains = portal["portal_catalog"].unrestrictedSearchResults(
            path={"query": "/plone", "depth": 1}
        )
        assert [brain.getPath() for brain in brains] == ["/plone/rb-folder"]


class TestNonContentUpgradeStep(_PGLayerTest):
    """#279: the 8 -> 9 step removes what earlier rebuilds cataloged."""

    def _damage(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "nc-doc", title="Doc")
        transaction.commit()
        # simulate the #279 damage, as the unfiltered rebuild wrote it
        catalog = portal["portal_catalog"]
        for tool_id in ("acl_users", "portal_actions", "MailHost"):
            catalog.catalog_object(portal[tool_id], f"/plone/{tool_id}")
        catalog.catalog_object(
            portal["portal_actions"]["user"], "/plone/portal_actions/user"
        )
        catalog.catalog_object(catalog, "/plone/portal_catalog")
        transaction.commit()
        assert "/plone/acl_users" in _cataloged_paths(pg_functional)
        return portal

    def test_upgrade_step_uncatalogs_non_content_rows(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_9 import uncatalog_non_content

        portal = self._damage(pg_functional)
        uncatalog_non_content(portal["portal_setup"])
        transaction.commit()
        assert _cataloged_paths(pg_functional) == ["/plone", "/plone/nc-doc"]

    def test_upgrade_step_writes_no_zodb_object(self, pg_functional):
        """Rows are cleared in SQL: objects whose class is gone cannot be saved."""
        from plone.pgcatalog.upgrades.profile_9 import uncatalog_non_content

        portal = self._damage(pg_functional)
        uncatalog_non_content(portal["portal_setup"])
        assert portal._p_jar._registered_objects == []
        transaction.abort()
        assert _cataloged_paths(pg_functional) == ["/plone", "/plone/nc-doc"]

    def test_stale_rows_are_uncataloged(self, pg_functional):
        """A row whose path is gone, or leads to another object, goes too."""
        from Acquisition import aq_base
        from plone.pgcatalog.upgrades.profile_9 import uncatalog_non_content
        from ZODB.utils import u64

        portal = self._damage(pg_functional)
        # a removed tool, and a tool row whose path now leads to content
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET path = '/plone/gone-tool' "
            "WHERE path = '/plone/MailHost'",
            (),
        )
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET path = '/plone/nc-doc' "
            "WHERE path = '/plone/acl_users'",
            (),
        )
        pg_functional["pgTestDB"].connection.commit()
        uncatalog_non_content(portal["portal_setup"])
        transaction.commit()
        assert _cataloged_paths(pg_functional) == ["/plone", "/plone/nc-doc"]
        doc_zoid = _query_pg(
            pg_functional,
            "SELECT zoid FROM object_state WHERE path = '/plone/nc-doc'",
        )
        assert [row[0] for row in doc_zoid] == [u64(aq_base(portal["nc-doc"])._p_oid)]

    def test_content_row_without_portal_type_is_kept(self, pg_functional):
        """A candidate that is content stays: the SQL filter only preselects."""
        from plone.pgcatalog.upgrades.profile_9 import uncatalog_non_content

        portal = self._damage(pg_functional)
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET idx = idx - 'portal_type' "
            "WHERE path = '/plone/nc-doc'",
            (),
        )
        pg_functional["pgTestDB"].connection.commit()
        uncatalog_non_content(portal["portal_setup"])
        transaction.commit()
        assert _cataloged_paths(pg_functional) == ["/plone", "/plone/nc-doc"]

    def test_clean_site_is_left_alone(self, pg_functional, caplog):
        from plone.pgcatalog.upgrades.profile_9 import uncatalog_non_content

        portal = pg_functional["portal"]
        before = _cataloged_paths(pg_functional)
        with caplog.at_level("INFO"):
            uncatalog_non_content(portal["portal_setup"])
        transaction.commit()
        assert _cataloged_paths(pg_functional) == before
        assert "0 uncataloged" in caplog.text


class _ImportContext:
    """The two methods of a GenericSetup import context install() uses."""

    def __init__(self, site):
        self._site = site

    def readDataFile(self, name):
        return "sentinel"

    def getSite(self):
        return self._site


class TestInstallCatalogsExistingContent(_PGLayerTest):
    """#277: installing on a site with content catalogs that content."""

    _CONTENT = ("/plone", "/plone/in-folder", "/plone/in-folder/in-doc")

    def _site_on_zcatalog(self, pg_functional):
        """A site with content that is cataloged in a stock ZCatalog only."""
        from Acquisition import aq_base
        from plone.pgcatalog.maintenance import clear_catalog_data
        from Products.CMFCore.interfaces import ICatalogTool
        from Products.CMFPlone.CatalogTool import CatalogTool
        from zope.component import getSiteManager

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "in-folder", title="Folder")
        portal["in-folder"].invokeFactory("Document", "in-doc", title="Doc")
        transaction.commit()
        portal._delObject("portal_catalog")
        portal._setObject("portal_catalog", CatalogTool())
        stock = portal["portal_catalog"]
        # as GenericSetup's componentregistry step registers tools
        getSiteManager(portal).registerUtility(aq_base(stock), ICatalogTool)
        for path in self._CONTENT:
            stock.catalog_object(portal.unrestrictedTraverse(path), path)
        transaction.commit()
        # what PostgreSQL looks like before pgcatalog was ever installed
        conn = pg_functional["pgTestDB"].connection
        clear_catalog_data(conn)
        conn.commit()
        assert len(stock) == 3
        assert _cataloged_paths(pg_functional) == []
        return portal

    def test_install_catalogs_existing_content(self, pg_functional):
        from plone.pgcatalog.setuphandlers import install

        portal = self._site_on_zcatalog(pg_functional)
        install(_ImportContext(portal))
        transaction.commit()
        assert _cataloged_paths(pg_functional) == list(self._CONTENT)

    def test_install_commits_nothing(self, pg_functional):
        """Install and catalog data stay one transaction."""
        from Acquisition import aq_base
        from plone.pgcatalog.setuphandlers import install
        from Products.CMFPlone.CatalogTool import CatalogTool

        portal = self._site_on_zcatalog(pg_functional)
        install(_ImportContext(portal))
        transaction.abort()
        assert _cataloged_paths(pg_functional) == []
        assert type(aq_base(portal["portal_catalog"])) is CatalogTool

    def test_large_catalog_is_left_to_an_explicit_rebuild(
        self, pg_functional, monkeypatch, caplog
    ):
        from plone.pgcatalog import setuphandlers

        portal = self._site_on_zcatalog(pg_functional)
        monkeypatch.setattr(setuphandlers, "_INSTALL_REBUILD_LIMIT", 2)
        with caplog.at_level("INFO"):
            setuphandlers.install(_ImportContext(portal))
        transaction.commit()
        # the site root is reindexed by the events of the catalog swap
        assert _cataloged_paths(pg_functional) == ["/plone"]
        assert "held 3 objects" in caplog.text
        assert "clearFindAndRebuild()" in caplog.text
        assert "Rebuilt catalog" not in caplog.text

    def test_walk_stops_at_the_limit_when_the_size_is_unknown(
        self, pg_functional, monkeypatch, caplog
    ):
        from plone.pgcatalog import setuphandlers

        portal = self._site_on_zcatalog(pg_functional)
        monkeypatch.setattr(setuphandlers, "_catalog_size", lambda catalog: None)
        monkeypatch.setattr(setuphandlers, "_INSTALL_REBUILD_LIMIT", 2)
        with caplog.at_level("INFO"):
            setuphandlers.install(_ImportContext(portal))
        transaction.commit()
        assert _cataloged_paths(pg_functional) == ["/plone", "/plone/in-folder"]
        assert "stopped after cataloging 2 objects" in caplog.text
        assert "Rebuilt catalog" not in caplog.text


class TestRepairUpgradeStep(_PGLayerTest):
    def test_upgrade_step_repairs(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_4 import repair_uncataloged_content

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "upg-doc", title="Upgrade")
        transaction.commit()
        _wipe_catalog_row(pg_functional, "/plone/upg-doc")

        repair_uncataloged_content(portal["portal_setup"])
        transaction.commit()

        path, has_idx, _ = _row_by_zoid(pg_functional, portal["upg-doc"])
        assert (path, has_idx) == ("/plone/upg-doc", True)

    def test_upgrade_step_noop_without_pg_catalog(self, caplog):
        from plone.pgcatalog.upgrades.profile_4 import repair_uncataloged_content

        class FakeSite:
            portal_catalog = object()

        class FakeContext:
            def getSite(self):
                return FakeSite()

        with caplog.at_level("INFO"):
            repair_uncataloged_content(FakeContext())
        assert "PG catalog not active" in caplog.text

    def test_upgrade_step_skips_walk_without_candidates(
        self, pg_functional, monkeypatch
    ):
        from plone.pgcatalog.upgrades import profile_4

        portal = pg_functional["portal"]
        monkeypatch.setattr(profile_4, "count_uncataloged_candidates", lambda conn: 0)
        monkeypatch.setattr(
            profile_4,
            "repair_uncataloged",
            lambda *a, **kw: pytest.fail("walk must be skipped"),
        )
        profile_4.repair_uncataloged_content(portal["portal_setup"])


class TestPendingBrainSecurity(_PGLayerTest):
    """#291: reindexObjectSecurity must see pasted children as wrapped objects."""

    def _paste_published_folder(
        self, pg_functional, child_type="Image", document_workflow=False
    ):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        wft = portal["portal_workflow"]
        wft.setChainForPortalTypes(("Folder",), "simple_publication_workflow")
        if document_workflow:
            wft.setChainForPortalTypes(("Document",), "simple_publication_workflow")
        portal.invokeFactory("Folder", "src", title="Src")
        wft.doActionFor(portal["src"], "publish")
        portal["src"].invokeFactory(child_type, "child", title="Child")
        portal.invokeFactory("Folder", "dest", title="Dest")
        transaction.commit()
        portal["dest"].manage_pasteObjects(portal.manage_copyObjects(["src"]))
        transaction.commit()
        return portal

    def test_paste_recomputes_roles_of_workflowless_child(self, pg_functional):
        self._paste_published_folder(pg_functional)
        folder = set(_allowed_roles(pg_functional, "/plone/dest/src"))
        child = set(_allowed_roles(pg_functional, "/plone/dest/src/child"))
        assert "Anonymous" not in folder  # the copy is private
        assert child == folder
        assert child != {"Manager"}

    def test_paste_keeps_workflow_child_roles(self, pg_functional):
        # A Document has its own workflow; the pasted copy starts private
        # on its own, so its roles equal the folder's without acquisition.
        self._paste_published_folder(
            pg_functional, child_type="Document", document_workflow=True
        )
        child = set(_allowed_roles(pg_functional, "/plone/dest/src/child"))
        assert child == set(_allowed_roles(pg_functional, "/plone/dest/src"))
        assert "Anonymous" not in child


class TestReindexSecurity(_PGLayerTest):
    """maintenance.reindex_security repairs stale allowedRolesAndUsers (#271)."""

    def _make_stale(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "sec-folder", title="F")
        portal["sec-folder"].invokeFactory("Document", "sec-doc", title="Doc")
        transaction.commit()
        test_db = pg_functional["pgTestDB"]
        with test_db.connection.cursor() as cur:
            cur.execute(
                "UPDATE object_state SET allowed_roles = ARRAY['Stale'] "
                "WHERE path LIKE '/plone/sec-folder%'"
            )
        test_db.connection.commit()
        return portal

    def _row(self, pg_functional, path):
        return _query_pg(
            pg_functional,
            "SELECT allowed_roles, idx, tid FROM object_state WHERE path = %s",
            (path,),
        )[0]

    def test_repairs_stale_rows_and_leaves_the_rest(self, pg_functional):
        from plone.pgcatalog.maintenance import reindex_security

        portal = self._make_stale(pg_functional)
        path = "/plone/sec-folder/sec-doc"
        stale = self._row(pg_functional, path)
        assert stale[0] == ["Stale"]

        result = reindex_security(portal["portal_catalog"], portal)
        transaction.commit()

        assert result.failed == []
        assert result.checked >= 2
        roles, idx, tid = self._row(pg_functional, path)
        assert roles == ["Anonymous"]
        assert idx == stale[1]  # nothing in idx changed
        assert tid == stale[2]  # not written to the ZODB

    def test_paths_subset_only_touches_given_rows(self, pg_functional):
        from plone.pgcatalog.maintenance import reindex_security

        portal = self._make_stale(pg_functional)
        doc, folder = "/plone/sec-folder/sec-doc", "/plone/sec-folder"
        before_folder = self._row(pg_functional, folder)
        before_doc = self._row(pg_functional, doc)
        result = reindex_security(portal["portal_catalog"], portal, paths=[doc])
        transaction.commit()
        assert result.checked == 1 and result.failed == []
        roles, idx, tid = self._row(pg_functional, doc)
        assert roles == ["Anonymous"]
        assert idx == before_doc[1] and tid == before_doc[2]
        # still ["Stale"], untouched
        assert self._row(pg_functional, folder) == before_folder

    def test_paths_unresolvable_counts_as_failed(self, pg_functional):
        from plone.pgcatalog.maintenance import reindex_security

        portal = self._make_stale(pg_functional)
        result = reindex_security(
            portal["portal_catalog"], portal, paths=["/plone/nope"]
        )
        assert result.checked == 0 and result.failed == ["/plone/nope"]

    def test_paths_non_catalogable_counts_as_failed(self, pg_functional):
        from plone.pgcatalog.maintenance import reindex_security

        portal = self._make_stale(pg_functional)
        result = reindex_security(
            portal["portal_catalog"], portal, paths=["/plone/portal_catalog"]
        )
        assert result.checked == 0 and result.failed == ["/plone/portal_catalog"]

    def test_upgrade_step_repairs(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_6 import reindex_security_indexes

        portal = self._make_stale(pg_functional)
        reindex_security_indexes(portal["portal_setup"])
        transaction.commit()
        roles = self._row(pg_functional, "/plone/sec-folder/sec-doc")[0]
        assert roles == ["Anonymous"]

    def test_upgrade_step_noop_without_pg_catalog(self, caplog):
        from plone.pgcatalog.upgrades.profile_6 import reindex_security_indexes

        class FakeSite:
            portal_catalog = object()

        class FakeContext:
            def getSite(self):
                return FakeSite()

        with caplog.at_level("INFO"):
            reindex_security_indexes(FakeContext())
        assert "PG catalog not active" in caplog.text


class TestRepairHardening(_PGLayerTest):
    def test_refuses_unfixed_storage(self, pg_functional, monkeypatch):
        from plone.pgcatalog import maintenance

        portal = pg_functional["portal"]
        monkeypatch.setattr(maintenance, "_dist_version", lambda name: "1.16.2")
        with pytest.raises(RuntimeError, match="zodb-pgjsonb"):
            maintenance.repair_uncataloged(portal["portal_catalog"], portal)

    def test_accepts_fixed_storage(self, monkeypatch):
        from plone.pgcatalog import maintenance

        monkeypatch.setattr(maintenance, "_dist_version", lambda name: "1.17.0")
        maintenance._check_storage_fixed()

    def test_conflict_retries_batch_once(self, pg_functional, monkeypatch):
        from plone.pgcatalog import maintenance
        from ZODB.POSException import ConflictError

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)
        original = maintenance._commit_and_minimize
        calls = []

        def conflict_once(jar):
            calls.append(1)
            if len(calls) == 1:
                raise ConflictError("simulated")
            return original(jar)

        monkeypatch.setattr(maintenance, "_commit_and_minimize", conflict_once)
        result = maintenance.repair_uncataloged(catalog, portal)

        assert len(calls) == 2
        assert result.paths == ["/plone/rep-folder/broken"]
        assert result.failed == []
        path, has_idx, _ = _row_by_zoid(pg_functional, portal["rep-folder"]["broken"])
        assert (path, has_idx) == ("/plone/rep-folder/broken", True)

    def test_second_conflict_reports_batch_as_failed(self, pg_functional, monkeypatch):
        from plone.pgcatalog import maintenance
        from ZODB.POSException import ConflictError

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)

        def always_conflict(jar):
            raise ConflictError("simulated")

        monkeypatch.setattr(maintenance, "_commit_and_minimize", always_conflict)
        result = maintenance.repair_uncataloged(catalog, portal)

        assert result.paths == []
        assert result.failed == ["/plone/rep-folder/broken"]
        path, has_idx, _ = _row_by_zoid(pg_functional, portal["rep-folder"]["broken"])
        assert (path, has_idx) == (None, False)

    def test_analyze_after_repair(self, pg_functional, caplog):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)
        with caplog.at_level("INFO"):
            repair_uncataloged(catalog, portal)
        assert "ANALYZE object_state" in caplog.text

    def test_no_analyze_in_dry_run(self, pg_functional, caplog):
        from plone.pgcatalog.maintenance import repair_uncataloged

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)
        with caplog.at_level("INFO"):
            repair_uncataloged(catalog, portal, dry_run=True)
        assert "ANALYZE object_state" not in caplog.text

    def test_candidate_count_sees_a_wiped_row(self, pg_functional):
        from plone.pgcatalog.maintenance import count_uncataloged_candidates
        from plone.pgcatalog.pool import get_pool

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "cnt-doc", title="Count")
        transaction.commit()
        pool = get_pool(portal["portal_catalog"])
        conn = pool.getconn()
        try:
            before = count_uncataloged_candidates(conn)
            _wipe_catalog_row(pg_functional, "/plone/cnt-doc")
            # Delta, not absolute: other tests leave unpacked deleted objects.
            assert count_uncataloged_candidates(conn) == before + 1
        finally:
            pool.putconn(conn)

    def test_walk_uses_a_deque(self, pg_functional):
        """_walk_site_paths must not pop(0) from a list (quadratic)."""
        from plone.pgcatalog.catalog import PlonePGCatalogTool

        import inspect

        source = inspect.getsource(PlonePGCatalogTool._walk_site_paths)
        assert "popleft()" in source
        assert "pop(0)" not in source

    def test_non_conflict_commit_error_fails_only_that_batch(
        self, pg_functional, monkeypatch
    ):
        from Acquisition import aq_base
        from plone.pgcatalog import maintenance

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)
        _wipe_catalog_row(pg_functional, "/plone/intact")
        tool_class = type(aq_base(catalog))
        original_catalog = tool_class.catalog_object
        original_commit = maintenance._commit_and_minimize
        poisoned = []

        def catalog_and_mark(self, obj, uid=None, *args, **kw):
            if uid == "/plone/rep-folder/broken":
                poisoned.append(uid)
            return original_catalog(self, obj, uid, *args, **kw)

        def commit_fails_when_poisoned(jar):
            if poisoned:
                poisoned.clear()
                raise ValueError("cannot serialize this object")
            return original_commit(jar)

        monkeypatch.setattr(tool_class, "catalog_object", catalog_and_mark)
        monkeypatch.setattr(
            maintenance, "_commit_and_minimize", commit_fails_when_poisoned
        )
        result = maintenance.repair_uncataloged(catalog, portal, batch_size=1)

        assert result.failed == ["/plone/rep-folder/broken"]
        assert result.paths == ["/plone/intact"]
        assert _row_by_zoid(pg_functional, portal["intact"])[:2] == (
            "/plone/intact",
            True,
        )

    def test_repaired_and_failed_paths_are_logged(
        self, pg_functional, monkeypatch, caplog
    ):
        from plone.pgcatalog import maintenance
        from ZODB.POSException import ConflictError

        portal, catalog = TestRepairUncataloged()._setup(pg_functional)
        with caplog.at_level("INFO"):
            maintenance.repair_uncataloged(catalog, portal)
        assert "/plone/rep-folder/broken" in caplog.text

        _wipe_catalog_row(pg_functional, "/plone/rep-folder/broken")
        caplog.clear()

        def always_conflict(jar):
            raise ConflictError("simulated")

        monkeypatch.setattr(maintenance, "_commit_and_minimize", always_conflict)
        with caplog.at_level("INFO"):
            maintenance.repair_uncataloged(catalog, portal)
        failed_lines = [r for r in caplog.records if r.levelname == "WARNING"]
        assert any("/plone/rep-folder/broken" in r.getMessage() for r in failed_lines)


def _png_bytes():
    from io import BytesIO
    from PIL import Image

    buffer = BytesIO()
    Image.new("RGB", (64, 64), (200, 30, 30)).save(buffer, format="PNG")
    return buffer.getvalue()


class TestPlainWritesKeepCatalogData(_PGLayerTest):
    """Writes without a full reindex must not uncatalog (zodb-pgjsonb#120)."""

    def _doc(self, pg_functional, doc_id, portal_type="Document"):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        login(portal, TEST_USER_NAME)
        portal.invokeFactory(portal_type, doc_id, title="Doc")
        transaction.commit()
        doc = portal[doc_id]
        assert _row_by_zoid(pg_functional, doc)[:2] == (f"/plone/{doc_id}", True)
        return portal, doc

    def _assert_cataloged(self, pg_functional, doc, doc_id):
        assert _row_by_zoid(pg_functional, doc)[:2] == (f"/plone/{doc_id}", True)
        logout()

    def test_plain_attribute_write(self, pg_functional):
        portal, doc = self._doc(pg_functional, "pw-plain")
        doc.some_attr = 1
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-plain")

    def test_write_plus_partial_reindex(self, pg_functional):
        portal, doc = self._doc(pg_functional, "pw-partial")
        doc.some_attr = 1
        doc.notifyModified()
        doc.reindexObject(idxs=["modified"])
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-partial")

    def test_local_roles_plus_security_reindex(self, pg_functional):
        portal, doc = self._doc(pg_functional, "pw-sharing")
        doc.manage_setLocalRoles("someone", ["Reader"])
        doc.reindexObjectSecurity()
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-sharing")

    def test_edit_lock(self, pg_functional):
        from plone.locking.interfaces import ILockable

        portal, doc = self._doc(pg_functional, "pw-lock")
        ILockable(doc).lock()
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-lock")

    def test_display_menu_layout(self, pg_functional):
        portal, doc = self._doc(pg_functional, "pw-layout")
        doc.setLayout("document_view")
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-layout")

    def test_workflow_transition(self, pg_functional):
        portal, doc = self._doc(pg_functional, "pw-transition")
        # The test fixture has no workflow chain for Document.
        portal.portal_workflow.setChainForPortalTypes(
            ("Document",), ("simple_publication_workflow",)
        )
        portal.portal_workflow.doActionFor(doc, "publish")
        assert portal.portal_workflow.getInfoFor(doc, "review_state") == "published"
        transaction.commit()
        self._assert_cataloged(pg_functional, doc, "pw-transition")

    def test_image_scale_in_listing(self, pg_functional):
        """Live search / listings create scales: plone.scale annotation + safeWrite."""
        from plone.namedfile.file import NamedBlobImage

        portal, img = self._doc(pg_functional, "pw-img", portal_type="Image")
        img.image = NamedBlobImage(data=_png_bytes(), filename="x.png")
        img.reindexObject()
        transaction.commit()
        assert _row_by_zoid(pg_functional, img)[:2] == ("/plone/pw-img", True)

        scale = img.restrictedTraverse("@@images").scale("image", scale="thumb")
        assert scale is not None
        transaction.commit()
        self._assert_cataloged(pg_functional, img, "pw-img")


@pytest.fixture
def tika_queue(pg_functional, monkeypatch):
    """Enable Tika enqueueing in the processor and provide the queue table."""
    from plone.pgcatalog import processor
    from plone.pgcatalog.schema import TEXT_EXTRACTION_QUEUE

    test_db = pg_functional["pgTestDB"]
    with test_db.connection.cursor() as cur:
        cur.execute(TEXT_EXTRACTION_QUEUE)
        cur.execute("DELETE FROM text_extraction_queue")
    monkeypatch.setattr(processor, "TIKA_URL", "http://tika.invalid:9998")
    yield test_db.connection
    with test_db.connection.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS text_extraction_queue")


class TestRequeueLostExtractions(_PGLayerTest):
    def _file(self, pg_functional, tika_queue, file_id):
        from plone.namedfile.file import NamedBlobFile

        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("File", file_id, title="A file")
        portal[file_id].file = NamedBlobFile(
            data=b"%PDF-1.4 fake", filename=f"{file_id}.pdf"
        )
        portal[file_id].reindexObject()
        transaction.commit()
        return portal, portal["portal_catalog"]

    def _queue(self, tika_queue, file_obj):
        from ZODB.utils import u64

        with tika_queue.cursor() as cur:
            cur.execute(
                "SELECT status, attempts FROM text_extraction_queue WHERE zoid = %s",
                (u64(file_obj._p_oid),),
            )
            return cur.fetchall()

    def _set_status(self, tika_queue, file_obj, status):
        from ZODB.utils import u64

        with tika_queue.cursor() as cur:
            cur.execute(
                "UPDATE text_extraction_queue SET status = %s, attempts = 3 "
                "WHERE zoid = %s",
                (status, u64(file_obj._p_oid)),
            )

    def test_file_is_enqueued_on_creation(self, pg_functional, tika_queue):
        portal, _ = self._file(pg_functional, tika_queue, "rq-enq")
        assert self._queue(tika_queue, portal["rq-enq"]) == [("pending", 0)]

    def test_dry_run_lists_lost_text_and_writes_nothing(
        self, pg_functional, tika_queue
    ):
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal, catalog = self._file(pg_functional, tika_queue, "rq-dry")
        self._set_status(tika_queue, portal["rq-dry"], "done")

        result = requeue_lost_extractions(catalog, dry_run=True)
        transaction.commit()

        assert result.paths == ["/plone/rq-dry"]
        assert self._queue(tika_queue, portal["rq-dry"]) == [("done", 3)]

    def test_requeues_lost_text(self, pg_functional, tika_queue):
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal, catalog = self._file(pg_functional, tika_queue, "rq-lost")
        self._set_status(tika_queue, portal["rq-lost"], "done")

        result = requeue_lost_extractions(catalog)
        transaction.commit()

        assert result.paths == ["/plone/rq-lost"]
        assert result.failed == []
        assert self._queue(tika_queue, portal["rq-lost"]) == [("pending", 0)]

    def test_leaves_files_with_extracted_text_alone(self, pg_functional, tika_queue):
        from plone.pgcatalog.maintenance import requeue_lost_extractions
        from ZODB.utils import u64

        portal, catalog = self._file(pg_functional, tika_queue, "rq-ok")
        self._set_status(tika_queue, portal["rq-ok"], "done")
        with tika_queue.cursor() as cur:
            cur.execute(
                "UPDATE object_state SET searchable_text = "
                "COALESCE(searchable_text, ''::tsvector) || "
                "setweight(to_tsvector('simple', 'pdf words'), 'C') "
                "WHERE zoid = %s",
                (u64(portal["rq-ok"]._p_oid),),
            )

        result = requeue_lost_extractions(catalog)
        transaction.commit()

        assert result.paths == []
        assert self._queue(tika_queue, portal["rq-ok"]) == [("done", 3)]

    def test_failed_jobs_only_with_include_failed(self, pg_functional, tika_queue):
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal, catalog = self._file(pg_functional, tika_queue, "rq-failed")
        self._set_status(tika_queue, portal["rq-failed"], "failed")

        assert requeue_lost_extractions(catalog).paths == []
        assert self._queue(tika_queue, portal["rq-failed"]) == [("failed", 3)]

        result = requeue_lost_extractions(catalog, include_failed=True)
        transaction.commit()
        assert result.paths == ["/plone/rq-failed"]
        assert self._queue(tika_queue, portal["rq-failed"]) == [("pending", 0)]

    def test_skips_types_the_allowlist_excludes(
        self, pg_functional, tika_queue, monkeypatch
    ):
        """An image queued under a wider allowlist is not rewritten (#252)."""
        from plone.namedfile.file import NamedBlobFile
        from plone.pgcatalog import processor
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal, catalog = self._file(pg_functional, tika_queue, "rq-pdf")
        portal.invokeFactory("File", "rq-png", title="An image file")
        portal["rq-png"].file = NamedBlobFile(
            data=b"\x89PNG fake", filename="rq.png", contentType="image/png"
        )
        portal["rq-png"].reindexObject()
        transaction.commit()
        assert self._queue(tika_queue, portal["rq-png"]) == [("pending", 0)]
        self._set_status(tika_queue, portal["rq-pdf"], "done")
        self._set_status(tika_queue, portal["rq-png"], "done")
        # the deployment narrows the allowlist to documents
        monkeypatch.setattr(processor, "TIKA_CONTENT_TYPES", ["application/pdf"])

        result = requeue_lost_extractions(catalog, dry_run=True)

        assert result.paths == ["/plone/rq-pdf"]

    def test_no_queue_table_is_a_noop(self, pg_functional):
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal = pg_functional["portal"]
        with pg_functional["pgTestDB"].connection.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS text_extraction_queue")

        result = requeue_lost_extractions(portal["portal_catalog"])
        assert (result.checked, result.paths, result.failed) == (0, [], [])

    def test_refuses_without_tika_url(self, pg_functional, tika_queue, monkeypatch):
        from plone.pgcatalog import processor
        from plone.pgcatalog.maintenance import requeue_lost_extractions

        portal, catalog = self._file(pg_functional, tika_queue, "rq-env")
        self._set_status(tika_queue, portal["rq-env"], "done")
        monkeypatch.setattr(processor, "TIKA_URL", "")

        with pytest.raises(RuntimeError, match="PGCATALOG_TIKA_URL"):
            requeue_lost_extractions(catalog)
        assert self._queue(tika_queue, portal["rq-env"]) == [("done", 3)]


class TestGopipResyncUpgradeStep(_PGLayerTest):
    def test_step_4_to_5_resyncs_gopip(self):
        """The 4 -> 5 step reuses the tested resync handler of step 2 -> 3."""
        from pathlib import Path
        from xml.etree import ElementTree

        import plone.pgcatalog

        upgrades = Path(plone.pgcatalog.__file__).parent / "upgrades"
        assert 'file="profile_5.zcml"' in (upgrades / "configure.zcml").read_text()
        gs = "{http://namespaces.zope.org/genericsetup}"
        steps = ElementTree.parse(upgrades / "profile_5.zcml").getroot()
        (step,) = steps.iter(f"{gs}upgradeStep")
        assert (step.get("source"), step.get("destination")) == ("4", "5")
        assert step.get("handler") == ".profile_3.resync_gopip_ranks"


class TestRebuildAnalyzes(_PGLayerTest):
    def test_clear_find_and_rebuild_runs_analyze(self, pg_functional, caplog):
        """Planner statistics must follow a bulk recatalog (#224)."""
        catalog = pg_functional["portal"]["portal_catalog"]
        with caplog.at_level("INFO"):
            catalog.clearFindAndRebuild()
        transaction.commit()
        assert "ANALYZE object_state" in caplog.text


def _stale_title(pg_functional, path):
    with pg_functional["pgTestDB"].connection.cursor() as cur:
        cur.execute(
            "UPDATE object_state SET idx = jsonb_set(idx, '{Title}', '\"stale\"') "
            "WHERE path = %s",
            (path,),
        )
        assert cur.rowcount == 1


def _stored_title(pg_functional, path):
    rows = _query_pg(
        pg_functional, "SELECT idx->>'Title' FROM object_state WHERE path = %s", (path,)
    )
    return rows[0][0]


class TestPartialOnlyTransactions(_PGLayerTest):
    """Partial updates must land without any ZODB write (#249)."""

    def test_reindex_index_restores_a_stale_value(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "po-doc", title="Real")
        transaction.commit()
        _stale_title(pg_functional, "/plone/po-doc")

        portal["portal_catalog"].reindexIndex("Title")

        assert _stored_title(pg_functional, "/plone/po-doc") == "Real"

    def test_partial_reindex_without_write(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "po-plain", title="Real")
        transaction.commit()
        _stale_title(pg_functional, "/plone/po-plain")

        portal["po-plain"].reindexObject(idxs=["Title"])
        transaction.commit()

        assert _stored_title(pg_functional, "/plone/po-plain") == "Real"

    def test_partial_position_reindex_without_write_keeps_order(self, pg_functional):
        folder, folder_path = _renumbered_gopip_folder(pg_functional["portal"])

        folder["c"].reindexObject(idxs=["getObjPositionInParent"])
        transaction.commit()

        assert _stored_order(pg_functional, folder_path) == ["a", "d", "b", "c"]

    def test_with_a_write_the_storage_path_still_applies_it(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "po-mixed", title="Real")
        portal.invokeFactory("Document", "po-other", title="Other")
        transaction.commit()
        _stale_title(pg_functional, "/plone/po-mixed")

        portal["po-mixed"].reindexObject(idxs=["Title"])
        portal["po-other"].setDescription("written")  # the storage votes
        transaction.commit()

        assert _stored_title(pg_functional, "/plone/po-mixed") == "Real"

    def test_data_manager_votes_after_the_storage(self, pg_functional):
        """The fallback relies on voting after the ZODB connection."""
        from plone.pgcatalog.pending import PendingDataManager

        connection = pg_functional["portal"]._p_jar
        assert connection.sortKey() < PendingDataManager(None).sortKey()


def _reindex_doc(pg_functional, doc_id):
    portal = pg_functional["portal"]
    setRoles(portal, TEST_USER_ID, ["Manager"])
    portal.invokeFactory("Document", doc_id, title="Real words")
    transaction.commit()
    return portal["portal_catalog"], f"/plone/{doc_id}"


def _meta_keys(pg_functional, path):
    rows = _query_pg(
        pg_functional,
        "SELECT ARRAY(SELECT jsonb_object_keys(meta) ORDER BY 1) "
        "FROM object_state WHERE path = %s",
        (path,),
    )
    return rows[0][0]


# Metadata of a stock Document whose values are not JSON-native.
_STOCK_META = ["created", "effective", "expires", "modified"]


class TestPartialReindexKeepsMeta(_PGLayerTest):
    """A partial reindex patches the meta column, it does not replace it (#296)."""

    def test_other_keys_survive(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "pm-doc")
        assert _meta_keys(pg_functional, path) == _STOCK_META

        pg_functional["portal"]["pm-doc"].reindexObject(idxs=["effective", "expires"])
        transaction.commit()

        assert _meta_keys(pg_functional, path) == _STOCK_META
        (brain,) = catalog.unrestrictedSearchResults(path=path)
        assert isinstance(brain.created, DateTime)
        assert isinstance(brain.modified, DateTime)

    def test_requested_key_is_updated(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "pm-update")
        doc = pg_functional["portal"]["pm-update"]
        doc.modification_date = DateTime("2001/02/03 04:05:06 UTC")

        doc.reindexObject(idxs=["modified"])
        transaction.commit()

        (brain,) = catalog.unrestrictedSearchResults(path=path)
        assert brain.modified == DateTime("2001/02/03 04:05:06 UTC")
        assert isinstance(brain.created, DateTime)

    def test_partial_after_full_in_one_transaction(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", "pm-new", title="New")
        portal["pm-new"].reindexObject(idxs=["modified"])
        transaction.commit()

        assert _meta_keys(pg_functional, "/plone/pm-new") == _STOCK_META

    def test_two_partials_in_one_transaction(self, pg_functional):
        _catalog, path = _reindex_doc(pg_functional, "pm-twice")
        doc = pg_functional["portal"]["pm-twice"]

        doc.reindexObject(idxs=["effective"])
        doc.reindexObject(idxs=["expires"])
        transaction.commit()

        assert _meta_keys(pg_functional, path) == _STOCK_META

    def test_value_turned_json_native_leaves_meta(self, pg_functional):
        """A stale encoded value would shadow the fresh one in idx."""
        catalog, path = _reindex_doc(pg_functional, "pm-native")
        doc = pg_functional["portal"]["pm-native"]
        catalog.addColumn("pm_flex")
        try:
            doc.pm_flex = DateTime("2020/01/01 UTC")
            doc.reindexObject()
            transaction.commit()
            assert "pm_flex" in _meta_keys(pg_functional, path)

            doc.pm_flex = "plain"
            doc.reindexObject(idxs=["pm_flex"])
            transaction.commit()

            assert _meta_keys(pg_functional, path) == _STOCK_META
            (brain,) = catalog.unrestrictedSearchResults(path=path)
            assert brain.pm_flex == "plain"
        finally:
            catalog.delColumn("pm_flex")
            transaction.abort()


def _execute_pg(pg_functional, sql, params):
    with pg_functional["pgTestDB"].connection.cursor() as cur:
        cur.execute(sql, params)
        assert cur.rowcount == 1


def _stale_effective(pg_functional, path):
    _execute_pg(
        pg_functional,
        "UPDATE object_state "
        "SET idx = jsonb_set(idx, '{effective}', '\"2099-01-01T00:00:00+00:00\"') "
        "WHERE path = %s",
        (path,),
    )


def _stored_effective(pg_functional, path):
    return _query_pg(
        pg_functional,
        "SELECT idx->>'effective' FROM object_state WHERE path = %s",
        (path,),
    )[0][0]


def _stale_searchable_text(pg_functional, path):
    _execute_pg(
        pg_functional,
        "UPDATE object_state SET searchable_text = to_tsvector('simple', 'stale') "
        "WHERE path = %s",
        (path,),
    )


def _stored_searchable_text(pg_functional, path):
    return _query_pg(
        pg_functional,
        "SELECT searchable_text::text FROM object_state WHERE path = %s",
        (path,),
    )[0][0]


def _stored_tid(pg_functional, path):
    """The tid changes with every ZODB write of the object."""
    return _query_pg(
        pg_functional, "SELECT tid FROM object_state WHERE path = %s", (path,)
    )[0][0]


class TestReindexIndexSpecialIndexes(_PGLayerTest):
    """reindexIndex() on indexes that are not a plain idx JSONB key (#284)."""

    def test_searchable_text(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "ri-text")
        _stale_searchable_text(pg_functional, path)

        count = catalog.reindexIndex("SearchableText")

        assert count > 0
        stored = _stored_searchable_text(pg_functional, path)
        assert "real" in stored
        assert "stale" not in stored

    def test_path(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "ri-path")
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET parent_path = '/stale', path_depth = 99 "
            "WHERE path = %s",
            (path,),
        )

        count = catalog.reindexIndex("path")

        assert count > 0
        assert _query_pg(
            pg_functional,
            "SELECT parent_path, path_depth FROM object_state WHERE path = %s",
            (path,),
        ) == [("/plone", 2)]

    def test_effective_range(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "ri-range")
        _stale_effective(pg_functional, path)

        count = catalog.reindexIndex("effectiveRange")

        assert count > 0
        assert not _stored_effective(pg_functional, path).startswith("2099")

    def test_effective_range_needs_no_zodb_write(self, pg_functional):
        """effectiveRange is the effective and expires keys of idx."""
        catalog, path = _reindex_doc(pg_functional, "ri-light")
        tid = _stored_tid(pg_functional, path)

        catalog.reindexIndex("effectiveRange")

        assert _stored_tid(pg_functional, path) == tid
        assert _meta_keys(pg_functional, path) == _STOCK_META

    def test_reindex_object_effective_range_stays_partial(self, pg_functional):
        _catalog, path = _reindex_doc(pg_functional, "ri-object")
        _stale_effective(pg_functional, path)
        tid = _stored_tid(pg_functional, path)

        pg_functional["portal"]["ri-object"].reindexObject(idxs=["effectiveRange"])
        transaction.commit()

        assert not _stored_effective(pg_functional, path).startswith("2099")
        assert _stored_tid(pg_functional, path) == tid

    def test_several_names_in_one_pass(self, pg_functional):
        """ZCatalog.reindexIndex takes a name or a sequence of names."""
        catalog, path = _reindex_doc(pg_functional, "ri-seq")
        _stale_title(pg_functional, path)
        _stale_searchable_text(pg_functional, path)

        catalog.reindexIndex(("Title", "SearchableText"), None)

        assert _stored_title(pg_functional, path) == "Real words"
        assert "stale" not in _stored_searchable_text(pg_functional, path)

    def test_unknown_index_name_raises(self, pg_functional):
        """As in ZCatalog; it used to report all objects as reindexed."""
        catalog, _path = _reindex_doc(pg_functional, "ri-unknown")

        with pytest.raises(KeyError):
            catalog.reindexIndex("no_such_index")

    def test_metadata_only_name_is_reindexed(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "ri-meta")
        assert "getObjSize" not in catalog.indexes()
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET idx = jsonb_set(idx, '{getObjSize}', '\"stale\"') "
            "WHERE path = %s",
            (path,),
        )

        catalog.reindexIndex("getObjSize")

        assert _query_pg(
            pg_functional,
            "SELECT idx->>'getObjSize' FROM object_state WHERE path = %s",
            (path,),
        ) != [("stale",)]


class TestManageReindexIndex(_PGLayerTest):
    """manage_reindexIndex() takes ZCatalog's arguments and our own (#284)."""

    def test_zcatalog_ids_argument(self, pg_functional):
        """The add-on setup handler idiom: manage_reindexIndex(ids=[...])."""
        catalog, path = _reindex_doc(pg_functional, "mr-ids")
        _stale_title(pg_functional, path)

        catalog.manage_reindexIndex(ids=["Title"])

        assert _stored_title(pg_functional, path) == "Real words"

    def test_name_argument_of_the_indexes_tab(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "mr-name")
        _stale_title(pg_functional, path)

        catalog.manage_reindexIndex(name="Title")

        assert _stored_title(pg_functional, path) == "Real words"

    def test_single_name_as_first_argument(self, pg_functional):
        catalog, path = _reindex_doc(pg_functional, "mr-positional")
        _stale_title(pg_functional, path)

        catalog.manage_reindexIndex("Title")

        assert _stored_title(pg_functional, path) == "Real words"

    def test_without_a_name(self, pg_functional):
        catalog, _path = _reindex_doc(pg_functional, "mr-none")

        with pytest.raises(BadRequest):
            catalog.manage_reindexIndex()


def _keyword_sections(portal):
    """Two navigation roots with different keywords; section mode on (#234)."""
    from plone.app.layout.navigation.interfaces import INavigationRoot
    from plone.registry.interfaces import IRegistry
    from zope.component import getUtility
    from zope.interface import alsoProvides

    setRoles(portal, TEST_USER_ID, ["Manager"])
    for section, keywords in (("sec-a", ("alpha", "beta")), ("sec-b", ("gamma",))):
        portal.invokeFactory("Folder", section, title=section)
        alsoProvides(portal[section], INavigationRoot)
        portal[section].invokeFactory("Document", "doc", title="Doc", subject=keywords)
    portal.invokeFactory("Document", "top", title="Top", subject=("delta",))
    transaction.commit()
    getUtility(IRegistry)["plone.subjects_of_navigation_root"] = True
    return portal["sec-a"]["doc"]


class TestKeywordsOfSection(_PGLayerTest):
    def test_plone_vocabulary_lists_the_section_keywords(self, pg_functional):
        """Plone's own class, via path _apply_index (works for subclasses)."""
        from plone.app.vocabularies.catalog import KeywordsVocabulary

        context = _keyword_sections(pg_functional["portal"])

        vocab = KeywordsVocabulary()(context)

        assert {term.value for term in vocab} == {"alpha", "beta"}

    def test_pg_vocabulary_lists_the_section_keywords(self, pg_functional):
        from plone.pgcatalog.vocabularies import PGKeywordsVocabulary

        context = _keyword_sections(pg_functional["portal"])

        assert {t.value for t in PGKeywordsVocabulary()(context)} == {"alpha", "beta"}
        assert {t.value for t in PGKeywordsVocabulary()(context, "alp")} == {"alpha"}

    def test_path_apply_index_returns_rows_below_the_path(self, pg_functional):
        portal = pg_functional["portal"]
        _keyword_sections(portal)
        path_idx = portal.portal_catalog._catalog.indexes["path"]

        zoids, _ = path_idx._apply_index(
            {"path": {"query": "/plone/sec-b", "depth": -1}}
        )

        rows = _query_pg(
            pg_functional,
            "SELECT path FROM object_state WHERE zoid = ANY(%s)",
            (list(zoids),),
        )
        assert sorted(r[0] for r in rows) == ["/plone/sec-b", "/plone/sec-b/doc"]

    def test_unique_values_below_a_path(self, pg_functional):
        portal = pg_functional["portal"]
        _keyword_sections(portal)
        subject = portal.portal_catalog._catalog.getIndex("Subject")

        assert sorted(subject.uniqueValues(path="/plone/sec-a")) == ["alpha", "beta"]
        assert "delta" in set(subject.uniqueValues())

    def test_vocabulary_override_is_registered(self):
        from pathlib import Path

        import plone.pgcatalog

        overrides = (
            Path(plone.pgcatalog.__file__).parent / "overrides.zcml"
        ).read_text()
        assert 'name="plone.app.vocabularies.Keywords"' in overrides
        assert "PGKeywordsVocabularyFactory" in overrides


def _assert_cataloged_at(pg_functional, *objs):
    """Each object's row has catalog data under its current path."""
    from ZODB.utils import u64

    for obj in objs:
        rows = _query_pg(
            pg_functional,
            "SELECT path, idx IS NOT NULL FROM object_state WHERE zoid = %s",
            (u64(obj._p_oid),),
        )
        assert rows[0] == ("/".join(obj.getPhysicalPath()), True), obj


class TestRenameMoveKeepCatalogData(_PGLayerTest):
    """Rename and move keep every involved row cataloged.

    zodb-pgjsonb#122 listed "renaming or moving a folder" among the writes
    that uncataloged content before zodb-pgjsonb 1.17.0.  With stock Plone
    these paths reindex every object they write, so the tests also pass on
    1.16.x; they guard the scenario, including the containers involved.
    """

    def _tree(self, portal, folder_id):
        setRoles(portal, TEST_USER_ID, ["Manager"])
        login(portal, TEST_USER_NAME)
        portal.invokeFactory("Folder", folder_id, title="Folder")
        portal[folder_id].invokeFactory("Document", "child", title="Child")
        transaction.commit()
        return portal[folder_id]

    def _fc_rename(self, pg_functional, container, obj, newid, newtitle):
        """Run folder_contents' rename action as the browser would."""
        from plone.protect.authenticator import createToken
        from zope.component import getMultiAdapter

        request = pg_functional["request"]
        request.method = "POST"
        request.environ["REQUEST_METHOD"] = "POST"
        request.form.clear()
        request.form.update(
            {
                "UID_0": obj.UID(),
                "newid_0": newid,
                "newtitle_0": newtitle,
                "_authenticator": createToken(),
            }
        )
        view = getMultiAdapter((container, request), name="fc-rename")
        view()
        assert not view.errors, view.errors

    def test_folder_contents_rename_of_a_folder(self, pg_functional, monkeypatch):
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)
        portal = pg_functional["portal"]
        folder = self._tree(portal, "rm-folder")

        self._fc_rename(pg_functional, portal, folder, "rm-renamed", "Renamed")
        transaction.commit()

        renamed = portal["rm-renamed"]
        _assert_cataloged_at(pg_functional, portal, renamed, renamed["child"])
        logout()

    def test_folder_contents_rename_of_a_default_page(self, pg_functional, monkeypatch):
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)
        portal = pg_functional["portal"]
        folder = self._tree(portal, "rm-dp")
        folder.setDefaultPage("child")
        transaction.commit()

        self._fc_rename(pg_functional, folder, folder["child"], "child2", "Child 2")
        transaction.commit()

        assert folder.getDefaultPage() == "child2"
        _assert_cataloged_at(pg_functional, folder, folder["child2"])
        logout()

    def test_cut_paste_folder_into_a_never_ordered_folder(
        self, pg_functional, monkeypatch
    ):
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)
        portal = pg_functional["portal"]
        self._tree(portal, "rm-src")
        portal.invokeFactory("Folder", "rm-target", title="Target")
        transaction.commit()

        clipboard = portal.manage_cutObjects(["rm-src"])
        portal["rm-target"].manage_pasteObjects(clipboard)
        transaction.commit()

        moved = portal["rm-target"]["rm-src"]
        _assert_cataloged_at(
            pg_functional, portal, portal["rm-target"], moved, moved["child"]
        )
        logout()

    def test_move_child_between_folders(self, pg_functional, monkeypatch):
        import plone.pgcatalog.move as move_mod

        monkeypatch.setattr(move_mod, "_is_pgcatalog_active", lambda: True)
        portal = pg_functional["portal"]
        source = self._tree(portal, "rm-a")
        portal.invokeFactory("Folder", "rm-b", title="B")
        transaction.commit()

        clipboard = source.manage_cutObjects(["child"])
        portal["rm-b"].manage_pasteObjects(clipboard)
        transaction.commit()

        _assert_cataloged_at(
            pg_functional, source, portal["rm-b"], portal["rm-b"]["child"]
        )
        logout()


class TestPoolConnectionsReleased(_PGLayerTest):
    """Each test gives its pool connection back (#261).

    ``testSetUp`` drops the ZODB connections of the previous test.  They
    used to keep their zodb-pgjsonb instance, and with it one connection
    of the instance pool (``max_size=10``), until the layer was torn down:
    the tenth committing test waited 30 s and failed with ``PoolTimeout``.
    """

    @pytest.mark.parametrize("n", range(12))
    def test_commit_does_not_keep_a_pool_connection(self, pg_functional, n):
        portal = pg_functional["portal"]
        portal.invokeFactory("Document", f"pool-doc-{n}", title=f"Pool {n}")
        transaction.commit()
        stats = pg_functional["zodbDB"].storage._instance_pool.get_stats()
        # Only this test's own connection is checked out.
        assert stats["pool_size"] - stats["pool_available"] == 1


class TestUndoHistoryFree(_PGLayerTest):
    """No undo in history-free mode: the hook never runs (#265)."""

    def test_undo_hook_never_called(self, pg_functional, monkeypatch):
        from plone.pgcatalog import undo
        from ZODB.utils import p64

        calls = []
        monkeypatch.setattr(undo, "hide_undone", lambda *args: calls.append(args))
        db = pg_functional["zodbDB"]
        assert db.storage.supportsUndo() is False
        portal = pg_functional["portal"]
        portal.invokeFactory("Document", "hf-doc", title="Doc")
        transaction.commit()
        portal["hf-doc"].title = "Edited"
        portal["hf-doc"].reindexObject()
        transaction.commit()
        (tid,) = _query_pg(pg_functional, "SELECT max(tid) FROM transaction_log")[0]

        # ZODB.DB refuses before the storage is involved.
        with pytest.raises(NotImplementedError):
            db.undoMultiple([p64(tid)])
        transaction.abort()

        assert calls == []
        assert _query_pg(
            pg_functional, "SELECT count(*) FROM pgcatalog_undo_queue"
        ) == [(0,)]
        assert _row_by_zoid(pg_functional, portal["hf-doc"])[:2] == (
            "/plone/hf-doc",
            True,
        )


# ---------------------------------------------------------------------------
# Sites upgraded from profile version 1 (#301)
# ---------------------------------------------------------------------------


def _make_legacy_compat(portal):
    """Put the catalog's ``_catalog`` back into its profile v1 shape.

    That is the state a site keeps when the 1 -> 2 step ran on a ghost:
    the index mapping under ``indexes`` and no ``__parent__``.
    """
    from Acquisition import aq_base

    compat = aq_base(portal["portal_catalog"])._catalog
    compat._p_activate()
    state = compat.__dict__
    state["indexes"] = state.pop("_raw_indexes")
    state.pop("__parent__", None)
    compat._p_changed = True
    transaction.commit()
    return compat


def _empty_registry(monkeypatch):
    """Empty the IndexRegistry, as on a site whose startup sync failed.

    Translator registration is recorded instead of done: global utilities
    would leak into later tests.
    """
    from plone.pgcatalog import startup
    from plone.pgcatalog.columns import get_registry

    registry = get_registry()
    monkeypatch.setattr(registry, "_indexes", {})
    monkeypatch.setattr(registry, "_metadata", set())
    translators = []
    monkeypatch.setattr(startup, "_register_dri_translators", translators.append)
    monkeypatch.setattr(startup, "_register_driri_translators", translators.append)
    return registry, translators


def _idx_of(pg_functional, path):
    rows = _query_pg(
        pg_functional, "SELECT idx FROM object_state WHERE path = %s", (path,)
    )
    return rows[0][0]


class TestEmptyRegistryGuard(_PGLayerTest):
    """An idx extracted from an empty registry is never written (#301).

    It is ``{}``, which the processor stores as NULL: every full reindex
    removed the object from the catalog.
    """

    def _doc(self, pg_functional, name):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Document", name, title="Guarded")
        transaction.commit()
        return portal[name]

    def test_full_reindex_syncs_empty_registry(self, pg_functional, monkeypatch):
        doc = self._doc(pg_functional, "guard-doc")
        registry, translators = _empty_registry(monkeypatch)

        doc.reindexObject()
        transaction.commit()

        assert _idx_of(pg_functional, "/plone/guard-doc")["portal_type"] == "Document"
        assert "portal_type" in registry
        assert "Title" in registry.metadata
        assert len(translators) == 2

    def test_partial_reindex_syncs_empty_registry(self, pg_functional, monkeypatch):
        doc = self._doc(pg_functional, "guard-partial")
        _empty_registry(monkeypatch)

        doc.title = "Renamed"
        doc.reindexObject(idxs=["Title"])
        transaction.commit()

        assert _idx_of(pg_functional, "/plone/guard-partial")["Title"] == "Renamed"

    def test_write_refused_when_registry_stays_empty(
        self, pg_functional, monkeypatch, caplog
    ):
        from plone.pgcatalog.columns import IndexRegistry

        doc = self._doc(pg_functional, "guard-refused")
        _empty_registry(monkeypatch)
        monkeypatch.setattr(IndexRegistry, "sync_from_catalog", lambda self, cat: None)

        with caplog.at_level("ERROR"):
            doc.reindexObject()
            transaction.commit()

        assert _idx_of(pg_functional, "/plone/guard-refused")["portal_type"] == (
            "Document"
        )
        assert "IndexRegistry is empty" in caplog.text

    def test_startup_sync_with_unmigrated_compat(
        self, pg_functional, monkeypatch, caplog
    ):
        """The startup sync found no catalog from a compat without __parent__.

        At startup no site hook is set, so ``getSite()`` cannot help either.
        """
        from plone.pgcatalog.startup import _sync_registry_from_db
        from zope.component.hooks import site as site_context

        _make_legacy_compat(pg_functional["portal"])
        registry, _ = _empty_registry(monkeypatch)

        with site_context(None), caplog.at_level("ERROR"):
            _sync_registry_from_db(pg_functional["zodbDB"])

        assert "Failed to sync" not in caplog.text
        assert "portal_type" in registry


def _make_beta_row(pg_functional, path):
    """Shape a cataloged row like one written by an early 1.0.0 beta."""
    _execute_pg(
        pg_functional,
        "UPDATE object_state SET parent_path = NULL, path_depth = NULL, "
        "object_provides = NULL, "
        "idx = idx || '{\"object_provides\": null}'::jsonb WHERE path = %s",
        (path,),
    )


def _wipe_idx(pg_functional, path):
    """What a full reindex from an empty registry left: path, but no idx."""
    _execute_pg(
        pg_functional,
        "UPDATE object_state SET idx = NULL, searchable_text = NULL WHERE path = %s",
        (path,),
    )


def _row_shape(pg_functional, path):
    rows = _query_pg(
        pg_functional,
        "SELECT parent_path, path_depth, idx IS NOT NULL, "
        "idx ? 'object_provides', object_provides IS NOT NULL "
        "FROM object_state WHERE path = %s",
        (path,),
    )
    return rows[0]


class TestIncompleteRowsUpgradeStep(_PGLayerTest):
    """The 9 -> 10 step repairs sites upgraded from profile version 1 (#301)."""

    def _content(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory("Folder", "beta-folder", title="Folder")
        portal["beta-folder"].invokeFactory("Document", "beta-doc", title="Doc")
        portal.invokeFactory("Document", "wiped-doc", title="Wiped")
        transaction.commit()
        _make_beta_row(pg_functional, "/plone/beta-folder")
        _make_beta_row(pg_functional, "/plone/beta-folder/beta-doc")
        _wipe_idx(pg_functional, "/plone/wiped-doc")
        pg_functional["pgTestDB"].connection.commit()
        transaction.abort()  # a new read snapshot sees the damage
        return portal

    def test_step_recatalogs_incomplete_rows(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_10 import repair_incomplete_catalog

        portal = self._content(pg_functional)
        catalog = portal["portal_catalog"]
        found = catalog(path={"query": "/plone/beta-folder", "depth": 1})
        assert [b.getId for b in found] == []

        repair_incomplete_catalog(portal["portal_setup"])
        transaction.commit()

        complete = ("/plone", 2, True, False, True)
        assert _row_shape(pg_functional, "/plone/beta-folder") == complete
        assert _row_shape(pg_functional, "/plone/wiped-doc") == complete
        assert _row_shape(pg_functional, "/plone/beta-folder/beta-doc") == (
            "/plone/beta-folder",
            3,
            True,
            False,
            True,
        )
        found = catalog(path={"query": "/plone/beta-folder", "depth": 1})
        assert [b.getId for b in found] == ["beta-doc"]

    def test_step_migrates_ghost_compat(self, pg_functional):
        from plone.pgcatalog.upgrades.profile_10 import repair_incomplete_catalog

        portal = pg_functional["portal"]
        compat = _make_legacy_compat(portal)
        compat._p_invalidate()

        repair_incomplete_catalog(portal["portal_setup"])
        transaction.commit()

        compat._p_invalidate()
        compat._p_activate()
        assert sorted(compat.__dict__) == ["__parent__", "_raw_indexes", "schema"]

    def test_stale_row_is_left_and_reported(self, pg_functional):
        """A row whose path leads to another object is not recataloged."""
        from plone.pgcatalog.maintenance import repair_incomplete_rows

        portal = self._content(pg_functional)
        _execute_pg(
            pg_functional,
            "UPDATE object_state SET path = '/plone/gone' "
            "WHERE path = '/plone/wiped-doc'",
            (),
        )
        pg_functional["pgTestDB"].connection.commit()

        result = repair_incomplete_rows(portal["portal_catalog"], portal)
        transaction.commit()

        assert result.failed == ["/plone/gone"]
        assert sorted(result.paths) == [
            "/plone/beta-folder",
            "/plone/beta-folder/beta-doc",
        ]
        assert _row_shape(pg_functional, "/plone/gone")[2] is False

    def test_dry_run_writes_nothing(self, pg_functional):
        from plone.pgcatalog.maintenance import repair_incomplete_rows

        portal = self._content(pg_functional)

        result = repair_incomplete_rows(portal["portal_catalog"], portal, dry_run=True)
        transaction.commit()

        assert sorted(result.paths) == [
            "/plone/beta-folder",
            "/plone/beta-folder/beta-doc",
            "/plone/wiped-doc",
        ]
        assert _row_shape(pg_functional, "/plone/wiped-doc")[2] is False

    def test_clean_site_is_left_alone(self, pg_functional, caplog):
        from plone.pgcatalog.upgrades.profile_10 import repair_incomplete_catalog

        portal = pg_functional["portal"]
        with caplog.at_level("INFO"):
            repair_incomplete_catalog(portal["portal_setup"])
        transaction.commit()
        assert "0 candidates" in caplog.text

    def test_profile_version_is_10(self):
        from pathlib import Path

        import plone.pgcatalog

        metadata = (
            Path(plone.pgcatalog.__file__).parent / "profiles/default/metadata.xml"
        ).read_text()
        assert "<version>10</version>" in metadata


class TestNulBytes(_PGLayerTest):
    """Content and queries with NUL characters work (#305).

    PostgreSQL text and jsonb values cannot hold NUL.  The catalog stores
    and queries every value without it; the object keeps its value.
    """

    def _doc(self, pg_functional):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        portal.invokeFactory(
            "Document",
            "nul-doc",
            title="a\x00b",
            description="x\x00y",
            subject=("t\x00g",),
        )
        transaction.commit()
        return portal["nul-doc"]

    def test_content_with_nul_is_saved(self, pg_functional):
        self._doc(pg_functional)

        idx = _idx_of(pg_functional, "/plone/nul-doc")
        assert idx["Title"] == "ab"
        assert idx["Subject"] == ["tg"]

    def test_brain_metadata_has_no_nul(self, pg_functional):
        self._doc(pg_functional)
        catalog = pg_functional["portal"].portal_catalog

        (brain,) = catalog(path="/plone/nul-doc")
        assert brain.Title == "ab"
        assert brain.Description == "xy"

    def test_query_with_and_without_nul_finds_it(self, pg_functional):
        self._doc(pg_functional)
        catalog = pg_functional["portal"].portal_catalog

        for query in (
            {"Subject": "t\x00g"},
            {"Subject": "tg"},
            {"SearchableText": "a\x00b"},
            {"SearchableText": "ab"},
            {"Title": "a\x00b"},
        ):
            assert [b.getId for b in catalog(**query)] == ["nul-doc"], query

    def test_partial_reindex_with_nul(self, pg_functional):
        doc = self._doc(pg_functional)

        doc.title = "c\x00d"
        doc.reindexObject(idxs=["Title"])
        transaction.commit()

        assert _idx_of(pg_functional, "/plone/nul-doc")["Title"] == "cd"

    def test_queries_with_nul_leave_the_transaction_usable(self, pg_functional):
        catalog = pg_functional["portal"].portal_catalog

        for query in (
            {"SearchableText": "a\x00b"},
            {"portal_type": "Doc\x00"},
            {"Subject": "x\x00"},
        ):
            assert len(catalog(**query)) == 0, query
        # A server-side error used to leave the transaction aborted, and
        # this query raised InFailedSqlTransaction.
        catalog(portal_type="Document")


class TestGetAllBrains(_PGLayerTest):
    """``getAllBrains()`` yields every cataloged object, as ZCatalog (#276)."""

    def _docs(self, pg_functional, *ids, commit=True):
        portal = pg_functional["portal"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        for id_ in ids:
            portal.invokeFactory("Document", id_, title=f"Title {id_}")
        if commit:
            transaction.commit()
        return portal

    def _cataloged_paths(self, pg_functional):
        rows = _query_pg(
            pg_functional, "SELECT path FROM object_state WHERE idx IS NOT NULL"
        )
        return sorted(row[0] for row in rows)

    def test_yields_every_cataloged_object_once(self, pg_functional, monkeypatch):
        portal = self._docs(pg_functional, "all-a", "all-b", "all-c")
        monkeypatch.setattr("plone.pgcatalog.catalog._ALL_BRAINS_BATCH", 2)

        paths = [b.getPath() for b in portal.portal_catalog.getAllBrains()]

        assert sorted(paths) == self._cataloged_paths(pg_functional)
        assert "/plone/all-c" in paths

    def test_not_cataloged_objects_are_absent(self, pg_functional):
        portal = self._docs(pg_functional, "all-a")

        paths = {b.getPath() for b in portal.portal_catalog.getAllBrains()}

        assert "/plone/acl_users" not in paths
        assert "/plone/portal_catalog" not in paths

    def test_generator_without_docstring(self, pg_functional):
        """No docstring: ZPublisher does not publish it, as ZCatalog's."""
        catalog = pg_functional["portal"].portal_catalog

        assert inspect.isgenerator(catalog.getAllBrains())
        assert catalog.getAllBrains.__doc__ is None

    def test_object_and_metadata(self, pg_functional):
        portal = self._docs(pg_functional, "all-a")

        (brain,) = [
            b
            for b in portal.portal_catalog.getAllBrains()
            if b.getPath() == "/plone/all-a"
        ]

        assert aq_base(brain.getObject()) is aq_base(portal["all-a"])
        assert brain.Title == "Title all-a"

    def test_objects_of_the_current_transaction(self, pg_functional):
        portal = self._docs(pg_functional, "all-old", "all-gone")
        self._docs(pg_functional, "all-new", commit=False)
        portal.manage_delObjects(["all-gone"])
        portal["all-old"].title = "Changed"
        portal["all-old"].reindexObject()

        brains = {b.getPath(): b for b in portal.portal_catalog.getAllBrains()}
        paths = [b.getPath() for b in portal.portal_catalog.getAllBrains()]

        assert len(paths) == len(set(paths))
        assert "/plone/all-gone" not in brains
        new = brains["/plone/all-new"].getObject()
        assert aq_base(new) is aq_base(portal["all-new"])
        assert brains["/plone/all-new"].Title == "Title all-new"
        assert brains["/plone/all-old"].Title == "Changed"

    def test_final_importer_with_intermediate_commits(self, pg_functional, monkeypatch):
        """What plone.exportimport's FinalImporter.do_import() does.

        It walks ``getAllBrains()`` after an import whose last objects are
        not committed yet, and commits every ``commit_after`` objects
        while it iterates.
        """
        from Products.CMFCore.indexing import processQueue

        portal = self._docs(pg_functional, "imp-1", "imp-2")
        self._docs(pg_functional, "imp-3", "imp-4", "imp-5", commit=False)
        monkeypatch.setattr("plone.pgcatalog.catalog._ALL_BRAINS_BATCH", 2)

        processQueue()
        visited = []
        for path in (b.getPath() for b in portal.portal_catalog.getAllBrains()):
            obj = portal.unrestrictedTraverse(path)
            visited.append("/".join(obj.getPhysicalPath()))
            if len(visited) % 2 == 0:
                transaction.commit()
        transaction.commit()

        assert len(visited) == len(set(visited))
        assert sorted(visited) == self._cataloged_paths(pg_functional)
        assert {f"/plone/imp-{i}" for i in range(1, 6)} <= set(visited)

    def test_metadata_of_pending_objects_survives_a_commit(self, pg_functional):
        """The processor pops keys from each ``idx`` it writes at commit."""
        self._docs(pg_functional, "all-old")
        portal = self._docs(pg_functional, "all-new", commit=False)

        brains = portal.portal_catalog.getAllBrains()
        first = next(brains)
        transaction.commit()
        rest = {b.getPath(): b for b in brains}

        assert first.getPath() == "/plone/all-old"
        # Only ``@meta`` restores the type; the top-level idx value is a string.
        assert isinstance(rest["/plone/all-new"].effective, DateTime)
