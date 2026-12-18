"""Unit tests for move/rename optimization.

Tests the bulk SQL path update, move context stack, and pending moves store.
Written TDD-style: these tests are written BEFORE the implementation.
"""

from plone.pgcatalog.indexing import catalog_object
from plone.pgcatalog.pending import _local
from plone.pgcatalog.processor import _apply_path_move
from tests.conftest import insert_object
from unittest import mock

import transaction


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _setup_tree(conn):
    """Create a tree of cataloged objects for move testing.

    Tree structure:
        /plone                          (zoid=100)
        /plone/source                   (zoid=101)
        /plone/source/doc-a             (zoid=102)
        /plone/source/sub               (zoid=103)
        /plone/source/sub/deep-doc      (zoid=104)
        /plone/target                   (zoid=105)
        /plone/target/doc-b             (zoid=106)
    """
    tree = [
        (100, "/plone", {"Title": "Plone Site", "portal_type": "Plone Site"}),
        (101, "/plone/source", {"Title": "Source Folder", "portal_type": "Folder"}),
        (102, "/plone/source/doc-a", {"Title": "Doc A", "portal_type": "Document"}),
        (103, "/plone/source/sub", {"Title": "Subfolder", "portal_type": "Folder"}),
        (
            104,
            "/plone/source/sub/deep-doc",
            {"Title": "Deep Doc", "portal_type": "Document"},
        ),
        (105, "/plone/target", {"Title": "Target Folder", "portal_type": "Folder"}),
        (106, "/plone/target/doc-b", {"Title": "Doc B", "portal_type": "Document"}),
    ]
    for zoid, path, idx in tree:
        insert_object(conn, zoid=zoid)
        catalog_object(conn, zoid=zoid, path=path, idx=idx)
    conn.commit()


def _get_row(conn, zoid):
    """Fetch path, parent_path, path_depth, and idx for a zoid."""
    row = conn.execute(
        "SELECT path, parent_path, path_depth, idx FROM object_state WHERE zoid = %s",
        (zoid,),
    ).fetchone()
    return row


def _execute_bulk_path_update(conn, old_prefix, new_prefix, depth_delta):
    """Execute the bulk path update that processor.finalize runs.

    Calls the production function instead of a copy of its SQL, so the
    tests follow changes to the statement (#314).  Path data lives in
    typed columns only since #132; idx JSONB is not touched.
    """
    with conn.cursor() as cursor:
        _apply_path_move(cursor, old_prefix, new_prefix, depth_delta)
    conn.commit()


# ===========================================================================
# B1. Bulk SQL path update tests
# ===========================================================================


class TestBulkPathUpdateRename:
    """Test SQL: rename updates path/parent_path/idx for descendants."""

    def test_rename_updates_child_path(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        # Rename /plone/source -> /plone/source-renamed (depth_delta=0)
        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 102)  # was /plone/source/doc-a
        assert row["path"] == "/plone/source-renamed/doc-a"
        assert row["parent_path"] == "/plone/source-renamed"
        assert row["path_depth"] == 3  # unchanged

    def test_rename_updates_child_idx(self, pg_conn_with_catalog):
        # Path keys moved to typed columns (#132); idx no longer carries them.
        # Verify typed columns, and that idx preserves the non-path keys.
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 102)
        assert row["path"] == "/plone/source-renamed/doc-a"
        assert row["parent_path"] == "/plone/source-renamed"
        assert row["path_depth"] == 3
        # idx preserves the non-path keys
        assert row["idx"]["Title"] == "Doc A"

    def test_rename_updates_deep_descendant(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 104)  # was /plone/source/sub/deep-doc
        # Path lives in typed columns only (#132).
        assert row["path"] == "/plone/source-renamed/sub/deep-doc"
        assert row["parent_path"] == "/plone/source-renamed/sub"

    def test_rename_updates_intermediate_folder(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 103)  # was /plone/source/sub
        assert row["path"] == "/plone/source-renamed/sub"
        assert row["parent_path"] == "/plone/source-renamed"


class TestBulkPathUpdateCrossContainer:
    """Test SQL: move to different depth updates path_depth."""

    def test_cross_container_updates_paths(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        # Move /plone/source -> /plone/target/source (depth increases by 1)
        _execute_bulk_path_update(conn, "/plone/source", "/plone/target/source", 1)

        row = _get_row(conn, 102)  # was /plone/source/doc-a
        assert row["path"] == "/plone/target/source/doc-a"
        assert row["parent_path"] == "/plone/target/source"
        assert row["path_depth"] == 4  # was 3, +1

    def test_cross_container_updates_deep_depth(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/target/source", 1)

        row = _get_row(conn, 104)  # was /plone/source/sub/deep-doc
        # Path depth lives in typed column only (#132).
        assert row["path"] == "/plone/target/source/sub/deep-doc"
        assert row["path_depth"] == 5  # was 4, +1

    def test_move_up_decreases_depth(self, pg_conn_with_catalog):
        """Move from /plone/source/sub to /plone/sub (depth decreases by 1)."""
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source/sub", "/plone/sub", -1)

        row = _get_row(conn, 104)  # was /plone/source/sub/deep-doc
        assert row["path"] == "/plone/sub/deep-doc"
        assert row["path_depth"] == 3  # was 4, -1


class TestBulkPathUpdatePreservesOtherIdx:
    """Test SQL: non-path idx keys survive the JSONB merge."""

    def test_title_preserved(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 102)
        assert row["idx"]["Title"] == "Doc A"
        assert row["idx"]["portal_type"] == "Document"

    def test_all_idx_keys_preserved(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 103)
        # Non-path idx keys survive the bulk path update.
        assert row["idx"]["Title"] == "Subfolder"
        assert row["idx"]["portal_type"] == "Folder"
        # Path updated on typed column (idx no longer carries path keys, #132).
        assert row["path"] == "/plone/source-renamed/sub"


class TestParentNotMatchedByLike:
    """Test SQL: parent row excluded from bulk UPDATE."""

    def test_parent_unchanged(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        # Update descendants of /plone/source — should NOT touch /plone/source itself
        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 101)  # /plone/source (the parent)
        # Path lives in typed column only (#132); parent row not matched by LIKE.
        assert row["path"] == "/plone/source"  # unchanged!

    def test_sibling_unchanged(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 105)  # /plone/target — sibling, not descendant
        assert row["path"] == "/plone/target"

    def test_other_subtree_unchanged(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        _setup_tree(conn)

        _execute_bulk_path_update(conn, "/plone/source", "/plone/source-renamed", 0)

        row = _get_row(conn, 106)  # /plone/target/doc-b
        assert row["path"] == "/plone/target/doc-b"


class TestBulkPathUpdateLikeWildcards:
    """The bulk move must not rewrite siblings that only match as a LIKE
    wildcard (#314).  Runs the real ``CatalogStateProcessor.finalize()``.
    """

    def setup_method(self):
        try:
            _local.pending_moves.clear()
        except AttributeError:
            pass

    def _setup(self, conn):
        tree = [
            (500, "/plone/my_folder"),
            (501, "/plone/my_folder/a"),
            (502, "/plone/my-folder"),
            (503, "/plone/my-folder/b"),
            (504, "/plone/my.folder"),
            (505, "/plone/my.folder/c"),
            (506, "/plone/50%"),
            (507, "/plone/50%/d"),
            (508, "/plone/50abc"),
            (509, "/plone/50abc/e"),
        ]
        for zoid, path in tree:
            insert_object(conn, zoid=zoid)
            catalog_object(conn, zoid=zoid, path=path, idx={"Title": path})
        conn.commit()

    def _finalize_move(self, conn, old_prefix, new_prefix, depth_delta):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.processor import CatalogStateProcessor

        transaction.begin()
        try:
            add_pending_move(old_prefix, new_prefix, depth_delta)
            with conn.cursor() as cursor:
                CatalogStateProcessor().finalize(cursor)
            conn.commit()
        finally:
            transaction.abort()

    def test_underscore_moves_own_descendants(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        self._setup(conn)
        self._finalize_move(conn, "/plone/my_folder", "/plone/renamed", 0)
        row = _get_row(conn, 501)
        assert row["path"] == "/plone/renamed/a"
        assert row["parent_path"] == "/plone/renamed"

    def test_underscore_leaves_siblings(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        self._setup(conn)
        self._finalize_move(conn, "/plone/my_folder", "/plone/renamed", 0)
        assert _get_row(conn, 503)["path"] == "/plone/my-folder/b"
        assert _get_row(conn, 503)["parent_path"] == "/plone/my-folder"
        assert _get_row(conn, 505)["path"] == "/plone/my.folder/c"
        assert _get_row(conn, 505)["parent_path"] == "/plone/my.folder"

    def test_percent_leaves_siblings(self, pg_conn_with_catalog):
        conn = pg_conn_with_catalog
        self._setup(conn)
        self._finalize_move(conn, "/plone/50%", "/plone/half", 0)
        assert _get_row(conn, 507)["path"] == "/plone/half/d"
        assert _get_row(conn, 509)["path"] == "/plone/50abc/e"
        assert _get_row(conn, 509)["parent_path"] == "/plone/50abc"


# ===========================================================================
# B1.5 Move context stack tests
# ===========================================================================


class TestMoveContextStack:
    """Test push/pop lifecycle and is_move_in_progress()."""

    def setup_method(self):
        """Clear any leftover state."""
        try:
            del _local.move_context_stack
        except AttributeError:
            pass

    def test_initially_not_in_progress(self):
        from plone.pgcatalog.move import is_move_in_progress

        assert is_move_in_progress() is False

    def test_push_sets_in_progress(self):
        from plone.pgcatalog.move import _push_move_context
        from plone.pgcatalog.move import is_move_in_progress
        from plone.pgcatalog.move import MoveContext

        _push_move_context(MoveContext(old_prefix="/plone/source", event_object=None))
        assert is_move_in_progress() is True

    def test_pop_clears_in_progress(self):
        from plone.pgcatalog.move import _pop_move_context
        from plone.pgcatalog.move import _push_move_context
        from plone.pgcatalog.move import is_move_in_progress
        from plone.pgcatalog.move import MoveContext

        _push_move_context(MoveContext(old_prefix="/plone/source", event_object=None))
        _pop_move_context()
        assert is_move_in_progress() is False

    def test_nesting_preserves_outer(self):
        from plone.pgcatalog.move import _pop_move_context
        from plone.pgcatalog.move import _push_move_context
        from plone.pgcatalog.move import is_move_in_progress
        from plone.pgcatalog.move import MoveContext

        _push_move_context(MoveContext(old_prefix="/plone/outer", event_object=None))
        _push_move_context(MoveContext(old_prefix="/plone/inner", event_object=None))
        assert is_move_in_progress() is True

        _pop_move_context()  # pop inner
        assert is_move_in_progress() is True  # outer still active

        _pop_move_context()  # pop outer
        assert is_move_in_progress() is False


# ===========================================================================
# B1.6 Pending moves store tests
# ===========================================================================


class TestPendingMoves:
    """Test add_pending_move/pop_all_pending_moves."""

    def setup_method(self):
        """Clear any leftover pending moves."""
        try:
            _local.pending_moves.clear()
        except AttributeError:
            pass

    def test_add_and_pop(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        transaction.begin()
        add_pending_move("/plone/old", "/plone/new", 0)
        result = pop_all_pending_moves()
        assert result == [("/plone/old", "/plone/new", 0)]
        transaction.abort()

    def test_pop_clears(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        transaction.begin()
        add_pending_move("/plone/old", "/plone/new", 0)
        pop_all_pending_moves()  # first pop
        result = pop_all_pending_moves()  # second pop
        assert result == []
        transaction.abort()

    def test_multiple_moves_preserve_order(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        transaction.begin()
        add_pending_move("/plone/a", "/plone/a-new", 0)
        add_pending_move("/plone/b", "/plone/b-new", 0)
        add_pending_move("/plone/c", "/plone/c-new", 1)
        result = pop_all_pending_moves()
        assert len(result) == 3
        assert result[0] == ("/plone/a", "/plone/a-new", 0)
        assert result[1] == ("/plone/b", "/plone/b-new", 0)
        assert result[2] == ("/plone/c", "/plone/c-new", 1)
        transaction.abort()


class TestPendingMovesSavepoint:
    """Test savepoint restores pending_moves."""

    def test_savepoint_rollback_restores_moves(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        txn = transaction.begin()
        add_pending_move("/plone/a", "/plone/a-new", 0)

        sp = txn.savepoint()
        add_pending_move("/plone/b", "/plone/b-new", 0)

        sp.rollback()
        result = pop_all_pending_moves()
        assert result == [("/plone/a", "/plone/a-new", 0)]
        transaction.abort()


class TestPendingMovesTransactionClear:
    """Test abort/finish clears pending_moves."""

    def test_abort_clears(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        transaction.begin()
        add_pending_move("/plone/old", "/plone/new", 0)
        transaction.abort()

        result = pop_all_pending_moves()
        assert result == []

    def test_finish_clears(self):
        from plone.pgcatalog.pending import add_pending_move
        from plone.pgcatalog.pending import pop_all_pending_moves

        txn = transaction.begin()
        add_pending_move("/plone/old", "/plone/new", 0)
        # Commit the transaction (tpc_finish clears pending)
        txn.commit()

        result = pop_all_pending_moves()
        assert result == []


# ===========================================================================
# B1.7 _pop_move_context edge case
# ===========================================================================


class TestPopMoveContextEmpty:
    """Test pop from empty stack returns None."""

    def setup_method(self):
        try:
            del _local.move_context_stack
        except AttributeError:
            pass

    def test_pop_empty_returns_none(self):
        from plone.pgcatalog.move import _pop_move_context

        result = _pop_move_context()
        assert result is None


# ===========================================================================
# B1.8 _reindex_security_for_move tests
# ===========================================================================


class TestReindexSecurityForMove:
    """Test the security reindex function for cross-container moves."""

    @staticmethod
    def _brain(path, zoid=7):
        brain = mock.Mock()
        brain.getPath.return_value = path
        brain.getRID.return_value = zoid
        return brain

    @staticmethod
    def _child(zoid=7, p_changed=False):
        child = mock.Mock()
        child._p_oid = zoid.to_bytes(8, "big")
        child._p_changed = p_changed
        return child

    @staticmethod
    def _ob(children):
        """Moved object whose traversal resolves paths relative to itself."""
        ob = mock.Mock()
        ob._cmf_security_indexes = ("allowedRolesAndUsers",)
        ob.getPhysicalPath.return_value = ("", "plone", "target", "source")
        ob.unrestrictedTraverse.side_effect = lambda path, default=None: children.get(
            path, default
        )
        return ob

    def test_reindexes_descendants_security(self):
        """Descendants are resolved relative to the moved object (#271)."""
        from plone.pgcatalog.move import _reindex_security_for_move

        child1 = self._child()
        parent_brain = self._brain("/plone/source", zoid=1)  # moved object itself
        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.return_value = [
            parent_brain,
            self._brain("/plone/source/child1"),
        ]
        ob = self._ob({"child1": child1})

        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")

        # Parent brain skipped, child reindexed
        catalog.reindexObject.assert_called_once_with(
            child1, idxs=["allowedRolesAndUsers"], update_metadata=0
        )

    def test_skips_when_no_catalog(self):
        """_reindex_security_for_move returns early when no catalog."""
        from plone.pgcatalog.move import _reindex_security_for_move

        ob = mock.Mock()
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=None):
            _reindex_security_for_move(ob, "/plone/source")
        # No error raised

    def test_handles_search_failure(self):
        """_reindex_security_for_move handles catalog search failure gracefully."""
        from plone.pgcatalog.move import _reindex_security_for_move

        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.side_effect = RuntimeError("DB error")

        ob = mock.Mock()
        ob._cmf_security_indexes = ("allowedRolesAndUsers",)
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")
        # No error raised, logged warning

    def test_handles_missing_object(self, caplog):
        """An unresolvable descendant is skipped with a warning."""
        from plone.pgcatalog.move import _reindex_security_for_move

        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.return_value = [
            self._brain("/plone/source/child")
        ]
        ob = self._ob({})  # nothing resolves
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")

        catalog.reindexObject.assert_not_called()
        assert "cannot resolve /plone/source/child" in caplog.text

    def test_skips_object_that_is_not_the_brains_object(self, caplog):
        """Acquisition may return another object; compare against the zoid."""
        from plone.pgcatalog.move import _reindex_security_for_move

        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.return_value = [
            self._brain("/plone/source/child", zoid=7)
        ]
        ob = self._ob({"child": self._child(zoid=8)})
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")

        catalog.reindexObject.assert_not_called()
        assert "cannot resolve" in caplog.text

    def test_deactivates_unchanged_objects(self):
        """_reindex_security_for_move deactivates objects that were not changed."""
        from plone.pgcatalog.move import _reindex_security_for_move

        child = self._child(p_changed=None)  # Was deactivated (ghost)
        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.return_value = [
            self._brain("/plone/source/child")
        ]
        ob = self._ob({"child": child})
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")

        child._p_deactivate.assert_called_once()

    def test_handles_traversal_error(self, caplog):
        """A traversal error is logged and does not abort the loop."""
        from plone.pgcatalog.move import _reindex_security_for_move

        good = self._child(zoid=9)
        catalog = mock.Mock()
        catalog.unrestrictedSearchResults.return_value = [
            self._brain("/plone/source/bad", zoid=7),
            self._brain("/plone/source/good", zoid=9),
        ]
        ob = self._ob({"good": good})

        def traverse(path, default=None):
            if path == "bad":
                raise KeyError("bad")
            return {"good": good}.get(path, default)

        ob.unrestrictedTraverse.side_effect = traverse
        with mock.patch("Products.CMFCore.utils.getToolByName", return_value=catalog):
            _reindex_security_for_move(ob, "/plone/source")

        catalog.reindexObject.assert_called_once_with(
            good, idxs=["allowedRolesAndUsers"], update_metadata=0
        )
        assert "cannot resolve /plone/source/bad" in caplog.text
