"""Profile v8 -> v9 upgrade: uncatalog non-content rows (#279).

From 1.0.0b24 on, ``clearFindAndRebuild()`` cataloged every object below
the site: tools, PAS plugins, actions, the catalog and its lexicons.  Their
rows carry no metadata, so folder contents of the site root rendered no
rows and an unfiltered ``@search`` failed on the missing ``portal_type``.
This step uncatalogs these rows without a full rebuild.
"""

from Acquisition import aq_parent
from plone.pgcatalog.indexing import uncatalog_object
from plone.pgcatalog.interfaces import IPGCatalogTool
from plone.pgcatalog.maintenance import _content_at
from plone.pgcatalog.maintenance import non_content_candidates

import logging


log = logging.getLogger(__name__)


def uncatalog_non_content(context):
    """Uncatalog the rows that Plone's rebuild would not have written.

    Candidates are rows without a ``portal_type``.  A candidate stays only
    if its path leads to its own object and that object is content, so a
    content row that lost its ``portal_type`` stays.  All other candidates
    are cleared in SQL, by ``zoid``: the step writes no ZODB object, which
    keeps it working for objects whose class is gone.  Accepts either shape
    GenericSetup hands to upgrade handlers (the portal_setup tool or an
    ImportContext).  No-ops when the active catalog is not the PG tool.
    Idempotent.
    """
    getSite = getattr(context, "getSite", None)
    site = getSite() if getSite is not None else aq_parent(context)
    if site is None:
        log.warning("uncatalog_non_content: cannot resolve site; skipping")
        return

    catalog = getattr(site, "portal_catalog", None)
    if catalog is None or not IPGCatalogTool.providedBy(catalog):
        log.info("uncatalog_non_content: PG catalog not active; skipping")
        return

    removed = kept = 0
    with catalog._pg_connection() as conn:
        for zoid, path in non_content_candidates(conn):
            if _content_at(site, catalog, zoid, path) is not None:
                kept += 1
                continue
            uncatalog_object(conn, zoid)
            removed += 1
        conn.commit()
    log.info("uncatalog_non_content: %d uncataloged, %d content kept", removed, kept)
