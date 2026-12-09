"""Profile v8 -> v9 upgrade: uncatalog non-content rows (#279).

From 1.0.0b24 on, ``clearFindAndRebuild()`` cataloged every object below
the site: tools, PAS plugins, actions, the catalog and its lexicons.  Their
rows carry no metadata, so folder contents of the site root rendered no
rows and an unfiltered ``@search`` failed on the missing ``portal_type``.
This step uncatalogs these rows without a full rebuild.
"""

from Acquisition import aq_parent
from plone.pgcatalog.interfaces import IPGCatalogTool
from plone.pgcatalog.maintenance import _is_catalogable
from plone.pgcatalog.maintenance import non_content_candidate_paths

import logging


log = logging.getLogger(__name__)


def uncatalog_non_content(context):
    """Uncatalog the rows of objects that Plone's rebuild would skip.

    Candidates are rows without a ``portal_type``.  Each one is traversed
    and uncataloged only if its object fails ``_is_catalogable``, so a
    content row that lost its ``portal_type`` stays.  Accepts either shape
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

    with catalog._pg_connection() as conn:
        paths = non_content_candidate_paths(conn)
        conn.commit()

    removed = kept = unresolved = 0
    for path in paths:
        try:
            obj = site.unrestrictedTraverse(path, None)
        except Exception:
            obj = None
        if obj is None:
            unresolved += 1
        elif _is_catalogable(obj, catalog):
            kept += 1
        else:
            catalog.uncatalog_object(path)
            removed += 1
    log.info(
        "uncatalog_non_content: %d uncataloged, %d content kept, %d not resolvable",
        removed,
        kept,
        unresolved,
    )
