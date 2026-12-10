"""Profile v9 -> v10 upgrade: repair sites upgraded from profile v1 (#301).

The 1 -> 2 step changed nothing when ``_catalog`` was a ghost, so the
startup sync of the IndexRegistry failed on every start.  Every full
reindex from the empty registry then stored ``idx`` as NULL and removed
the object from the catalog.  Rows written by early 1.0.0 betas lack
``parent_path`` and ``path_depth``, so depth path queries skip them.
This step migrates ``_catalog`` again and recatalogs these rows.
"""

from Acquisition import aq_parent
from plone.pgcatalog.interfaces import IPGCatalogTool
from plone.pgcatalog.maintenance import repair_incomplete_rows
from plone.pgcatalog.upgrades.profile_2 import migrate_catalog_indexes

import logging


log = logging.getLogger(__name__)


def repair_incomplete_catalog(context):
    """Migrate ``_catalog`` once more and recatalog incomplete rows.

    Accepts either shape GenericSetup hands to upgrade handlers (the
    portal_setup tool or an ImportContext).  No-ops when the active
    catalog is not the PG tool.  Idempotent.
    """
    getSite = getattr(context, "getSite", None)
    site = getSite() if getSite is not None else aq_parent(context)
    if site is None:
        log.warning("repair_incomplete_catalog: cannot resolve site; skipping")
        return

    catalog = getattr(site, "portal_catalog", None)
    if catalog is None or not IPGCatalogTool.providedBy(catalog):
        log.info("repair_incomplete_catalog: PG catalog not active; skipping")
        return

    migrate_catalog_indexes(context)
    result = repair_incomplete_rows(catalog, site)
    if result.failed:
        log.warning(
            "repair_incomplete_catalog: %d rows not repaired; "
            "run clearFindAndRebuild() to rebuild the catalog",
            len(result.failed),
        )
