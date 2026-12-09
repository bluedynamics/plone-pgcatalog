<!-- diataxis: how-to -->

# Install plone.pgcatalog

## Install the package

```bash
pip install plone.pgcatalog
# or
uv pip install plone.pgcatalog
```

Requirements: Python 3.12+, PostgreSQL 15+ (tested with 17), zodb-pgjsonb >= 1.17.0.
The database must not use `C` as its `LC_CTYPE`, or full-text search misses results; see {ref}`database-locale`.

## Configure Zope

Your `zope.conf` must use zodb-pgjsonb as the ZODB storage.
plone.pgcatalog discovers its PostgreSQL connection from the storage layer.

```
%import zodb_pgjsonb

<zodb_db main>
  <pgjsonb>
    dsn dbname=zodb host=localhost port=5432 user=zodb password=zodb
  </pgjsonb>
</zodb_db>
```

plone.pgcatalog is autodiscovered via `z3c.autoinclude` -- no `%import` needed for the catalog itself.

## Apply the GenericSetup profile

Install via Plone's Add-on installer (Site Setup > Add-ons), or programmatically:

```python
setup_tool = portal.portal_setup
setup_tool.runAllImportStepsFromProfile("profile-plone.pgcatalog:default")
```

The profile replaces `portal_catalog` with `PlonePGCatalogTool`.
The install step automatically:

- **Snapshots** existing index definitions and metadata columns (preserving addon indexes)
- Replaces `portal_catalog` with a fresh `PlonePGCatalogTool`
- Re-applies essential Plone catalog indexes (UID, portal_type, etc.)
- **Restores** addon-provided indexes from the snapshot
- Removes orphaned ZCTextIndex lexicons (no longer needed with PG-backed search)
- Applies DDL schema to PostgreSQL (columns, functions, indexes)
- **Catalogs the existing content** into PostgreSQL, in the same transaction as the install, when the old catalog held up to 5000 objects.
  A larger site needs one `clearFindAndRebuild()` after the install.
  The Zope log says which case applies.

```{warning}
There is no uninstall profile.
Installation replaces `portal_catalog` with the PG-backed tool and rebuilds it in PostgreSQL, so reverting would require restoring the complete previous ZCatalog state, which no automated step provides.
Treat the installation as one-way and take a full backup of your ZODB before you install.
See [issue #27](https://github.com/bluedynamics/plone-pgcatalog/issues/27) for the state of an uninstall profile.
```

## Verify installation

- Visit ZMI > portal_catalog -- the class should show `PlonePGCatalogTool` and the meta type `PG Catalog Tool`.
- Run a test query:

  ```python
  portal.portal_catalog(portal_type="Document")
  ```
