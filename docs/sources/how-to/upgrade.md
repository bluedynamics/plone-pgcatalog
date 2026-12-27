<!-- diataxis: how-to -->

# Upgrade plone.pgcatalog

This guide shows you how to upgrade plone.pgcatalog from any 1.0.0 beta or release candidate.
It covers the requirements, the order of the work, the upgrade steps, the tasks for your version and how to check the result.
Upgrade steps and tasks add up.
An upgrade from an old version includes everything that came after it.

(upgrade-requirements)=

## Requirements

- Python 3.12 or later.
- zodb-pgjsonb 1.18.0 or later.
  If you pin zodb-pgjsonb, raise the pin together with plone.pgcatalog.
- PostgreSQL 15 or later.
- A database whose `LC_CTYPE` is neither `C` nor `POSIX`.
  See {ref}`database-locale`.

(upgrade-procedure)=

## Upgrade

1. Back up the database.
   If you can, try the upgrade on a copy of the production database first.
2. With Tika extraction, prepare the worker and Tika as described in {ref}`upgrade-tika`.
3. Install the new release of plone.pgcatalog and the required zodb-pgjsonb.
4. Restart Zope.
   Start Zope before the standalone Tika worker, or together with it.
5. Read the startup log, see {ref}`upgrade-verify`.
6. Run the upgrade steps, see {ref}`upgrade-run-steps`.
7. Do the tasks for the version you come from, see {ref}`upgrade-tasks`.
8. Check the result, see {ref}`upgrade-verify`.

(upgrade-at-startup)=

## What happens at startup

Zope applies some changes itself when it starts.
They need no upgrade step.

- Zope creates new columns, functions and tables of the catalog schema.
- With `PGCATALOG_TIKA_URL` set, Zope adds the new columns of the extraction queue.
  The standalone worker migrates nothing.
- Zope fills the columns `object_provides`, `allowed_roles` and `meta` from `idx` for rows written before these columns existed.
- Zope syncs the index registry from the `portal_catalog` of each Plone site.
- The first write transaction after the start creates new indexes, runs `ANALYZE` on `object_state` and sets its `autovacuum_analyze_*` options.

(upgrade-run-steps)=

## Run the upgrade steps

GenericSetup runs all pending upgrade steps of plone.pgcatalog in order.
It starts at the profile version of the site and ends at the current one.

On a small site, use {menuselection}`Site Setup --> Add-ons` and select {guilabel}`Upgrade plone.pgcatalog`.

On a large site, run the steps from the command line.
Some of them visit every folder or every cataloged object, and a web request can time out.
Save this script as `upgrade_pgcatalog.py`:

```python
"""Run: zconsole run etc/zope.conf upgrade_pgcatalog.py SITE_ID"""

from AccessControl.SecurityManagement import newSecurityManager
from AccessControl.SpecialUsers import system
from zope.component.hooks import setSite

import sys
import transaction

# zconsole does not reset sys.argv: [zconsole, run, zope.conf, script, *args]
site_id = sys.argv[4]

site = app[site_id]  # noqa: F821  (app is provided by zconsole)
setSite(site)
newSecurityManager(None, system)

setup = site.portal_setup
profile = "plone.pgcatalog:default"
print("profile version before:", setup.getLastVersionForProfile(profile))
setup.upgradeProfile(profile)
transaction.commit()
print("profile version after:", setup.getLastVersionForProfile(profile))
```

Run it with the same environment variables as Zope, in particular `PGCATALOG_TIKA_URL` and `PGCATALOG_TIKA_CONTENT_TYPES`:

```shell
zconsole run etc/zope.conf upgrade_pgcatalog.py Plone
```

Without these variables, steps that recatalog files do not queue their text extraction.
`portal_transforms` then extracts the text inside Zope.
The steps that recatalog content commit every 500 objects.
All steps can run again, for example after an interruption.

| Profile version | Added in | What the step does | Work |
|---|---|---|---|
| 2 | 1.0.0b55 | Moves the index storage of `_catalog` to its current attribute and links `_catalog` to the catalog. | One object |
| 3 | 1.0.0b73 | Syncs the stored folder positions (`getObjPositionInParent`) with the order in the ZODB. | Every folder |
| 4 | 1.0.0rc6 | Recatalogs content that zodb-pgjsonb before 1.17.0 left without catalog data. See {doc}`rebuild-catalog`. | A site walk, skipped when no row lacks catalog data |
| 5 | 1.0.0rc7 | Syncs the folder positions again, after reindexes had broken them. | Every folder |
| 6 | 1.0.0rc8 | Reindexes `allowedRolesAndUsers` of every cataloged object. | Every cataloged object, partial reindex |
| 7 | 1.0.0rc11 | Removes catalog rows that deletes left behind, with a path that is not rooted. | One SQL statement |
| 8 | 1.0.0rc11 | Recomputes the security indexes of rows whose `allowed_roles` is only `Manager`. | Affected rows |
| 9 | 1.0.0 | Removes tools, PAS plugins and actions from the catalog, which rebuilds had cataloged. See {ref}`remove-non-content-rows`. | Rows without `portal_type` |
| 10 | 1.0.0 | Migrates `_catalog` again and recatalogs rows with incomplete catalog data. See {ref}`repair-incomplete-rows`. | Affected rows |

(upgrade-tasks)=

## Tasks by the version you come from

Do every task of a release that is newer than the version you run now.
The upgrade steps of these releases run in any case.

| Release | Task |
|---|---|
| 1.0.1 | After: words joined by a slash (`word/word`) in content cataloged before 1.0.1 still sit in `searchable_text` as one token. Run `clearFindAndRebuild()` or `refreshCatalog()` once so body and Tika-extracted text are searchable by their parts. Title and Description queries work without a rebuild. #308 |
| 1.0.0rc4 | Check: users who hold `AccessInactivePortalContent` through a local or group role now see inactive content below that place, as in ZCatalog. |
| 1.0.0rc5 | Before: give the standalone Tika worker the same `PGCATALOG_TIKA_CONTENT_TYPES` as Zope. Start Zope before the worker or together with it. A new worker exits on the old queue until Zope has migrated it. |
| 1.0.0rc6 | Before: with Tika, prepare the worker and Tika as described in {ref}`upgrade-tika`. Step 4 queues the extraction of every file it repairs. After: restore extracted text that earlier reindexes dropped, see {ref}`restore-lost-extracted-text`. |
| 1.0.0rc7 | Check: plone.pgcatalog replaces the vocabulary `plone.app.vocabularies.Keywords`. A replacement of this vocabulary in your own code no longer takes effect. See {doc}`/reference/overrides`. |
| 1.0.0rc9 | After: on a history-preserving storage where transactions were undone before this release, run `clearFindAndRebuild()` once. Nothing can find the stale rows of these undone transactions. |
| 1.0.0rc12 | After: a partial reindex on older releases could cut the metadata of a row. Brains then return `created` and `modified` as strings. Find such rows with the query in {ref}`upgrade-verify` and repair them with `refreshCatalog()`. |
| 1.0.0 | Check: search text that ZCTextIndex rejects raises `ParseError`, as in ZCatalog. Code that passes user input to the catalog has to catch it. Plone's search views already do. |

`refreshCatalog()` recatalogs every cataloged object without clearing the catalog first.
With Tika, it queues the extraction of every file again.

(upgrade-tika)=

## Upgrade with Tika extraction

The upgrade steps 4 and 10 recatalog files, and the processor queues their extraction.
Prepare the worker and Tika before the upgrade, in this order:

1. Give the standalone worker the same `PGCATALOG_TIKA_CONTENT_TYPES` as Zope.
   The in-process worker uses the environment of Zope and needs no change.
2. Pin the Tika image by tag and digest, see {doc}`enable-tika-extraction`.
3. Install the new release and start Zope.
   Zope migrates the extraction queue at startup.
4. Start the standalone worker.
5. Run the upgrade steps with the environment of Zope.
   Expect a burst of extraction jobs.
6. If you come from a release before 1.0.0rc6, restore lost extracted text last, see {ref}`restore-lost-extracted-text`.

(upgrade-verify)=

## Check the result

The startup log has no ERROR from `plone.pgcatalog`.
For each site, it logs `IndexRegistry synced from <site>/portal_catalog` with the number of indexes and metadata columns.

{menuselection}`Site Setup --> Add-ons` lists no upgrade for plone.pgcatalog.
In a script, `portal_setup.getLastVersionForProfile("plone.pgcatalog:default")` returns `('10',)`.

Each count of this query is 0 after a complete upgrade:

```sql
SELECT
  count(*) FILTER (WHERE path NOT LIKE '/%') AS detached,
  count(*) FILTER (
    WHERE idx IS NULL OR parent_path IS NULL OR path_depth IS NULL
  ) AS incomplete,
  count(*) FILTER (
    WHERE idx IS NOT NULL AND idx->>'portal_type' IS NULL
  ) AS without_type,
  count(*) FILTER (
    WHERE idx ? 'portal_type' AND NOT coalesce(meta ? 'created', false)
  ) AS without_metadata
FROM object_state
WHERE path IS NOT NULL;
```

- `detached` counts rows that step 7 removes.
- `incomplete` counts rows that step 10 repairs.
  The step logs every row it leaves alone.
- `without_type` counts rows that step 9 removes.
  A content row that lost its `portal_type` stays, and a full rebuild repairs it.
- `without_metadata` counts rows whose metadata a partial reindex cut, on a site with Plone's default metadata columns.

The undo queue is empty when `SELECT count(*) FROM pgcatalog_undo_queue` returns 0.
Zope logs a warning at startup while the queue holds rows, see {ref}`undo-follow-up`.

If a count stays above 0, `clearFindAndRebuild()` rebuilds the catalog from the content.
It clears the catalog first.
Search and listings are incomplete until it has finished.
