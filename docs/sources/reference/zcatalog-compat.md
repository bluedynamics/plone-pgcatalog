<!-- diataxis: reference -->

# ZCatalog compatibility

`PlonePGCatalogTool` does not inherit from `ZCatalog` or `CatalogTool`.
It implements the same public API so existing Plone code continues to work.
This page documents the compatibility surface.

## Supported methods

These methods behave identically to their ZCatalog counterparts:

| Method | Permission | Description |
|---|---|---|
| `searchResults(**kw)` | Search ZCatalog | Query the catalog with security filters |
| `__call__(**kw)` | Search ZCatalog | Alias for `searchResults()` |
| `unrestrictedSearchResults(**kw)` | Private | Query without security filters |
| `getAllBrains()` | Search ZCatalog | Generator over every cataloged object, without security filters (see {ref}`zcatalog-compat-get-all-brains`) |
| `catalog_object(obj, uid, idxs)` | Manage ZCatalog Entries | Index an object |
| `uncatalog_object(uid)` | Manage ZCatalog Entries | Remove an object from the catalog |
| `refreshCatalog(clear)` | Manage ZCatalog Entries | Re-catalog all objects |
| `reindexIndex(name)` | Manage ZCatalog Entries | Re-apply one index or a list of indexes |
| `clearFindAndRebuild()` | Manage ZCatalog Entries | Clear and rebuild from content |
| `getpath(rid)` | Search ZCatalog | Physical path for a record ID (ZOID) |
| `getrid(path)` | Search ZCatalog | Record ID (ZOID) for a path |
| `getIndexDataForRID(rid)` | Search ZCatalog | `idx` JSONB dict for a record |
| `indexes()` | Search ZCatalog | List of index names |
| `schema()` | Search ZCatalog | List of metadata column names |
| `addIndex(name, type, extra)` | Manage ZCatalogIndex Entries | Register a new index (see {doc}`../explanation/architecture` for runtime behavior) |
| `delIndex(name)` | Manage ZCatalogIndex Entries | Remove an index |
| `addColumn(name)` | Manage ZCatalogIndex Entries | Register a metadata column |
| `delColumn(name)` | Manage ZCatalogIndex Entries | Remove a metadata column |
| `uniqueValuesFor(name)` | Search ZCatalog | Unique values for an index |
| `getIndexObjects()` | Manage ZCatalogIndex Entries | List of index objects |

(zcatalog-compat-get-all-brains)=

## `getAllBrains()`

`getAllBrains()` yields a brain for every cataloged object, without security filters, as ZCatalog does.
It reads the committed rows in batches of 1000.
A brain loads `idx` and `meta` when you first read its metadata.

Objects cataloged in the current transaction appear with their current path.
Objects uncataloged in the current transaction do not appear.
The caller may commit while it iterates, as plone.exportimport does.
Descendants of a subtree moved in the current transaction keep their old path until the commit, as in `searchResults()`.

The method has no docstring.
Zope does not publish it over the web, as with ZCatalog.

## Blocked methods

These ZCatalog methods are not supported.
They raise `NotImplementedError` with a guidance message.

| Method | Migration Path |
|---|---|
| `searchAll()` | Use `searchResults()` or direct PostgreSQL queries |
| `getobject()` | Use `brain.getObject()` instead |
| `getMetadataForUID()` | Metadata is in the `idx` JSONB column -- use `searchResults()` |
| `getMetadataForRID()` | Metadata is in the `idx` JSONB column -- use `searchResults()` |
| `getIndexDataForUID()` | Use `getIndexDataForRID(zoid)` instead |
| `index_objects()` | Use `getIndexObjects()` instead |

All blocked methods are assigned the `Search ZCatalog` permission so callers
receive `NotImplementedError`, not `Unauthorized`.

## Deprecated methods

These methods work but emit `DeprecationWarning`:

| Method | Replacement |
|---|---|
| `search(*args, **kw)` | `searchResults(*args, **kw)` |

## _CatalogCompat shim

`PlonePGCatalogTool._catalog` is a `_CatalogCompat` instance providing
the minimal API that ZCatalog-aware code expects:

| Attribute / Method | Type | Description |
|---|---|---|
| `_catalog.indexes` | `PersistentMapping` | Map of index name to index object |
| `_catalog.schema` | `PersistentMapping` | Map of metadata column names |
| `_catalog.getIndex(name)` | method | Return index object by name |

For existing ZODB instances that were migrated from ZCatalog, the old
`Catalog` object persists in ZODB and already has `.indexes` and `.schema`
attributes.
The code only reads these attributes, so it works without
an additional migration step.

## PGCatalogIndexes and PGIndex

`catalog.Indexes` returns a `PGCatalogIndexes` wrapper.
Accessing an
index by name returns a `PGIndex` proxy:

```python
index = catalog.Indexes["portal_type"]
index.uniqueValues()  # SELECT DISTINCT from PostgreSQL
index._index.get("Document")  # PG query returning matching ZOIDs
```

`PGIndex._index` is a `_PGIndexMapping` that translates dict-style
`get(value)` calls into PostgreSQL queries.

## Brain attribute resolution

`PGCatalogBrain` attribute access follows these rules:

| Attribute Type | Resolution Order |
|---|---|
| Registered metadata column | 1. `meta` column (codec-decoded, for non-JSON-native types like `DateTime`) → 2. `idx["@meta"]` fallback (pre-migration data) → 3. top-level `idx` JSONB → 4. `Missing.Value` if missing from all |
| Registered index-only name | Same order, but `None` if missing from all |
| Unknown attribute | Raises `AttributeError` |

`Missing.Value` for an absent metadata column is what ZCatalog's
`Catalog.recordify()` stores when the object does not have the attribute, which
happens legitimately: `review_state` is absent for content whose type has an
empty workflow chain.
`Missing.Missing` is callable, swallows concatenation, and renders as the empty
string, so templates can use an absent column without checking: `results.pt` in
`plone.app.querystring` evaluates `'state-' + item.review_state()`.
Returning `None` there raised `TypeError` on the loud path and rendered the
literal text `None` into the page on quiet ones.
A column stored as JSON `null` is *present* and still returns `None`, as it does
under ZCatalog when an indexer returns `None`.

Index-only names stay `None`: ZCatalog brains do not expose fields that are
indexed but not in the metadata schema, so there is no behaviour to match.

Non-JSON-native metadata values (Zope `DateTime`, `datetime`, `date`,
`image_scales`, etc.) are stored in a dedicated `meta` JSONB column
(extracted from `idx` at write time via the `ExtraIdxColumn` mechanism).
On first access, the `meta` dict is decoded via the Rust codec
(`dict_to_pickle` + `pickle.loads`) and cached per brain for the lifetime
of the result set.
This ensures `brain.effective` returns a `DateTime`
object, not an ISO string.
For pre-migration data (where `meta` is `NULL`), the brain falls back to
`idx["@meta"]`.

The `AttributeError` for unknown attributes is intentional:
`CatalogContentListingObject.__getattr__()` catches it and falls back to
`getObject()`, loading the real content object.
Returning `None` instead
would cause `plone.restapi` and listing views to display `None` values.

(zcatalog-compat-nul)=

## Null characters

PostgreSQL `text` and `jsonb` values cannot hold the null character `\x00` (NUL).
The catalog removes it from every string it stores: index values, metadata, the searchable text, and the text that Tika extracts.
ZCatalog stores such values unchanged.

The content object keeps its value.
zodb-json-codec escapes NUL characters in the object state.
A brain returns the value without them.
For a title `"a\x00b"`, `brain.Title` is `"ab"`.

Query values lose their NUL characters the same way.
A query for `Title="a\x00b"` finds that content, and so does `Title="ab"`.
