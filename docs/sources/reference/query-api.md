<!-- diataxis: reference -->

# Query API reference

This page documents the query interface for plone.pgcatalog, including
all supported index types, query parameters, sorting, pagination,
security filtering, DoS limits, and result objects.

## Standard catalog query interface

plone.pgcatalog supports the same calling conventions as Plone's
`CatalogTool`:

```python
# Keyword arguments (most common)
results = catalog(portal_type="Document", sort_on="modified", sort_order="descending")

# Explicit searchResults (identical to __call__)
results = catalog.searchResults(portal_type="Document")

# Unrestricted (bypasses security filters)
results = catalog.unrestrictedSearchResults(portal_type="Document")
```

`searchResults()` and `__call__` autoinject `allowedRolesAndUsers` and
`effectiveRange` filters based on the current user's roles.
`unrestrictedSearchResults()` bypasses all security filtering.

## Query parameters by index type

### FieldIndex

Single-value indexes (for example, `portal_type`, `review_state`, `Creator`).

```python
# Exact match
catalog(portal_type="Document")

# Multi-value (OR)
catalog(portal_type=["Document", "News Item"])

# Negation
catalog(portal_type={"query": "Document", "not": True})

# Negation with multiple values
catalog(portal_type={"not": ["Document", "News Item"]})

# Range: greater than or equal
catalog(modified={"query": DateTime("2025-01-01"), "range": "min"})

# Range: less than or equal
catalog(modified={"query": DateTime("2025-12-31"), "range": "max"})

# Range: between (inclusive)
catalog(
    modified={
        "query": [DateTime("2025-01-01"), DateTime("2025-12-31")],
        "range": "min:max",
    }
)
```

### KeywordIndex

Multi-value indexes where each object can have multiple values
(for example, `Subject`, `allowedRolesAndUsers`).

```python
# Has keyword
catalog(Subject="Python")

# Has any of these keywords (OR, default operator)
catalog(Subject=["Python", "Plone"])

# Has all of these keywords (AND)
catalog(Subject={"query": ["Python", "Plone"], "operator": "and"})
```

The default `operator` is `"or"`.

### DateIndex

Timestamp indexes with range support (for example, `created`, `modified`,
`effective`, `expires`).

```python
# Greater than or equal
catalog(created={"query": DateTime("2025-01-01"), "range": "min"})

# Less than or equal
catalog(effective={"query": DateTime(), "range": "max"})

# Between (inclusive)
catalog(
    created={
        "query": [DateTime("2025-01-01"), DateTime("2025-12-31")],
        "range": "min:max",
    }
)
```

Both Zope `DateTime` objects and Python `datetime` objects are accepted.
All dates are compared via `pgcatalog_to_timestamptz()` expression
indexes (see {doc}`sql-functions`).

### BooleanIndex

True/false indexes (for example, `is_folderish`, `is_default_page`).

```python
catalog(is_folderish=True)
catalog(is_default_page=False)
```

### DateRangeIndex

Compound date range filter across `effective` and `expires` fields.
The only standard instance is `effectiveRange`.

```python
# Objects effective at the given time:
# effective <= now AND (expires >= now OR expires IS NULL)
catalog(effectiveRange=DateTime())
```

### UUIDIndex

UUID equality lookup (for example, `UID`).

```python
catalog(UID="abc123-def456")
```

### ZCTextIndex (full-text search)

Full-text search indexes: `SearchableText`, `Title`, `Description`,
and any addon `ZCTextIndex` fields.

```python
# SearchableText: full-text search across title, description, and body
catalog(SearchableText="my search term")

# Language-aware stemming (e.g., German stemming for "Katzen" → "Katz")
catalog(SearchableText="Katzen", Language="de")

# Language also accepts a list, the form multilingual sites pass
catalog(SearchableText="Katzen", Language=["de", "de-at"])

# A trailing '*' is a prefix glob, as in ZCTextIndex
catalog(SearchableText="architek*")

# ZCTextIndex operators, phrases, and grouping
catalog(SearchableText='staufer -welfen AND (burgen OR "freie reichsstadt")')

# Title: word-level match (uses 'simple' regconfig)
catalog(Title="Quick Fox")

# Description: word-level match (uses 'simple' regconfig)
catalog(Description="introduction")
```

`Language` accepts a string, a list, a tuple, or a record with a `query` key.
Each entry is reduced to its language root, so `de-at` and `de` select the same
text search configuration.
Each search term is OR-ed across those configurations and `simple`.
At most four distinct configurations are used.

The search text follows the ZCTextIndex query syntax on `SearchableText`, `Title`, `Description`, and addon `ZCTextIndex` fields alike:

| Syntax | Matches |
|---|---|
| `a b`, `a AND b` | both terms |
| `a OR b` | either term |
| `a AND NOT b`, `a -b` | `a` without `b` |
| `a AND (b OR c)` | grouped terms |
| `"a b"` | the words as a phrase, in this order |
| `a*` | words starting with `a` |

Operators match in any case.
A quoted operator, such as `"and"`, is a word.
A leading `*` has no equivalent in PostgreSQL text search and is ignored.
At most 32 terms are used.

Search text that ZCTextIndex rejects raises `Products.ZCTextIndex.ParseTree.ParseError`.
Examples are `-foo` or `NOT foo` alone, `foo AND`, an unbalanced parenthesis, the bare word `and`, and `*`.
See {ref}`fulltext-query-syntax` for the translation into tsquery.

Relevance ranking is autoapplied when `SearchableText` is queried
without an explicit `sort_on`.
The active search backend determines
the ranking strategy (see {doc}`search-backends`).

### ExtendedPathIndex

Hierarchical path queries with depth control.

```python
# All descendants (default, depth=-1)
catalog(path="/plone/folder")

# Exact path only (depth=0)
catalog(path={"query": "/plone/folder", "depth": 0})

# Immediate children only (depth=1)
catalog(path={"query": "/plone/folder", "depth": 1})

# Up to 2 levels deep
catalog(path={"query": "/plone/folder", "depth": 2})

# Navigation tree (siblings at each level along the path)
catalog(path={"query": "/plone/folder", "navtree": True})

# Multiple paths (OR)
catalog(path={"query": ["/plone/a", "/plone/b"]})
```

### Unregistered indexes

Index names not in `META_TYPE_MAP` (for example, `Language`, `TranslationGroup`
from `plone.app.multilingual`) are not silently skipped.
The query
builder first checks for an `IPGIndexTranslator` named utility, then
falls back to a simple JSONB containment query:

```python
# Becomes: idx @> '{"Language": "en"}'::jsonb
catalog(Language="en")
```

This allows third-party add-on queries to work without explicit registry
entries, as long as the index value was stored in the `idx` JSONB during
indexing (via an `IPGIndexTranslator.extract()` or the standard
extraction path).

### GopipIndex

Integer ordering index (`getObjPositionInParent`).
Used for sorting,
not typically queried directly.

```python
catalog(sort_on="getObjPositionInParent")
```

### DateRecurringIndex (via IPGIndexTranslator)

Recurring event date queries.
Recurring events (with RRULE) are
expanded at query time via `rrule."between"()` and `rrule."after"()`
PL/pgSQL functions.

```python
# Range: events occurring between two dates
catalog(
    start={
        "query": [DateTime("2025-03-01"), DateTime("2025-03-31")],
        "range": "min:max",
    }
)

# Min: events occurring on or after a date
catalog(start={"query": DateTime("2025-03-01"), "range": "min"})

# Max: events starting on or before a date
catalog(start={"query": DateTime("2025-02-01"), "range": "max"})
```

See {doc}`ipgindextranslator` for implementation details.

### DateRangeInRangeIndex (via IPGIndexTranslator)

Overlap query for objects whose `[start, end]` date range overlaps
a query range.
Supports recurring events.

```python
catalog(event_dates={"start": DateTime("2025-03-01"), "end": DateTime("2025-03-31")})
```

This finds objects whose `[obj_start, obj_end]` range overlaps the
query range `[2025-03-01, 2025-03-31]`.

See {doc}`ipgindextranslator` for implementation details.

## Sort parameters

| Parameter | Type | Description |
|---|---|---|
| `sort_on` | `str` or `list[str]` | Index names to sort by |
| `sort_order` | `str` or `list[str]` | `"ascending"` (default) or `"descending"` |
| `sort_limit` | `int` | Maximum results (capped at 10,000) |

Multi-column sorting:

```python
catalog(sort_on=["modified", "sortable_title"], sort_order=["descending", "ascending"])
```

When `sort_order` is shorter than `sort_on`, the last order value is
reused for remaining sort keys.
A single `sort_order` string applies to
all sort keys:

```python
# Both sorted descending
catalog(sort_on=["modified", "sortable_title"], sort_order="descending")
```

Sort expressions by index type:

| Index Type | ORDER BY Expression |
|---|---|
| `DATE` | `pgcatalog_to_timestamptz(idx->>'field')` |
| `GOPIP` | `(idx->>'field')::integer` |
| `BOOLEAN` | `(idx->>'field')::boolean` |
| `FIELD`, `KEYWORD`, `UUID` | `idx->>'field'` (text comparison) |
| `PATH` | `idx->>'field'` (text comparison) |

## Pagination

| Parameter | Type | Description | Limit |
|---|---|---|---|
| `b_start` | `int` | Result offset (0-based) | Max 1,000,000 |
| `b_size` | `int` | Page size | Max 10,000 |

When a `LIMIT` is present (via `sort_limit` or `b_size`), a single query
is executed using `COUNT(*) OVER()` as a window function.
The total
matching count is available via `results.actual_result_count`.

## Security

- `searchResults()` autoapplies `allowedRolesAndUsers` and
  `effectiveRange` filters based on the current user's roles and
  permissions.
- `unrestrictedSearchResults()` bypasses all security filtering.
  Requires appropriate Zope permissions.
- `effectiveRange` is skipped automatically for users holding
  `AccessInactivePortalContent` -- either site-wide, or on every object
  named by the query's `path`, which is how a local or group role on a
  subsite grants it (see `allow_inactive()`).
- `show_inactive` overrides that check in both directions when passed
  explicitly: `True` bypasses `effectiveRange` for users without the
  permission, `False` enforces it even for users who have it.

Security filters are injected by `apply_security_filters()` in
`query.py` before the query is passed to `build_query()`.

## DoS limits

Hardcoded limits to prevent resource exhaustion:

| Limit | Value | Purpose |
|---|---|---|
| Max `sort_limit` / `b_size` | 10,000 | Prevent unbounded result sets |
| Max `b_start` | 1,000,000 | Prevent deep pagination |
| Max search text length | 1,000 chars | Prevent FTS query explosion |
| Max path list size | 100 | Prevent large IN clauses |

These limits are enforced in `query.py` and cannot be overridden.

## Result objects

### CatalogSearchResults

Wraps a list of `PGCatalogBrain` objects.

- Implements `IFiniteSequence` and inherits from `ZTUtils.Lazy.Lazy`
  (required for `plone.restapi` serialization).
- `actual_result_count` attribute: total matching count. May differ
  from `len()` when `sort_limit` or `b_size` truncates results.
- Supports slicing: `results[10:20]` returns a new
  `CatalogSearchResults` preserving `actual_result_count`.
- Supports iteration, `len()`, and boolean evaluation.

### PGCatalogBrain

Lightweight result object backed by a PostgreSQL row.
Implements
`ICatalogBrain`.

**Methods:**

| Method | Returns | Description |
|---|---|---|
| `getPath()` | `str` | Physical path (for example, `"/plone/folder/doc"`) |
| `getURL(relative=False)` | `str` | URL via request, or path in standalone mode |
| `getObject()` | object or `None` | Restricted traversal to the actual content object |
| `_unrestrictedGetObject()` | object or `None` | Unrestricted traversal |
| `getRID()` | `int` | ZOID (integer, used as record ID) |

**Properties:**

| Property | Returns | Description |
|---|---|---|
| `getId` | `str` | Last path segment (or `getId` from idx if available) |
| `data_record_id_` | `int` | ZCatalog compatibility alias for `getRID()` |

**Attribute access:**

All registered indexes and metadata columns are accessible as
attributes (for example, `brain.portal_type`, `brain.Title`, `brain.Subject`).

- Non-JSON-native metadata (Zope `DateTime`, `datetime`, `date`,
  `image_scales`, etc.) is stored in a dedicated `meta` JSONB column
  (extracted from `idx` at write time) and decoded on first access via
  the Rust codec with per-brain caching.
  This means `brain.effective`
  returns a `DateTime` object, not an ISO string.
  See {doc}`schema` for
  the extracted columns mechanism.
- JSON-native metadata (str, int, float, bool, None, lists/dicts of
  these) is stored directly in the top-level `idx` JSONB.
- For a registered metadata column missing from `meta`, `idx["@meta"]`
  (pre-migration fallback) and top-level `idx`: returns `Missing.Value`,
  matching what ZCatalog's `Catalog.recordify()` stores for an attribute
  the object does not have.
  `Missing.Missing` is callable, swallows concatenation, and renders as the
  empty string, which is what lets templates such as `plone.app.querystring`'s
  `results.pt` evaluate `'state-' + item.review_state()` on content whose
  type has an empty workflow chain.
  A column stored as JSON `null` is *present* and still returns `None`, as it
  does under ZCatalog.
- For a registered index-only name missing from `idx`: returns `None`.
  ZCatalog brains do not expose index-only fields at all, so there is no
  Missing Value behavior to match.
- For unknown attributes: raises `AttributeError`. This is intentional:
  `CatalogContentListingObject.__getattr__()` catches `AttributeError`
  and falls back to `getObject()`, loading the real content object.
  Returning `None` would cause `plone.restapi` and listing views to
  display `None` values instead.
  See {doc}`zcatalog-compat` for
  details.

**Lazy loading:**

When a request-scoped connection is available, brains are created in
lazy mode (without `idx` data).
On first attribute access, the block of `PGCATALOG_IDX_BATCH` brains
(default 500) holding the accessed brain has its `idx` loaded in a single
batch query via `CatalogSearchResults._load_idx_batch()`, using the same
REPEATABLE READ snapshot as the original search.

## Common pitfalls

**Accessing non-catalog attributes on brains.**
`brain.some_field` only works for fields in the `IndexRegistry` (indexes
and metadata).
For other object attributes, call `brain.getObject()` to
load the real content object.

**Querying by unregistered index names.**
Indexes not in `META_TYPE_MAP` are queried via JSONB containment
(`idx @> '...'::jsonb`).  This works for equality, but range queries,
negation, and operator-based queries are not supported for unregistered
indexes.

**Mixing `sort_limit` and `b_size`.**
Both result in a SQL `LIMIT`.
When both are present, the effective limit
is `min(sort_limit, b_size)`.
Use `results.actual_result_count` to get
the total matching count.
