<!-- diataxis: reference -->

# SQL functions reference

This page documents the PostgreSQL functions installed by plone.pgcatalog.
All functions are created automatically at startup as part of schema
initialization.

## pgcatalog_to_timestamptz

```sql
pgcatalog_to_timestamptz(text) -> timestamptz
```

An `IMMUTABLE` function that casts a text value to `timestamptz`.
Used in expression indexes for date sorting and filtering on ISO 8601
strings stored in the `idx` JSONB column.

- Handles ISO 8601 strings with timezone offsets.
- Returns `NULL` for `NULL` input.
- Marked `IMMUTABLE` to allow use in index expressions.

## pgcatalog_lang_to_regconfig

```sql
pgcatalog_lang_to_regconfig(text) -> text
```

Maps ISO 639-1 language codes to PostgreSQL text search configuration
names.
Used in the `searchable_text` tsvector generation to select a
per-object language configuration.

Returns `'simple'` for unrecognized codes or `NULL` input.

### Language mapping table

| ISO Code | PG Regconfig |
|---|---|
| `ar` | `arabic` |
| `hy` | `armenian` |
| `eu` | `basque` |
| `ca` | `catalan` |
| `da` | `danish` |
| `nl` | `dutch` |
| `en` | `english` |
| `et` | `estonian` |
| `fi` | `finnish` |
| `fr` | `french` |
| `de` | `german` |
| `el` | `greek` |
| `hi` | `hindi` |
| `hu` | `hungarian` |
| `id` | `indonesian` |
| `ga` | `irish` |
| `it` | `italian` |
| `lt` | `lithuanian` |
| `ne` | `nepali` |
| `nb` | `norwegian` |
| `pt` | `portuguese` |
| `ro` | `romanian` |
| `ru` | `russian` |
| `sr` | `serbian` |
| `es` | `spanish` |
| `sv` | `swedish` |
| `ta` | `tamil` |
| `tr` | `turkish` |
| `yi` | `yiddish` |
| (other / `NULL`) | `simple` |

## pgcatalog_normalize_search_text

```sql
pgcatalog_normalize_search_text(text) -> text
```

An `IMMUTABLE`, `STRICT`, `PARALLEL SAFE` function that replaces a
slash between two word characters with a space:

```sql
regexp_replace(txt, '(?<=\w)/(?=\w)', ' ', 'g')
```

PostgreSQL's text search parser classifies `word/word` as one `file`
token and stores it as a single lexeme.
Splitting the slash before the parser sees the text makes each word
searchable on its own (#308).
For example, `Reisepass/Personalausweis und/oder km/h` becomes
`Reisepass Personalausweis und oder km h`.

A leading slash (`/usr`) and a slash with spaces around it stay
unchanged.
A URL such as `https://example.org/de/seite` becomes
`https://example.org de seite`, so the host name stays a token and the
path segments are searchable.

The function is used at both index time (Title, Description, body and
merged extracted text) and query time (tsquery terms and the
Title/Description expression indexes).
Returns `NULL` for `NULL` input.

## pgcatalog_merge_extracted_text (optional)

```sql
pgcatalog_merge_extracted_text(p_zoid BIGINT, p_text TEXT) -> void
```

Merges Tika-extracted text into the `searchable_text` tsvector for a
given object.
Created when `PGCATALOG_TIKA_URL` is set.

The exact implementation depends on the active search backend:

- **TsvectorBackend**: Appends the extracted text as a tsvector at
  weight `C` to the existing `searchable_text` column, normalized with
  `pgcatalog_normalize_search_text()`.
  Uses the
  object's `Language` from `idx` to select the appropriate regconfig.

- **BM25Backend**: Same tsvector merge as above, plus rebuilds all
  per-language BM25 columns with a combined text of
  Title (3x) + Description + extracted text.
  This preserves the BM25
  weight hierarchy.

Called by the `TikaWorker` after successful text extraction.
The worker
does not need to know which backend is active—it always calls the
same function name.

### notify_extraction_ready

```sql
notify_extraction_ready() -> trigger
```

Trigger function that fires `pg_notify('text_extraction_ready', NEW.id::text)`
on every INSERT into `text_extraction_queue`.
Attached via the
`trg_notify_extraction` trigger.

Used by the extraction worker's `LISTEN` loop for instant wakeup.

## rrule functions

The `rrule` schema contains a pure PL/pgSQL implementation of RFC 5545
RRULE expansion.
These functions are installed automatically at startup
and do not require any C extensions.

The schema is created idempotently using `CREATE SCHEMA IF NOT EXISTS`
with exception handling for type definitions.

### rrule."between"

```sql
rrule."between"(
    rrule text,
    dtstart timestamptz,
    range_start timestamptz,
    range_end timestamptz
) -> SETOF timestamptz
```

Returns all occurrences of the recurrence rule between `range_start` and
`range_end` (inclusive).
The recurrence is computed from `dtstart` using
the RRULE string.

Used by `DateRecurringIndex` and `DateRangeInRangeIndex` translators for
range queries (the `min:max` query pattern).

### rrule."after"

```sql
rrule."after"(
    rrule text,
    dtstart timestamptz,
    after timestamptz,
    count integer
) -> SETOF timestamptz
```

Returns up to `count` occurrences of the recurrence rule that fall after
the given timestamp.
The recurrence is computed from `dtstart` using the
RRULE string.

Used by `DateRecurringIndex` for `range="min"` queries (finding future
occurrences).
