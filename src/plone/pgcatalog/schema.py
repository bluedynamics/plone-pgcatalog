"""Schema extension for object_state table (owned by zodb-pgjsonb).

plone.pgcatalog adds catalog columns + indexes to the existing object_state
table via ALTER TABLE.  The base table is created by zodb-pgjsonb; this module
only extends it.
"""

CATALOG_COLUMNS = """\
-- Catalog columns on object_state (plone.pgcatalog extension)
-- path / parent_path / path_depth: typed columns are the source of truth
-- for path-related queries and indexes (idx JSONB no longer carries them).
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS path TEXT;
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS parent_path TEXT;
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS path_depth INTEGER;
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS idx JSONB;
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS searchable_text TSVECTOR;

-- Dedicated column for security filter (used in EVERY query).
-- Stored as TEXT[] for direct GIN queries without JSONB decompression.
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS allowed_roles TEXT[];

-- Dedicated column for non-JSON-native metadata (image_scales, DateTime, etc.)
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS meta JSONB;

-- Dedicated column for interface-based lookups (object_provides KeywordIndex)
ALTER TABLE object_state ADD COLUMN IF NOT EXISTS object_provides TEXT[];
"""

CATALOG_FUNCTIONS = """\
-- Immutable timestamptz cast for expression indexes.
-- The built-in ::timestamptz cast is STABLE (depends on session timezone),
-- but our ISO 8601 dates always include timezone info, making the result
-- deterministic.  This wrapper lets PG accept it in index expressions.
--
-- SECURITY NOTE: declared IMMUTABLE despite wrapping a STABLE cast.
-- Safe because all stored dates include explicit timezone info (ISO 8601).
-- If a value without timezone were stored, the result would depend on the
-- session timezone setting and PG could cache incorrect index entries.
-- Ensure all date values written to idx JSONB include timezone offsets.
CREATE OR REPLACE FUNCTION pgcatalog_to_timestamptz(text)
RETURNS timestamptz AS $$
    SELECT $1::timestamptz;
$$ LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE;
"""

CATALOG_LANG_FUNCTION = """\
-- Map Plone language codes (ISO 639-1) to PostgreSQL text search configurations.
-- Used at both index time (to_tsvector) and query time (plainto_tsquery).
-- Returns 'simple' for NULL, empty, or unmapped languages.
CREATE OR REPLACE FUNCTION pgcatalog_lang_to_regconfig(lang text)
RETURNS text AS $$
BEGIN
    IF lang IS NULL OR lang = '' THEN
        RETURN 'simple';
    END IF;
    lang := lower(split_part(lang, '-', 1));
    lang := lower(split_part(lang, '_', 1));
    RETURN CASE lang
        WHEN 'ar' THEN 'arabic'
        WHEN 'hy' THEN 'armenian'
        WHEN 'eu' THEN 'basque'
        WHEN 'ca' THEN 'catalan'
        WHEN 'da' THEN 'danish'
        WHEN 'nl' THEN 'dutch'
        WHEN 'en' THEN 'english'
        WHEN 'et' THEN 'estonian'
        WHEN 'fi' THEN 'finnish'
        WHEN 'fr' THEN 'french'
        WHEN 'de' THEN 'german'
        WHEN 'el' THEN 'greek'
        WHEN 'hi' THEN 'hindi'
        WHEN 'hu' THEN 'hungarian'
        WHEN 'id' THEN 'indonesian'
        WHEN 'ga' THEN 'irish'
        WHEN 'it' THEN 'italian'
        WHEN 'lt' THEN 'lithuanian'
        WHEN 'ne' THEN 'nepali'
        WHEN 'nb' THEN 'norwegian'
        WHEN 'nn' THEN 'norwegian'
        WHEN 'no' THEN 'norwegian'
        WHEN 'pt' THEN 'portuguese'
        WHEN 'ro' THEN 'romanian'
        WHEN 'ru' THEN 'russian'
        WHEN 'sr' THEN 'serbian'
        WHEN 'es' THEN 'spanish'
        WHEN 'sv' THEN 'swedish'
        WHEN 'ta' THEN 'tamil'
        WHEN 'tr' THEN 'turkish'
        WHEN 'yi' THEN 'yiddish'
        ELSE 'simple'
    END;
END;
$$ LANGUAGE plpgsql IMMUTABLE;
"""

CATALOG_SEARCH_TEXT_FUNCTION = """\
-- Split words joined by a slash before they reach the text search parser (#308).
-- The default parser classifies "word/word" as one "file" token and stores it
-- as a single lexeme, so a search for one of its words finds nothing.  A slash
-- between two word characters becomes a space; a leading slash, a slash with
-- spaces around it, and "https://" stay untouched.  Used at index time
-- (to_tsvector) and query time (to_tsquery constructors).
CREATE OR REPLACE FUNCTION pgcatalog_normalize_search_text(text)
RETURNS text AS $$
    SELECT regexp_replace($1, '(?<=\\w)/(?=\\w)', ' ', 'g');
$$ LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE;
"""

CATALOG_INDEXES = """\
-- Path column index (for brain SELECT; queries use idx JSONB below)
CREATE INDEX IF NOT EXISTS idx_os_path
    ON object_state (path) WHERE path IS NOT NULL;

-- GIN index on idx JSONB (default jsonb_ops for ?| support)
CREATE INDEX IF NOT EXISTS idx_os_catalog
    ON object_state USING gin (idx) WHERE idx IS NOT NULL;

-- Path indexes on typed columns (path / parent_path / path_depth).
-- DROP + CREATE so existing installs self-heal when the idx-JSONB form
-- from older versions is still present under the same name.
DROP INDEX IF EXISTS idx_os_cat_path;
CREATE INDEX IF NOT EXISTS idx_os_cat_path
    ON object_state (path) WHERE path IS NOT NULL;
DROP INDEX IF EXISTS idx_os_cat_path_pattern;
CREATE INDEX IF NOT EXISTS idx_os_cat_path_pattern
    ON object_state USING btree (path text_pattern_ops) WHERE path IS NOT NULL;
DROP INDEX IF EXISTS idx_os_cat_path_parent;
CREATE INDEX IF NOT EXISTS idx_os_cat_path_parent
    ON object_state (parent_path) WHERE parent_path IS NOT NULL;
DROP INDEX IF EXISTS idx_os_cat_path_depth;
CREATE INDEX IF NOT EXISTS idx_os_cat_path_depth
    ON object_state (path_depth) WHERE path_depth IS NOT NULL;

-- Expression indexes for date range queries (B-tree via immutable wrapper)
CREATE INDEX IF NOT EXISTS idx_os_cat_modified
    ON object_state (pgcatalog_to_timestamptz(idx->>'modified')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_created
    ON object_state (pgcatalog_to_timestamptz(idx->>'created')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_effective
    ON object_state (pgcatalog_to_timestamptz(idx->>'effective')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_expires
    ON object_state (pgcatalog_to_timestamptz(idx->>'expires')) WHERE idx IS NOT NULL;

-- Expression indexes for common sort/filter fields
CREATE INDEX IF NOT EXISTS idx_os_cat_sortable_title
    ON object_state ((idx->>'sortable_title')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_portal_type
    ON object_state ((idx->>'portal_type')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_review_state
    ON object_state ((idx->>'review_state')) WHERE idx IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_os_cat_uid
    ON object_state ((idx->>'UID')) WHERE idx IS NOT NULL;

-- Composite indexes for common multi-field query patterns.
-- Without these, PG picks a single-column index and sequentially filters
-- all indexed rows (3+ seconds).  With composites, the planner uses a
-- multi-column index scan (sub-millisecond).

-- Folder listings, navigation: parent + type (most common pattern)
DROP INDEX IF EXISTS idx_os_cat_parent_type;
CREATE INDEX IF NOT EXISTS idx_os_cat_parent_type
    ON object_state (parent_path, (idx->>'portal_type'))
    WHERE parent_path IS NOT NULL;

-- Path prefix queries with type filter (collections, search)
DROP INDEX IF EXISTS idx_os_cat_path_type;
CREATE INDEX IF NOT EXISTS idx_os_cat_path_type
    ON object_state (path text_pattern_ops, (idx->>'portal_type'))
    WHERE path IS NOT NULL;

-- Path prefix + depth (navigation tree queries)
DROP INDEX IF EXISTS idx_os_cat_path_depth_type;
CREATE INDEX IF NOT EXISTS idx_os_cat_path_depth_type
    ON object_state (
        path text_pattern_ops,
        path_depth,
        (idx->>'portal_type')
    ) WHERE path IS NOT NULL;

-- Type + review state (workflow-filtered listings)
CREATE INDEX IF NOT EXISTS idx_os_cat_type_state
    ON object_state ((idx->>'portal_type'), (idx->>'review_state'))
    WHERE idx IS NOT NULL;

-- Partial index for navigation listings (exclude_from_nav = false is ~1.6%
-- of rows — highly selective, eliminates 98% before heap scan).
DROP INDEX IF EXISTS idx_os_cat_nav_visible;
CREATE INDEX IF NOT EXISTS idx_os_cat_nav_visible
    ON object_state (path text_pattern_ops, (idx->>'portal_type'))
    WHERE path IS NOT NULL AND (idx->>'exclude_from_nav')::boolean = false;

-- Removed: idx_os_cat_events_upcoming was a project-specific partial index
-- (its WHERE referenced `show_in_sidecalendar`, a project's own field, not a generic
-- Plone one) and was never used by the planner (0 scans on the very
-- deployment it was built for — superseded there by a project-applied index).
-- The original sidecalendar slowness (#131) was resolved generically once
-- `path` became a typed column (#132, accurate stats for the selective path
-- predicate) and boolean queries were normalised.  DROP it so existing
-- installs self-heal on the next deploy.
DROP INDEX IF EXISTS idx_os_cat_events_upcoming;

-- Partial index for the navigation-tree / navigation-portlet listing pattern
-- (#130).  Plone navigation queries combine
--   Language = ? AND portal_type = ? AND <path filter>
--   AND effectiveRange AND allowed_roles
-- and only ever want nav-visible objects.  The two boolean nav flags are
-- highly selective (nav-visible content is a small fraction of the catalog),
-- so baking them into the partial predicate shrinks the candidate set to a
-- few thousand rows before any heap filter for the JSONB-only predicates
-- (effective/expires, path prefix).  INCLUDE carries the columns the result
-- and security filter need so the scan stays index-only for the hot path.
--
-- NOTE: path_depth is a typed column (idx JSONB no longer carries it, see
-- the path-strip migration / #132), so it is referenced directly rather than
-- via (idx->>'path_depth').  parent_path is INCLUDEd so the navtree=True
-- shape (parent_path = ANY(...)) is also served from this index.
CREATE INDEX IF NOT EXISTS idx_os_navtree
    ON object_state (
        (idx->>'Language'),
        (idx->>'portal_type'),
        path_depth,
        ((idx->>'getObjPositionInParent')::integer)
    )
    INCLUDE (zoid, path, parent_path, allowed_roles)
    WHERE idx IS NOT NULL
      AND (idx->>'is_default_page')::boolean = false
      AND (idx->>'exclude_from_nav')::boolean = false;

-- Dedicated GIN indexes for high-cardinality keyword fields.
-- The full-idx GIN index (idx_os_catalog) is too broad for these — PG
-- must scan all JSONB keys across all objects.  Dedicated indexes on
-- just the keyword array are much smaller and faster for ?| queries.

-- Security filter (used in EVERY catalog query) — dedicated column, not JSONB
DROP INDEX IF EXISTS idx_os_cat_allowed_gin;
CREATE INDEX IF NOT EXISTS idx_os_allowed_roles
    ON object_state USING gin (allowed_roles) WHERE allowed_roles IS NOT NULL;

-- Interface-based lookups (object_provides) — dedicated TEXT[] column
DROP INDEX IF EXISTS idx_os_cat_provides_gin;
CREATE INDEX IF NOT EXISTS idx_os_object_provides
    ON object_state USING gin (object_provides) WHERE object_provides IS NOT NULL;

-- Raise the per-column statistics target for object_provides (#133).
-- object_provides is a TEXT[] of marker interfaces; PG estimates array
-- containment via element MCEs (most_common_elems).  At the default
-- target the MCE list is short, so rare / mid-frequency interfaces fall
-- below the floor and the planner badly underestimates their selectivity
-- — flipping to Bitmap-AND plans that heap-scan hundreds of thousands of
-- rows instead of leading with the object_provides GIN.  A larger target
-- doubles the MCE list and stabilises those plans.  Populated by the
-- deferred ANALYZE (whose version tracks this DDL, so it re-runs on the
-- next deploy after this change).  Idempotent.
ALTER TABLE object_state ALTER COLUMN object_provides SET STATISTICS 2000;

-- Subject keywords
CREATE INDEX IF NOT EXISTS idx_os_cat_subject_gin
    ON object_state USING gin ((idx->'Subject'))
    WHERE idx IS NOT NULL AND idx ? 'Subject';

-- Extended statistics for UID selectivity (helps planner pick the right index)
CREATE STATISTICS IF NOT EXISTS stts_os_uid ON (idx->>'UID') FROM object_state;

-- Multivariate statistics on JSONB-expression pairs that PG's planner
-- consistently misestimates because per-column histograms treat the
-- expressions as independent.  The Plone catalog's typical query
-- patterns combine these heavily-correlated fields, and without joint
-- statistics the planner picks composite-index scans + heap filters
-- (thousands of tuples filtered in memory) instead of Bitmap-AND with
-- GIN.  Issue #122.
--
-- One statistics object per default composite index, so the planner
-- always has joint selectivity for the pairs we index.
--
-- Stats-kind choice:
-- - `mcv + dependencies` for low-cardinality pairs (type, state).
-- - `dependencies` only for path pairs — in a typical CMS the path
--   column is essentially unique per row so mcv would waste memory;
--   dependencies is fixed-size and captures the parent-path correlation
--   that matters for the planner.
--
-- Statistics objects are populated by ANALYZE.  On fresh installs the
-- first autovacuum cycle handles that.  On existing installs, the
-- one-shot ANALYZE in startup._make_analyze_object_state_action runs
-- after install so the new statistics take effect immediately.

-- Workflow-filtered listings: Event/Document/News/... x draft/published/private.
-- Matches idx_os_cat_type_state.
CREATE STATISTICS IF NOT EXISTS stts_os_type_state
    (mcv, dependencies)
    ON (idx->>'portal_type'), (idx->>'review_state')
    FROM object_state;

-- Folder listings: parent path x type filter (every navigation render).
-- Matches idx_os_cat_parent_type.
DROP STATISTICS IF EXISTS stts_os_parent_type;
CREATE STATISTICS IF NOT EXISTS stts_os_parent_type
    (mcv, dependencies)
    ON parent_path, (idx->>'portal_type')
    FROM object_state;

-- Path prefix + type: matches idx_os_cat_path_type and idx_os_cat_nav_visible
-- (same expression pair; one stats object covers both).  Path is
-- high-cardinality in CMS (essentially unique per row) so no mcv.
DROP STATISTICS IF EXISTS stts_os_path_type;
CREATE STATISTICS IF NOT EXISTS stts_os_path_type
    (dependencies)
    ON path, (idx->>'portal_type')
    FROM object_state;

-- Navigation tree: path prefix + depth + type.  Matches
-- idx_os_cat_path_depth_type.  CMS structures are wide-shallow so
-- path_depth has very few distinct values; the dependency between
-- it and path is the interesting bit for the planner.
DROP STATISTICS IF EXISTS stts_os_path_depth_type;
CREATE STATISTICS IF NOT EXISTS stts_os_path_depth_type
    (dependencies)
    ON path, path_depth, (idx->>'portal_type')
    FROM object_state;

-- Published-content filters: type x effective date.
-- No composite index for this pair today but the slow-query patterns
-- in issue #122 show it's a hotspot.  mcv helps here because the
-- planner treats date ranges categorically (before-now vs after-now).
CREATE STATISTICS IF NOT EXISTS stts_os_type_effective
    (mcv, dependencies)
    ON (idx->>'portal_type'), pgcatalog_to_timestamptz(idx->>'effective')
    FROM object_state;

-- Published-content filters: type x expires date (same reasoning).
CREATE STATISTICS IF NOT EXISTS stts_os_type_expires
    (mcv, dependencies)
    ON (idx->>'portal_type'), pgcatalog_to_timestamptz(idx->>'expires')
    FROM object_state;

-- Full-text search (GIN on tsvector)
CREATE INDEX IF NOT EXISTS idx_os_searchable_text
    ON object_state USING gin (searchable_text) WHERE searchable_text IS NOT NULL;

-- GIN expression indexes for ZCTextIndex fields stored in idx JSONB
-- (Title/Description: word-level matching via tsvector, 'simple' config).
-- DROP + CREATE so existing installs adopt the slash-normalizing expression
-- (#308); CREATE INDEX IF NOT EXISTS alone kept the old expression.
DROP INDEX IF EXISTS idx_os_cat_title_tsv;
CREATE INDEX IF NOT EXISTS idx_os_cat_title_tsv
    ON object_state USING gin (
        to_tsvector('simple'::regconfig,
            pgcatalog_normalize_search_text(COALESCE(idx->>'Title', '')))
    ) WHERE idx IS NOT NULL;
DROP INDEX IF EXISTS idx_os_cat_description_tsv;
CREATE INDEX IF NOT EXISTS idx_os_cat_description_tsv
    ON object_state USING gin (
        to_tsvector('simple'::regconfig,
            pgcatalog_normalize_search_text(COALESCE(idx->>'Description', '')))
    ) WHERE idx IS NOT NULL;
"""

# All expected catalog columns with their PG types (for verification)
EXPECTED_COLUMNS = {
    "path": "text",
    "parent_path": "text",
    "path_depth": "integer",
    "idx": "jsonb",
    "searchable_text": "tsvector",
    "allowed_roles": "ARRAY",
    "meta": "jsonb",
    "object_provides": "ARRAY",
}

# All expected catalog indexes
EXPECTED_INDEXES = [
    "idx_os_path",
    "idx_os_catalog",
    "idx_os_cat_path",
    "idx_os_cat_path_pattern",
    "idx_os_cat_path_parent",
    "idx_os_cat_path_depth",
    "idx_os_cat_modified",
    "idx_os_cat_created",
    "idx_os_cat_effective",
    "idx_os_cat_expires",
    "idx_os_cat_sortable_title",
    "idx_os_cat_portal_type",
    "idx_os_cat_review_state",
    "idx_os_cat_uid",
    "idx_os_cat_nav_visible",
    "idx_os_navtree",
    "idx_os_searchable_text",
    "idx_os_cat_title_tsv",
    "idx_os_cat_description_tsv",
    "idx_os_object_provides",
]

# Extended statistics objects (multivariate) -- populated by ANALYZE.
# Keep in sync with CREATE STATISTICS in CATALOG_INDEXES.
EXPECTED_STATISTICS = [
    "stts_os_uid",
    "stts_os_type_state",
    "stts_os_parent_type",
    "stts_os_path_type",
    "stts_os_path_depth_type",
    "stts_os_type_effective",
    "stts_os_type_expires",
]


# ── Catalog change counter (for query cache invalidation) ────────────────────

CATALOG_CHANGE_SEQ = """\
CREATE SEQUENCE IF NOT EXISTS pgcatalog_change_seq;
"""

# ── Slow query logging table ──────────────────────────────────────────────────

SLOW_QUERY_TABLE = """\
CREATE TABLE IF NOT EXISTS pgcatalog_slow_queries (
    id          BIGSERIAL PRIMARY KEY,
    query_keys  TEXT[] NOT NULL,
    duration_ms FLOAT NOT NULL,
    query_text  TEXT,
    params      JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_slow_queries_keys
    ON pgcatalog_slow_queries USING gin (query_keys);
"""

# ── Undo follow-up queue (#265) ──────────────────────────────────────────────
# Filled by CatalogStateProcessor.undone() in the undo's PG transaction,
# drained by plone.pgcatalog.undo.process_queue() with application context.
# kind: 'recatalog' (full catalog_object) or 'security' (allowedRolesAndUsers
# partial).  path: the row's path before the undo, a hint for resolving the
# object (NULL for rows that had no catalog data).  One row per (kind, zoid);
# a later undo of the same object updates undone_tid, so a drain that read
# the older row does not delete the newer one.

UNDO_QUEUE = """\
CREATE TABLE IF NOT EXISTS pgcatalog_undo_queue (
    id          BIGSERIAL PRIMARY KEY,
    kind        TEXT NOT NULL,
    zoid        BIGINT NOT NULL,
    path        TEXT,
    undone_tid  BIGINT NOT NULL,
    queued_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_undo_queue_kind_zoid
    ON pgcatalog_undo_queue (kind, zoid);
"""


# ── Optional text extraction queue (created when PGCATALOG_TIKA_URL is set) ──

TEXT_EXTRACTION_QUEUE = """\
CREATE TABLE IF NOT EXISTS text_extraction_queue (
    id           BIGSERIAL PRIMARY KEY,
    zoid         BIGINT NOT NULL,
    blob_zoid    BIGINT NOT NULL,
    tid          BIGINT NOT NULL,
    content_type TEXT,
    status       TEXT NOT NULL DEFAULT 'pending',
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    error        TEXT,
    not_before   TIMESTAMPTZ NOT NULL DEFAULT now(),
    deferrals    INTEGER NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(blob_zoid, tid)
);

ALTER TABLE text_extraction_queue ADD COLUMN IF NOT EXISTS blob_zoid BIGINT;
UPDATE text_extraction_queue SET blob_zoid = zoid WHERE blob_zoid IS NULL;
DO $$ BEGIN
    ALTER TABLE text_extraction_queue ALTER COLUMN blob_zoid SET NOT NULL;
EXCEPTION WHEN OTHERS THEN NULL;
END $$;

-- Transport deferral (#222).  A Tika that is absent, restarting or
-- mid-deploy says nothing about the job, so the worker re-queues it for
-- later instead of spending one of its three attempts.  deferrals counts
-- only those transport deferrals; it is deliberately not also the budget
-- for waiting on a pgthumbor rendition, which is measured as row age.
ALTER TABLE text_extraction_queue
    ADD COLUMN IF NOT EXISTS not_before TIMESTAMPTZ NOT NULL DEFAULT now();
ALTER TABLE text_extraction_queue
    ADD COLUMN IF NOT EXISTS deferrals INTEGER NOT NULL DEFAULT 0;

-- Recreated, not just created: the dequeue now filters on not_before
-- before ordering by id, so the index has to lead on it.
DROP INDEX IF EXISTS idx_teq_pending;
CREATE INDEX IF NOT EXISTS idx_teq_pending
    ON text_extraction_queue (not_before, id) WHERE status = 'pending';

CREATE OR REPLACE FUNCTION notify_extraction_ready() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('text_extraction_ready', NEW.id::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_notify_extraction ON text_extraction_queue;
CREATE TRIGGER trg_notify_extraction
    AFTER INSERT ON text_extraction_queue
    FOR EACH ROW EXECUTE FUNCTION notify_extraction_ready();
"""

# PL/pgSQL merge function template for tsvector-only backend.
# BM25Backend provides its own version that also updates BM25 columns.
TSVECTOR_MERGE_FUNCTION = """\
CREATE OR REPLACE FUNCTION pgcatalog_merge_extracted_text(
    p_zoid BIGINT,
    p_text TEXT
) RETURNS void AS $$
BEGIN
    UPDATE object_state SET
      searchable_text = COALESCE(searchable_text, ''::tsvector) ||
        setweight(to_tsvector(
          pgcatalog_lang_to_regconfig(idx->>'Language')::regconfig,
          pgcatalog_normalize_search_text(COALESCE(p_text, ''))
        ), 'C')
    WHERE zoid = p_zoid AND idx IS NOT NULL;
END;
$$ LANGUAGE plpgsql;
"""


def _load_rrule_sql():
    """Load the vendored rrule_plpgsql SQL from the package data file."""
    import pathlib

    sql_path = pathlib.Path(__file__).parent / "rrule_schema.sql"
    return sql_path.read_text()


RRULE_FUNCTIONS = _load_rrule_sql()


def install_catalog_schema(conn):
    """Extend object_state with catalog columns and indexes.

    Prerequisite: the base object_state table must already exist
    (created by zodb-pgjsonb).

    Args:
        conn: psycopg connection (autocommit or in a transaction block)
    """
    # Migration: drop old wrong-case UID index (idx->>'uid' instead of 'UID').
    # The old expression never matched actual JSONB keys (stored as 'UID').
    # Must drop before CREATE INDEX IF NOT EXISTS, because the old index has
    # the same name but a different expression.
    conn.execute(
        "DROP INDEX IF EXISTS idx_os_cat_uid; DROP STATISTICS IF EXISTS stts_os_uid"
    )
    conn.execute(CATALOG_COLUMNS)
    conn.execute(CATALOG_FUNCTIONS)
    conn.execute(CATALOG_LANG_FUNCTION)
    conn.execute(CATALOG_SEARCH_TEXT_FUNCTION)
    conn.execute(CATALOG_INDEXES)
    conn.execute(RRULE_FUNCTIONS)
    conn.execute(UNDO_QUEUE)
