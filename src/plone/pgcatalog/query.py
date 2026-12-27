"""Query translation: ZCatalog query dict → SQL WHERE + ORDER BY + LIMIT.

Translates Plone/ZCatalog-style query dicts into parameterized SQL queries
against the object_state table (with catalog columns from plone.pgcatalog).

All user-supplied values go through psycopg parameterized queries — never
string-formatted into SQL.  Index names are resolved dynamically via the
``IndexRegistry`` populated from ZCatalog's registered indexes.
"""

from datetime import UTC
from plone.pgcatalog.columns import compute_path_info
from plone.pgcatalog.columns import ensure_date_param as _ensure_date_param
from plone.pgcatalog.columns import get_registry
from plone.pgcatalog.columns import IndexType
from plone.pgcatalog.columns import resolve_date_bound as _resolve_date_bound
from plone.pgcatalog.columns import subtree_like
from plone.pgcatalog.columns import validate_identifier
from plone.pgcatalog.utils import get_current_language
from plone.pgcatalog.utils import strip_nul
from Products.ZCTextIndex.ParseTree import ParseError
from Products.ZCTextIndex.QueryParser import QueryParser
from psycopg.types.json import Json
from typing import ClassVar

import logging
import re


log = logging.getLogger(__name__)

# Keys already reported as unknown, so a busy site logs each one once (#229).
_warned_unknown_keys = set()

# Keys in the query dict that are NOT index names
_QUERY_META_KEYS = frozenset(
    {
        "sort_on",
        "sort_order",
        "sort_limit",
        "b_start",
        "b_size",
        "show_inactive",
    }
)

# Path validation pattern
_PATH_RE = re.compile(r"^/[a-zA-Z0-9._/@+\-]*$")

# Maximum number of paths in a single path query (DoS prevention)
_MAX_PATHS = 100

# Maximum LIMIT/OFFSET for catalog queries (DoS prevention).
# Web users can influence these via b_size/b_start query parameters.
_MAX_LIMIT = 10000
_MAX_OFFSET = 1000000

# Maximum search text length (characters) to prevent resource exhaustion.
_MAX_SEARCH_LENGTH = 1000

# Maximum number of terms a text query is translated into, and of text search
# configurations each term is OR-ed over.  The generated tsquery grows with
# terms x configurations, so both are bounded (DoS prevention).
_MAX_SEARCH_TERMS = 32
_MAX_SEARCH_LANGS = 4

# Maximum number of zoids/oids in a single zoid query (DoS prevention). Generous
# because a popular object can carry hundreds of back-references; well above any
# real relation set, but bounds a hostile `zoid=[...]` from @search.
_MAX_ZOIDS = 10000


def _lookup_translator(name):
    """Look up an IPGIndexTranslator utility for a given index name.

    Returns the translator or None if not found.
    """
    try:
        from plone.pgcatalog.interfaces import IPGIndexTranslator
        from zope.component import queryUtility

        return queryUtility(IPGIndexTranslator, name=name)
    except Exception:
        return None


def _bool_to_lower_str(value):
    """Stringify a value, lowercasing booleans to match JSONB ``->>`` output.

    JSONB ``->>`` returns boolean values as lowercase ``'true'`` / ``'false'``,
    but Python's ``str(True)`` returns ``'True'`` / ``'False'``.  Query
    parameters must use the JSONB form or the comparison never matches.

    Non-boolean values are passed through ``str()`` unchanged.
    """
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def language_codes(value):
    """Normalize a ``Language`` query value into a list of language codes.

    ZCatalog passes ``Language`` as a bare string, as a record with a
    ``query`` key, or — on multilingual sites — as a list such as
    ``["de", "de-at"]``.  Only the codes matter here: they pick the
    PostgreSQL text search configurations the tsquery is built for.

    Codes are reduced to their root (``de-at`` → ``de``) and deduplicated,
    because ``pgcatalog_lang_to_regconfig`` maps a code and its region
    variants to the same configuration.  Stringifying the list instead
    produced ``"['de']"``, which mapped to ``simple`` and made stemmed
    body text unreachable (#225).
    """
    if isinstance(value, dict):
        value = value.get("query", "")
    values = (
        list(value) if isinstance(value, list | tuple | set | frozenset) else [value]
    )

    codes = []
    for raw in values:
        if not raw:
            continue
        root = _bool_to_lower_str(raw).strip().lower().split("-")[0].split("_")[0]
        if root and root not in codes:
            codes.append(root)
    return codes[:_MAX_SEARCH_LANGS]


class _TextQueryLexicon:
    """The two lexicon methods ZCTextIndex's ``QueryParser`` calls.

    PostgreSQL splits, stems and filters the words, so an unquoted atom
    stays one word, exactly as ``plainto_tsquery`` received it before.
    A slash between two word characters is split in SQL by
    ``pgcatalog_normalize_search_text()`` (#308).  Only a quoted atom is
    split here, into the words of a phrase.  A word
    without a letter or digit, such as the ``"("`` that
    ``munge_search_term`` quotes or a bare ``*``, is ignored the way a
    lexicon ignores a stop word.  A leading ``*`` (suffix glob) has no
    tsquery equivalent and is dropped.
    """

    def parseTerms(self, term):
        term = term.removeprefix("-")
        quoted = len(term) > 1 and term[0] == term[-1] == '"'
        words = term[1:-1].split() if quoted else [term]
        words = [word.lstrip("*") for word in words]
        return [word for word in words if any(char.isalnum() for char in word)]

    def isGlob(self, word):
        return word.endswith("*")


def _count_leaves(node):
    """Number of terms in a ZCTextIndex parse tree node."""
    kind = node.nodeType()
    if kind == "NOT":
        return _count_leaves(node.getValue())
    if kind in ("AND", "OR"):
        return sum(_count_leaves(child) for child in node.getValue())
    return 1


def _prune_text_query(node, budget):
    """Turn a ZCTextIndex parse tree into tuples, keeping *budget* leaves.

    Leaves are counted in tree order.  The parser puts the positive terms
    of an ``AND`` before the negated ones, so a capped tree still has a
    positive term wherever it keeps a negated one.  A negation that does
    not fit completely is dropped as a whole: part of it would exclude
    more than the query says.
    """
    kind = node.nodeType()
    if kind == "NOT":
        if _count_leaves(node) > budget[0]:
            return None
        child = _prune_text_query(node.getValue(), budget)
        return None if child is None else ("NOT", child)
    if kind in ("AND", "OR"):
        children = [_prune_text_query(child, budget) for child in node.getValue()]
        children = [child for child in children if child is not None]
        if not children or all(child[0] == "NOT" for child in children):
            return None
        return children[0] if len(children) == 1 else (kind, children)
    if budget[0] <= 0:
        return None
    budget[0] -= 1
    if kind == "PHRASE":
        return ("PHRASE", " ".join(node.getValue()))
    if kind == "GLOB":
        return ("PREFIX", node.getValue().rstrip("*"))
    return ("WORD", node.getValue())


# ZCTextIndex operators; QueryParser matches them in any case.
_TEXT_QUERY_OPERATORS = frozenset({"AND", "OR", "NOT"})


def _parse_zctextindex(text):
    try:
        return QueryParser(_TextQueryLexicon()).parseQuery(text)
    except RecursionError:
        # The parser recurses about three frames per parenthesis.
        raise ParseError("Query is nested too deeply") from None


def parse_text_query(text):
    """Parse ZCTextIndex query syntax into a tree of tuples.

    The grammar is ZCTextIndex's own, parsed by its ``QueryParser``:
    ``AND``, ``OR`` and ``NOT`` in any case, a leading ``-`` for ``NOT``,
    parentheses, quoted phrases, a trailing ``*`` for a prefix match, and
    adjacent terms joined by an implicit ``AND``.

    Inner nodes are ``("AND", [nodes])``, ``("OR", [nodes])`` and
    ``("NOT", node)``.  Leaves are ``("WORD", word)``, ``("PHRASE",
    "word word")`` and ``("PREFIX", word)``.  At most
    ``_MAX_SEARCH_TERMS`` leaves are kept.

    Text longer than ``_MAX_SEARCH_LENGTH`` is cut first.  The cut can
    leave a dangling operator, an unclosed parenthesis or half a phrase
    that the user never typed.  If the cut text does not parse, its words
    are searched instead, without operators, parentheses and quotes.

    Raises:
        ParseError: for every query ZCTextIndex rejects as well, such as
            ``foo AND``, ``NOT foo``, ``-foo`` alone, an unbalanced
            parenthesis or a query without a single word.
    """
    text = _bool_to_lower_str(text)
    cut = len(text) > _MAX_SEARCH_LENGTH
    if cut:
        text = text[:_MAX_SEARCH_LENGTH]
    try:
        tree = _parse_zctextindex(text)
    except ParseError:
        if not cut:
            raise
        words = re.sub(r'[()"]', " ", text).split()
        words = [word for word in words if word.upper() not in _TEXT_QUERY_OPERATORS]
        tree = _parse_zctextindex(" ".join(words))
    pruned = _prune_text_query(tree, [_MAX_SEARCH_TERMS])
    if pruned is None:  # the parser already rejects queries without a word
        raise ParseError(f"Query contains no search term: {text!r}")
    return pruned


def parse_search_terms(text):
    """Return the positive ``(term, is_prefix)`` pairs of a text query.

    Operators and negated terms are left out, and a phrase is one term.
    The BM25 backend ranks on these words, because its tokenizer knows
    neither operators nor prefix syntax.
    """
    if not text:
        return []
    terms = []
    nodes = [parse_text_query(text)]
    while nodes:
        node = nodes.pop(0)
        if node[0] in ("AND", "OR"):
            nodes[:0] = node[1]
        elif node[0] != "NOT":
            terms.append((node[1], node[0] == "PREFIX"))
    return terms


# tsquery constructor per leaf kind of :func:`parse_text_query`.
_TSQUERY_FUNCTIONS = {
    "WORD": "plainto_tsquery",
    "PHRASE": "phraseto_tsquery",
    "PREFIX": "to_tsquery",
}


def _tsquery_prefix_operand(word):
    """Quote *word* as a tsquery prefix operand, ``'word':*``.

    ``to_tsquery`` is the only constructor that can express a prefix
    match, but it parses its argument as tsquery syntax.  Inside quotes
    the syntax knows only two escapes: a doubled quote and a backslash.
    SQL ``quote_literal()`` cannot be used for this, because it returns
    ``E'...'`` for input with a backslash and ``to_tsquery`` reads the
    ``E`` as a word.
    """
    escaped = word.replace("\\", "\\\\").replace("'", "''")
    return f"'{escaped}':*"


def _bind_text_query(node, pname_func, params):
    """Replace each leaf with ``("LEAF", function, param name)``."""
    kind = node[0]
    if kind == "NOT":
        return ("NOT", _bind_text_query(node[1], pname_func, params))
    if kind in ("AND", "OR"):
        return (kind, [_bind_text_query(n, pname_func, params) for n in node[1]])
    p_term = pname_func("term")
    params[p_term] = _tsquery_prefix_operand(node[1]) if kind == "PREFIX" else node[1]
    return ("LEAF", _TSQUERY_FUNCTIONS[kind], p_term)


def _render_tsquery(node, configs, drop_stop_words):
    """Render a bound tree as one SQL tsquery expression.

    Every leaf is OR-ed over all *configs*.  With *drop_stop_words*, a
    leaf that one of the language configurations (all but the trailing
    ``'simple'``) reduces to nothing is a stop word and becomes the empty
    tsquery, which ``&&``, ``||`` and ``!!`` ignore.
    """
    kind = node[0]
    if kind == "AND" and drop_stop_words:
        negated = [n for n in node[1] if n[0] == "NOT"]
        if negated:
            # Without its stop words, '(die -welfen)' would become the
            # pure negation '!welfen', which matches nearly everything.
            # ZCTextIndex ignores a group whose positive terms are all
            # stop words, so the group becomes empty instead.
            positive = [n for n in node[1] if n[0] != "NOT"]
            p = _render_tsquery(
                positive[0] if len(positive) == 1 else ("AND", positive),
                configs,
                drop_stop_words,
            )
            n = " && ".join(_render_tsquery(x, configs, True) for x in negated)
            return (
                f"(CASE WHEN numnode({p}) = 0 THEN ''::tsquery ELSE ({p} && {n}) END)"
            )
    if kind == "LEAF":
        _, function, p_term = node
        # Normalize the term in SQL, with the same function as at index time:
        # words joined by a slash are split before the tsquery constructor
        # parses them (#308).
        arg = f"pgcatalog_normalize_search_text(%({p_term})s)"
        variants = [f"{function}({config}, {arg})" for config in configs]
        expr = "(" + " || ".join(variants) + ")"
        if drop_stop_words and len(variants) > 1:
            stop = " OR ".join(f"numnode({v}) = 0" for v in variants[:-1])
            expr = f"(CASE WHEN {stop} THEN ''::tsquery ELSE {expr} END)"
        return expr
    if kind == "NOT":
        return f"(!! {_render_tsquery(node[1], configs, drop_stop_words)})"
    operator = " && " if kind == "AND" else " || "
    return (
        "("
        + operator.join(_render_tsquery(n, configs, drop_stop_words) for n in node[1])
        + ")"
    )


def build_tsquery_sql(query_val, lang_codes, pname_func, params):
    """Build the tsquery SQL expression for a ZCTextIndex-style query.

    The query is parsed with ZCTextIndex's grammar (:func:`parse_text_query`)
    and rebuilt from the tsquery operators ``&&``, ``||`` and ``!!``.
    Words go through ``plainto_tsquery``, phrases through
    ``phraseto_tsquery`` and prefix globs through ``to_tsquery`` (#226),
    so the result is one tsquery and still uses the GIN index.  Every
    term is first passed through ``pgcatalog_normalize_search_text()``,
    so words joined by a slash are split exactly as at index time (#308).

    Each term is OR-ed over every text search configuration in play, not
    the query as a whole (#298).  ``'simple'`` is always one of them:
    Title and Description are indexed with it (weights A and B) while the
    body text uses the document's own language configuration (weight D).
    Only per term can a word from the Title and a word from the body match
    together, and only per term does ``NOT`` exclude both forms of a word.

    ``'simple'`` keeps stop words that the language configurations drop,
    and the stemmed body never contains them.  A term that a language
    configuration of the query drops is therefore dropped as a whole, as a
    ZCTextIndex lexicon drops stop words.  If that leaves no positive term,
    the query falls back to the tree without dropping, so a lone stop word,
    or its prefix while the user is still typing, keeps matching through
    ``'simple'``.

    Args:
        query_val: the search text
        lang_codes: language codes from :func:`language_codes`
        pname_func: callable(prefix) -> unique param name
        params: dict updated in place with the query parameters

    Returns:
        a SQL expression of type ``tsquery``

    Raises:
        ParseError: for query syntax ZCTextIndex rejects as well
    """
    tree = _bind_text_query(parse_text_query(query_val), pname_func, params)

    configs = []
    for code in lang_codes:
        p_lang = pname_func("lang")
        params[p_lang] = code
        configs.append(f"pgcatalog_lang_to_regconfig(%({p_lang})s)::regconfig")
    configs.append("'simple'::regconfig")

    unfiltered = _render_tsquery(tree, configs, drop_stop_words=False)
    if len(configs) == 1:
        return unfiltered
    filtered = _render_tsquery(tree, configs, drop_stop_words=True)
    # querytree() is '' for an empty tsquery and 'T' for one without a
    # positive term, which no index can answer.
    return (
        f"(CASE WHEN querytree({filtered}) NOT IN ('', 'T') "
        f"THEN {filtered} ELSE {unfiltered} END)"
    )


#: Plone-native indexes with dedicated pgcatalog handling that isn't
#: expressible via ``ExtraIdxColumn`` — their SQL lives inside the
#: handler.  Mapped to ``(IndexType, idx_key)``.  ``TEXT[]``-typed
#: ExtraIdxColumn keyword indexes (``allowedRolesAndUsers``,
#: ``object_provides``, …) are added automatically by
#: ``_builtin_index_type`` — no need to list them here.  See #154.
_SPECIAL_BUILTIN_INDEX_TYPES: dict[str, tuple[IndexType, str | None]] = {
    "path": (IndexType.PATH, None),
    "effectiveRange": (IndexType.DATE_RANGE, None),
    "SearchableText": (IndexType.TEXT, None),
    # Filter by the object_state `zoid` BIGINT primary key (the row's own id;
    # the catalog rid IS the zoid). `oid` is the same filter, accepting raw
    # 8-byte ZODB oids (converted via int.from_bytes). Lets callers resolve a
    # set of ZODB object ids to their security-filtered brains without waking
    # the objects — e.g. zc.relation/intids: intid -> KeyReference.oid -> zoid.
    "zoid": (IndexType.ZOID, None),
    "oid": (IndexType.ZOID, None),
}


def _builtin_index_type(name):
    """Return ``(IndexType, idx_key)`` for a built-in Plone index, or None.

    Resolves in two stages:

    1. Plone-native specials hardcoded in ``_SPECIAL_BUILTIN_INDEX_TYPES``
       (``path``, ``effectiveRange``, ``SearchableText``) — dedicated
       typed columns with handler-specific SQL.
    2. ``TEXT[]``-typed ``ExtraIdxColumn`` entries — every such column
       represents a KEYWORD-shaped index backed by a dedicated GIN
       column (``allowedRolesAndUsers`` → ``allowed_roles``,
       ``object_provides`` → ``object_provides``, …).  Derived from
       the extra-columns registry so additional entries get the
       fallback treatment automatically.

    Used by ``_QueryBuilder._process_index`` when the main
    ``IndexRegistry`` doesn't know the name — falling through to
    ``_handle_field`` in that case would bypass the dedicated column
    index and trigger seq-scans.
    """
    special = _SPECIAL_BUILTIN_INDEX_TYPES.get(name)
    if special is not None:
        return special
    from plone.pgcatalog.columns import get_extra_idx_columns

    for col in get_extra_idx_columns():
        if col.column_type == "TEXT[]" and col.idx_key == name:
            return (IndexType.KEYWORD, name)
    return None


def _is_dedicated_text_array_column(idx_key):
    """True if *idx_key* is a ``TEXT[]`` ExtraIdxColumn (e.g.
    allowedRolesAndUsers, object_provides).  Such values are popped out of
    ``idx`` JSONB into a dedicated column, so ``idx->'key'`` is always NULL —
    they cannot be used for ordering (#157)."""
    from plone.pgcatalog.columns import get_extra_idx_columns

    return any(
        col.column_type == "TEXT[]" and col.idx_key == idx_key
        for col in get_extra_idx_columns()
    )


def _is_numeric_range(values):
    """Return True iff every value is numeric (``int`` or ``float``).

    ``bool`` is deliberately excluded even though Python treats it as
    ``int`` — a boolean range is nonsensical and should use the plain
    text path.
    """
    return all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in values)


def strip_non_index_keys(query_dict, index_names):
    """Drop query keys that do not correspond to any catalog index.

    ZCatalog's ``searchResults`` only honors query keys matching a registered
    index and silently ignores the rest.  plone.restapi's ``@search`` passes
    its whole request dict to the catalog (including control parameters like
    ``metadata_fields``, ``fullobjects``, ``b_size`` …); without this filter an
    unknown key falls through to a JSONB ``idx->>'key'`` filter that matches no
    row and turns the whole result set empty (#168).

    A key is kept when it is a pagination/sort meta key, a real catalog index
    (``index_names``), a Plone-native built-in (``path``/``effectiveRange``/
    ``SearchableText``/TEXT[] extra columns), or has an ``IPGIndexTranslator``.

    Args:
        query_dict: the (already security-filtered) ZCatalog query dict.
        index_names: iterable of the catalog's actual index names.

    Returns:
        A new dict containing only the honored keys.
    """
    valid = set(index_names)
    cleaned = {}
    dropped = []
    for key, value in query_dict.items():
        if (
            key in _QUERY_META_KEYS
            or key in valid
            or _builtin_index_type(key) is not None
            or _lookup_translator(key) is not None
        ):
            cleaned[key] = value
        else:
            dropped.append(key)
    if dropped:
        log.debug(
            "pgcatalog: ignoring non-index query keys %r (ZCatalog-compat, #168)",
            sorted(dropped),
        )
    return cleaned


def build_query(query_dict):
    """Translate a ZCatalog query dict into SQL components.

    Args:
        query_dict: ZCatalog-style query dict (e.g. from catalog())

    Returns:
        dict with keys:
            where: str — full WHERE clause (without 'WHERE' keyword)
            params: dict — query parameters for psycopg
            order_by: str|None — ORDER BY expression (without 'ORDER BY')
            limit: int|None
            offset: int
    """
    builder = _QueryBuilder()
    builder.process(query_dict)
    return builder.result()


def apply_security_filters(query_dict, roles, show_inactive=False):
    """Inject security and effectiveRange filters into a query dict.

    This function is meant to be called by the catalog tool's searchResults()
    before passing the query to build_query().

    Args:
        query_dict: ZCatalog-style query dict (will NOT be mutated)
        roles: list of allowed roles/users (e.g. ["Anonymous", "user:admin"])
        show_inactive: if True, skip effectiveRange injection

    Returns:
        new query dict with security filters added
    """
    from datetime import datetime

    result = dict(query_dict)

    # Inject allowedRolesAndUsers (always, unless already present)
    if "allowedRolesAndUsers" not in result:
        result["allowedRolesAndUsers"] = {
            "query": list(roles),
            "operator": "or",
        }

    # Inject effectiveRange (unless show_inactive or already present)
    if (
        not show_inactive
        and "effectiveRange" not in result
        and not result.get("show_inactive")
    ):
        result["effectiveRange"] = datetime.now(UTC)

    # Remove show_inactive from the dict (it's a meta-key, not an index)
    result.pop("show_inactive", None)

    return result


def _execute_query(conn, query_dict, columns="zoid, path, idx, state"):
    """Execute a catalog query and return result rows.

    Internal convenience function for testing.  The ``columns`` parameter
    is interpolated into SQL, so callers must only pass trusted constants.

    Args:
        conn: psycopg connection (with dict_row factory)
        query_dict: ZCatalog-style query dict
        columns: SQL column list to SELECT (must be a trusted constant)

    Returns:
        list of row dicts
    """
    qr = build_query(query_dict)
    sql = f"SELECT {columns} FROM object_state WHERE {qr['where']}"
    if qr["order_by"]:
        sql += f" ORDER BY {qr['order_by']}"
    if qr["limit"]:
        sql += f" LIMIT {qr['limit']}"
    if qr["offset"]:
        sql += f" OFFSET {qr['offset']}"

    with conn.cursor() as cur:
        cur.execute(sql, qr["params"])
        return cur.fetchall()


# ---------------------------------------------------------------------------
# Internal builder
# ---------------------------------------------------------------------------


def _warn_unknown_key(name, registry):
    """Log once per process that *name* is queried as a plain field (#229).

    The fallback compares ``idx->>'name'`` by exact equality, which is right
    only for FieldIndex-shaped data: a custom KeywordIndex never matches, a
    custom ZCTextIndex gets no full-text search.  The result set is wrong
    and smaller, so leave a trace.
    """
    if name in _warned_unknown_keys:
        return
    _warned_unknown_keys.add(name)
    hint = (
        " The IndexRegistry is empty: it was not synced from a portal_catalog "
        "at startup, so every non-builtin index takes this path."
        if not len(registry)
        else ""
    )
    log.warning(
        "Catalog query key %r is neither a registered index nor a builtin; "
        "it is compared by exact equality on idx->>%r, which is wrong for "
        "anything but FieldIndex-shaped data.%s",
        name,
        name,
        hint,
    )


class _QueryBuilder:
    def __init__(self):
        self.clauses = []
        self.params = {}
        self.order_by = None
        self.limit = None
        self.offset = 0
        self._counter = 0

    def _pname(self, prefix):
        """Generate a unique parameter name."""
        self._counter += 1
        return f"p_{prefix}_{self._counter}"

    def result(self):
        where = " AND ".join(self.clauses) if self.clauses else "idx IS NOT NULL"
        return {
            "where": where,
            "params": self.params,
            "order_by": self.order_by,
            "limit": self.limit,
            "offset": self.offset,
        }

    def process(self, query_dict):
        # Store full query dict for cross-index lookups (e.g. Language)
        self._query = query_dict

        # Always filter for cataloged objects
        self.clauses.append("idx IS NOT NULL")

        # Process each index query
        for key, value in query_dict.items():
            if key in _QUERY_META_KEYS:
                continue
            self._process_index(key, value)

        # Sort — normalize to lists (ZCatalog/Plone can pass either)
        sort_on = query_dict.get("sort_on")
        if sort_on:
            sort_order = query_dict.get("sort_order", "ascending")
            if isinstance(sort_on, str):
                sort_on = [sort_on]
            if isinstance(sort_order, str):
                sort_order = [sort_order]
            self._process_sort(sort_on, sort_order)

        # Auto-rank by relevance when SearchableText is queried without
        # explicit sort_on.  Title(A) > Description(B) > body(D).
        if self.order_by is None and hasattr(self, "_text_rank_expr"):
            from plone.pgcatalog.backends import get_backend

            direction = "ASC" if get_backend().rank_ascending else "DESC"
            self.order_by = f"{self._text_rank_expr} {direction}"

        # Limit/offset
        sort_limit = query_dict.get("sort_limit")
        b_start = query_dict.get("b_start", 0)
        b_size = query_dict.get("b_size")

        if sort_limit:
            self.limit = min(int(sort_limit), _MAX_LIMIT)
        elif b_size:
            self.limit = min(int(b_size), _MAX_LIMIT)
        if b_start:
            self.offset = min(int(b_start), _MAX_OFFSET)

    # -- dispatch -----------------------------------------------------------

    _HANDLERS: ClassVar[dict[IndexType, str]] = {
        IndexType.FIELD: "_handle_field",
        IndexType.KEYWORD: "_handle_keyword",
        IndexType.DATE: "_handle_date",
        IndexType.BOOLEAN: "_handle_boolean",
        IndexType.DATE_RANGE: "_handle_date_range",
        IndexType.UUID: "_handle_uuid",
        IndexType.TEXT: "_handle_text",
        IndexType.PATH: "_handle_path",
        IndexType.GOPIP: "_handle_field",  # same as field
        IndexType.ZOID: "_handle_zoid",
    }

    def _process_index(self, name, raw):
        # PostgreSQL text and jsonb values cannot hold NUL.  The write side
        # removes it from every stored value, so the query value matches
        # only without it (#305).  Translators get the cleaned value too.
        raw = strip_nul(raw)

        # IPGIndexTranslator takes priority (e.g. DateRecurringIndex with
        # rrule logic).  These fields may ALSO be in the IndexRegistry
        # (for ZMI display and auto-index creation), but the translator
        # handles query generation.
        translator = _lookup_translator(name)
        if translator is not None:
            spec = _normalize_query(raw)
            sql_fragment, params = translator.query(name, raw, spec)
            self.clauses.append(sql_fragment)
            self.params.update(params)
            return

        registry = get_registry()
        entry = registry.get(name)
        if entry is not None:
            idx_type, idx_key, _source_attrs = entry
            spec = _normalize_query(raw)
            handler = getattr(self, self._HANDLERS[idx_type])
            handler(name, idx_key, spec)
            return

        # Registry miss.  For built-in indexes with dedicated typed
        # columns / SQL, route to the correct handler anyway — the
        # generic ``_handle_field`` fallback would emit
        # ``idx->>'name'`` and trigger seq-scans (#154).
        builtin = _builtin_index_type(name)
        if builtin is not None:
            idx_type, idx_key = builtin
            spec = _normalize_query(raw)
            handler = getattr(self, self._HANDLERS[idx_type])
            handler(name, idx_key, spec)
            return

        # Truly custom / unknown index — fall back to simple JSONB
        # field query (e.g. Language, TranslationGroup from
        # plone.app.multilingual).
        validate_identifier(name)
        _warn_unknown_key(name, registry)
        spec = _normalize_query(raw)
        self._handle_field(name, name, spec)

    # -- FieldIndex / GopipIndex --------------------------------------------

    def _handle_field(self, name, idx_key, spec):
        query_val = spec.get("query")
        not_val = spec.get("not")
        range_spec = spec.get("range")

        if query_val is not None:
            if range_spec:
                self._field_range(idx_key, query_val, range_spec)
            elif isinstance(query_val, (list, tuple)):
                p = self._pname(name)
                self.clauses.append(f"idx->>'{idx_key}' = ANY(%({p})s)")
                self.params[p] = [_bool_to_lower_str(v) for v in query_val]
            else:
                p = self._pname(name)
                self.clauses.append(f"idx->>'{idx_key}' = %({p})s")
                self.params[p] = _bool_to_lower_str(query_val)

        if not_val is not None:
            if isinstance(not_val, (list, tuple)):
                p = self._pname(name + "_not")
                self.clauses.append(f"NOT (idx->>'{idx_key}' = ANY(%({p})s))")
                self.params[p] = [_bool_to_lower_str(v) for v in not_val]
            else:
                p = self._pname(name + "_not")
                self.clauses.append(f"idx->>'{idx_key}' != %({p})s")
                self.params[p] = _bool_to_lower_str(not_val)

    def _field_range(self, idx_key, value, range_spec):
        """Emit a range clause for a FieldIndex.

        Two correctness properties matter (see #150):

        1. **Min/max normalization.**  ``plone.app.querystring`` and
           ``collective.collectionfilter`` pass values in caller order,
           not sorted.  ZCatalog's FieldIndex silently normalizes; we
           must do the same or caller-supplied ``[max, min]`` produces
           always-false SQL.
        2. **Numeric cast.**  ``idx->>'key'`` returns ``text``; ``>=`` /
           ``<=`` on text is lexicographic — ``'46.1' <= '5.0'`` is
           true.  For numeric values we cast to ``::numeric`` so the
           comparison is arithmetic.  String values keep plain text
           comparison (correct for ISO-format dates and similar
           lexicographically-orderable strings).
        """
        if range_spec in ("min:max", "minmax") and isinstance(value, (list, tuple)):
            v0, v1 = value[0], value[1]
            v_min, v_max = (v0, v1) if v0 <= v1 else (v1, v0)
            cast = "::numeric" if _is_numeric_range((v_min, v_max)) else ""
            col = f"(idx->>'{idx_key}'){cast}" if cast else f"idx->>'{idx_key}'"
            p_min = self._pname(idx_key + "_min")
            p_max = self._pname(idx_key + "_max")
            self.clauses.append(f"({col} >= %({p_min})s AND {col} <= %({p_max})s)")
            self.params[p_min] = v_min if cast else _bool_to_lower_str(v_min)
            self.params[p_max] = v_max if cast else _bool_to_lower_str(v_max)
        elif range_spec == "min":
            # ZCatalog semantics: a list value with range='min' resolves
            # to min(keys), range='max' to max(keys) (#200).
            if isinstance(value, (list, tuple)):
                if not value:
                    return
                value = min(value)
            cast = "::numeric" if _is_numeric_range((value,)) else ""
            col = f"(idx->>'{idx_key}'){cast}" if cast else f"idx->>'{idx_key}'"
            p = self._pname(idx_key)
            self.clauses.append(f"{col} >= %({p})s")
            self.params[p] = value if cast else _bool_to_lower_str(value)
        elif range_spec == "max":
            if isinstance(value, (list, tuple)):
                if not value:
                    return
                value = max(value)
            cast = "::numeric" if _is_numeric_range((value,)) else ""
            col = f"(idx->>'{idx_key}'){cast}" if cast else f"idx->>'{idx_key}'"
            p = self._pname(idx_key)
            self.clauses.append(f"{col} <= %({p})s")
            self.params[p] = value if cast else _bool_to_lower_str(value)

    # -- KeywordIndex -------------------------------------------------------

    def _handle_keyword(self, name, idx_key, spec):
        query_val = spec.get("query")
        if query_val is None:
            return

        operator = spec.get("operator", "or")

        # Coerce to a list of strings.  The only "iterable" shape we want
        # to expand is a real list/tuple/set — everything else (str, int,
        # Python ``datetime``, Zope ``DateTime``, …) is a single-value
        # scalar.  Without this, ``list(scalar)`` raises ``TypeError:
        # object is not iterable`` on Zope DateTime and friends; str()
        # coercion matches what JSONB keyword arrays store (#152).
        if isinstance(query_val, (list, tuple, set, frozenset)):
            query_val = [str(v) for v in query_val]
        else:
            query_val = [str(query_val)]

        # Check for dedicated TEXT[] column (generic ExtraIdxColumn mechanism)
        from plone.pgcatalog.columns import get_extra_idx_column_for_key

        extra_col = get_extra_idx_column_for_key(idx_key)
        if extra_col is not None and extra_col.column_type == "TEXT[]":
            p = self._pname(name)
            if operator == "and":
                self.clauses.append(f"{extra_col.column_name} @> %({p})s::text[]")
            else:
                self.clauses.append(f"{extra_col.column_name} && %({p})s::text[]")
            self.params[p] = query_val
            return

        if operator == "and":
            # All values must be present → JSONB containment
            p = self._pname(name)
            self.clauses.append(f"idx @> %({p})s::jsonb")
            self.params[p] = Json({idx_key: query_val})
        elif len(query_val) == 1:
            # Single value "or" — use @> containment (GIN-friendly)
            # instead of ?| which the planner often ignores (#80).
            p = self._pname(name)
            self.clauses.append(f"idx @> %({p})s::jsonb")
            self.params[p] = Json({idx_key: query_val})
        else:
            # Multiple values "or" — use ?| overlap
            p = self._pname(name)
            self.clauses.append(f"idx->'{idx_key}' ?| %({p})s")
            self.params[p] = query_val

    # -- DateIndex ----------------------------------------------------------

    def _handle_date(self, name, idx_key, spec):
        query_val = spec.get("query")
        range_spec = spec.get("range")

        if query_val is None:
            return

        if range_spec in ("min:max", "minmax") and isinstance(query_val, (list, tuple)):
            min_val = _ensure_date_param(query_val[0])
            max_val = _ensure_date_param(query_val[1])
            p_min = self._pname(idx_key + "_min")
            p_max = self._pname(idx_key + "_max")
            self.clauses.append(
                f"(pgcatalog_to_timestamptz(idx->>'{idx_key}') >= %({p_min})s"
                f" AND pgcatalog_to_timestamptz(idx->>'{idx_key}') <= %({p_max})s)"
            )
            self.params[p_min] = min_val
            self.params[p_max] = max_val
        elif range_spec == "min":
            # ZCatalog semantics: a list value with range='min' resolves
            # to min(keys) (#200).
            val = _resolve_date_bound(query_val, "min")
            if val is None:
                return
            p = self._pname(idx_key)
            self.clauses.append(
                f"pgcatalog_to_timestamptz(idx->>'{idx_key}') >= %({p})s"
            )
            self.params[p] = val
        elif range_spec == "max":
            val = _resolve_date_bound(query_val, "max")
            if val is None:
                return
            p = self._pname(idx_key)
            self.clauses.append(
                f"pgcatalog_to_timestamptz(idx->>'{idx_key}') <= %({p})s"
            )
            self.params[p] = val
        elif isinstance(query_val, (list, tuple)):
            # Plain multi-value date query: ZCatalog ORs over the keys (#200).
            if not query_val:
                return
            p = self._pname(idx_key)
            self.clauses.append(
                f"pgcatalog_to_timestamptz(idx->>'{idx_key}')"
                f" = ANY(%({p})s::timestamptz[])"
            )
            self.params[p] = [_ensure_date_param(v) for v in query_val]
        else:
            # Exact date match
            val = _ensure_date_param(query_val)
            p = self._pname(idx_key)
            self.clauses.append(
                f"pgcatalog_to_timestamptz(idx->>'{idx_key}') = %({p})s"
            )
            self.params[p] = val

    # -- BooleanIndex -------------------------------------------------------

    def _handle_boolean(self, name, idx_key, spec):
        query_val = spec.get("query")
        if query_val is None:
            return
        p = self._pname(name)
        # Use btree-friendly expression (not GIN containment) so PG can
        # use the btree expression index on (idx->>'key').
        self.clauses.append(f"(idx->>'{idx_key}')::boolean = %({p})s")
        self.params[p] = bool(query_val)

    # -- DateRangeIndex (effectiveRange) ------------------------------------

    def _handle_date_range(self, name, idx_key, spec):
        query_val = spec.get("query")
        if query_val is None:
            return
        val = _ensure_date_param(query_val)
        p = self._pname("effrange")
        self.clauses.append(
            f"(pgcatalog_to_timestamptz(idx->>'effective') <= %({p})s"
            f" AND (pgcatalog_to_timestamptz(idx->>'expires') >= %({p})s"
            f" OR idx->>'expires' IS NULL))"
        )
        self.params[p] = val

    # -- UUIDIndex ----------------------------------------------------------

    def _handle_uuid(self, name, idx_key, spec):
        query_val = spec.get("query")
        if query_val is None:
            return
        p = self._pname(name)
        if isinstance(query_val, (list, tuple)):
            # e.g. plone.app.querystring ``list.contains`` on UID —
            # match any element in the list.
            self.clauses.append(f"idx->>'{idx_key}' = ANY(%({p})s)")
            self.params[p] = [_bool_to_lower_str(v) for v in query_val]
        else:
            self.clauses.append(f"idx->>'{idx_key}' = %({p})s")
            self.params[p] = _bool_to_lower_str(query_val)

    # -- zoid / oid (object_state primary key) ------------------------------

    def _handle_zoid(self, name, idx_key, spec):
        """Filter by the object's ``zoid`` (the ``object_state`` BIGINT primary
        key; the catalog rid *is* the zoid).

        Enables wake-free resolution of a set of ZODB object ids to their
        (security-filtered) brains — e.g. ``zc.relation``/``intids``:
        ``intid -> KeyReference.oid -> int.from_bytes(...) -> zoid`` then
        ``catalog(zoid=[...])``. It filters the real primary-key column, so it
        is index-backed with no extra storage.

        Accepts an int (zoid), an 8-byte ZODB oid (``oid=`` / bytes, converted
        via ``int.from_bytes(..., "big")`` — matching ``extraction.obj_to_zoid``),
        or a digit string; as a scalar or a list/tuple/set. Non-coercible values
        are dropped (ZCatalog-lenient). An empty/all-dropped set matches nothing
        (``= ANY('{}')``) — never the whole table.
        """
        query_val = spec.get("query")
        if query_val is None:
            return
        values = (
            list(query_val)
            if isinstance(query_val, (list, tuple, set, frozenset))
            else [query_val]
        )
        if len(values) > _MAX_ZOIDS:
            raise ValueError("Too many zoids in query")
        zoids = [z for z in (_coerce_zoid(v) for v in values) if z is not None]
        p = self._pname("zoid")
        # Explicit ::bigint[] cast so an empty list is an unambiguous empty
        # array (matches nothing) rather than a type-inference error.
        self.clauses.append(f"zoid = ANY(%({p})s::bigint[])")
        self.params[p] = zoids

    # -- ZCTextIndex (SearchableText / Title / Description) -----------------

    def _handle_text(self, name, idx_key, spec):
        query_val = spec.get("query")
        if not query_val:
            return

        if idx_key is None:
            # SearchableText → delegate to active search backend.
            from plone.pgcatalog.backends import get_backend

            lang_codes = language_codes(strip_nul(self._query.get("Language")))
            if not lang_codes:
                # Try getting the current language from the environment
                lang_codes = language_codes(get_current_language())

            clause, params, rank_expr = get_backend().build_search_clause(
                query_val, lang_codes, self._pname
            )
            self.clauses.append(clause)
            self.params.update(params)
            if rank_expr is not None:
                self._text_rank_expr = rank_expr
        else:
            # Title / Description / addon ZCTextIndex →
            # tsvector expression on idx JSONB, 'simple' config.
            # Expression matches the GIN index created in schema.py /
            # _ensure_text_indexes() for index-backed queries.  Both sides
            # normalize slashes between words (#308).
            tsquery_sql = build_tsquery_sql(query_val, [], self._pname, self.params)
            self.clauses.append(
                f"to_tsvector('simple'::regconfig, "
                f"pgcatalog_normalize_search_text("
                f"COALESCE(idx->>'{idx_key}', ''))) "
                f"@@ {tsquery_sql}"
            )

    # -- ExtendedPathIndex --------------------------------------------------

    def _handle_path(self, name, idx_key, spec):
        query_val = spec.get("query")
        if query_val is None:
            return

        depth = spec.get("depth", -1)
        navtree = spec.get("navtree", False)
        navtree_start = spec.get("navtree_start", 0)

        paths = [query_val] if isinstance(query_val, str) else list(query_val)
        # Filter empty/blank paths — ZCatalog silently ignores them
        paths = [p for p in paths if p and (not isinstance(p, str) or p.strip())]
        if not paths:
            return  # nothing to query

        if len(paths) > _MAX_PATHS:
            raise ValueError("Too many paths in query")

        # Drop paths outside the allowed pattern: ZCatalog's ExtendedPathIndex
        # returns no results for them, and plone.restapi relies on that
        # (issue #310).  _validate_path stays the guard so only valid,
        # normalized paths reach the SQL parameters.
        validated = []
        for p in paths:
            try:
                validated.append(_validate_path(p))
            except ValueError:
                if not isinstance(p, str):
                    raise
                continue
        paths = validated
        if not paths:
            # All paths were dropped: match nothing, never the whole catalog.
            self.clauses.append("FALSE")
            return

        # Dispatch: the built-in "path" index lives in typed columns
        # (path, parent_path, path_depth).  Custom path indexes
        # (e.g. "tgpath") still store their data in idx JSONB.
        # See: docs/plans/2026-04-15-strip-path-from-idx-jsonb.md (#132)
        if idx_key is None and name == "path":
            expr_path = "path"
            expr_parent = "parent_path"
            expr_depth = "path_depth"
        else:
            key = name if idx_key is None else idx_key
            expr_path = f"idx->>'{key}'"
            expr_parent = f"idx->>'{key}_parent'"
            expr_depth = f"(idx->>'{key}_depth')::integer"

        if navtree:
            self._path_navtree(expr_path, expr_parent, paths[0], depth, navtree_start)
        elif depth == 0:
            self._path_exact(expr_path, paths)
        elif depth == 1:
            self._path_children(expr_parent, paths)
        elif depth > 1:
            self._path_limited(expr_path, expr_depth, paths[0], depth)
        else:
            # depth=-1: full subtree (self + all descendants)
            self._path_subtree(expr_path, paths)

    def _path_subtree(self, expr_path, paths):
        """depth=-1: self + all descendants."""
        if len(paths) == 1:
            p = self._pname("path")
            p_like = self._pname("path_like")
            self.clauses.append(
                f"({expr_path} = %({p})s OR {expr_path} LIKE %({p_like})s)"
            )
            self.params[p] = paths[0]
            self.params[p_like] = subtree_like(paths[0])
        else:
            parts = []
            for i, path in enumerate(paths):
                p = self._pname(f"path_{i}")
                p_like = self._pname(f"path_like_{i}")
                parts.append(
                    f"({expr_path} = %({p})s OR {expr_path} LIKE %({p_like})s)"
                )
                self.params[p] = path
                self.params[p_like] = subtree_like(path)
            self.clauses.append(f"({' OR '.join(parts)})")

    def _path_exact(self, expr_path, paths):
        """depth=0: exact object(s)."""
        if len(paths) == 1:
            p = self._pname("path")
            self.clauses.append(f"{expr_path} = %({p})s")
            self.params[p] = paths[0]
        else:
            p = self._pname("paths")
            self.clauses.append(f"{expr_path} = ANY(%({p})s)")
            self.params[p] = paths

    def _path_children(self, expr_parent, paths):
        """depth=1: direct children only (NOT self)."""
        if len(paths) == 1:
            p = self._pname("parent")
            self.clauses.append(f"{expr_parent} = %({p})s")
            self.params[p] = paths[0]
        else:
            p = self._pname("parents")
            self.clauses.append(f"{expr_parent} = ANY(%({p})s)")
            self.params[p] = paths

    def _path_limited(self, expr_path, expr_depth, path, depth):
        """depth=N (N>1): subtree limited to N levels below path."""
        _, base_depth = compute_path_info(path)
        max_depth = base_depth + depth

        p_like = self._pname("path_like")
        p_depth = self._pname("max_depth")
        self.clauses.append(
            f"({expr_path} LIKE %({p_like})s AND {expr_depth} <= %({p_depth})s)"
        )
        self.params[p_like] = subtree_like(path)
        self.params[p_depth] = max_depth

    def _path_navtree(self, expr_path, expr_parent, path, depth, navtree_start):
        """navtree=True: navigation tree query."""
        parts = [p for p in path.split("/") if p]

        if depth == 0:
            # Breadcrumbs: exact objects at each path prefix
            prefixes = []
            for i in range(navtree_start, len(parts)):
                prefixes.append("/" + "/".join(parts[: i + 1]))
            if not prefixes:
                self.clauses.append("FALSE")
                return
            p = self._pname("breadcrumbs")
            self.clauses.append(f"{expr_path} = ANY(%({p})s)")
            self.params[p] = prefixes
        else:
            # depth=1 (default navtree): siblings at each level along path
            parent_paths = []
            for i in range(navtree_start, len(parts)):
                if i == 0:
                    parent_paths.append("/")
                else:
                    parent_paths.append("/" + "/".join(parts[:i]))
            if not parent_paths:
                self.clauses.append("FALSE")
                return
            p = self._pname("navtree_parents")
            self.clauses.append(f"{expr_parent} = ANY(%({p})s)")
            self.params[p] = parent_paths

    # -- sort ---------------------------------------------------------------

    def _process_sort(self, sort_on_list, sort_order_list):
        """Build ORDER BY from one or more sort keys.

        Args:
            sort_on_list: list of index names
            sort_order_list: list of order strings ("ascending"/"descending"/
                "reverse").  If shorter than sort_on_list, the last value
                is reused for remaining keys.
        """
        registry = get_registry()
        parts = []

        for i, sort_on in enumerate(sort_on_list):
            order_str = sort_order_list[min(i, len(sort_order_list) - 1)]
            direction = "DESC" if order_str in ("descending", "reverse") else "ASC"
            expr = self._sort_expr(sort_on, registry)
            if expr is not None:
                parts.append(f"{expr} {direction}")

        if parts:
            self.order_by = ", ".join(parts)

    def _sort_expr(self, sort_on, registry):
        """Return the ORDER BY expression for one sort key, or None to skip."""
        entry = registry.get(sort_on)
        if entry is None:
            return self._translator_sort_expr(sort_on)

        idx_type, idx_key, _source_attrs = entry
        if idx_key is None:
            if idx_type == IndexType.PATH:
                # Built-in "path" sort lives in the typed `path` column (#132).
                # Custom PATH indexes (e.g. "tgpath") still store their data
                # in idx JSONB under their own name.
                if sort_on == "path":
                    return "path"
                idx_key = sort_on
            elif sort_on == "effectiveRange":
                # DateRangeIndex has no single column; sort by the
                # effective date (the range's start), which is what
                # callers passing effectiveRange as a default sort
                # expect — instead of silently dropping it (#157).
                return "pgcatalog_to_timestamptz(idx->>'effective')"
            elif sort_on == "SearchableText":
                # Sort by full-text relevance, reusing the rank the
                # auto-relevance path computes — but only when a
                # SearchableText term was actually queried (#157).
                rank_expr = getattr(self, "_text_rank_expr", None)
                if rank_expr is not None:
                    return rank_expr
                log.warning(
                    "sort_on='SearchableText' without a SearchableText "
                    "query term has no relevance rank to sort by — "
                    "ignoring",
                )
                return None
            else:
                log.warning("sort_on=%r is not sortable — ignoring", sort_on)
                return None

        return self._typed_sort_expr(sort_on, idx_type, idx_key)

    def _translator_sort_expr(self, sort_on):
        """Sort expression from an IPGIndexTranslator, or None to skip."""
        translator = _lookup_translator(sort_on)
        if translator is None:
            log.warning("Unknown sort index %r — ignoring", sort_on)
            return None
        return translator.sort(sort_on)  # may be None — not sortable

    def _typed_sort_expr(self, sort_on, idx_type, idx_key):
        """Sort expression for an idx-JSONB-backed key, or None to skip."""
        if idx_type == IndexType.DATE:
            return f"pgcatalog_to_timestamptz(idx->>'{idx_key}')"
        if idx_type == IndexType.GOPIP:
            return f"(idx->>'{idx_key}')::integer"
        if idx_type == IndexType.BOOLEAN:
            return f"(idx->>'{idx_key}')::boolean"
        if _is_dedicated_text_array_column(idx_key):
            # Value lives in a dedicated TEXT[] column, not idx JSONB, so
            # idx->'key' would be a NULL no-op ordering (#157).
            log.warning(
                "sort_on=%r maps to a dedicated TEXT[] column and cannot "
                "be used for ordering — ignoring",
                sort_on,
            )
            return None
        # jsonb operator `->` instead of text `->>` so PG uses type-aware
        # comparison: numbers sort numerically, strings lexicographically
        # (#158 — otherwise numeric FieldIndexes sort "10" < "2").
        return f"idx->'{idx_key}'"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _normalize_query(raw):
    """Normalize a ZCatalog query value to a spec dict.

    Simple values become {'query': value}.  Dicts pass through.
    """
    if isinstance(raw, dict):
        return raw
    return {"query": raw}


def _coerce_zoid(value):
    """Coerce a query value to an integer zoid, or None if not coercible.

    Accepts an int (the zoid itself), 8-byte ZODB oid bytes (converted via
    ``int.from_bytes(..., "big")``, matching ``extraction.obj_to_zoid``), or a
    string of digits.  ``bool`` is rejected — Python treats it as ``int`` but a
    boolean zoid is nonsensical.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, (bytes, bytearray)):
        return int.from_bytes(bytes(value), "big")
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _validate_path(path):
    """Validate a path string.  Raises ValueError on invalid input.

    Returns the normalized path (relative paths rooted and consecutive
    slashes collapsed, as ExtendedPathIndex does).
    """
    if not isinstance(path, str):
        raise ValueError(f"Path must be a string, got {type(path).__name__}")
    # ExtendedPathIndex prepends a slash to relative paths before matching.
    if not path.startswith("/"):
        path = "/" + path
    # Collapse consecutive slashes (e.g. "//foo//bar" -> "/foo/bar")
    while "//" in path:
        path = path.replace("//", "/")
    if not _PATH_RE.match(path):
        raise ValueError(f"Invalid path: {path!r}")
    return path
