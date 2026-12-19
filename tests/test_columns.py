"""Tests for plone.pgcatalog.columns — value conversion + path utilities + lang mapping."""

from datetime import date
from datetime import datetime
from datetime import UTC
from plone.pgcatalog.columns import compute_path_info
from plone.pgcatalog.columns import convert_value
from plone.pgcatalog.columns import escape_like
from plone.pgcatalog.columns import language_to_regconfig
from plone.pgcatalog.columns import subtree_like


class TestConvertValue:
    """Verify value conversion for idx JSONB storage."""

    def test_none(self):
        assert convert_value(None) is None

    def test_bool_true(self):
        assert convert_value(True) is True

    def test_bool_false(self):
        assert convert_value(False) is False

    def test_int(self):
        assert convert_value(42) == 42

    def test_float(self):
        assert convert_value(3.14) == 3.14

    def test_string(self):
        assert convert_value("hello") == "hello"

    def test_datetime_with_tz(self):
        dt = datetime(2025, 1, 15, 10, 30, 0, tzinfo=UTC)
        result = convert_value(dt)
        assert result == "2025-01-15T10:30:00+00:00"

    def test_datetime_naive(self):
        dt = datetime(2025, 1, 15, 10, 30, 0)
        result = convert_value(dt)
        assert result == "2025-01-15T10:30:00"

    def test_date(self):
        d = date(2025, 1, 15)
        assert convert_value(d) == "2025-01-15"

    def test_list(self):
        assert convert_value(["a", "b"]) == ["a", "b"]

    def test_tuple(self):
        assert convert_value(("a", "b")) == ["a", "b"]

    def test_set(self):
        result = convert_value({"a"})
        assert result == ["a"]

    def test_nested_list(self):
        assert convert_value([1, [2, 3]]) == [1, [2, 3]]

    def test_dict(self):
        assert convert_value({"key": "val"}) == {"key": "val"}

    def test_zope_datetime(self):
        """Zope DateTime objects use ISO8601() method."""

        class FakeDateTime:
            def ISO8601(self):
                return "2025-01-15T10:30:00+00:00"

        result = convert_value(FakeDateTime())
        assert result == "2025-01-15T10:30:00+00:00"

    def test_unknown_type_falls_back_to_str(self):
        class Custom:
            def __str__(self):
                return "custom-repr"

        assert convert_value(Custom()) == "custom-repr"

    def test_bool_not_treated_as_int(self):
        """bool is subclass of int — must return bool, not int."""
        assert convert_value(True) is True
        assert not isinstance(convert_value(True), int) or isinstance(
            convert_value(True), bool
        )


class TestComputePathInfo:
    """Verify path decomposition."""

    def test_root_level(self):
        parent, depth = compute_path_info("/plone")
        assert parent == "/"
        assert depth == 1

    def test_two_levels(self):
        parent, depth = compute_path_info("/plone/folder")
        assert parent == "/plone"
        assert depth == 2

    def test_three_levels(self):
        parent, depth = compute_path_info("/plone/folder/doc")
        assert parent == "/plone/folder"
        assert depth == 3

    def test_deep_path(self):
        parent, depth = compute_path_info("/plone/a/b/c/d")
        assert parent == "/plone/a/b/c"
        assert depth == 5

    def test_root_path(self):
        parent, depth = compute_path_info("/")
        assert parent == "/"
        assert depth == 0

    def test_trailing_slash_ignored(self):
        """Trailing slashes produce empty components, which are filtered."""
        parent, depth = compute_path_info("/plone/folder/")
        assert parent == "/plone"
        assert depth == 2


class TestLanguageToRegconfig:
    """Verify Plone language code → PG regconfig mapping."""

    def test_german(self):
        assert language_to_regconfig("de") == "german"

    def test_english(self):
        assert language_to_regconfig("en") == "english"

    def test_french(self):
        assert language_to_regconfig("fr") == "french"

    def test_spanish(self):
        assert language_to_regconfig("es") == "spanish"

    def test_portuguese(self):
        assert language_to_regconfig("pt") == "portuguese"

    def test_locale_variant_hyphen(self):
        assert language_to_regconfig("en-us") == "english"

    def test_locale_variant_underscore(self):
        assert language_to_regconfig("pt_BR") == "portuguese"

    def test_norwegian_variants(self):
        assert language_to_regconfig("no") == "norwegian"
        assert language_to_regconfig("nb") == "norwegian"
        assert language_to_regconfig("nn") == "norwegian"

    def test_none_returns_simple(self):
        assert language_to_regconfig(None) == "simple"

    def test_empty_returns_simple(self):
        assert language_to_regconfig("") == "simple"

    def test_unknown_returns_simple(self):
        assert language_to_regconfig("xx") == "simple"

    def test_case_insensitive(self):
        assert language_to_regconfig("DE") == "german"
        assert language_to_regconfig("En-US") == "english"


class TestEnsureDateParam:
    """Test ensure_date_param handles various date-like inputs."""

    def test_datetime_passthrough(self):
        from datetime import datetime
        from plone.pgcatalog.columns import ensure_date_param

        dt = datetime(2026, 4, 1, 12, 0, tzinfo=UTC)
        assert ensure_date_param(dt) is dt

    def test_date_to_datetime(self):
        from datetime import date
        from datetime import datetime
        from plone.pgcatalog.columns import ensure_date_param

        d = date(2026, 4, 1)
        result = ensure_date_param(d)
        assert isinstance(result, datetime)
        assert result.year == 2026

    def test_epoch_float(self):
        from datetime import datetime
        from plone.pgcatalog.columns import ensure_date_param

        epoch = 1775181821.433933  # a time.time() value
        result = ensure_date_param(epoch)
        assert isinstance(result, datetime)
        assert result.tzinfo == UTC

    def test_epoch_int(self):
        from datetime import datetime
        from plone.pgcatalog.columns import ensure_date_param

        epoch = 1775181821
        result = ensure_date_param(epoch)
        assert isinstance(result, datetime)
        assert result.tzinfo == UTC

    def test_string_passthrough(self):
        from plone.pgcatalog.columns import ensure_date_param

        result = ensure_date_param("2026-04-01T00:00:00+00:00")
        assert result == "2026-04-01T00:00:00+00:00"


class TestResolveDateBound:
    """Regression for #203 — mixed tz-naive/aware values in one list.

    A stored querystring row like ``'2021-10-08 14:55'`` (no timezone —
    exactly what the collection widget stores) parses to a Zope DateTime
    with ``timezoneNaive() == True``, whose ``asdatetime()`` is a *naive*
    datetime.  The merged ``afterToday`` partner row is *aware*.  b70
    converted before ``min()``/``max()`` and crashed with ``TypeError:
    can't compare offset-naive and offset-aware datetimes`` — the #200
    query kept failing, just one layer earlier.
    """

    def test_mixed_naive_aware_min(self):
        from DateTime import DateTime
        from plone.pgcatalog.columns import resolve_date_bound

        d_naive = DateTime("2021-10-08 14:55")  # tz-less → naive
        d_aware = DateTime("2026/08/03 12:00:00 UTC")
        assert d_naive.timezoneNaive()
        assert not d_aware.timezoneNaive()
        result = resolve_date_bound([d_naive, d_aware], "min")
        assert result == d_naive.asdatetime()

    def test_mixed_naive_aware_max(self):
        from DateTime import DateTime
        from plone.pgcatalog.columns import resolve_date_bound

        d_naive = DateTime("2021-10-08 14:55")
        d_aware = DateTime("2026/08/03 12:00:00 UTC")
        result = resolve_date_bound([d_aware, d_naive], "max")
        assert result == d_aware.asdatetime()

    def test_mixed_python_and_zope_datetime(self):
        from DateTime import DateTime
        from datetime import datetime
        from plone.pgcatalog.columns import resolve_date_bound

        d_py = datetime(2021, 10, 8, tzinfo=UTC)
        d_zope = DateTime("2026-08-03 12:00")  # naive
        result = resolve_date_bound([d_zope, d_py], "min")
        assert result == d_py

    def test_scalar_passthrough(self):
        from datetime import datetime
        from plone.pgcatalog.columns import resolve_date_bound

        dt = datetime(2026, 4, 1, 12, 0, tzinfo=UTC)
        assert resolve_date_bound(dt, "min") is dt

    def test_empty_list_returns_none(self):
        from plone.pgcatalog.columns import resolve_date_bound

        assert resolve_date_bound([], "min") is None
        assert resolve_date_bound((), "max") is None


class TestLikeHelpers:
    """LIKE patterns built from paths escape the wildcards (#314)."""

    def test_escape_underscore(self):
        assert escape_like("/plone/my_folder") == "/plone/my\\_folder"

    def test_escape_percent(self):
        assert escape_like("/plone/50%") == "/plone/50\\%"

    def test_escape_backslash_first(self):
        # A backslash in the input must not turn into an escape of the
        # character that follows it.
        assert escape_like("a\\_b") == "a\\\\\\_b"

    def test_escape_plain_path_unchanged(self):
        assert escape_like("/plone/folder-1.x") == "/plone/folder-1.x"

    def test_subtree_like(self):
        assert subtree_like("/plone/my_folder") == "/plone/my\\_folder/%"

    def test_subtree_like_trailing_slash(self):
        assert subtree_like("/plone/folder/") == "/plone/folder/%"

    def test_subtree_like_root(self):
        assert subtree_like("/") == "/%"
