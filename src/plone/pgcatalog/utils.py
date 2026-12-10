# Implementation taken from plone.api.portal to avoid
# having plone.api as a dependency

from Acquisition import aq_inner
from plone.registry.interfaces import IRegistry
from zope.component import getUtility
from zope.globalrequest import getRequest


def get_default_language():
    """Return the default language.

    :returns: language identifier
    :rtype: string
    :Example: :ref:`portal-get-default-language-example`
    """
    from plone.i18n.interfaces import ILanguageSchema

    registry = getUtility(IRegistry)
    settings = registry.forInterface(ILanguageSchema, prefix="plone")
    return settings.default_language


def get_current_language(context=None):
    """Return the current negotiated language.

    :param context: context object
    :type context: object
    :returns: language identifier
    :rtype: string
    :Example: :ref:`portal-get-current-language-example`
    """
    request = getRequest()
    if request is not None:
        return (
            request.get("LANGUAGE", None)
            or (context and aq_inner(context).Language())
            or get_default_language()
        )

    return None


def strip_nul(value):
    """Return *value* without NUL characters in any of its strings (#305).

    PostgreSQL ``text`` and ``jsonb`` values cannot hold NUL, so the
    catalog removes it from every value it writes or queries.  Both sides
    use this function, so a query value with a NUL matches the stored
    value of content that carried the same NUL.

    Recurses into dicts (keys and values), lists, tuples and sets.  Other
    types are returned unchanged, ``bytes`` included: a ZODB oid in a
    ``zoid`` query holds NUL bytes and is no text.  When no string holds
    a NUL, *value* itself is returned.
    """
    if isinstance(value, str):
        return value.replace("\x00", "") if "\x00" in value else value
    if isinstance(value, dict):
        items = [(strip_nul(key), strip_nul(item)) for key, item in value.items()]
        if all(
            new_key is key and new_item is item
            for (new_key, new_item), (key, item) in zip(
                items, value.items(), strict=True
            )
        ):
            return value
        return dict(items)
    if isinstance(value, list | tuple | set | frozenset):
        items = [strip_nul(item) for item in value]
        if all(new is old for new, old in zip(items, value, strict=True)):
            return value
        if isinstance(value, list):
            return items
        if isinstance(value, tuple):
            return tuple(items)
        return frozenset(items) if isinstance(value, frozenset) else set(items)
    return value
