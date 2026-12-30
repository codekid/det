"""``x-det-pii`` schema tags: tagged paths, value patterns, and draft suggestions.

Tags are annotations only (validation ignores ``x-*`` keys). How much MCP shows is
set per pipeline by ``classification.tier`` (see ``det.mcp.pii.mask_policy``).
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

from det.runtime.naming import to_snake_case

PII_KEY = "x-det-pii"

FieldPath = tuple[str, ...]

# Table-wide mask categories (from ``classification.tier``), vs a field tag's category.
UNREVIEWED = "unreviewed"
RESTRICTED = "restricted"
SUSPECTED = "suspected"
SHAPE_ONLY = frozenset({UNREVIEWED, RESTRICTED})


def rank(cat: str | None) -> int:
    """Strictness when policies merge: field tag > shapes > pattern scan > none."""
    if cat is None:
        return 0
    if cat == SUSPECTED:
        return 1
    return 2 if cat in SHAPE_ONLY else 3


# Name hints, matched on ``_``-separated tokens of the leaf name (after snake_case).
_NAME_HINTS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (cat, re.compile(rf"(?:^|_)(?:{words})(?:_|$)"))
    for cat, words in (
        (
            "special",
            "religion|ethnicity|race|health|diagnosis|medical|sexual_orientation|"
            "trade_union|biometric|genetic|blood_group|blood_type",
        ),
        ("criminal", "criminal|conviction|offence|offense"),
        (
            "credential",
            "password|passwd|passcode|pin|pin_code|cvv|cvc|security_code|"
            "api_?key|access_key|secret_key|private_key|credentials?",
        ),
        (
            "financial",
            "iban|bank_account|account_number|account_no|routing_number|sort_code|card_number|"
            "card_expire|card_expiry|wallet|ein|itin|tax_number|vat_number",
        ),
        (
            "direct",
            "e_?mail|phone|mobile|ssn|social_security|passport|national_id|tax_id|"
            "first_name|last_name|full_name|surname|given_name|middle_name|"
            "maiden_name|family_name|dob|date_of_birth|birth_date|"
            "birthdate|drivers?_licen[cs]e",
        ),
        (
            "online_id",
            "username|user_name|nickname|screen_name|login_name|ip|ip_address|"
            "device_id|cookie|user_agent|mac_address|imei",
        ),
        (
            "location",
            "address|street|zip|zipcode|postal|postcode|lat|latitude|lon|lng|longitude|geo",
        ),
        ("quasi", "gender|sex|birth_year|age"),
    )
)

# Only as the last word: a ``token_count`` is no secret.
_SECRET = re.compile(r"(?:^|_)(?:token|secret)$")
# ``name`` and ``login`` say who someone is only next to a word for a person:
# ``author.name``, ``author_name``. Matched on the last two names, joined.
_PERSON_NAME = re.compile(
    r"(?:^|_)(?:author|committer|user|owner|person|people|customer|client|employee|contact|"
    r"assignee|reviewer|member|patient|student|creator|sender|recipient|manager)s?_"
    r"(?:display_)?(?:name|login)$"
)
# These describe parcels and pictures too, so only next to a field that tells of a person.
_BODY = re.compile(r"(?:^|_)(?:height|weight|hair|hair_color|eyes?|eye_color)(?:_|$)")
_ABOUT_A_PERSON = re.compile(
    r"^(?:first_name|last_name|full_name|surname|dob|date_of_birth|birth_?date|gender|sex|"
    r"blood_group|blood_type)$"
)

_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$")
_PHONE = re.compile(r"^\+?[\d\s().-]{7,20}$")
_IPV4 = re.compile(r"^(?:\d{1,3}\.){3}\d{1,3}$")
_CARD = re.compile(r"^[\d -]{13,23}$")
# Writing by people, which can mention anyone. By name as the last word, or before one such as
# ``text``: a ``message_id`` is none.
FREE_TEXT = "free_text"
_WRITING = re.compile(
    r"(?:^|_)(?:bio|biography|body|comment|complaint|enquiry|feedback|inquiry|message|note|remark|"
    r"review|testimonial|transcript)s?(?:_(?:text|body|content|\d+))?$|^(?:text|content)$"
)
_FEW_WORDS = 6
_REPEATS = 4  # as often as each choice comes back at least
_UNSPACED = re.compile(r"[\u0e00-\u0e7f\u3040-\u30ff\u3400-\u9fff]")  # Thai, Japanese, Chinese
_MARKER = re.compile(r"^\[redacted:([\w-]+)\]$")
_MAX_VALUES = 200


def _category(tag: Any) -> str:
    if isinstance(tag, dict):
        return str(tag.get("category") or "pii")
    if isinstance(tag, str) and tag:
        return tag
    return "pii"


def iter_props(schema: dict[str, Any]) -> Iterable[tuple[FieldPath, dict[str, Any]]]:
    """Every property node with its path; array items share the array's path."""

    def walk(node: Any, path: FieldPath) -> Iterable[tuple[FieldPath, dict[str, Any]]]:
        if not isinstance(node, dict):
            return
        props = node.get("properties")
        if isinstance(props, dict):
            for name, child in props.items():
                if isinstance(child, dict):
                    yield (*path, str(name)), child
                    yield from walk(child, (*path, str(name)))
        items = node.get("items")
        if isinstance(items, dict):
            if path and PII_KEY in items:
                yield path, items
            yield from walk(items, path)
        for key in ("anyOf", "oneOf", "allOf"):
            for sub in node.get(key) or []:
                if path and isinstance(sub, dict) and PII_KEY in sub:
                    yield path, sub
                yield from walk(sub, path)

    yield from walk(schema, ())


def unenforced_pii(schema: dict[str, Any]) -> list[str]:
    """JSON-pointer locations of ``x-det-pii`` tags masking cannot see.

    Masking follows ``properties`` / ``items`` / ``anyOf|oneOf|allOf`` only, so tags
    under ``$defs`` / ``$ref`` targets, map values (``additionalProperties`` /
    ``patternProperties``), etc. would be silently ignored.
    """
    reached = {id(node) for _, node in iter_props(schema)}
    found: list[str] = []

    def walk(node: Any, ptr: str) -> None:
        if isinstance(node, dict):
            if PII_KEY in node and ptr and id(node) not in reached:
                found.append(ptr)
            for key, child in node.items():
                if key != PII_KEY:
                    walk(child, f"{ptr}/{key}")
        elif isinstance(node, list):
            for i, child in enumerate(node):
                walk(child, f"{ptr}/{i}")

    walk(schema, "")
    return found


def pii_paths(schema: dict[str, Any]) -> dict[FieldPath, str]:
    """Tagged property paths → category. A tag covers the whole subtree under it."""
    out: dict[FieldPath, str] = {}
    for path, node in iter_props(schema):
        if PII_KEY in node and not any(path[:i] in out for i in range(1, len(path))):
            out.setdefault(path, _category(node[PII_KEY]))
    return out


def data_subject_fields(schema: dict[str, Any]) -> list[FieldPath]:
    """Paths tagged ``data_subject: true`` (the id of the person a row is about)."""
    return sorted(
        path
        for path, node in iter_props(schema)
        if isinstance(node.get(PII_KEY), dict) and node[PII_KEY].get("data_subject") is True
    )


def data_subject_paths(schema: dict[str, Any]) -> list[str]:
    """Dotted :func:`data_subject_fields`."""
    return [".".join(path) for path in data_subject_fields(schema)]


def guess_from_name(path: FieldPath) -> str | None:
    """The category that the names in *path* suggest, for the field or a group it is in.

    With free text, as Scout marks it.
    """
    schema: dict[str, Any] = {}
    node = schema
    for part in path:
        node = node.setdefault("properties", {}).setdefault(part, {})
    suggest_pii(schema, [], free_text=True)
    return next(iter(pii_paths(schema).values()), None)


# For a field that a person marked and nothing else suggests. Other categories are guesses.
PERSONAL = "personal"


def apply_marks(schema: dict[str, Any], marks: Mapping[FieldPath, bool]) -> list[FieldPath]:
    """Change the tags in *schema* to what a person said about the fields.

    *marks* has tidy names, and ``False`` for a field that isn't personal. A longer path wins
    over the group it is in. Returns the marks for which there is no field.
    """
    nodes: dict[FieldPath, list[dict[str, Any]]] = {}
    for path, node in iter_props(schema):
        nodes.setdefault(tuple(to_snake_case(part) for part in path), []).append(node)

    def take(path: FieldPath) -> Any:
        """Remove the tag of *path*. An empty one is a tag too."""
        found = [node.pop(PII_KEY) for node in nodes.get(path, []) if PII_KEY in node]
        return {"category": _category(found[0])} if found else None

    def give(path: FieldPath, tag: Any) -> None:
        for node in nodes[path]:
            node.setdefault(PII_KEY, dict(tag))

    for path, personal in sorted(marks.items(), key=lambda one: len(one[0])):
        if path not in nodes:
            continue
        above = [path[:n] for n in range(1, len(path))]
        if personal:
            if not any(PII_KEY in node for p in above for node in nodes.get(p, [])):
                give(path, {"category": PERSONAL})
            continue
        for group in above:  # its tag goes to everything else in it
            if tag := take(group):
                for inside in nodes:
                    if inside[:-1] == group and inside != path:
                        give(inside, tag)
        for inside in nodes:
            if inside[: len(path)] == path:
                take(inside)
    return [path for path in marks if path not in nodes]


def suggested_paths(schema: dict[str, Any]) -> list[str]:
    """Dotted paths whose tag still has ``suggested: true`` (not yet confirmed)."""
    return sorted(
        ".".join(path)
        for path, node in iter_props(schema)
        if isinstance(node.get(PII_KEY), dict) and node[PII_KEY].get("suggested")
    )


def _luhn(digits: str) -> bool:
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2:
            d = d * 2 - 9 if d > 4 else d * 2
        total += d
    return total % 10 == 0


_CHECKS = (
    ("direct", "email", lambda t: bool(_EMAIL.match(t))),
    (
        "direct",
        "card_number",
        lambda t: bool(_CARD.match(t)) and 13 <= len(d := re.sub(r"\D", "", t)) <= 19 and _luhn(d),
    ),
    ("online_id", "ipv4", lambda t: bool(_IPV4.match(t))),
    (
        "direct",
        "phone",
        lambda t: (
            bool(_PHONE.match(t)) and 10 <= len(re.sub(r"\D", "", t)) <= 15 and not t.isdigit()
        ),
    ),
)


def value_pattern(value: Any) -> str | None:
    """Name of the personal-data pattern one scalar value matches (email, card, …)."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    text = str(value).strip()
    return next((name for _, name, match in _CHECKS if text and match(text)), None)


def _value_category(values: list[Any]) -> tuple[str, str] | None:
    """(category, pattern) when most non-empty string values match one PII pattern."""
    texts = [str(v).strip() for v in values if isinstance(v, (str, int)) and str(v).strip()]
    if not texts:
        return None
    # Masked samples (e.g. replay fixtures) keep their tag via the marker.
    marked = [m.group(1) for t in texts if (m := _MARKER.match(t))]
    if len(marked) * 2 > len(texts):
        cat = max(set(marked), key=marked.count)
        return ("direct" if cat == SUSPECTED else cat), "redacted"
    for cat, name, match in _CHECKS:
        if sum(1 for t in texts if match(t)) * 2 > len(texts):
            return cat, name
    return None


def _is_free_text(name: str, texts: list[str], others: int) -> bool:
    """Whether a whole field holds writing. Its name can tell, also if the *texts* are short.

    Otherwise most have several words, and they aren't a few choices that keep coming back.
    *others* is how many values are something else, such as a number of comments.
    """
    if others and not texts:
        return False
    if _WRITING.search(to_snake_case(name)):
        return True
    if len(texts) <= others:
        return False
    long = sum(1 for text in texts if _words(text) >= _FEW_WORDS)
    return long * 2 > len(texts) and len(set(texts)) * _REPEATS > len(texts)


def _texts_by_path(records: list[dict[str, Any]]) -> dict[FieldPath, tuple[list[str], int]]:
    """Every text that isn't blank, and how many other values there are.

    A record that was pulled again counts once, or its texts would look like choices.
    """
    texts: dict[FieldPath, list[str]] = {}
    others: Counter[FieldPath] = Counter()

    def walk(value: Any, path: FieldPath) -> None:
        if isinstance(value, dict):
            for key, inner in value.items():
                walk(inner, (*path, str(key)))
        elif isinstance(value, list):
            for inner in value:
                walk(inner, path)
        elif isinstance(value, str):
            if text := value.strip():
                texts.setdefault(path, []).append(text)
        elif value is not None:
            others[path] += 1

    once = {json.dumps(record, sort_keys=True, default=str): record for record in records}
    for record in once.values():
        walk(record, ())
    return {path: (texts.get(path, []), others[path]) for path in {*texts, *others}}


def _words(text: str) -> int:
    spaced = sum(1 for word in text.split() if any(map(str.isalpha, word)))
    return spaced + len(_UNSPACED.findall(text)) // 2


def _values_by_path(records: list[dict[str, Any]]) -> dict[FieldPath, list[Any]]:
    out: dict[FieldPath, list[Any]] = {}

    def walk(value: Any, path: FieldPath) -> None:
        if isinstance(value, dict):
            for k, v in value.items():
                walk(v, (*path, str(k)))
        elif isinstance(value, list):
            for v in value:
                walk(v, path)
        elif value is not None and path:
            bucket = out.setdefault(path, [])
            if len(bucket) < _MAX_VALUES:
                bucket.append(value)

    for r in records:
        walk(r, ())
    return out


def _name_hint(path: FieldPath, siblings: set[str]) -> str | None:
    """Category that a field's name suggests. *siblings* are the tidy names next to it."""
    leaf = to_snake_case(path[-1])
    # Lowercased too, because postCode is a postcode.
    names = (leaf, path[-1].lower())
    if hit := next((cat for cat, rx in _NAME_HINTS if any(map(rx.search, names))), None):
        return hit
    if _SECRET.search(leaf):
        return "credential"
    if leaf == "login" or _PERSON_NAME.search("_".join(map(to_snake_case, path[-2:]))):
        return "online_id" if leaf.endswith("login") else "direct"
    if _BODY.search(leaf) and any(map(_ABOUT_A_PERSON.match, siblings)):
        return "quasi"
    return None


def suggest_pii(
    schema: dict[str, Any],
    records: list[dict[str, Any]],
    *,
    existing: dict[str, Any] | None = None,
    free_text: bool = False,
) -> list[dict[str, Any]]:
    """Tag *schema* in place: carry tags from *existing*, then suggest by name/value.

    *free_text* also tags fields with writing in them, such as reviews.

    Returns one entry per tag added (path, category, reason) — never values.
    Suggested tags carry ``suggested: true`` until a human confirms them.
    """
    carried = pii_paths(existing) if existing else {}
    carried_nodes = (
        {p: n[PII_KEY] for p, n in iter_props(existing) if PII_KEY in n} if existing else {}
    )
    values = _values_by_path(records)
    added: list[dict[str, Any]] = []
    tagged: set[FieldPath] = set()
    nodes = list(iter_props(schema))
    siblings: dict[FieldPath, set[str]] = {}
    for path, _ in nodes:
        siblings.setdefault(path[:-1], set()).add(to_snake_case(path[-1]))
    # A tag for the whole group would replace the tags inside it, which someone may have confirmed.
    # What its name suggests goes to the other fields in it instead.
    holds_carried = {p[:n] for p, _ in nodes if p in carried for n in range(1, len(p))}
    groups = {p[:-1] for p, _ in nodes}
    written = _texts_by_path(records) if free_text else {}
    from_group: dict[FieldPath, tuple[str, str]] = {}
    for path, node in nodes:
        if any(path[:i] in tagged for i in range(1, len(path) + 1)):
            continue
        by_name = _name_hint(path, siblings[path[:-1]])
        hit = (by_name, f"name:{path[-1].lower()}") if by_name else from_group.get(path[:-1])
        if path in holds_carried:
            if hit:
                from_group[path] = hit
            continue
        if path in carried:
            node[PII_KEY] = carried_nodes[path]
            tagged.add(path)
            added.append({"path": ".".join(path), "category": carried[path], "reason": "existing"})
            continue
        if hit is None and not node.get("properties"):
            by_value = _value_category(values.get(path, []))
            hit = (by_value[0], f"value:{by_value[1]}") if by_value else None
        if hit is None and free_text:
            texts, others = written.get(path, ([], 0))
            only_a_group = path in groups and not texts
            if not only_a_group and _is_free_text(path[-1], texts, others):
                hit = (FREE_TEXT, "free text")
        if hit:
            node[PII_KEY] = {"category": hit[0], "suggested": True, "reason": hit[1]}
            tagged.add(path)
            added.append({"path": ".".join(path), "category": hit[0], "reason": hit[1]})
    return added
