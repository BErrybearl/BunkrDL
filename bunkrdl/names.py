"""Shared Windows-safe filenames and deterministic collision handling."""
import re
import unicodedata
from pathlib import Path

# Bidi overrides and isolates: invisible in Explorer but reorder the visible name.
_BIDI_CONTROLS = dict.fromkeys(map(ord, '\u061c\u200e\u200f\u202a\u202b\u202c\u202d'
                                        '\u202e\u2066\u2067\u2068\u2069'), None)
# A lone surrogate cannot be encoded to UTF-8; Windows paths reject it outright.
_SURROGATES = re.compile('[\ud800-\udfff]')


def _clean(name):
    """Normalize once: NFC, no bidi controls, no lone surrogates."""
    if not isinstance(name, str):
        name = str(name)
    if not name.isascii():
        name = unicodedata.normalize('NFC', name)
        name = _SURROGATES.sub('', name).translate(_BIDI_CONTROLS)
    return name


def safe_name(name):
    name = _clean(name)
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f\x7f]', '', name).rstrip('. ')
    # Windows device names remain reserved even with an extension.
    if re.match(r'^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\.|$)', name, re.I):
        name = '_' + name
    return _fit(name) if name else '未命名'


# Leave 40 units/bytes for the owned .part and .json suffixes.
_NAME_UNITS, _NAME_BYTES = 180 - 40, 240 - 40


def _truncate(text, units, octets):
    if units <= 0 or octets <= 0:
        return ''
    if text.isascii() and len(text) <= units and len(text) <= octets:
        return text
    result = []
    for char in text:
        u, b = len(char.encode('utf-16-le')) // 2, len(char.encode('utf-8'))
        if u > units or b > octets:
            break
        result.append(char)
        units -= u
        octets -= b
    return ''.join(result)


def _fit(name, suffix=""):
    path = Path(name)
    ext = _truncate(path.suffix, _NAME_UNITS - len(suffix) - 3,
                    _NAME_BYTES - len(suffix) - 9).rstrip('. ')
    tail = suffix + ext
    stem = _truncate(path.stem, _NAME_UNITS - len(tail.encode('utf-16-le')) // 2,
                     _NAME_BYTES - len(tail.encode('utf-8'))).rstrip('. ') or '未命名'
    return (stem + tail).rstrip('. ')


def _numbered(name: str, number: int) -> str:
    return _fit(name, f' ({number})')


def unique_names(records) -> dict[str, str]:
    """Map file IDs to distinct names in record order, case-insensitively.

    ``next_no`` remembers, per base name, the next suffix worth trying.  Without
    it every repeat rescans ``2, 3, ...`` from the start, which is quadratic for
    large albums of identically named files.
    """
    records = list(records)
    bases, cache = [], {}
    for record in records:
        raw = record.name
        base = cache.get(raw)
        if base is None:
            base = cache[raw] = safe_name(raw)
        bases.append(base)
    reserved = {base.casefold() for base in bases}
    used = set()
    next_no = {}
    names = {}
    for record, base in zip(records, bases):
        key = base.casefold()
        name = base
        if key in used:
            number = next_no.get(key, 2)
            while True:
                candidate = _numbered(base, number)
                number += 1
                folded = candidate.casefold()
                if folded not in used and folded not in reserved:
                    break
            next_no[key] = number
            name = candidate
        names[record.file_id] = name
        used.add(name.casefold())
    return names
